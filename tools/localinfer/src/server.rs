//! A real local inference server: Qwen2.5-0.5B on candle, served over servelet
//! on the OpenAI-compatible shape conduit's `Own` leg speaks.
//!
//! Deliberately minimal and honest about it:
//! * greedy decoding, f32, CPU — this is a working inference path, not a fast one
//! * one generation at a time behind a mutex, because a laptop CPU serving two
//!   concurrent 0.5B generations would make both slower than serving one
//! * token counts are the model's own: `prompt_tokens` is what the tokenizer
//!   produced and `completion_tokens` is what the decode loop emitted, which is
//!   exactly what conduit meters

use candle_core::{DType, Device, Tensor};
use candle_transformers::models::qwen2::{Config as Qwen2Config, ModelForCausalLM};
use serde::Deserialize;
use servelet_core::{HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use servelet_router::Router;
use std::sync::{Arc, Mutex};
use tokenizers::Tokenizer;

pub struct Engine {
    model: Mutex<ModelForCausalLM>,
    tokenizer: Tokenizer,
    eos: u32,
    max_new: usize,
    role_prompt: String,
}

#[derive(Deserialize)]
struct ChatMessage {
    role: String,
    content: String,
}

#[derive(Deserialize)]
struct ChatBody {
    #[serde(default)]
    model: String,
    messages: Vec<ChatMessage>,
    #[serde(default)]
    max_tokens: Option<usize>,
}

impl Engine {
    pub fn load(dir: &std::path::Path, max_new: usize) -> anyhow::Result<Self> {
        let dev = Device::Cpu;
        let cfg: Qwen2Config =
            serde_json::from_str(&std::fs::read_to_string(dir.join("config.json"))?)?;
        let vb = unsafe {
            candle_nn::VarBuilder::from_mmaped_safetensors(
                &[dir.join("model.safetensors")],
                DType::F32,
                &dev,
            )?
        };
        let model = ModelForCausalLM::new(&cfg, vb)?;
        let tokenizer = Tokenizer::from_file(dir.join("tokenizer.json")).map_err(anyhow::Error::msg)?;
        let eos = std::fs::read_to_string(dir.join("tokenizer_config.json"))
            .ok()
            .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
            .and_then(|v| v.get("eos_token").and_then(|e| e.as_str()).map(str::to_string))
            .and_then(|s| tokenizer.token_to_id(&s))
            .unwrap_or(u32::MAX);
        Ok(Self {
            model: Mutex::new(model),
            tokenizer,
            eos,
            max_new,
            role_prompt: "You are a concise assistant.".to_string(),
        })
    }

    /// ChatML, which is what Qwen2.5 was trained on. Building it by hand keeps
    /// the binary dependency-free of a template engine, and the alternative —
    /// concatenating raw text — would have been a silent quality difference
    /// rather than a visible one.
    fn render(&self, messages: &[ChatMessage]) -> String {
        let mut out = String::new();
        if !messages.iter().any(|m| m.role == "system") {
            out.push_str(&format!(
                "<|im_start|>system\n{}<|im_end|>\n",
                self.role_prompt
            ));
        }
        for m in messages {
            out.push_str(&format!(
                "<|im_start|>{}\n{}<|im_end|>\n",
                m.role, m.content
            ));
        }
        out.push_str("<|im_start|>assistant\n");
        out
    }

    pub fn complete(&self, messages: &[ChatMessage], max_new: usize) -> anyhow::Result<(String, usize, usize)> {
        let prompt = self.render(messages);
        let enc = self
            .tokenizer
            .encode(prompt.as_str(), false)
            .map_err(anyhow::Error::msg)?;
        let ids = enc.get_ids().to_vec();
        let prompt_tokens = ids.len();
        let dev = Device::Cpu;
        let mut model = self.model.lock().expect("model mutex poisoned");
        // candle 0.8's qwen2 builds a **square** causal mask from `seq_len` alone
        // whenever it is given more than one token, and appends to its own KV
        // cache regardless of `seqlen_offset`. Decoding one token at a time with
        // `offset = len-1` therefore produces `broadcast_add lhs [1,14,25,101]
        // rhs [1,1,25,25]` on the second step: the cache has grown, the mask has
        // not. The two shapes are only consistent when the cache is empty and the
        // whole sequence is re-fed, so that is what this does -- cleared cache,
        // full prompt each step, `offset = 0`. O(n^2) in tokens, which for a
        // 20-64 token reply is free, and correct, which the incremental path is
        // not in this version.
        let mut all = ids.clone();
        let mut completion_tokens = 0usize;
        for _ in 0..max_new {
            // Cleared **every step**, not once per request: candle 0.8's qwen2
            // appends to its KV cache on every `forward` regardless of
            // `seqlen_offset`, so a second call with the full sequence sees
            // `lhs [1,14,25,51] rhs [1,1,26,26]` and the attention refuses it.
            // Emptying the cache per step makes the square mask (which is built
            // from `seq_len` alone) consistent with it. O(n^2) recompute, which
            // for a 20-64 token reply is free.
            model.clear_kv_cache();
            let logits = model.forward(&Tensor::new(&all[..], &dev)?.unsqueeze(0)?, 0)?;
            let squeezed = logits.squeeze(0)?;
            let last = squeezed.get(squeezed.dim(0)? - 1)?;
            let scores = last.to_vec1::<f32>()?;
            let mut best = 0usize;
            let mut best_v = f32::NEG_INFINITY;
            for (i, v) in scores.iter().enumerate() {
                if *v > best_v {
                    best_v = *v;
                    best = i;
                }
            }
            let next = best as u32;
            all.push(next);
            completion_tokens += 1;
            if next == self.eos {
                break;
            }
        }
        let text = self
            .tokenizer
            .decode(&all[prompt_tokens..], true)
            .map_err(anyhow::Error::msg)?;
        Ok((text, prompt_tokens, completion_tokens))
    }

    pub fn max_new(&self) -> usize {
        self.max_new
    }
}

fn json(status: StatusCode, v: &serde_json::Value) -> Response {
    let mut r = Response::new(status, serde_json::to_vec(v).unwrap_or_else(|_| b"{}".to_vec()));
    r.headers_mut().insert(
        HeaderName::from_static("content-type"),
        HeaderValue::from_static("application/json"),
    );
    r
}

pub fn router(engine: Arc<Engine>) -> Router {
    Router::new().post("/v1/chat/completions", move |req: Request| {
        let engine = engine.clone();
        async move {
            let body: ChatBody = match serde_json::from_slice(&req.body) {
                Ok(b) => b,
                Err(e) => {
                    return json(
                        StatusCode::BAD_REQUEST,
                        &serde_json::json!({"error": {"code": "invalid_body", "message": e.to_string()}}),
                    )
                }
            };
            let max_new = body.max_tokens.unwrap_or(engine.max_new()).min(64);
            let model_name = if body.model.is_empty() {
                "qwen2.5-0.5b".to_string()
            } else {
                body.model.clone()
            };
            let started = std::time::Instant::now();
            // Generation is CPU-bound and blocking; a tokio blocking task keeps
            // the accept loop responsive without inventing a thread pool.
            let out = tokio::task::spawn_blocking(move || engine.complete(&body.messages, max_new))
                .await
                .unwrap_or_else(|e| Err(anyhow::anyhow!("join error: {e}")));
            match out {
                Ok((text, prompt_tokens, completion_tokens)) => json(
                    StatusCode::OK,
                    &serde_json::json!({
                        "id": format!("chatcmpl-{}", started.elapsed().as_millis()),
                        "object": "chat.completion",
                        "model": model_name,
                        "choices": [{
                            "index": 0,
                            "message": {"role": "assistant", "content": text},
                            "finish_reason": "stop"
                        }],
                        "usage": {
                            "prompt_tokens": prompt_tokens,
                            "completion_tokens": completion_tokens,
                            "total_tokens": prompt_tokens + completion_tokens
                        },
                        "served_by": "candle/qwen2.5-0.5b-f32-cpu"
                    }),
                ),
                Err(e) => json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &serde_json::json!({"error": {"code": "generation_failed", "message": e.to_string()}}),
                ),
            }
        }
    })
}

pub async fn serve(addr: String, engine: Arc<Engine>) -> anyhow::Result<()> {
    servelet_h1::serve(addr, router(engine))
        .await
        .map_err(|e| anyhow::anyhow!("serve: {e}"))
}

pub fn is_chat_path(method: &Method, path: &str) -> bool {
    *method == Method::POST && path == "/v1/chat/completions"
}
