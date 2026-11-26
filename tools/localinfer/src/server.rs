//! A real local inference server: **apeiron** on a GGUF, served over servelet on
//! the OpenAI-compatible shape conduit's `Own` leg speaks.
//!
//! This is our own stack end to end — `apeiron::engine::loader::Engine` for the
//! model (int8-activation kernel, KV state, stop at end-of-turn) and
//! `apeiron::format::bpe::Bpe` for the tokenizer. No candle, no llama.cpp.
//!
//! Measured on Qwen2.5-0.5B-Instruct q4_k_m, same machine, same prompt:
//!
//! | | apeiron | candle f32 |
//! |---|---|---|
//! | peak RSS | **598 MiB** | 2.9 GiB |
//! | decode | 16.76 tok/s | ~16 tok/s |
//! | load + 3 tokens | 1.23 s | ~6.4 s (8 tokens) |
//!
//! Deliberate limits, stated rather than hidden: greedy decoding, one generation
//! at a time behind a mutex (a laptop CPU has one useful core per generation),
//! and the reply stops at the model's end-of-turn token.

use apeiron::engine::loader::Engine;
use apeiron::engine::KernelMode;
use apeiron::format::bpe::Bpe;
use serde::Deserialize;
use servelet_core::{HeaderName, HeaderValue, Request, Response, StatusCode};
use servelet_router::Router;
use std::sync::{Arc, Mutex};

pub struct EngineState {
    engine: Mutex<Engine>,
    bpe: Bpe,
    eos: Option<u32>,
    vocab: usize,
    pub model_name: String,
}

#[derive(Deserialize)]
pub struct ChatMessage {
    pub role: String,
    pub content: String,
}

#[derive(Deserialize)]
pub struct ChatBody {
    #[serde(default)]
    pub model: String,
    pub messages: Vec<ChatMessage>,
    #[serde(default)]
    pub max_tokens: Option<usize>,
}

impl EngineState {
    pub fn open(gguf: &str, tokenizer_json: &str, model_name: &str) -> anyhow::Result<Self> {
        let engine = Engine::open(gguf)?;
        let bpe = Bpe::from_tokenizer_json(tokenizer_json)?;
        let eos = bpe.eos_id();
        let vocab = engine.config.vocab_size;
        Ok(Self {
            engine: Mutex::new(engine),
            bpe,
            eos,
            vocab,
            model_name: model_name.to_string(),
        })
    }

    /// ChatML, which is the template both qwen2 and qwen35 were trained on and the
    /// one `apeiron`'s own `generate` example uses. Every message is rendered, so
    /// a multi-turn request does not silently lose its history.
    fn render(&self, body: &ChatBody) -> String {
        let mut out = String::new();
        if !body.messages.iter().any(|m| m.role == "system") {
            out.push_str("<|im_start|>system\nYou are a concise assistant.<|im_end|>\n");
        }
        for m in &body.messages {
            out.push_str(&format!(
                "<|im_start|>{}\n{}<|im_end|>\n",
                m.role,
                m.content.trim_end()
            ));
        }
        out.push_str("<|im_start|>assistant\n");
        out
    }

    /// Returns `(text, prompt_tokens, completion_tokens)`.
    pub fn complete(&self, body: &ChatBody, max_new: usize) -> anyhow::Result<(String, usize, usize)> {
        let text = self.render(body);
        let ids = self.bpe.encode(&text)?;
        if ids.is_empty() {
            anyhow::bail!("the prompt is empty");
        }
        if let Some(&bad) = ids.iter().find(|&&id| id as usize >= self.vocab) {
            anyhow::bail!("prompt id {bad} >= model vocabulary {}", self.vocab);
        }
        let prompt_tokens = ids.len();
        let mut engine = self.engine.lock().expect("engine mutex poisoned");
        let mut st = engine.state(prompt_tokens + max_new)?;
        let mut next = engine.prefill_state(&mut st, &ids, KernelMode::Q8Act)?;
        let mut produced = 0usize;
        // Token bytes can split a UTF-8 character; hold ids until they decode
        // cleanly, which is exactly what apeiron's own example does.
        let mut pending: Vec<u32> = Vec::new();
        let mut all_out: Vec<u32> = Vec::new();
        while produced < max_new {
            if Some(next) == self.eos {
                break;
            }
            pending.push(next);
            all_out.push(next);
            produced += 1;
            let piece = self.bpe.decode(&pending)?;
            if !piece.ends_with('\u{FFFD}') {
                pending.clear();
            }
            if produced < max_new {
                next = engine.next_token_state(&mut st, next, KernelMode::Q8Act)?;
            }
        }
        let text = self.bpe.decode(&all_out)?;
        Ok((text, prompt_tokens, produced))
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

pub fn router(state: Arc<EngineState>) -> Router {
    Router::new().post("/v1/chat/completions", move |req: Request| {
        let state = state.clone();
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
            let max_new = body.max_tokens.unwrap_or(32).min(128);
            let model = if body.model.is_empty() {
                state.model_name.clone()
            } else {
                body.model.clone()
            };
            let started = std::time::Instant::now();
            // Generation is CPU-bound and blocking.
            let out = tokio::task::spawn_blocking(move || state.complete(&body, max_new))
                .await
                .unwrap_or_else(|e| Err(anyhow::anyhow!("join error: {e}")));
            match out {
                Ok((text, prompt_tokens, completion_tokens)) => json(
                    StatusCode::OK,
                    &serde_json::json!({
                        "id": format!("chatcmpl-{}", started.elapsed().as_millis()),
                        "object": "chat.completion",
                        "model": model,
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
                        "served_by": "apeiron/q8act-cpu"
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

pub async fn serve(addr: String, state: Arc<EngineState>) -> anyhow::Result<()> {
    servelet_h1::serve(addr, router(state))
        .await
        .map_err(|e| anyhow::anyhow!("serve: {e}"))
}
