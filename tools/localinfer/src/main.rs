use anyhow::{Context, Result};
use candle_core::{DType, Device, Tensor};
use candle_transformers::models::qwen2::{Config as Qwen2Config, ModelForCausalLM};
use tokenizers::Tokenizer;

fn argmax(v: &[f32]) -> usize {
    let mut best = 0usize;
    let mut best_v = f32::NEG_INFINITY;
    for (i, x) in v.iter().enumerate() {
        if *x > best_v {
            best_v = *x;
            best = i;
        }
    }
    best
}

mod server;

fn main() -> Result<()> {
    let dir = std::env::args()
        .nth(1)
        .context("usage: localinfer <model_dir> [prompt] [max_new_tokens] | localinfer --serve <model_dir> [addr]")?;

    // `--serve` turns the CLI into an OpenAI-compatible server. Two modes in one
    // binary because they load the same weights and the difference is a loop.
    if dir == "--serve" {
        let model_dir = std::env::args().nth(2).context("usage: localinfer --serve <model_dir> [addr]")?;
        let addr = std::env::args().nth(3).unwrap_or_else(|| "127.0.0.1:8135".to_string());
        let engine = std::sync::Arc::new(server::Engine::load(std::path::Path::new(&model_dir), 24)?);
        let rt = tokio::runtime::Runtime::new()?;
        eprintln!("localinfer serving {model_dir} on {addr}");
        return rt.block_on(server::serve(addr, engine));
    }

    let prompt = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "Say hello in five words.".to_string());
    let max_new: usize = std::env::args()
        .nth(3)
        .and_then(|s| s.parse().ok())
        .unwrap_or(12);

    let path = std::path::Path::new(&dir);
    let dev = Device::Cpu;
    let cfg: Qwen2Config =
        serde_json::from_str(&std::fs::read_to_string(path.join("config.json"))?)?;

    // f32 on CPU: the weights are safetensors already, and the point of this run
    // is a real token count through a real model, not throughput.
    let vb = unsafe {
        candle_nn::VarBuilder::from_mmaped_safetensors(
            &[path.join("model.safetensors")],
            DType::F32,
            &dev,
        )?
    };
    let mut model = ModelForCausalLM::new(&cfg, vb)?;
    let tok = Tokenizer::from_file(path.join("tokenizer.json")).map_err(anyhow::Error::msg)?;

    let enc = tok.encode(prompt.as_str(), true).map_err(anyhow::Error::msg)?;
    let ids = enc.get_ids().to_vec();
    let prompt_tokens = ids.len();

    // `eos_token_id` lives in tokenizer_config.json, not in config.json.
    let eos: u32 = std::fs::read_to_string(path.join("tokenizer_config.json"))
        .ok()
        .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
        .and_then(|v| v.get("eos_token").and_then(|e| e.as_str().map(str::to_string)))
        .and_then(|s| tok.token_to_id(&s))
        .unwrap_or(u32::MAX);

    let mut all = ids.clone();
    let mut logits = model.forward(&Tensor::new(&ids[..], &dev)?.unsqueeze(0)?, 0)?;
    let mut completion_tokens = 0usize;

    for _ in 0..max_new {
        let squeezed = logits.squeeze(0)?;
        let last = squeezed.get(squeezed.dim(0)? - 1)?;
        let scores = last.to_vec1::<f32>()?;
        let next = argmax(&scores) as u32;
        all.push(next);
        completion_tokens += 1;
        // Qwen2's config does not carry the token ids; the model does.
        if next == eos {
            break;
        }
        logits = model.forward(&Tensor::new(&[next], &dev)?.unsqueeze(0)?, all.len() - 1)?;
    }

    let text = tok
        .decode(&all[prompt_tokens..], true)
        .map_err(anyhow::Error::msg)?;
    println!(
        "{}",
        serde_json::json!({
            "model_dir": dir,
            "prompt": prompt,
            "text": text,
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens
            }
        })
    );
    Ok(())
}
