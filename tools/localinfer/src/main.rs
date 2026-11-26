//! One-shot generation and the server, over **apeiron**.
//!
//! ```sh
//! localinfer <model.gguf> <tokenizer.json> "prompt" [n]      # one shot
//! localinfer --serve <model.gguf> <tokenizer.json> [addr]    # OpenAI-compatible
//! ```
//!
//! Exit code carries the outcome: 0 success, 2 usage, 1 generation failure.

mod server;

use std::process::ExitCode;

fn usage() -> ExitCode {
    eprintln!(
        "usage:\n  localinfer <model.gguf> <tokenizer.json> [prompt] [n]\n  \
         localinfer --serve <model.gguf> <tokenizer.json> [addr]"
    );
    ExitCode::from(2)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        return usage();
    }
    let result = if args[0] == "--serve" {
        let (Some(gguf), Some(tokenizer_json)) = (args.get(1), args.get(2)) else {
            return usage();
        };
        let addr = args
            .get(3)
            .cloned()
            .unwrap_or_else(|| "127.0.0.1:8135".to_string());
        serve(gguf, tokenizer_json, addr)
    } else {
        let Some(gguf) = args.first() else {
            return usage();
        };
        let Some(tokenizer_json) = args.get(1) else {
            return usage();
        };
        let prompt = args
            .get(2)
            .cloned()
            .unwrap_or_else(|| "Say hi.".to_string());
        let n: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(16);
        oneshot(gguf, tokenizer_json, prompt, n)
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("localinfer: {e}");
            ExitCode::FAILURE
        }
    }
}

fn oneshot(
    gguf: &str,
    tokenizer_json: &str,
    prompt: String,
    n: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let state = server::EngineState::open(gguf, tokenizer_json, "apeiron-local")?;
    let body = server::ChatBody {
        model: "apeiron-local".into(),
        messages: vec![server::ChatMessage {
            role: "user".into(),
            content: prompt.clone(),
        }],
        max_tokens: Some(n),
    };
    let started = std::time::Instant::now();
    let (text, prompt_tokens, completion_tokens) = state.complete(&body, n)?;
    println!(
        "{}",
        serde_json::json!({
            "prompt": prompt,
            "text": text,
            "elapsed_ms": started.elapsed().as_millis(),
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens
            },
            "served_by": "apeiron/q8act-cpu"
        })
    );
    Ok(())
}

fn serve(
    gguf: &str,
    tokenizer_json: &str,
    addr: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let state = std::sync::Arc::new(server::EngineState::open(gguf, tokenizer_json, "apeiron-local")?);
    eprintln!("localinfer serving {gguf} on {addr} (apeiron, q8act)");
    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(server::serve(addr, state)).map_err(|e| e.into())
}
