//! Thin runnable surface over the same tracker adapter used by the daemon.
// The leaf deliberately compiles only the reused tracker/log modules, not all conduit services.
#![allow(dead_code)]
#[path = "../../src/record_log.rs"]
mod record_log;
#[path = "../../src/task_bus.rs"]
mod task_bus;
// Compile and exercise the actual lifecycle driver and outbox regression suite without
// pulling unrelated conduit runtimes into this targeted client build.
#[cfg(test)]
#[path = "../../src/outbox_driver.rs"]
mod outbox_driver;
#[cfg(test)]
#[path = "../../src/task_bus_outbox.rs"]
mod task_bus_outbox;
use std::path::PathBuf;
use task_bus::completion::{provider_from_env, Binding, Github, Session};

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        // Provider errors may contain response bodies; never print credentials or remote bodies.
        if let Some(provider) = e.downcast_ref::<task_bus::TaskBusError>() {
            eprintln!(
                "conduit-completion: provider failure kind={} http={:?}",
                provider.kind_label(),
                provider.http_status()
            );
        } else {
            eprintln!(
                "conduit-completion: operation failed ({})",
                if e.is::<std::io::Error>() {
                    "io/config"
                } else {
                    "provider/evidence"
                }
            );
        }
        std::process::exit(1);
    }
}
async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |k: &str| {
        args.windows(2)
            .find(|w| w[0] == k)
            .map(|w| w[1].clone())
            .ok_or_else(|| std::io::Error::other(format!("missing {k}")))
    };
    if args.is_empty() || args.iter().any(|a| matches!(a.as_str(), "--help" | "-h")) {
        println!("conduit-completion bind|amend|reconcile|backfill --log PATH --task-id ID --repo OWNER/REPO [--binding JSON]");
        return Ok(());
    }
    let log = PathBuf::from(arg("--log")?);
    let task = arg("--task-id")?;
    let repo = arg("--repo")?;
    let mut session = Session::open(&log)?;
    let provider = provider_from_env()?;
    match args.first().map(String::as_str) {
        Some("bind" | "amend") => {
            let b: Binding = serde_json::from_slice(&std::fs::read(arg("--binding")?)?)?;
            if b.task_id!=task || b.repo!=repo {return Err(std::io::Error::other("binding identity mismatch").into());}
            if args[0] == "amend" { session.amend(b, &provider).await?; }
            else { session.bind(b, &provider).await?; }
            println!("{{\"state\":\"bound\"}}");
        }
        Some("reconcile" | "backfill") => {
            let b=session.binding()?;
            if b.task_id!=task || b.repo!=repo {return Err(std::io::Error::other("key identity mismatch").into());}
            println!("{}",session.reconcile(&provider,&Github).await?);
        }
        _ => return Err(std::io::Error::other("expected bind|reconcile|backfill --log PATH --task-id ID --repo OWNER/REPO [--binding JSON]").into()),
    }
    Ok(())
}
