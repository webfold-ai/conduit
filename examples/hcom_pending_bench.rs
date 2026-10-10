//! SYNTHETIC benchmark: `hcom_tasks_pending()` over a ledger of N events.
//!
//! Uses only hcom's public task API (`hcom_task_add`, `hcom_task_done`,
//! `hcom_tasks_pending`), so the same source runs against the pre-taskq
//! implementation (the baseline) and the taskq-backed shims. Workload per N:
//! `2N/3` adds then `N/3` dones of the oldest tasks, on a fresh ledger dir;
//! then 5 timed `hcom_tasks_pending()` calls in the same process (the median
//! is reported). Quality column: pending count returned vs the count the
//! workload implies.
//!
//! Run: `cargo run --release --example hcom_pending_bench -- <scratch-dir> [runs]`

#![allow(deprecated)]

use conduit::hcom::{hcom_task_add, hcom_task_done, hcom_tasks_pending};
use std::time::Instant;

fn main() {
    let mut args = std::env::args().skip(1);
    let scratch = std::path::PathBuf::from(args.next().expect("usage: <scratch-dir> [runs]"));
    let runs: usize = args.next().map_or(3, |r| r.parse().expect("runs"));
    let sizes: Vec<usize> = std::env::var("HCOM_BENCH_SIZES")
        .ok()
        .map(|s| s.split(',').map(|n| n.parse().expect("size")).collect())
        .unwrap_or_else(|| vec![1_000, 10_000, 100_000]);

    println!(
        "SYNTHETIC hcom_tasks_pending bench (impl: {})",
        std::env::var("HCOM_BENCH_LABEL").unwrap_or_else(|_| "unlabelled".into())
    );
    println!("events\trun\texpected_pending\tgot_pending\tsetup_ms\tscan_median_us\tscan_min_us\tscan_max_us");
    for &n in &sizes {
        for run in 0..runs {
            let dir = scratch.join(format!("pending-{n}-{run}-{}", std::process::id()));
            std::fs::create_dir_all(&dir).expect("scratch dir");
            std::env::set_var("HCOM_LEDGER", &dir);

            let adds = n * 2 / 3;
            let dones = n - adds;
            let t0 = Instant::now();
            let mut ids = Vec::with_capacity(adds);
            for i in 0..adds {
                ids.push(hcom_task_add(
                    "bench",
                    "opencode",
                    &format!("task {i} of run {run}"),
                ));
            }
            for id in ids.iter().take(dones) {
                hcom_task_done("bench", id);
            }
            let setup_ms = t0.elapsed().as_millis();

            let mut samples = Vec::with_capacity(5);
            let mut got = 0;
            for _ in 0..5 {
                let t = Instant::now();
                got = hcom_tasks_pending().len();
                samples.push(t.elapsed().as_micros());
            }
            samples.sort_unstable();
            println!(
                "{n}\t{run}\t{}\t{got}\t{setup_ms}\t{}\t{}\t{}",
                adds - dones,
                samples[samples.len() / 2],
                samples[0],
                samples[samples.len() - 1]
            );
        }
    }
}
