# taskq — leased task queue, retired hcom

This is the G4 deliverable: a leased task queue that replaces the old
`conduit::hcom` event ledger's `hcom_tasks_pending` path. Five invariants
that the old code violated are now property-checked; six mutants prove the
checkers are not tautological.

## What's in the box

```
taskq/
├── Cargo.toml           # workspace (empty [workspace])
├── taskq-core/          # pure integer fold (Aeneas-extractable, std-only)
│   ├── Cargo.toml
│   └── src/lib.rs
├── taskq/               # adapter over Ptyktos/sangdb:sangdb-log
│   ├── Cargo.toml
│   ├── src/lib.rs
│   ├── tests/
│   │   ├── properties.rs    # Q1–Q5 checkers + 6 mutants
│   │   └── two_handles.rs   # cross-process Q5 (depth-6 exhaustive)
│   └── benches/
│       └── bench.rs         # pending-scan / duplicate-claim / RSS proxy
└── README.md
```

## State machine (per task)

```
Pending ──claim──► Leased {worker, deadline} ──done──► Done
   ▲                  │
   │                  ├───fail──► Pending {retry_at} ─── N fails ───► Dead
   │                  │
   └─expire (bump f)──┘
```

Fences are monotonic per task. A stale-fence Heartbeat/Done/Failed/
Released event is silently dropped. The fold has no clock; expiry fires
only when the next `claim()` observes a `Leased` task whose `deadline <
now`.

## Property checkers

Each checker takes `&mut dyn UnderTest` and returns `Result<(), String>`.
Real impl passes; the named mutant fails the named checker; the error
string names the violated property.

| Property | Checker                                              | Mutant (caught) |
|----------|------------------------------------------------------|-----------------|
| Q1 | at most one live lease per task | `MutantQ1`: claim ignores existing lease |
| Q2 | a stale fence never changes state | `MutantQ2`: fence check skipped |
| Q3 | an expired lease returns to Pending exactly once and bumps fence | `MutantQ3a`: expiry never fires; `MutantQ3b`: each expiry bumps fence twice |
| Q4 | replay(log) == live state after every prefix and after a crash at every append boundary | `MutantQ4`: replay drops `Claimed` |
| Q5 | two handles over one log never both claim the same task | `claim_for_test_no_refresh` (B-side no-tail-refresh) |

Run:

```
cd taskq/
/home/ctown/.claude/bin/box-run . -- cargo test
```

## Bench results (SYNTHETIC; 3 runs, mean and spread)

```
pending-scan n=  1000: old      138.3 µs (size=   500, spread=[117995..178320] ns) | new      10.6 µs (size=  1000, spread=[4579..22102] ns)
pending-scan n= 10000: old     1682.6 µs (size=  5000, spread=[1666167..1692637] ns) | new      78.6 µs (size= 10000, spread=[45025..141761] ns)
pending-scan n=100000: old    17844.3 µs (size= 50000, spread=[17165713..18949073] ns) | new    1921.6 µs (size=100000, spread=[1587016..2501841] ns)
duplicate-claim n=  100: old  50 (expected > 0) | new 0 (= 0 expected) pass=OK
duplicate-claim n= 1000: old 500 (expected > 0) | new 0 (= 0 expected) pass=OK
memory n=  1000: bytes held = 64000 (~64 bytes per task)
memory n= 10000: bytes held = 640000 (~64 bytes per task)
memory n=100000: bytes held = 6400000 (~64 bytes per task)
```

Run:

```
cd taskq/
/home/ctown/.claude/bin/box-run . -- cargo bench
```

## Usage (production)

```rust
use taskq::{TaskQueue, FsyncPolicy};

let mut queue = TaskQueue::open("/var/lib/myapp/queue")?;
let task_id = queue.enqueue("opencode", b"hello world")?;
let claim = queue.claim("worker-1", /* now */ 1)?.expect("a task was pending");
queue.done(claim.task_id, claim.fence)?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

## Compatibility: `compat::import_hcom_kvlog`

A one-shot migrator reads the old `conduit::hcom` ledger (a kleis
`kvlog` AOF with `hcom:` keys containing `S\t<key>\t<hex>` lines) and
appends every `fleet|task|...|hash` entry as an `Enqueued` event:

```rust
use taskq::TaskQueue;
use taskq::compat::import_hcom_kvlog;

let mut queue = TaskQueue::open("/var/lib/myapp/queue")?;
let report = import_hcom_kvlog(&mut queue, "/var/lib/myapp/old-hcom.kvlog")?;
eprintln!("imported {} tasks ({} bytes)", report.tasks_imported, report.bytes_imported);
```

`report.tasks_skipped` counts lines that did not match the
`fleet|task|...` schema. After a successful import, archive the old
kvlog and let the new queue be the system of record.

## Coupling to sangdb-log

`taskq` depends on `sangdb-log` as a **git dependency**:

```toml
sangdb-log = { git = "https://github.com/Ptyktos/sangdb", branch = "yokoszn/g3-sangdb-log", package = "sangdb-log" }
```

It uses:

- `Log::open`, `Log::append`, `Log::current_len`, `Log::end_offset`,
  `Log::replay_into_end` (torn-tail recovery, frame-validated cold open,
  cross-process tail visibility via `metadata().len()`).
- `FsyncPolicy::{EveryRecord, GroupCommit, Manual}`.
- `FileWriter` (File-backed, `sync_all` on every sync, `metadata().len()`
  re-read on every `current_len()`).
- Frame format: `[len: u32 BE][crc32: u32 BE][payload]` — `taskq` does
  not parse this; it just reads raw bytes via `read_into_chunked` and
  re-wraps them in the wire codec.
