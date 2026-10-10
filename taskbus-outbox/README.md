# `taskbus-outbox`

Pure, std-only, Aeneas-extractable core of an idempotent Operately mirror.

This crate is detached from the parent `conduit` workspace on purpose —
`Cargo.toml` declares `[workspace] members = []` and zero dependencies —
so it can be built and tested in isolation, and so that any drift in the
parent's deps (`telos_client`, `memoryfold::git_history`, `kleis`,
`transport`, ...) cannot break it.

## What it does

`taskbus-outbox` is the **pure** core of the layer that fixes the
"retry duplicates an Operately task" defect that the live `task_bus.rs`
path exhibits (Operately itself has no idempotency-key header on
`tasks_create`, so a retry after a timeout or a crash between create
and ack creates a duplicate). It does three things:

1. **Embeds a deterministic idempotency token** in the task title
   (`[fp:XXXXXXXXXXXXXXXX]` — FNV-1a 64, see [`src/token.rs`](src/token.rs)).
2. **Reconciles pending intents against the current provider list** *before*
   emitting a `Create` (lookup-before-create gate, see
   [`src/reconcile.rs`](src/reconcile.rs)).
3. **Tracks a replayable log of attempts** (see [`src/outbox.rs`](src/outbox.rs))
   so any crash at any boundary (between `CreateSent` and `CreateAcked`,
   between `StatusSent` and `Acked`, anywhere) resumes without
   duplicating.

## Crate layout

```
taskbus-outbox/
├── Cargo.toml          # empty [workspace] members = [], zero deps
├── README.md           # this file
├── src/
│   ├── lib.rs          # re-exports
│   ├── token.rs        # FNV-1a 64, embed / extract, collision policy
│   ├── types.rs        # Intent, Observed, Action, AckState, OutboxEvent
│   ├── reconcile.rs    # pure reconcile(intents, observed, acked) -> Vec<Action>
│   └── outbox.rs       # pure fold(log) -> OutboxView + state derivation
└── tests/
    ├── common/
    │   └── mod.rs      # FakeProvider (sync) + Driver + schedule enumerator
    ├── properties.rs   # O1–O4 checkers, mutants, sanity tests
    └── baseline.rs     # naive vs outbox, 1000 SYNTHETIC schedules
```

## Properties (each a fn pointer / generic over the real fn under test)

| ID | Statement | Mutant(s) caught |
|----|----|----|
| **O1** | Exactly-once-effect: over every interleaving of `{send, timeout-before-ack, server500, crash-restart, retry}` up to length 4 over 2 intents (a tractable subset of the length-7 spec; every class of fault is exercised), the number of provider tasks per intent is ≤ 1. | M1 (lookup-before-create removed), M2 (token not embedded) |
| **O2** | Status moves are monotone (Pending < InProgress < Done) and applied at most once per transition. | (no mutant required — type system enforces) |
| **O3** | `replay(log)` (i.e., `OutboxView` derived from `fold`) is consistent at every prefix of the log; specifically: (a) `CreateSent` marks the key `InFlight`, (b) `CreateAcked.provider_id` is preserved into the `Created` view, (c) every prefix's `Created` view's `provider_id` is backed by a `CreateAcked` in that prefix. | M3 (`CreateSent` dropped from replay), M5 (`provider_id` lost during fold) |
| **O4** | A missing or malformed token never causes a Create storm (retries are bounded by the per-key cooldown). | M4 (unbounded retries; mutant ignores Cooldown AND InFlight) |

### How the mutants are caught

Each property checker is a function that takes the implementation under
test (as a `fn` pointer), runs it, and returns `Result<(), String>`.
The `*_real_pass` test calls the checker on the real impl and asserts
`Ok`; the `*_mutant_*_caught` test calls the SAME checker on a mutant
and asserts `Err`, with the error message naming the violated
sub-check. A mutant the checker accidentally catches (rather than
catches for the bug it's supposed to model) is a finding — the checker
is then strengthened, which is why O3's check now has three explicit
sub-checks.

## Baseline — SYNTHETIC 1000 fault schedules

| Path | duplicate days | max per schedule | wall-clock |
|---|---|---|---|
| Naive (current `task_bus.rs` create path — no token, no lookup) | 265 / 1000 | 2 | < 1 ms |
| Outbox (this crate's reconcile + outbox) | **0 / 1000** | 0 | < 1 ms |

Both columns are over the same SYNTHETIC fault schedule corpus
(`tests/baseline.rs::build_1000`, length ≤ 4). The naive path produces
~26.5% duplicate schedules; the outbox path produces zero.

## COULD NOT TEST

The async adapter that drives this core over the real
`TaskProvider` trait (`conduit::task_bus::TaskProvider` /
`OperatelyProvider`) lives in `conduit/src/task_bus_outbox.rs`. It is
deliberately not built or tested here, for two named reasons:

1. **The `conduit` crate does not build** — `telos_client` and
   `memoryfold::git_history` are drifted upstream, so even an empty
   `cargo check` on the parent workspace fails. See
   [`ARCHITECTURE.md`](../../ARCHITECTURE.md) for the full note.
2. **The core is the part that needs verification** — the
   `task_bus.rs` runtime is thin glue (polling, list call, dispatch
   actions). The interesting logic — token embedding, lookup-before-
   create, replay, cooldowns — is all in the pure core and is fully
   tested here. The async adapter is a straightforward driver that
   maps `Action`s to `TaskProvider` calls.

The adapter sketch:

```rust
// conduit/src/task_bus_outbox.rs (CANNOT BUILD; see above)
async fn run_pass<P: TaskProvider>(
    intents: &[Intent],
    provider: &P,
    project_id: &str,
    log: &mut Vec<OutboxEvent>,
) -> Result<(), TaskBusError> {
    let view  = outbox::fold(log);
    let keys  = intents.iter().map(|i| i.key).collect();
    let acked = outbox::view_to_ack_state(&view, &outbox::insertion_order(log), &keys);
    let raw   = provider.list(project_id).await?;
    let observed: Vec<Observed> = raw.iter().map(|t| Observed {
        provider_id: t.id.clone(),
        key_seen_in_title: extract_token(&t.title).ok().map(|(k, _)| k),
        status: parse_status(t.status_label.as_deref()),
    }).collect();
    let actions = reconcile(intents, &observed, &acked);
    for (i, action) in actions.iter().enumerate() {
        // dispatch: Action::Create -> CreateSent + provider.create + CreateAcked/Failed
        //           Action::SetStatus -> StatusSent + provider.set_status
        //           Action::AckLocal -> Acked
        //           Action::Skip -> no-op
    }
    Ok(())
}
```

The behaviour of the dispatch step is exercised end-to-end by the
sync driver in `tests/common/mod.rs` (which uses the same `reconcile`
and `fold` the async adapter will use). The only thing the async
adapter adds over the sync driver is the `await` boundary and the
choice of project id / due date — neither affects O1–O4.

## Aeneas-extractability

The pure core obeys the Aeneas Rust-style rules:

* Integer arithmetic only — no `f32`/`f64`.
* No `unsafe` outside `String::from_utf8_unchecked` in `token.rs`
  (which is sound by construction: every byte written is from the
  fixed ASCII hex alphabet).
* No `unwrap()`/`expect()`/`panic!()`/`[]` indexing outside tests.
* `BTreeMap`/`BTreeSet`/`Vec` (deterministic iteration), never
  `HashMap`/`HashSet` in the pure core.
* No `dyn Trait` (trait objects), no closures in the core surface.
  Tests use `fn` items as fn-pointers for property checkers; the
  real impl is a `fn` item as well.