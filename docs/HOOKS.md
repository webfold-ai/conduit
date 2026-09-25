# Conduit hooks + middleware surface

The build phase of the LangChain ADLC (May 9 2026) splits into
**frameworks / runtimes / harnesses**, and the missing piece for the
non-technical SME ring of builders is a hooks-and-middleware surface —
a uniform way to insert business rules, audit, or transformation at
the boundaries between primitives.

This module is that surface.

- **Primitives** stay unchanged (`MemoryFold`, `Telos`, `Switchyard`,
  `webfold::document::DocumentCache`, `calamine_apeiron`). They don't
  know it exists.
- **The bus** (`conduit::hooks::HookBus`) lives at the *caller* side of
  every primitive call site. The caller wraps a primitive call with
  `fire_before` and `fire_after`. The bus walks registered hooks, lets
  them mutate the payload, writes a record.
- **Hooks** are `Send + Sync` trait objects (`Hook`). Two reference
  implementations ship in this crate: `examples::audit_log::AuditLog`
  and `examples::redact_pii::RedactPii`.

The constraint that drove the design: the primitives are off-limits.
Every wire-up is a *caller-side wrapper*. That is what the ADLC gap
requires and what the existing primitives' public APIs already permit.

---

## 1. The five named `HookPoint` variants

Each variant maps 1-to-1 to a primitive. The names are the contract —
`HookPoint::label()` returns the exact string the audit log captures,
so renaming a variant is breaking.

| Variant | Fires around | Caller-side pattern |
|---|---|---|
| `MemoryFoldAdd` | `MemoryFold::add` | wrap every `add(k, v)` between two `fire_*` calls |
| `TelosDecision` | `Telos::decide` | wrap every `decide(input)` between two `fire_*` calls |
| `SwitchyardRoute` | `Switchyard::route` | wrap every `route(upstream)` between two `fire_*` calls |
| `CalamineLift` | `calamine_apeiron::lift` | wrap every `lift(file)` between two `fire_*` calls |
| `DocumentCacheHit` | `webfold::document::DocumentCache::hit` | fire on every cache lookup (hit *or* miss — payload distinguishes) |
| `Custom(&'static str)` | anything else | escape hatch for call-site-specific boundaries; the `&'static str` keeps log lines fixed-width |

The wire-up to the existing primitives is **not applied in this
pass**. Applying it requires touching each primitive's call sites —
that's the next step, and it goes after the `conduit/src/hcom.rs`
sangdb-drift fix lands (re-enable `hcom.rs` so `HookSink::Lorelake`
becomes a real sink before putting audit logs through it). See the
code comment on `HookSink::Lorelake`.

---

## 2. The contract

```rust
pub trait Hook: Send + Sync {
    fn name(&self) -> &'static str;
    fn before(&self, ctx: &mut HookContext) -> Result<(), HookError>;
    fn after(&self, ctx: &mut HookContext) -> Result<(), HookError>;
}

pub struct HookContext {
    pub point: HookPoint,
    pub payload: serde_json::Value,  // mutable; hooks may redact/transform
    pub actor: String,               // who owns this bus: e.g. "syndesi.mcp"
    pub ts_unix_ms: i64,             // stamped once per fire_*
}

pub struct HookBus { /* hooks: Vec<Arc<dyn Hook>>, writer: Arc<SinkWriter>, actor */ }
impl HookBus {
    pub fn new(sink: HookSink) -> Self;            // actor defaults to "system"
    pub fn with_actor(sink: HookSink, actor: impl Into<String>) -> Self;
    pub fn register(&mut self, h: Arc<dyn Hook>) -> &mut Self;
    pub fn fire_before(&self, point: HookPoint, payload: Value);
    pub fn fire_after (&self, point: HookPoint, payload: Value);
}

/// Caller-side middleware (see §2.2).
pub fn with_hooks<F, R>(bus: &HookBus, point: HookPoint, payload: Value, op: F) -> R
where F: FnOnce() -> R;

pub fn with_hooks_result<T, E, F>(bus: &HookBus, point: HookPoint, payload: Value, op: F) -> Result<T, E>
where T: Serialize, E: Display, F: FnOnce() -> Result<T, E>;
```

Each `fire_*` call walks hooks in **registration order**. After the
chain, the bus writes one record to its `HookSink` (or, for
`BlackHole`, no record). The bus does not return a `Result` — see
§5 for why.

### 2.1 Caller-side pattern

```rust
let bus: Arc<HookBus> = Arc::new(HookBus::with_actor(
    HookSink::Jsonl("/var/log/conduit/hooks.jsonl".into()),
    "syndesi.mcp",
));

bus.fire_before(HookPoint::MemoryFoldAdd,
                json!({ "key": k, "value": v }));
memory.add(k, v);                          // primitive unchanged
bus.fire_after(HookPoint::MemoryFoldAdd,
               json!({ "key": k, "ok": true }));
```

That's the entire wire-up. No changes to `MemoryFold`. No new
dependency on `conduit::hooks` from inside the primitive.

### 2.2 Middleware helpers — `with_hooks` / `with_hooks_result`

The three-call pattern above is the contract; collapsing it into
one call is sometimes ergonomic, especially when the after-payload
depends on the wrapped call's `Result`. Two free helpers do this:

```rust
// Simple form: run an op, fire before/after around it. After's
// payload mirrors the input (caller may amend via AuditLog's
// post-mutation capture).
let result = with_hooks(
    &bus,
    HookPoint::MemoryFoldAdd,
    json!({ "key": k, "value": v }),
    || memory.add(k, v),
);

// Result-aware form: tag the after-payload with the result.
let r: Result<(), MyError> = with_hooks_result(
    &bus,
    HookPoint::MemoryFoldAdd,
    json!({ "key": k, "value": v }),
    || memory.try_add(k, v),
);
// after-payload is { "ok": true, "value": T } or { "ok": false, "error": String }.
```

Both helpers fire `before` and `after` even when `op` returns
`Err`. That's the ADLC fail-open-for-audit pattern; the caller
decides whether to surface the error.

Don't use these for business-rule gates — wrap those at the call
site directly (§5). The helpers are for the audit-grade wrapping
pattern, not for enforcement.

---

## 3. The audit-log format

Default sink: `HookSink::Jsonl(path)`. One line per `fire_*` call.
Each line is a JSON object with this exact key set:

```json
{
  "phase": "before",
  "point": "MemoryFoldAdd",
  "actor": "syndesi.mcp",
  "ts_unix_ms": 1746803200000,
  "hook_names": ["redact_pii", "audit_log"],
  "failed_hooks": [],
  "payload": { "key": "k1", "value": "v1" }
}
```

Field semantics:

- **`phase`** — `"before"` or `"after"`. Distinct from the
  `HookPoint` variant — the same `MemoryFoldAdd` point fires in
  both phases around a single primitive call.
- **`point`** — the result of `HookPoint::label()`. For the five
  named variants this is exactly the variant name; for
  `Custom("foo")` it is `"Custom(foo)"`.
- **`actor`** — the string passed to `HookBus::with_actor`. The
  bus carries one actor for its whole lifetime.
- **`ts_unix_ms`** — UTC unix epoch in milliseconds. Stamped once
  at the moment the context is built (before hooks run), so the
  `before`/`after` records around a single primitive call have
  visibly different timestamps.
- **`hook_names`** — every registered hook that ran, in order.
- **`failed_hooks`** — subset of `hook_names` whose `before` or
  `after` returned `Err`.
- **`payload`** — the payload as it stood when the chain ended
  (post any mutations hooks applied). For a `RedactPii` hook
  registered first, this is the **redacted** form.

Renaming or removing fields is breaking. Adding fields is fine.

### 3.1 Rotation

The bus rotates when the JSONL file crosses **100 MB** (single-step:
`<name>` becomes `<name>.1`). Sufficient for the audit-log shape;
host `logrotate(8)` / `journald` handle further history.

The same threshold applies independently to the `AuditLog` example
hook (`conduit::hooks::examples::audit_log`), which writes to
`/var/log/conduit/hooks.jsonl` (or `$CONDUIT_HOOK_LOG`).

### 3.2 Sinks

| Variant | Behavior |
|---|---|
| `Jsonl(PathBuf)` | default; rotates at 100 MB; parent dirs created |
| `Lorelake(())` | **placeholder** — see `conduit/src/hcom.rs` (disabled for sangdb drift). eprintln's every record. Re-enable hcom.rs and replace the placeholder arm to wire records into the Lorelake event ledger. |
| `BlackHole` | discards; tests use this when they want hook behavior but not sink output |

---

## 4. Registering a hook (third-party pattern)

A third-party crate registers any `Hook` implementation:

```rust
use conduit::hooks::{Hook, HookContext, HookError, HookBus};
use std::sync::Arc;

pub struct CountHook { pub counter: Arc<AtomicU64> }

impl Hook for CountHook {
    fn name(&self) -> &'static str { "count" }
    fn before(&self, _ctx: &mut HookContext) -> Result<(), HookError> { Ok(()) }
    fn after (&self, ctx: &mut HookContext) -> Result<(), HookError> {
        self.counter.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

// In the third-party init code:
let counter = Arc::new(AtomicU64::new(0));
bus.register(Arc::new(CountHook { counter: counter.clone() }));
```

### 4.1 Ordering matters

Hooks run in **registration order**. Convention: register
**transformation** hooks (e.g. `RedactPii`) **before** side-effecting
hooks (e.g. `AuditLog`). That way the audit line observes the
post-redaction form.

### 4.2 Hooks are `Send + Sync`

A `Hook` impl can be shared across threads by cloning the
`Arc<dyn Hook>`. The bus takes the same `Arc` in every fire cycle.
The bus's sink writer holds its open file inside a `Mutex` — no
interleaving of partial lines.

---

## 5. Failure modes

Hook errors **do not propagate** to the caller of `fire_*`. The
method has no `Result` return — it cannot fail from the caller's
view. Failed hooks are:

1. Logged to `stderr` via `eprintln!` — every hook failure leaves
   an operator-visible trace.
2. Recorded in the audit log under the `failed_hooks` array on
   that record.
3. Skipped — **but later hooks still run**. (Tests assert this.
   See `src/hooks.rs::tests::hook_returning_err_does_not_break_fire_after`.)
4. The primitive call is **never** affected — `fire_*` doesn't
   even know whether it's been called around a real primitive or
   not.

This is the ADLC "fail open for audit" pattern. The reasoning:

- **The caller is a long-lived primitive call** (`memory.add(k, v)`
  might take seconds). Aborting it because an *audit* hook
  misbehaved would couple runtime correctness to log pipeline
  liveness — a fragile arrangement.
- **Compliance audits want to know** that an event happened, not
  that audit hooks succeeded. The `failed_hooks` array lets a
  consumer alert on hook failures without coupling the call graph.

If a hook is intended to **enforce a business rule** (e.g. "reject
`MemoryFold::add` calls whose payload contains an unauthorized
key"), the right pattern is **not** to wire it through `HookBus`'s
advisory hooks. Wire it directly at the call site:

```rust
bus.fire_before(HookPoint::MemoryFoldAdd, json!({ ... }));
if !enforce_business_rule(&payload) {   // direct call, NOT a Hook
    return Err(ConduitError::Unauthorized);
}
memory.add(k, v);
bus.fire_after(HookPoint::MemoryFoldAdd, json!({ ... }));
```

The split is intentional:

- **Advisory hooks** (`Hook::before`/`Hook::after`) — observation,
  audit, transformation of an already-passing call. Fail-open.
- **Business rules** — direct calls at the call site, returning
  `Result`. Fail-closed (the caller's choice).

This keeps the audit-fail-open pattern from being accidentally
weaponized to bypass a rule. The audit log records the business
rule's decision via its own `HookPoint::Custom("business_rule")`
fire, separately from the rule itself.

---

## 6. Worked example: MemoryFold add

Suppose the SME wants to log every `MemoryFold::add` call to a
compliance archive and redact emails before they reach the log.
The setup is:

```rust
use conduit::hooks::{examples, HookBus, HookPoint, HookSink};

let bus = HookBus::with_actor(
    HookSink::Jsonl("/var/log/conduit/ops.jsonl".into()),
    "syndesi.mcp",
);
// Register in order — transformation hooks first so audit sees the
// post-transformation form.
bus
    .register(Arc::new(examples::redact_pii::RedactPii))             // transformer
    .register(Arc::new(examples::audit_log::AuditLog::new()))         // side-effecting
    .register(Arc::new(examples::counting::Counting::new()));         // observer
```

The call site:

```rust
bus.fire_before(HookPoint::MemoryFoldAdd,
                json!({ "from": "alice@example.com", "msg": "hi" }));
memory.add(k, v);
bus.fire_after(HookPoint::MemoryFoldAdd, json!({ "ok": true }));
```

Both `ops.jsonl` and the audit-log hook see the redacted
`"from": "[REDACTED]"`. The `Counting` observer increments its
per-(point, phase) counters — three patterns running side by side.
A single hook position can hold any mix.

---

## 6.1 The three reference hook patterns

| Pattern | Example | Reads payload? | Mutates payload? | Own I/O? |
|---|---|---|---|---|
| **Transformer** | `redact_pii::RedactPii` | yes | yes | no |
| **Side-effecting** | `audit_log::AuditLog` | yes | no | yes (writes to file) |
| **Observer** | `counting::Counting` | no | no | no (just bumps counters) |

Most real hooks fall into one of these. A tracing span is an
observer (records start/end times, no payload change). A
secrets-store integration is a transformer (looks up keys in
the payload, leaves resolved forms). A remote webhook uploader
is side-effecting.

`Counting`'s `Counters` handle is cloneable — hand it to your
`/metrics` handler, tracing exporter, or test assertion code. The
five named HookPoints are pre-populated so a snapshot returns a
full table even before any wire-up has fired.

---

## 7. What this pass did *not* do

- **No primitive was modified.** Confirmed against the
  `MemoryFold` / `Telos` / `Switchyard` / `webfold` /
  `calamine-apeiron` source trees: this crate has no `pub use`
  edges into them, no `[dependencies]` on them, and the primitives'
  public APIs are unchanged.
- **`conduit/src/artifact.rs` and `conduit/src/hcom.rs` were not
  re-enabled.** They stay commented out in `lib.rs` per the
  sangdb-drift blocker (separate task).
- **`HookSink::Lorelake` is a placeholder.** It writes its records
  to `eprintln!` and returns. Real wiring depends on
  `conduit/src/hcom.rs` being buildable, which depends on the
  `sangdb` API-drift fix.
- **The five named primitives are not yet wired.** The hook
  surface exists; the call sites in
  `MemoryFold::add`/`Telos::decide`/etc. are still bare. That's
  the next task — gated on the hcom fix above.

---

## 8. Operational notes — bounds, lifecycle, leak hygiene

The hooks surface is designed to be safe to run in a long-lived
runtime (an agent loop, a server) without growing unboundedly.
Three things to know:

### 8.1 Bounded buffers

| Hook | Default | Capped variant | Notes |
|---|---|---|---|
| `AuditLog` | file on disk | rotation at 100 MB | rotation is single-step (`<name>.1`); `logrotate` handles further history |
| `Counting` | 10 named cells | lazy-insert per `Custom("name")` | the map's growth is bounded by the # of unique `HookPoint`s ever fired — realistically <100 |
| `RecordHook` (unbounded `new()`) | grows forever | `with_capacity(n)` refuses pushes past `n` and counts drops in `dropped_count()` | unbounded `new()` is test-grade; use `with_capacity` for production |
| `RedactPii` | none | n/a | stateless |

`Counting`'s atomic counters are 8 bytes per (point, phase); a
1000-point deployment uses ~16 KB plus the surrounding `HashMap`.
`RecordHook::with_capacity(1000)` holds at most 1000 records; at
~200 bytes per `RecordedCall` that's ~200 KB worst case.

### 8.2 File handles

`AuditLog` and `HookSink::Jsonl` open their files lazily on the
first fire and keep them open for the lifetime of the host hook /
bus. Dropping the bus (or the `Arc<HookBus>`) closes the handle.
Two leak-guard tests in `src/hooks.rs` (`hook_bus_drops_cleanly_with_registered_hooks`
and `jsonl_sink_drops_its_file_handle_when_bus_drops`) verify
clean drop via `Arc::strong_count` and post-drop file removal.

A long-lived runtime with many short-lived `HookBus` instances
should `drop` them when done — the `Arc<SinkWriter>` doesn't
self-destruct until the last reference goes.

### 8.3 Thread / async safety

`HookBus` is `Send + Sync`. Internals:

- `SinkWriter` wraps a `Mutex<SinkInner>` — concurrent fires
  serialize cleanly on the file handle.
- `AuditLog` wraps a `Mutex<Option<BufWriter<File>>>` — same.
- `Counting` uses an `RwLock<HashMap<...>>` so reads (the
  snapshot path) don't block readers against each other; writes
  (rare, only on first `Custom("...")` insert) take the write lock.
- `RecordHook` uses a `Mutex<Vec<...>>` — bounded growth, single
  lock, no risk of writer starvation under contention.

The bus itself spawns **no threads** and runs **no async**. The
`with_hooks_panic_safe` helper uses `catch_unwind`, which captures
panics from the wrapped closure but doesn't isolate them across
threads — that's the runtime's job.

### 8.4 Fail-open vs. fail-closed

Hooks **always** fail-open for the audit log (the bus records
`failed_hooks` and continues). They **never** fail-closed —
that's a deliberate split:

- **Advisory hooks** (audit, metrics, redaction) → fail-open. A
  failing audit log shouldn't block the primitive.
- **Business-rule gates** (rate-limit, permission) → call
  `fire_before` / `fire_after` directly at the call site and
  decide there whether to proceed. The hooks surface never
  aborts the call.

This is the standard ADLC pattern: hooks observe, primitives
enforce.
