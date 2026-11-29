//! The daemon-side driver for [`crate::task_bus_outbox::OutboxAdapter`]:
//! calls `run_once` on an interval, in the background of a long-running
//! process (`conduit-catalog`, `src/bin/catalog_server.rs`).
//!
//! `run_once` is only a pass; nothing in the adapter calls it. Without this
//! driver an enqueued intent stays in the log and is never delivered.
//!
//! ## Guarantees
//!
//! - **Single driver per outbox log.** [`DriverLease`] holds an OS advisory
//!   lock (`flock`) on a sidecar file `<log>.driver.lock` for the driver's
//!   lifetime. A second driver on the same log gets [`LeaseError::Held`] and
//!   does not start. The lock is released when the holder exits or dies, so
//!   a crash leaves no stale lock to clear before the restart that replays
//!   the log. The log file itself is not locked: `enqueue` from any number
//!   of handles stays fine.
//! - **Clean shutdown.** The stop signal is observed between passes (and
//!   while waiting between passes), never by interrupting a pass. A pass in
//!   flight finishes. Because the provider has no client timeout, the wait
//!   for an in-flight pass is bounded by `shutdown_grace`; past it the pass
//!   is dropped at a provider `.await`. Log appends are synchronous, so a
//!   dropped pass is never cut mid-append; it is the crash the adapter
//!   already replays (a `CreateSent` with no ack becomes a cooldown, then a
//!   lookup by token, then adoption: no duplicate).
//! - **Backoff, no hot loop.** A pass that fails (provider error on `list`,
//!   or creates / status moves that failed) stretches the next wait to
//!   `base * 2^(consecutive_failures - 1)`, capped, and never below the
//!   interval. A 401 is different: retrying with the same token cannot
//!   succeed, so the driver **stops** with [`DriverExit::AuthFailed`] and the
//!   state gauge says so; it does not retry until the process is restarted.
//! - **Counts only.** Log lines and [`StatsSnapshot`] carry counters, HTTP
//!   status codes and fixed labels. They never carry task titles, provider
//!   response bodies, error `Display` text, the provider URL or the token.
//!
//! ## Configuration (env)
//!
//! The driver is off unless `CONDUIT_OUTBOX_PROVIDER_URL` is set.
//!
//! | variable | meaning | default |
//! |---|---|---|
//! | `CONDUIT_OUTBOX_PROVIDER_URL` | Operately base URL; enables the driver | — |
//! | `CONDUIT_OUTBOX_TOKEN_ENV` | the **name** of the env var holding the token | `OPERATELY_API_KEY` |
//! | `CONDUIT_OUTBOX_PROJECT_ID` | Operately project to mirror into | required |
//! | `CONDUIT_OUTBOX_LOG` | outbox log path | `./data/outbox.log` |
//! | `CONDUIT_OUTBOX_DUE_DAYS` | create due date = today + N days | 30 |
//! | `CONDUIT_OUTBOX_INTERVAL_MS` | wait between healthy passes | 30000 |
//! | `CONDUIT_OUTBOX_BACKOFF_BASE_MS` | first backoff step | 1000 |
//! | `CONDUIT_OUTBOX_BACKOFF_CAP_MS` | backoff ceiling | 300000 |
//! | `CONDUIT_OUTBOX_SHUTDOWN_GRACE_MS` | bound on waiting for an in-flight pass | 10000 |

use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::task_bus::{OperatelyProvider, TaskProvider};
use crate::task_bus_outbox::{OutboxAdapter, OutboxConfig, OutboxError, PassReport};

#[cfg(test)]
#[path = "outbox_driver/completion_tests.rs"]
mod completion_tests;
#[cfg(test)]
#[path = "outbox_driver/tests.rs"]
mod tests;

// ─── configuration ──────────────────────────────────────────────────────────

/// Timing knobs of the loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tuning {
    pub interval: Duration,
    pub backoff_base: Duration,
    pub backoff_cap: Duration,
    pub shutdown_grace: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            interval: Duration::from_millis(30_000),
            backoff_base: Duration::from_millis(1_000),
            backoff_cap: Duration::from_millis(300_000),
            shutdown_grace: Duration::from_millis(10_000),
        }
    }
}

/// Driver configuration. Holds the **name** of the token's env var, never the
/// token: [`DriverConfig::resolve_token`] reads it at start.
#[derive(Clone, Debug)]
pub struct DriverConfig {
    pub provider_url: String,
    pub token_env: String,
    pub project_id: String,
    pub log_path: PathBuf,
    pub due_days: u32,
    pub tuning: Tuning,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("{0} is required when the outbox driver is enabled")]
    Missing(&'static str),
    #[error("{0} is not a valid value")]
    Invalid(&'static str),
    /// Carries the env var NAME only.
    #[error("the token env var named by CONDUIT_OUTBOX_TOKEN_ENV ({0}) is unset or empty")]
    TokenUnset(String),
}

const ENV_URL: &str = "CONDUIT_OUTBOX_PROVIDER_URL";
const ENV_TOKEN_ENV: &str = "CONDUIT_OUTBOX_TOKEN_ENV";
const ENV_PROJECT: &str = "CONDUIT_OUTBOX_PROJECT_ID";
const ENV_LOG: &str = "CONDUIT_OUTBOX_LOG";
const ENV_DUE_DAYS: &str = "CONDUIT_OUTBOX_DUE_DAYS";
const ENV_INTERVAL: &str = "CONDUIT_OUTBOX_INTERVAL_MS";
const ENV_BACKOFF_BASE: &str = "CONDUIT_OUTBOX_BACKOFF_BASE_MS";
const ENV_BACKOFF_CAP: &str = "CONDUIT_OUTBOX_BACKOFF_CAP_MS";
const ENV_GRACE: &str = "CONDUIT_OUTBOX_SHUTDOWN_GRACE_MS";

impl DriverConfig {
    /// Read the configuration through `get` (the process env in the daemon;
    /// a map in tests, so tests never mutate the process env). `Ok(None)`
    /// when the driver is not enabled.
    ///
    /// # Errors
    /// The driver is enabled but a required variable is missing or a number
    /// does not parse.
    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Result<Option<Self>, ConfigError> {
        let Some(provider_url) = get(ENV_URL).filter(|s| !s.trim().is_empty()) else {
            return Ok(None);
        };
        let project_id = get(ENV_PROJECT)
            .filter(|s| !s.trim().is_empty())
            .ok_or(ConfigError::Missing(ENV_PROJECT))?;
        let num = |name: &'static str, default: u64| -> Result<u64, ConfigError> {
            match get(name) {
                None => Ok(default),
                Some(s) => s
                    .trim()
                    .parse::<u64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or(ConfigError::Invalid(name)),
            }
        };
        let d = Tuning::default();
        let tuning = Tuning {
            interval: Duration::from_millis(num(ENV_INTERVAL, d.interval.as_millis() as u64)?),
            backoff_base: Duration::from_millis(num(
                ENV_BACKOFF_BASE,
                d.backoff_base.as_millis() as u64,
            )?),
            backoff_cap: Duration::from_millis(num(
                ENV_BACKOFF_CAP,
                d.backoff_cap.as_millis() as u64,
            )?),
            shutdown_grace: Duration::from_millis(num(
                ENV_GRACE,
                d.shutdown_grace.as_millis() as u64,
            )?),
        };
        Ok(Some(Self {
            provider_url,
            token_env: get(ENV_TOKEN_ENV)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "OPERATELY_API_KEY".into()),
            project_id,
            log_path: get(ENV_LOG)
                .filter(|s| !s.trim().is_empty())
                .map_or_else(|| PathBuf::from("./data/outbox.log"), PathBuf::from),
            due_days: u32::try_from(num(ENV_DUE_DAYS, 30)?)
                .map_err(|_| ConfigError::Invalid(ENV_DUE_DAYS))?,
            tuning,
        }))
    }

    /// [`DriverConfig::from_lookup`] over the process environment.
    ///
    /// # Errors
    /// As [`DriverConfig::from_lookup`].
    pub fn from_env() -> Result<Option<Self>, ConfigError> {
        Self::from_lookup(&|k| std::env::var(k).ok())
    }

    /// The token, read from the env var this config names.
    ///
    /// # Errors
    /// That var is unset or empty.
    pub fn resolve_token(
        &self,
        get: &dyn Fn(&str) -> Option<String>,
    ) -> Result<String, ConfigError> {
        get(&self.token_env)
            .filter(|t| !t.trim().is_empty())
            .ok_or_else(|| ConfigError::TokenUnset(self.token_env.clone()))
    }
}

// ─── single-driver lease ────────────────────────────────────────────────────

#[derive(Debug, thiserror::Error)]
pub enum LeaseError {
    /// Another driver holds the lease on this outbox log.
    #[error("another outbox driver holds the lease on this log")]
    Held,
    #[error("outbox driver lock: {0}")]
    Io(#[from] io::Error),
}

/// The right to run `run_once` on one outbox log. Dropping it (or the
/// process dying) releases it.
#[derive(Debug)]
pub struct DriverLease {
    _file: File,
}

impl DriverLease {
    /// `<log>.driver.lock`, next to the canonical location of the log, so
    /// every spelling of the same log (relative, absolute, `..`, a symlinked
    /// directory or file) names the same lock. Creates the log's directory.
    ///
    /// # Errors
    /// The directory cannot be created or resolved, or `log` has no file name.
    pub fn lock_path(log: &Path) -> io::Result<PathBuf> {
        let dir = log
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(dir)?;
        let name = log.file_name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "outbox log path has no file name",
            )
        })?;
        let canonical = match log.canonicalize() {
            Ok(p) => p,
            Err(_) => dir.canonicalize()?.join(name),
        };
        let mut lock = canonical.into_os_string();
        lock.push(".driver.lock");
        Ok(PathBuf::from(lock))
    }

    /// Take the lease for the outbox log at `log`, without waiting.
    ///
    /// # Errors
    /// [`LeaseError::Held`] if another driver (this process or another) has
    /// it; [`LeaseError::Io`] if the lock file cannot be opened.
    pub fn acquire(log: &Path) -> Result<Self, LeaseError> {
        let path = Self::lock_path(log)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(LeaseError::Held),
            Err(TryLockError::Error(e)) => Err(LeaseError::Io(e)),
        }
    }
}

// ─── metrics ────────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DriverState {
    /// `CONDUIT_OUTBOX_PROVIDER_URL` unset: no driver (the baseline).
    Disabled = 0,
    Running = 1,
    BackingOff = 2,
    Stopped = 3,
    /// Another driver holds the lease on this log.
    Refused = 4,
    /// The provider rejected the credential; the driver stopped.
    AuthFailed = 5,
    /// The outbox log could not be read or appended; the driver stopped.
    LogFailed = 6,
    /// Enabled but the token env var is unset / the config is invalid.
    Misconfigured = 7,
}

impl DriverState {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Running => "running",
            Self::BackingOff => "backing_off",
            Self::Stopped => "stopped",
            Self::Refused => "refused",
            Self::AuthFailed => "auth_failed",
            Self::LogFailed => "log_failed",
            Self::Misconfigured => "misconfigured",
        }
    }
    fn from_u8(b: u8) -> Self {
        match b {
            1 => Self::Running,
            2 => Self::BackingOff,
            3 => Self::Stopped,
            4 => Self::Refused,
            5 => Self::AuthFailed,
            6 => Self::LogFailed,
            7 => Self::Misconfigured,
            _ => Self::Disabled,
        }
    }
}

/// Live counters, shared between the driver task and the daemon's metrics.
#[derive(Debug, Default)]
pub struct DriverStats {
    state: AtomicU8,
    passes: AtomicU64,
    pass_errors: AtomicU64,
    created: AtomicU64,
    create_failed: AtomicU64,
    adopted: AtomicU64,
    orphans_cooled: AtomicU64,
    status_set: AtomicU64,
    status_failed: AtomicU64,
    acked: AtomicU64,
    auth_rejected: AtomicU64,
    consecutive_failures: AtomicU64,
    next_wait_ms: AtomicU64,
}

/// A point-in-time copy of [`DriverStats`]: numbers and a state label only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StatsSnapshot {
    pub state: DriverState,
    pub passes: u64,
    pub pass_errors: u64,
    pub created: u64,
    pub create_failed: u64,
    pub adopted: u64,
    pub orphans_cooled: u64,
    pub status_set: u64,
    pub status_failed: u64,
    pub acked: u64,
    pub auth_rejected: u64,
    pub consecutive_failures: u64,
    pub next_wait_ms: u64,
}

impl DriverStats {
    pub fn set_state(&self, s: DriverState) {
        self.state.store(s as u8, Ordering::Relaxed);
    }

    #[must_use]
    pub fn snapshot(&self) -> StatsSnapshot {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        StatsSnapshot {
            state: DriverState::from_u8(self.state.load(Ordering::Relaxed)),
            passes: g(&self.passes),
            pass_errors: g(&self.pass_errors),
            created: g(&self.created),
            create_failed: g(&self.create_failed),
            adopted: g(&self.adopted),
            orphans_cooled: g(&self.orphans_cooled),
            status_set: g(&self.status_set),
            status_failed: g(&self.status_failed),
            acked: g(&self.acked),
            auth_rejected: g(&self.auth_rejected),
            consecutive_failures: g(&self.consecutive_failures),
            next_wait_ms: g(&self.next_wait_ms),
        }
    }

    fn record_pass(&self, r: &PassReport) {
        let add = |a: &AtomicU64, n: u64| {
            a.fetch_add(n, Ordering::Relaxed);
        };
        add(&self.passes, 1);
        add(&self.created, r.created);
        add(&self.create_failed, r.create_failed);
        add(&self.adopted, r.adopted);
        add(&self.orphans_cooled, r.orphans_cooled);
        add(&self.status_set, r.status_set);
        add(&self.status_failed, r.status_failed);
        add(&self.acked, r.acked);
        add(&self.auth_rejected, r.auth_rejected);
    }
}

// ─── backoff ────────────────────────────────────────────────────────────────

/// The wait after a pass, given the run of consecutive failed passes:
/// `interval` when healthy, else `base * 2^(failures - 1)` capped at `cap`
/// and never below `interval`.
#[must_use]
pub fn backoff_delay(t: &Tuning, consecutive_failures: u32) -> Duration {
    if consecutive_failures == 0 {
        return t.interval;
    }
    let step = t
        .backoff_base
        .saturating_mul(1u32 << (consecutive_failures - 1).min(30));
    step.min(t.backoff_cap).max(t.interval)
}

// ─── the driver ─────────────────────────────────────────────────────────────

/// Where driver log lines go. The daemon uses stderr; tests capture.
pub type LogSink = Arc<dyn Fn(&str) + Send + Sync>;

/// A sink that writes `conduit-outbox: <line>` to stderr.
#[must_use]
pub fn stderr_sink() -> LogSink {
    Arc::new(|line| eprintln!("conduit-outbox: {line}"))
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum DriverExit {
    /// The stop signal was honoured between passes.
    Stopped,
    /// Stop was requested during a pass that outlived `shutdown_grace`.
    GraceExceeded,
    /// 401 from the provider: stopped, not retried.
    AuthFailed,
    /// The outbox log failed.
    LogFailed,
    /// The driver task panicked.
    Panicked,
}

#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error(transparent)]
    Lease(#[from] LeaseError),
    #[error("outbox log: {0}")]
    Log(io::Error),
}

/// A defect a test build can switch on in the real driver, so the checker
/// runs against the real code and against that code with one point changed.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DriverMutation {
    None,
    /// Start without taking the lease.
    SkipLock,
    /// The adapter appends `CreateAcked` before the provider's create call.
    AckBeforeProvider,
    /// Treat a 401 like a transient error and go again with no wait.
    HotLoopOn401,
    /// The adapter decides creates without looking the token up first.
    NoLookupBeforeCreate,
    /// Log the provider error's `Display` (which carries the response body).
    LogErrorDisplay,
    /// Wait the plain interval after failures (no backoff).
    ConstantDelay,
}

pub struct Driver<P> {
    adapter: OutboxAdapter,
    provider: P,
    _lease: Option<DriverLease>,
    tuning: Tuning,
    stats: Arc<DriverStats>,
    log: LogSink,
    stop: watch::Receiver<bool>,
    #[cfg(test)]
    mutation: DriverMutation,
}

async fn stopped(rx: &mut watch::Receiver<bool>) {
    // A dropped sender (the handle is gone) counts as stop.
    let _ = rx.wait_for(|v| *v).await;
}

impl<P: TaskProvider> Driver<P> {
    /// Take the lease, then open the outbox log.
    ///
    /// # Errors
    /// [`StartError::Lease`] if another driver holds this log;
    /// [`StartError::Log`] if the log cannot be opened.
    pub fn open(
        log_path: &Path,
        outbox: OutboxConfig,
        provider: P,
        tuning: Tuning,
        stats: Arc<DriverStats>,
        log: LogSink,
        stop: watch::Receiver<bool>,
    ) -> Result<Self, StartError> {
        Self::open_impl(
            log_path,
            outbox,
            provider,
            tuning,
            stats,
            log,
            stop,
            #[cfg(test)]
            DriverMutation::None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn open_impl(
        log_path: &Path,
        outbox: OutboxConfig,
        provider: P,
        tuning: Tuning,
        stats: Arc<DriverStats>,
        log: LogSink,
        stop: watch::Receiver<bool>,
        #[cfg(test)] mutation: DriverMutation,
    ) -> Result<Self, StartError> {
        #[cfg(test)]
        let skip_lock = mutation == DriverMutation::SkipLock;
        #[cfg(not(test))]
        let skip_lock = false;
        let lease = if skip_lock {
            None
        } else {
            match DriverLease::acquire(log_path) {
                Ok(l) => Some(l),
                Err(e) => {
                    stats.set_state(match e {
                        LeaseError::Held => DriverState::Refused,
                        LeaseError::Io(_) => DriverState::Misconfigured,
                    });
                    return Err(e.into());
                }
            }
        };
        #[allow(unused_mut)]
        let mut adapter = OutboxAdapter::open(log_path, outbox).map_err(|e| {
            stats.set_state(DriverState::LogFailed);
            StartError::Log(e)
        })?;
        #[cfg(test)]
        match mutation {
            DriverMutation::AckBeforeProvider => {
                adapter.set_mutation(crate::task_bus_outbox::Mutation::AckBeforeProviderCall);
            }
            DriverMutation::NoLookupBeforeCreate => {
                adapter.set_mutation(crate::task_bus_outbox::Mutation::NoLookupBeforeCreate);
            }
            _ => {}
        }
        Ok(Self {
            adapter,
            provider,
            _lease: lease,
            tuning,
            stats,
            log,
            stop,
            #[cfg(test)]
            mutation,
        })
    }

    fn say(&self, line: &str) {
        (self.log)(line);
    }

    /// Wait out `d`; `true` if stop was requested meanwhile.
    async fn wait(&mut self, d: Duration) -> bool {
        if *self.stop.borrow() {
            return true;
        }
        tokio::select! {
            () = tokio::time::sleep(d) => false,
            () = stopped(&mut self.stop) => true,
        }
    }

    fn halt(&self, state: DriverState, exit: DriverExit, why: &str) -> DriverExit {
        self.stats.set_state(state);
        self.say(why);
        exit
    }

    /// Run passes until stopped or until a condition that retrying cannot
    /// fix (bad credential, failed log). See the module doc.
    pub async fn run(mut self) -> DriverExit {
        let t = self.tuning;
        self.say(&format!(
            "driver started interval_ms={} backoff_base_ms={} backoff_cap_ms={}",
            t.interval.as_millis(),
            t.backoff_base.as_millis(),
            t.backoff_cap.as_millis()
        ));
        let mut failures: u32 = 0;
        loop {
            if *self.stop.borrow() {
                return self.halt(DriverState::Stopped, DriverExit::Stopped, "driver stopped");
            }
            self.stats.set_state(if failures == 0 {
                DriverState::Running
            } else {
                DriverState::BackingOff
            });

            // The stop signal is not observed while a pass runs; only once it
            // is set does the pass get `shutdown_grace` to finish.
            let mut rx = self.stop.clone();
            let outcome = {
                let pass = async {
                    let report = self.adapter.run_once(&self.provider).await?;
                    // Same task-keyed path as lifecycle/backfill; terminal payloads are only wakeups.
                    self.provider
                        .reconcile_bound()
                        .await
                        .map_err(OutboxError::Provider)?;
                    Ok(report)
                };
                tokio::select! {
                    r = pass => Some(r),
                    () = async { stopped(&mut rx).await; tokio::time::sleep(t.shutdown_grace).await } => None,
                }
            };
            let Some(outcome) = outcome else {
                return self.halt(
                    DriverState::Stopped,
                    DriverExit::GraceExceeded,
                    "driver stopped: in-flight pass abandoned after shutdown grace",
                );
            };

            #[cfg(test)]
            let hot_401 = self.mutation == DriverMutation::HotLoopOn401;
            #[cfg(not(test))]
            let hot_401 = false;

            let failed = match outcome {
                Ok(report) => {
                    self.stats.record_pass(&report);
                    if report != PassReport::default() {
                        self.say(&format!(
                            "pass n={} created={} create_failed={} adopted={} orphans_cooled={} status_set={} status_failed={} acked={}",
                            self.stats.snapshot().passes,
                            report.created,
                            report.create_failed,
                            report.adopted,
                            report.orphans_cooled,
                            report.status_set,
                            report.status_failed,
                            report.acked
                        ));
                    }
                    if report.auth_rejected > 0 {
                        if !hot_401 {
                            return self.halt(
                                DriverState::AuthFailed,
                                DriverExit::AuthFailed,
                                &format!(
                                    "STOPPED: provider rejected the credential on {} call(s) (401); fix the token and restart",
                                    report.auth_rejected
                                ),
                            );
                        }
                        // mutant: retry immediately, as if it were transient
                        continue;
                    }
                    report.create_failed + report.status_failed > 0
                }
                Err(OutboxError::Provider(e)) => {
                    self.stats.pass_errors.fetch_add(1, Ordering::Relaxed);
                    if e.is_auth_rejection() {
                        if !hot_401 {
                            return self.halt(
                                DriverState::AuthFailed,
                                DriverExit::AuthFailed,
                                &format!(
                                    "STOPPED: provider rejected the credential (status={}); fix the token and restart",
                                    e.http_status().unwrap_or(0)
                                ),
                            );
                        }
                        continue;
                    }
                    #[cfg(test)]
                    if self.mutation == DriverMutation::LogErrorDisplay {
                        self.say(&format!("provider_error {e}"));
                    }
                    self.say(&format!(
                        "provider_error kind={} status={}",
                        e.kind_label(),
                        e.http_status().unwrap_or(0)
                    ));
                    true
                }
                Err(OutboxError::Log(e)) => {
                    self.stats.pass_errors.fetch_add(1, Ordering::Relaxed);
                    return self.halt(
                        DriverState::LogFailed,
                        DriverExit::LogFailed,
                        &format!("STOPPED: outbox log failed (io kind={:?})", e.kind()),
                    );
                }
            };

            failures = if failed {
                failures.saturating_add(1)
            } else {
                0
            };
            #[allow(unused_mut)]
            let mut delay = backoff_delay(&t, failures);
            #[cfg(test)]
            if self.mutation == DriverMutation::ConstantDelay {
                delay = t.interval;
            }
            self.stats
                .consecutive_failures
                .store(u64::from(failures), Ordering::Relaxed);
            self.stats
                .next_wait_ms
                .store(delay.as_millis() as u64, Ordering::Relaxed);
            if failures > 0 {
                self.stats.set_state(DriverState::BackingOff);
                self.say(&format!(
                    "backoff consecutive_failures={failures} delay_ms={}",
                    delay.as_millis()
                ));
            }
            if self.wait(delay).await {
                return self.halt(DriverState::Stopped, DriverExit::Stopped, "driver stopped");
            }
        }
    }
}

// ─── spawning ───────────────────────────────────────────────────────────────

/// A running driver task.
pub struct DriverHandle {
    stop: watch::Sender<bool>,
    join: tokio::task::JoinHandle<DriverExit>,
    pub stats: Arc<DriverStats>,
}

impl DriverHandle {
    /// Ask the driver to stop after the current pass.
    pub fn request_stop(&self) {
        let _ = self.stop.send(true);
    }

    /// Whether the driver task has already exited (for example after a
    /// credential rejection).
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.join.is_finished()
    }

    /// Wait for the driver task to end (without asking it to stop).
    pub async fn join(self) -> DriverExit {
        self.join.await.unwrap_or(DriverExit::Panicked)
    }

    /// Request stop, then wait. Returns once the in-flight pass (if any) has
    /// finished or `shutdown_grace` has passed.
    pub async fn shutdown(self) -> DriverExit {
        self.request_stop();
        self.join().await
    }
}

/// Start the driver against a real Operately deployment: take the lease,
/// open the log, spawn the loop. Refusal (lease held) is reported here,
/// synchronously, not from inside the task.
///
/// # Errors
/// [`StartError`] if the lease is held or the log cannot be opened.
pub fn spawn_operately(
    cfg: &DriverConfig,
    token: String,
    stats: Arc<DriverStats>,
    log: LogSink,
) -> Result<DriverHandle, StartError> {
    spawn_operately_impl(
        cfg,
        token,
        stats,
        log,
        #[cfg(test)]
        DriverMutation::None,
    )
}

#[cfg(test)]
pub(crate) fn spawn_operately_mutated(
    cfg: &DriverConfig,
    token: String,
    stats: Arc<DriverStats>,
    log: LogSink,
    mutation: DriverMutation,
) -> Result<DriverHandle, StartError> {
    spawn_operately_impl(cfg, token, stats, log, mutation)
}

fn spawn_operately_impl(
    cfg: &DriverConfig,
    token: String,
    stats: Arc<DriverStats>,
    log: LogSink,
    #[cfg(test)] mutation: DriverMutation,
) -> Result<DriverHandle, StartError> {
    let due = (chrono::Utc::now() + chrono::Duration::days(i64::from(cfg.due_days)))
        .format("%Y-%m-%d")
        .to_string();
    let (tx, rx) = watch::channel(false);
    let driver = Driver::open_impl(
        &cfg.log_path,
        OutboxConfig::new(cfg.project_id.clone(), due),
        OperatelyProvider::new(cfg.provider_url.clone(), token),
        cfg.tuning,
        stats.clone(),
        log,
        rx,
        #[cfg(test)]
        mutation,
    )?;
    Ok(DriverHandle {
        stop: tx,
        join: tokio::spawn(driver.run()),
        stats,
    })
}
