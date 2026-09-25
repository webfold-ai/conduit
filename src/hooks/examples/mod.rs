//! examples — concrete `Hook` implementations. These are reference
//! builds, not production-hardened. Real deployments register their
//! own hooks; see `docs/HOOKS.md` §"Registering a hook" for the pattern.

pub mod audit_log;
pub mod counting;
pub mod record;
pub mod redact_pii;
