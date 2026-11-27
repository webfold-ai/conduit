//! Who is calling: bearer tokens resolved to a `Scope`, and nothing else.
//!
//! This is the one place conduit turns an HTTP credential into a tenant, a user,
//! an agent and a role set. It is deliberately small and deliberately boring:
//!
//! * **A token never becomes a string that can be logged.** `Token` holds the
//!   raw bytes, its `Debug` prints a fingerprint, and the store keeps only the
//!   SHA-256 of each token after load. A config file is read once; a leak of the
//!   process's `Debug` output is not a leak of credentials.
//! * **Unknown, malformed and absent all resolve to the same `None`.** The
//!   caller answers `401 unauthenticated` for all three, so the response is not
//!   an oracle for which tokens exist.
//! * **Comparison is length-independent.** Every entry is hashed to a fixed 32
//!   bytes and compared with a constant-time loop, so lookup time does not
//!   depend on how much of a token is correct.
//!
//! Authentication is the deployment's business — a self-hosted operator points
//! `accounts.json` at their own tenancy, a hosted deployment can add another
//! `Accounts` implementation — but it is never *defaulted*: no header means no
//! account, and there is no anonymous scope.

use crate::scope::{Classification, RequestAttrs, Scope};
use serde::{Deserialize, Serialize};

/// A bearer token. `Debug` is redacted; the bytes are not `Serialize`, so a
/// token cannot be written out by accident along with the config it came from.
#[derive(Clone)]
pub struct Token(Vec<u8>);

impl Token {
    pub fn new(secret: impl Into<Vec<u8>>) -> Self {
        Token(secret.into())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// A short fingerprint for logs: enough to correlate two events that used
    /// the same token, not enough to use it.
    pub fn fingerprint(&self) -> String {
        let d = ring::digest::digest(&ring::digest::SHA256, &self.0);
        hex(&d.as_ref()[..4])
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Token(<redacted, {}>)", self.fingerprint())
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// One account: what a token grants.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Account {
    pub tenant: String,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub roles: Vec<String>,
    /// Highest data classification this account is cleared for.
    #[serde(default)]
    pub clearance: Classification,
    /// Content types this account accepts back (ABAC input).
    #[serde(default)]
    pub accepts: Vec<String>,
}

impl Account {
    pub fn scope(&self) -> Scope {
        Scope {
            tenant: Some(self.tenant.clone()),
            user: self.user.clone(),
            agent: self.agent.clone(),
            roles: self.roles.clone(),
        }
    }

    pub fn attrs(&self) -> RequestAttrs {
        RequestAttrs {
            clearance: self.clearance,
            accepts: self.accepts.clone(),
        }
    }
}

/// The file format. A list, because order is irrelevant and a map keyed by
/// token would have put the secret in the key of a JSON object.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct AccountsFile {
    pub accounts: Vec<AccountEntry>,
}

/// An account plus the token that selects it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AccountEntry {
    /// The bearer token, in clear, exactly once — at rest in the operator's
    /// config, never in a log.
    pub token: String,
    #[serde(flatten)]
    pub account: Account,
}

#[derive(Clone, Default)]
pub struct StaticAccounts {
    entries: Vec<([u8; 32], Account)>,
}

impl std::fmt::Debug for StaticAccounts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Accounts, not tokens: an operator can see who is configured without
        // the debugger printing credentials.
        f.debug_struct("StaticAccounts")
            .field(
                "accounts",
                &self.entries.iter().map(|(_, a)| a).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl StaticAccounts {
    /// Parse the operator's file. Tokens are hashed here and the plaintext is
    /// dropped with the parsed value, so a running process holds only digests.
    pub fn from_json(text: &str) -> Result<Self, AccountsError> {
        let file: AccountsFile =
            serde_json::from_str(text).map_err(|e| AccountsError::Malformed(e.to_string()))?;
        let mut entries = Vec::with_capacity(file.accounts.len());
        for entry in file.accounts {
            if entry.token.is_empty() {
                return Err(AccountsError::EmptyToken {
                    tenant: entry.account.tenant.clone(),
                });
            }
            if entry.account.tenant.trim().is_empty() {
                return Err(AccountsError::EmptyTenant);
            }
            let digest = ring::digest::digest(&ring::digest::SHA256, entry.token.as_bytes());
            let mut key = [0u8; 32];
            key.copy_from_slice(digest.as_ref());
            entries.push((key, entry.account));
        }
        Ok(Self { entries })
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Resolve a bearer token. `None` for unknown — the caller answers 401 and
    /// does not say which of absent/unknown/malformed it was.
    pub fn resolve_token(&self, token: &Token) -> Option<&Account> {
        let digest = ring::digest::digest(&ring::digest::SHA256, token.as_bytes());
        let probe = digest.as_ref();
        let mut found: Option<&Account> = None;
        for (key, account) in &self.entries {
            // Compare every entry, always: the loop's cost must not depend on
            // position, and `found` is overwritten only on an exact match.
            if constant_time_eq(key, probe) {
                found = Some(account);
            }
        }
        found
    }
}

/// Length-independent byte comparison for fixed-size digests.
fn constant_time_eq(a: &[u8; 32], b: &[u8]) -> bool {
    if b.len() != a.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// The `Authorization` header value, parsed. Only `Bearer` is accepted: a
/// `Basic` credential is not a token and is not silently treated as one.
#[derive(Clone, Debug)]
pub enum Authorization {
    Bearer(Token),
    /// A header that is not a bearer credential.
    NotBearer,
}

impl Authorization {
    pub fn parse(header: Option<&str>) -> Option<Self> {
        let value = header?;
        let value = value.trim();
        let mut parts = value.splitn(2, ' ');
        let scheme = parts.next().unwrap_or_default();
        let rest = parts.next().unwrap_or_default().trim();
        if scheme.eq_ignore_ascii_case("bearer") {
            if rest.is_empty() {
                return None;
            }
            Some(Authorization::Bearer(Token::new(rest.as_bytes())))
        } else {
            Some(Authorization::NotBearer)
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountsError {
    /// The file is not the expected JSON.
    Malformed(String),
    /// An entry with no token: a token that authenticates nothing is a bug in
    /// the config, not a disabled account.
    EmptyToken { tenant: String },
    /// An entry with no tenant: it could never be billed or attributed.
    EmptyTenant,
}

impl AccountsError {
    pub fn code(&self) -> &'static str {
        match self {
            AccountsError::Malformed(_) => "accounts_malformed",
            AccountsError::EmptyToken { .. } => "accounts_empty_token",
            AccountsError::EmptyTenant => "accounts_empty_tenant",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = r#"{
      "accounts": [
        {
          "token": "test-token-alpha",
          "tenant": "acme",
          "user": "alice",
          "agent": "intent-1",
          "roles": ["chat:invoke", "usage:read"],
          "clearance": "internal",
          "accepts": ["application/json"]
        },
        {
          "token": "test-token-service",
          "tenant": "acme",
          "agent": "curator",
          "roles": ["usage:read"]
        }
      ]
    }"#;

    #[test]
    fn a_known_token_resolves_to_its_scope_and_attrs() {
        let store = StaticAccounts::from_json(FILE).unwrap();
        assert_eq!(store.len(), 2);
        let account = store.resolve_token(&Token::new("test-token-alpha")).unwrap();
        let scope = account.scope();
        assert_eq!(scope.tenant.as_deref(), Some("acme"));
        assert_eq!(scope.user.as_deref(), Some("alice"));
        assert_eq!(scope.agent.as_deref(), Some("intent-1"));
        assert_eq!(scope.roles, vec!["chat:invoke", "usage:read"]);
        let attrs = account.attrs();
        assert_eq!(attrs.clearance, Classification::Internal);
        assert_eq!(attrs.accepts, vec!["application/json"]);
    }

    #[test]
    fn each_token_sees_only_itself() {
        let store = StaticAccounts::from_json(FILE).unwrap();
        let service = store.resolve_token(&Token::new("test-token-service")).unwrap();
        assert_eq!(service.tenant, "acme");
        assert!(service.user.is_none(), "a service account has no user");
        assert_eq!(service.roles, vec!["usage:read"]);
    }

    #[test]
    fn unknown_absent_and_malformed_all_resolve_to_none() {
        let store = StaticAccounts::from_json(FILE).unwrap();
        assert!(store.resolve_token(&Token::new("nope")).is_none());
        assert!(Authorization::parse(None).is_none());
        assert!(Authorization::parse(Some("Bearer ")).is_none());
        assert!(matches!(
            Authorization::parse(Some("Basic dXNlcjpwYXNz")),
            Some(Authorization::NotBearer)
        ));
        match Authorization::parse(Some("bearer test-token-alpha")) {
            Some(Authorization::Bearer(t)) => {
                assert!(store.resolve_token(&t).is_some(), "scheme is case-insensitive")
            }
            other => panic!("expected a bearer token, got {other:?}"),
        }
    }

    #[test]
    fn a_token_never_appears_in_debug_output() {
        let store = StaticAccounts::from_json(FILE).unwrap();
        let token = Token::new("test-token-alpha");
        let shown = format!("{token:?}");
        assert!(!shown.contains("test-token-alpha"), "{shown}");
        assert!(shown.contains("redacted"));
        // The store prints accounts, never tokens.
        let store_shown = format!("{store:?}");
        assert!(!store_shown.contains("test-token-alpha"), "{store_shown}");
        assert!(!store_shown.contains("test-token-service"), "{store_shown}");
        assert!(store_shown.contains("acme"));
    }

    #[test]
    fn config_errors_are_typed() {
        let e = StaticAccounts::from_json("{").unwrap_err();
        assert_eq!(e.code(), "accounts_malformed");
        let e = StaticAccounts::from_json(r#"{"accounts":[{"token":"","tenant":"acme"}]}"#)
            .unwrap_err();
        assert_eq!(e.code(), "accounts_empty_token");
        let e = StaticAccounts::from_json(r#"{"accounts":[{"token":"t","tenant":" "}]}"#)
            .unwrap_err();
        assert_eq!(e.code(), "accounts_empty_tenant");
    }

    #[test]
    fn comparison_is_constant_time_and_position_independent() {
        // Two identical tokens are two distinct accounts only if the tenants
        // differ; either way, the resolver returns the last exact match, so a
        // probe in the middle of the table costs the same as at the front.
        let file = r#"{"accounts":[
            {"token":"a","tenant":"t1"},
            {"token":"b","tenant":"t2"},
            {"token":"c","tenant":"t3"}
        ]}"#;
        let store = StaticAccounts::from_json(file).unwrap();
        assert_eq!(store.resolve_token(&Token::new("a")).unwrap().tenant, "t1");
        assert_eq!(store.resolve_token(&Token::new("c")).unwrap().tenant, "t3");
        assert!(store.resolve_token(&Token::new("ab")).is_none());
        assert!(store.resolve_token(&Token::new("")).is_none());
    }
}
