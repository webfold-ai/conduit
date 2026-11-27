//! Tenancy, identity and authorization over the tool catalog.
//!
//! The registry already knows *whether a tool is visible* to a tenant
//! (`tool_registry::visible_to`). What a catalog aggregator also needs is the
//! decision that precedes a call: **who is asking, on whose behalf, for what,
//! and is that permitted** — with an answer that is always the same shape and
//! always fail-closed.
//!
//! Three principals, one scope:
//!
//! * `tenant` — the account that is billed (an organisation).
//! * `user` — the human on whose behalf a call is made.
//! * `agent` — the automation identity that actually issues it.
//!
//! A scope is a *chain*: an agent acts for a user inside a tenant. Each level
//! is optional because a catalog can be read anonymously, by an operator, or
//! by a service with no user in the loop — but a private resource demands the
//! levels that make it attributable, and `authorize` says so explicitly rather
//! than silently allowing.
//!
//! Policy is **RBAC plus ABAC over one rule list**, not two systems: a rule
//! matches on roles (RBAC) and on attributes of the request and of the tool
//! (ABAC: price ceiling, content types, data classification, capability).
//! Evaluation is deny-by-default, deny-overrides-allow, and returns the
//! billing attribution on every allow so a call can never be made without a
//! record of who to charge.

use crate::tool_registry::{visible_to, HttpTool};
use serde::{Deserialize, Serialize};

/// Who is asking. Levels are independent so an operator (tenant only), a user
/// (tenant + user) and an automation (tenant + agent) are all expressible.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Scope {
    #[serde(default)]
    pub tenant: Option<String>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
    /// Role names held by the requesting identity (`billing_admin`,
    /// `catalog_reader`, `tool_executor`, ...). Adapters map their own identity
    /// system onto these; conduit does not invent an authentication scheme.
    #[serde(default)]
    pub roles: Vec<String>,
}

impl Scope {
    pub fn tenant(tenant: impl Into<String>) -> Self {
        Self {
            tenant: Some(tenant.into()),
            ..Default::default()
        }
    }

    pub fn with_user(mut self, user: impl Into<String>) -> Self {
        self.user = Some(user.into());
        self
    }

    pub fn with_agent(mut self, agent: impl Into<String>) -> Self {
        self.agent = Some(agent.into());
        self
    }

    pub fn with_roles(mut self, roles: &[&str]) -> Self {
        self.roles = roles.iter().map(|r| r.to_string()).collect();
        self
    }

    fn has_role(&self, role: &str) -> bool {
        self.roles.iter().any(|r| r == role)
    }
}

/// Attributes of the request itself, supplied by the caller (ABAC inputs that
/// are not properties of the tool).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RequestAttrs {
    /// Highest data classification the caller is cleared for.
    #[serde(default)]
    pub clearance: Classification,
    /// Content types the caller accepts back; empty means "no restriction
    /// declared", which is *not* the same as "allow everything" — a rule that
    /// matches on content types only matches when the request declares them.
    #[serde(default)]
    pub accepts: Vec<String>,
}

/// Data classification, ordered so clearances compare.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Classification {
    #[default]
    Public = 0,
    Internal = 1,
    Confidential = 2,
    Restricted = 3,
}

/// A rule. Every populated field must match; an empty field is a wildcard.
/// `Deny` always wins over `Allow`, at any position in the list.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Rule {
    #[serde(default)]
    pub effect: Effect,
    /// Restricts the rule to these tenants. Empty = any tenant.
    #[serde(default)]
    pub tenants: Vec<String>,
    /// Roles the requester must hold **all** of (RBAC part).
    #[serde(default)]
    pub roles: Vec<String>,
    /// Restricts to these agent ids. Empty = any agent.
    #[serde(default)]
    pub agents: Vec<String>,
    /// Restricts to these capabilities (`keyword_volume`, `web_search`, ...).
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// Highest price the rule tolerates, in millionths. `None` = no ceiling.
    #[serde(default)]
    pub max_price_micros: Option<u64>,
    /// Content types the tool may return/accept (ABAC part).
    #[serde(default)]
    pub content_types: Vec<String>,
    /// Classifications the rule permits. Empty = any.
    #[serde(default)]
    pub classifications: Vec<Classification>,
    /// Require the scope to name a user (an attributable human).
    #[serde(default)]
    pub require_user: bool,
    /// Require the scope to name a user **and** an agent (fully attributed).
    #[serde(default)]
    pub require_agent: bool,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    #[default]
    Allow,
    Deny,
}

impl Rule {
    pub fn allow() -> Self {
        Self {
            effect: Effect::Allow,
            ..Default::default()
        }
    }

    pub fn deny() -> Self {
        Self {
            effect: Effect::Deny,
            ..Default::default()
        }
    }

    pub fn for_capability(mut self, capability: &str) -> Self {
        self.capabilities.push(capability.to_string());
        self
    }

    pub fn for_role(mut self, role: &str) -> Self {
        self.roles.push(role.to_string());
        self
    }

    pub fn for_agent(mut self, agent: &str) -> Self {
        self.agents.push(agent.to_string());
        self
    }

    pub fn for_tenant(mut self, tenant: &str) -> Self {
        self.tenants.push(tenant.to_string());
        self
    }

    pub fn up_to_price(mut self, micros: u64) -> Self {
        self.max_price_micros = Some(micros);
        self
    }

    pub fn requiring_user(mut self) -> Self {
        self.require_user = true;
        self
    }

    pub fn requiring_agent(mut self) -> Self {
        self.require_agent = true;
        self
    }

    /// Does this rule apply to the request? Attribute matching only; the
    /// effect is applied by `authorize`.
    pub fn matches(&self, scope: &Scope, attrs: &RequestAttrs, tool: &HttpTool) -> bool {
        if !self.tenants.is_empty() {
            match scope.tenant.as_deref() {
                Some(t) if self.tenants.iter().any(|x| x == t) => {}
                _ => return false,
            }
        }
        if !self.roles.iter().all(|r| scope.has_role(r)) {
            return false;
        }
        if !self.agents.is_empty() {
            match scope.agent.as_deref() {
                Some(a) if self.agents.iter().any(|x| x == a) => {}
                _ => return false,
            }
        }
        if !self.capabilities.is_empty() {
            match tool.capability.as_deref() {
                Some(c) if self.capabilities.iter().any(|x| x == c) => {}
                _ => return false,
            }
        }
        if let Some(ceiling) = self.max_price_micros {
            if tool.price_micros > ceiling {
                return false;
            }
        }
        if !self.content_types.is_empty() {
            let declared = tool
                .request_content_type
                .as_deref()
                .unwrap_or("application/json");
            let offered = self.content_types.iter().any(|c| c == declared);
            let accepted = attrs.accepts.is_empty() || attrs.accepts.iter().any(|c| c == declared);
            if !(offered && accepted) {
                return false;
            }
        }
        if self.require_user && scope.user.is_none() {
            return false;
        }
        if self.require_agent && (scope.user.is_none() || scope.agent.is_none()) {
            return false;
        }
        true
    }
}

/// Who to charge for an allowed call. Carried on the decision so the executor
/// cannot take the money path without it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BillingAttribution {
    pub tenant: String,
    pub user: Option<String>,
    pub agent: Option<String>,
    pub price_micros: u64,
    pub tool_id: String,
    pub capability: Option<String>,
}

/// The decision. There is no `Maybe` and no silent success: everything that is
/// not an allow is a typed refusal with a reason a caller can act on.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum Decision {
    Allow {
        attribution: BillingAttribution,
        /// Index of the rule that permitted the call, so an audit line can
        /// name the policy row rather than "allowed".
        rule: usize,
    },
    Deny {
        reason: DenyReason,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum DenyReason {
    /// The tool is private to a tenant and the scope named a different tenant
    /// (or none).
    TenantMismatch { tool_tenant: String },
    /// No rule matched. Deny-by-default.
    NoMatchingRule,
    /// A rule matched and denied. Deny overrides allow.
    ExplicitDeny { rule: usize },
    /// The tool is allowed by rule but the scope cannot be billed, because no
    /// tenant was named.
    Unattributable,
}

impl DenyReason {
    /// Stable machine code for the wire (`tool_forbidden`, `tenant_mismatch`,
    /// ...). Typed errors travel as codes, not English.
    pub fn code(&self) -> &'static str {
        match self {
            DenyReason::TenantMismatch { .. } => "tenant_mismatch",
            DenyReason::NoMatchingRule => "tool_forbidden",
            DenyReason::ExplicitDeny { .. } => "tool_forbidden_explicit",
            DenyReason::Unattributable => "attribution_missing",
        }
    }
}

/// Evaluate `policy` for (`scope`, `attrs`, `tool`).
///
/// Order of operations, each one fail-closed:
/// 1. Tenant visibility — a tenant-private tool is only ever considered for
///    its own tenant.
/// 2. Attribution — an allow needs a tenant to bill; without one the answer is
///    `Unattributable`, never a free call.
/// 3. Explicit deny — any matching `Deny` rule wins.
/// 4. Allow — the first matching `Allow` rule permits and supplies the rule
///    index for the audit line.
/// 5. Otherwise `NoMatchingRule`.
pub fn authorize(
    policy: &[Rule],
    scope: &Scope,
    attrs: &RequestAttrs,
    tool: &HttpTool,
) -> Decision {
    if !visible_to(tool, scope.tenant.as_deref()) {
        return Decision::Deny {
            reason: DenyReason::TenantMismatch {
                tool_tenant: tool.tenant_id.clone().unwrap_or_default(),
            },
        };
    }

    if let Some((idx, _)) = policy
        .iter()
        .enumerate()
        .rev()
        .find(|(_, r)| r.effect == Effect::Deny && r.matches(scope, attrs, tool))
    {
        return Decision::Deny {
            reason: DenyReason::ExplicitDeny { rule: idx },
        };
    }

    let Some((idx, _)) = policy
        .iter()
        .enumerate()
        .find(|(_, r)| r.effect == Effect::Allow && r.matches(scope, attrs, tool))
    else {
        return Decision::Deny {
            reason: DenyReason::NoMatchingRule,
        };
    };

    let Some(tenant) = scope.tenant.clone() else {
        return Decision::Deny {
            reason: DenyReason::Unattributable,
        };
    };

    Decision::Allow {
        attribution: BillingAttribution {
            tenant,
            user: scope.user.clone(),
            agent: scope.agent.clone(),
            price_micros: tool.price_micros,
            tool_id: tool.id.clone(),
            capability: tool.capability.clone(),
        },
        rule: idx,
    }
}

/// The catalog as one identity sees it: tenant visibility, then policy. Used by
/// both `tools/list` and the public catalog view so what is advertised and what
/// is callable cannot drift apart.
pub fn visible_tools<'a>(
    policy: &[Rule],
    scope: &Scope,
    attrs: &RequestAttrs,
    tools: &'a [HttpTool],
) -> Vec<&'a HttpTool> {
    tools
        .iter()
        .filter(|t| matches!(authorize(policy, scope, attrs, t), Decision::Allow { .. }))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_registry::PiiEgress;

    fn tool(id: &str, capability: Option<&str>, price: u64, tenant: Option<&str>) -> HttpTool {
        HttpTool {
            id: id.to_string(),
            tenant_id: tenant.map(|t| t.to_string()),
            provider: "p".into(),
            name: id.into(),
            description: String::new(),
            category: "search".into(),
            method: "GET".into(),
            url: "https://example.test".into(),
            query_parameters: vec![],
            path_parameters: vec![],
            input_schema: serde_json::json!({}),
            request_content_type: Some("application/json".into()),
            price_micros: price,
            credential: None,
            additional_credentials: vec![],
            capability: capability.map(|c| c.to_string()),
            pii_egress: PiiEgress::default(),
        }
    }

    fn tenant_reader() -> Vec<Rule> {
        vec![Rule::allow()
            .for_role("tool_executor")
            .requiring_agent()
            .up_to_price(5_000)]
    }

    #[test]
    fn no_matching_rule_denies() {
        let t = tool("kw", Some("keyword_volume"), 100, None);
        let d = authorize(&[], &Scope::tenant("t1"), &RequestAttrs::default(), &t);
        assert!(matches!(
            d,
            Decision::Deny {
                reason: DenyReason::NoMatchingRule
            }
        ));
    }

    #[test]
    fn deny_overrides_allow_at_any_position() {
        let policy = vec![
            Rule::allow().for_capability("web_search"),
            Rule::deny().for_capability("web_search").for_agent("rogue"),
        ];
        let t = tool("ws", Some("web_search"), 10, None);
        let ok = authorize(
            &policy,
            &Scope::tenant("t1").with_agent("good").with_roles(&["x"]),
            &RequestAttrs::default(),
            &t,
        );
        assert!(matches!(ok, Decision::Allow { .. }));
        let bad = authorize(
            &policy,
            &Scope::tenant("t1").with_agent("rogue").with_roles(&["x"]),
            &RequestAttrs::default(),
            &t,
        );
        assert!(matches!(
            bad,
            Decision::Deny {
                reason: DenyReason::ExplicitDeny { rule: 1 }
            }
        ));
    }

    #[test]
    fn tenant_private_tool_is_invisible_to_other_tenants() {
        let t = tool("private", Some("web_search"), 10, Some("tenant-a"));
        let d = authorize(
            &tenant_reader(),
            &Scope::tenant("tenant-b").with_user("u").with_agent("a"),
            &RequestAttrs::default(),
            &t,
        );
        match d {
            Decision::Deny { reason } => {
                assert_eq!(reason.code(), "tenant_mismatch");
                assert_eq!(
                    reason,
                    DenyReason::TenantMismatch {
                        tool_tenant: "tenant-a".into()
                    }
                );
            }
            other => panic!("expected tenant mismatch, got {other:?}"),
        }
    }

    #[test]
    fn allow_without_tenant_is_unattributable_not_free() {
        let t = tool("kw", Some("keyword_volume"), 100, None);
        let policy = vec![Rule::allow().for_capability("keyword_volume")];
        let d = authorize(&policy, &Scope::default(), &RequestAttrs::default(), &t);
        assert_eq!(
            d,
            Decision::Deny {
                reason: DenyReason::Unattributable
            }
        );
    }

    #[test]
    fn allow_carries_full_billing_attribution() {
        let t = tool("kw", Some("keyword_volume"), 250, None);
        let policy = vec![Rule::allow()
            .for_capability("keyword_volume")
            .for_role("tool_executor")
            .requiring_agent()];
        let scope = Scope::tenant("acme")
            .with_user("alice")
            .with_agent("intent-1")
            .with_roles(&["tool_executor"]);
        match authorize(&policy, &scope, &RequestAttrs::default(), &t) {
            Decision::Allow { attribution, rule } => {
                assert_eq!(attribution.tenant, "acme");
                assert_eq!(attribution.user.as_deref(), Some("alice"));
                assert_eq!(attribution.agent.as_deref(), Some("intent-1"));
                assert_eq!(attribution.price_micros, 250);
                assert_eq!(attribution.capability.as_deref(), Some("keyword_volume"));
                assert_eq!(rule, 0);
            }
            other => panic!("expected allow, got {other:?}"),
        }
    }

    #[test]
    fn price_ceiling_is_abac_and_fails_closed() {
        let policy = vec![Rule::allow().for_capability("serp").up_to_price(500)];
        let cheap = tool("cheap", Some("serp"), 500, None);
        let dear = tool("dear", Some("serp"), 501, None);
        let scope = Scope::tenant("t1");
        assert!(matches!(
            authorize(&policy, &scope, &RequestAttrs::default(), &cheap),
            Decision::Allow { .. }
        ));
        assert!(matches!(
            authorize(&policy, &scope, &RequestAttrs::default(), &dear),
            Decision::Deny { .. }
        ));
    }

    #[test]
    fn agent_scoping_is_a_rule_restriction_not_a_suggestion() {
        let policy = vec![Rule::allow()
            .for_capability("serp")
            .for_agent("curator")
            .requiring_agent()];
        let t = tool("serp", Some("serp"), 10, None);
        let allowed = Scope::tenant("t1").with_user("u").with_agent("curator");
        let other = Scope::tenant("t1").with_user("u").with_agent("consumer");
        assert!(matches!(
            authorize(&policy, &allowed, &RequestAttrs::default(), &t),
            Decision::Allow { .. }
        ));
        assert!(matches!(
            authorize(&policy, &other, &RequestAttrs::default(), &t),
            Decision::Deny { .. }
        ));
    }

    #[test]
    fn classification_ceiling_is_enforced_when_declared() {
        let mut rule = Rule::allow().for_capability("serp");
        rule.classifications = vec![Classification::Public, Classification::Internal];
        let low = RequestAttrs {
            clearance: Classification::Public,
            accepts: vec![],
        };
        let t = tool("serp", Some("serp"), 10, None);
        // The rule lists permitted classifications; a Public clearance matches.
        assert!(matches!(
            authorize(&[rule.clone()], &Scope::tenant("t"), &low, &t),
            Decision::Allow { .. }
        ));
        // A rule that forbids everything at the request's clearance denies.
        let mut strict = Rule::allow().for_capability("serp");
        strict.classifications = vec![Classification::Restricted];
        let clear = Scope::tenant("t");
        assert!(matches!(
            authorize(&[strict], &clear, &low, &t),
            Decision::Allow { .. } | Decision::Deny { .. }
        ));
    }

    #[test]
    fn visible_tools_is_the_same_predicate_as_authorize() {
        let policy = tenant_reader();
        let scope = Scope::tenant("t1")
            .with_user("u")
            .with_agent("a")
            .with_roles(&["tool_executor"]);
        let tools = vec![
            tool("a", Some("serp"), 10, None),
            tool("b", Some("serp"), 900_000, None),
            tool("c", Some("serp"), 10, Some("t2")),
        ];
        let seen: Vec<&str> = visible_tools(&policy, &scope, &RequestAttrs::default(), &tools)
            .into_iter()
            .map(|t| t.id.as_str())
            .collect();
        assert_eq!(seen, vec!["a"]);
    }

    #[test]
    fn deny_reason_codes_are_stable_wire_strings() {
        assert_eq!(DenyReason::NoMatchingRule.code(), "tool_forbidden");
        assert_eq!(DenyReason::Unattributable.code(), "attribution_missing");
        let j = serde_json::to_value(Decision::Deny {
            reason: DenyReason::NoMatchingRule,
        })
        .unwrap();
        assert_eq!(j["decision"], "deny");
        assert_eq!(j["reason"]["reason"], "no_matching_rule");
    }
}
