//! Capability/offer comparison over the registered tool catalog.
//!
//! TREG-PARITY-PLAN.md P1: search should accept a job phrase and return every
//! eligible offer grouped by capability, with price, required credentials,
//! content types, and source intact — in stable order. Deliberately does not
//! auto-select or fail over between providers: an unnamed/default capability
//! lookup always returns the full comparison, never a single "winner". Only a
//! `NamedRoute`, configured explicitly by an operator, resolves to one tool.

use crate::tool_registry::{visible_to, HttpTool};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Offer {
    pub tool_id: String,
    pub provider: String,
    pub capability: String,
    pub price_micros: u64,
    pub required_credentials: Vec<String>,
    pub content_types: Vec<String>,
    pub source: String,
}

impl Offer {
    fn from_tool(tool: &HttpTool) -> Option<Self> {
        let capability = tool.capability.clone()?;
        let mut required_credentials: Vec<String> = tool
            .credential
            .iter()
            .chain(tool.additional_credentials.iter())
            .map(|c| c.name.clone())
            .collect();
        required_credentials.sort();
        required_credentials.dedup();
        let content_types = tool
            .request_content_type
            .clone()
            .into_iter()
            .collect::<Vec<_>>();
        Some(Offer {
            tool_id: tool.id.clone(),
            provider: tool.provider.clone(),
            capability,
            price_micros: tool.price_micros,
            required_credentials,
            content_types,
            source: tool.category.clone(),
        })
    }
}

/// Every eligible offer for `capability`, visible to `tenant_id`, in a stable
/// order (price ascending, then provider name, then tool id) so a fixed
/// fixture always compares the same way. Never trims to a single result.
pub fn offers_for_capability(
    tools: &[HttpTool],
    capability: &str,
    tenant_id: Option<&str>,
) -> Vec<Offer> {
    let mut offers: Vec<Offer> = tools
        .iter()
        .filter(|t| visible_to(t, tenant_id))
        .filter(|t| t.capability.as_deref() == Some(capability))
        .filter_map(Offer::from_tool)
        .collect();
    offers.sort_by(|a, b| {
        a.price_micros
            .cmp(&b.price_micros)
            .then_with(|| a.provider.cmp(&b.provider))
            .then_with(|| a.tool_id.cmp(&b.tool_id))
    });
    offers
}

/// Every capability with at least one visible offer, alphabetically.
pub fn known_capabilities(tools: &[HttpTool], tenant_id: Option<&str>) -> Vec<String> {
    let mut caps: Vec<String> = tools
        .iter()
        .filter(|t| visible_to(t, tenant_id))
        .filter_map(|t| t.capability.clone())
        .collect();
    caps.sort();
    caps.dedup();
    caps
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RouteError {
    #[error("no named route configured: {0}")]
    NotConfigured(String),
    #[error("named route {0:?} points at unknown or invisible tool {1:?}")]
    DanglingTarget(String, String),
}

/// An operator-configured named route: exactly one tool, chosen explicitly.
/// There is no constructor that infers a route from a capability — a caller
/// must supply the tool id itself, so a route can never silently start
/// pointing somewhere new because a "better" provider showed up later.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NamedRoute {
    pub route_name: String,
    pub tool_id: String,
}

#[derive(Default)]
pub struct RouteTable {
    routes: BTreeMap<String, NamedRoute>,
}

impl RouteTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or replaces a named route. Replacing is itself an explicit
    /// operator action, not an automatic one.
    pub fn set_route(&mut self, route: NamedRoute) {
        self.routes.insert(route.route_name.clone(), route);
    }

    pub fn remove_route(&mut self, route_name: &str) -> bool {
        self.routes.remove(route_name).is_some()
    }

    pub fn list_routes(&self) -> Vec<&NamedRoute> {
        self.routes.values().collect()
    }

    /// Resolves a named route to its configured tool. Fails closed:
    /// unconfigured names and dangling/invisible targets are both errors,
    /// never a fallback to some other offer for the same capability.
    pub fn resolve<'a>(
        &self,
        route_name: &str,
        tools: &'a [HttpTool],
        tenant_id: Option<&str>,
    ) -> Result<&'a HttpTool, RouteError> {
        let route = self
            .routes
            .get(route_name)
            .ok_or_else(|| RouteError::NotConfigured(route_name.to_string()))?;
        tools
            .iter()
            .find(|t| t.id == route.tool_id && visible_to(t, tenant_id))
            .ok_or_else(|| {
                RouteError::DanglingTarget(route.route_name.clone(), route.tool_id.clone())
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_registry::CredentialBinding;

    fn tool(id: &str, provider: &str, capability: &str, price_micros: u64) -> HttpTool {
        HttpTool {
            id: id.to_string(),
            tenant_id: None,
            provider: provider.to_string(),
            name: format!("{provider} {capability}"),
            description: String::new(),
            category: "test".to_string(),
            method: "GET".to_string(),
            url: "https://example.invalid".to_string(),
            query_parameters: vec![],
            path_parameters: vec![],
            input_schema: serde_json::json!({}),
            request_content_type: None,
            price_micros,
            credential: Some(CredentialBinding {
                name: format!("{provider}_key"),
                injector: "env".to_string(),
                secret_field: "access_token".to_string(),
                token_url: None,
                authorization_url: None,
                scopes: vec![],
                client_id_credential: None,
                client_secret_credential: None,
                client_auth_method: None,
                header: "authorization".to_string(),
                prefix: String::new(),
                query_parameter: None,
            }),
            additional_credentials: vec![],
            capability: Some(capability.to_string()),
            pii_egress: crate::tool_registry::PiiEgress::Deny,
        }
    }

    fn fixture() -> Vec<HttpTool> {
        vec![
            tool("semrush.keyword_volume", "semrush", "keyword_volume", 6_000),
            tool(
                "dataforseo.keyword_volume",
                "dataforseo",
                "keyword_volume",
                2_000,
            ),
            tool(
                "serpstat.keyword_volume",
                "serpstat",
                "keyword_volume",
                4_000,
            ),
            tool("hunter.email_lookup", "hunter", "email_lookup", 4_000),
        ]
    }

    #[test]
    fn returns_every_eligible_offer_in_stable_order() {
        let tools = fixture();
        let offers = offers_for_capability(&tools, "keyword_volume", None);
        let ids: Vec<&str> = offers.iter().map(|o| o.tool_id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "dataforseo.keyword_volume",
                "serpstat.keyword_volume",
                "semrush.keyword_volume",
            ]
        );
        assert_eq!(offers[0].required_credentials, vec!["dataforseo_key"]);
    }

    #[test]
    fn unrelated_capability_is_excluded() {
        let tools = fixture();
        let offers = offers_for_capability(&tools, "keyword_volume", None);
        assert!(offers.iter().all(|o| o.capability == "keyword_volume"));
        assert_eq!(offers.len(), 3);
    }

    #[test]
    fn tenant_scoping_hides_other_tenants_private_tools() {
        let mut tools = fixture();
        tools[0].tenant_id = Some("tenant-a".to_string());
        let visible_to_a = offers_for_capability(&tools, "keyword_volume", Some("tenant-a"));
        let visible_to_b = offers_for_capability(&tools, "keyword_volume", Some("tenant-b"));
        assert_eq!(visible_to_a.len(), 3);
        assert_eq!(visible_to_b.len(), 2);
        assert!(!visible_to_b
            .iter()
            .any(|o| o.tool_id == "semrush.keyword_volume"));
    }

    #[test]
    fn unconfigured_route_fails_closed_not_silently() {
        let tools = fixture();
        let table = RouteTable::new();
        let err = table
            .resolve("conduit.keyword_volume", &tools, None)
            .unwrap_err();
        assert_eq!(
            err,
            RouteError::NotConfigured("conduit.keyword_volume".to_string())
        );
    }

    #[test]
    fn configured_route_resolves_to_exactly_its_tool_even_with_cheaper_offers_present() {
        let tools = fixture();
        let mut table = RouteTable::new();
        table.set_route(NamedRoute {
            route_name: "conduit.keyword_volume".to_string(),
            tool_id: "semrush.keyword_volume".to_string(),
        });
        let resolved = table
            .resolve("conduit.keyword_volume", &tools, None)
            .unwrap();
        assert_eq!(resolved.id, "semrush.keyword_volume");
        assert_eq!(resolved.provider, "semrush");
    }

    #[test]
    fn dangling_route_target_fails_closed() {
        let tools = fixture();
        let mut table = RouteTable::new();
        table.set_route(NamedRoute {
            route_name: "conduit.ghost".to_string(),
            tool_id: "does-not-exist".to_string(),
        });
        let err = table.resolve("conduit.ghost", &tools, None).unwrap_err();
        assert_eq!(
            err,
            RouteError::DanglingTarget("conduit.ghost".to_string(), "does-not-exist".to_string())
        );
    }
}
