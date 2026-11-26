//! conduit's gateway, as a process.
//!
//! Four things come from the environment, and nothing else is configurable:
//!
//! | variable | meaning | absent |
//! |---|---|---|
//! | `CONDUIT_ADDR` | bind address (`127.0.0.1:8080`) | `127.0.0.1:8099` |
//! | `CONDUIT_ACCOUNTS` | path to `accounts.json`, or the JSON itself | required |
//! | `CONDUIT_RATE_CARD` | path to a rate-card JSON, or the JSON itself | `hosted_default()` |
//! | `CONDUIT_UPSTREAM` | base URL of the OpenAI-compatible upstream | required |
//! | `CONDUIT_UPSTREAM_KEY` | bearer for that upstream | required |
//! | `CONDUIT_ALLOW_BYOK` | `1` to offer BYOK | off |
//! | `CONDUIT_ALLOW_BYO_INFERENCE` | `1` to offer bring-your-own-inference | off |
//! | `CONDUIT_MODELS` | comma-separated model ids to serve | required |
//! | `CONDUIT_LOCAL_MODELS` | comma-separated ids served by our own stack | none |
//! | `CONDUIT_LOCAL_UPSTREAM` | base URL of `ai-gateway` (our inference) | required if any local model |
//!
//! The upstream leg is `servelet-client`, the server leg `servelet-h1`, and the
//! routes are the same `servelet-router::Router` the tests dispatch through — so
//! what runs here is what was measured, not a parallel wiring of it.
//!
//! A missing required variable is an error and the process exits non-zero: a
//! gateway that starts without an upstream or without accounts would serve 401s
//! or fake prices, and both are worse than not starting.

use conduit::accounts::StaticAccounts;
use conduit::gateway::{GatewayError, ModelRow};
use conduit::meter::{KeySource, RateCard};
use conduit::scope::Rule;
use conduit::servelet_gateway::{Accounts, Completion, Gateway, Upstream};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

/// The outbound leg: an OpenAI-compatible `/v1/chat/completions` upstream.
struct HttpUpstream {
    base_url: String,
    api_key: String,
    client: servelet_client::Client,
}

impl HttpUpstream {
    fn new(base_url: String, api_key: String) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
            client: servelet_client::Client::new(),
        }
    }
}

impl Upstream for HttpUpstream {
    fn complete<'a>(
        &'a self,
        model: &'a str,
        keys: KeySource,
        body: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<Completion, GatewayError>> + Send + 'a>> {
        Box::pin(async move {
            // The credential is chosen by the *key source* the policy decided
            // on, and the platform credential is the only one this process
            // holds; a tenant key arrives per-request in the deployment's
            // credential store, never through this struct.
            // Platform keys are this process's credential; `Own` is our own
            // inference stack, which needs no credential at all. A tenant key or
            // endpoint arrives from the deployment's credential store, which is
            // not wired yet, so it is refused rather than sent unauthenticated.
            let bearer = match keys {
                KeySource::Platform => Some(self.api_key.clone()),
                KeySource::Own => None,
                KeySource::Tenant | KeySource::TenantEndpoint => {
                    return Err(GatewayError::Forbidden {
                        code: "tenant_credential_not_configured",
                    })
                }
            };
            let url = format!("{}/chat/completions", self.base_url);
            let mut builder = self
                .client
                .post(url)
                .header("content-type", "application/json");
            if let Some(key) = bearer {
                builder = builder.header("authorization", format!("Bearer {key}"));
            }
            let resp = builder
                .body(body)
                .send()
                .await
                .map_err(|_| GatewayError::Forbidden {
                    code: "upstream_unreachable",
                })?;
            if !resp.status.is_success() {
                return Err(GatewayError::Forbidden {
                    code: "upstream_error",
                });
            }
            let payload: serde_json::Value =
                serde_json::from_slice(&resp.body).map_err(|_| GatewayError::Forbidden {
                    code: "upstream_malformed",
                })?;
            // Token counts are the provider's. A response without them is a
            // refusal: a guessed count is a guessed bill.
            let input = payload
                .get("usage")
                .and_then(|u| u.get("prompt_tokens"))
                .and_then(serde_json::Value::as_u64)
                .ok_or(GatewayError::Forbidden {
                    code: "upstream_usage_missing",
                })?;
            let output = payload
                .get("usage")
                .and_then(|u| u.get("completion_tokens"))
                .and_then(serde_json::Value::as_u64)
                .ok_or(GatewayError::Forbidden {
                    code: "upstream_usage_missing",
                })?;
            let _ = model;
            Ok(Completion {
                input_tokens: input,
                output_tokens: output,
                payload,
            })
        })
    }
}

fn env_required(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is required"))
}

fn read_json(spec: &str) -> Result<String, String> {
    if spec.trim_start().starts_with('{') {
        return Ok(spec.to_string());
    }
    std::fs::read_to_string(spec).map_err(|e| format!("cannot read {spec}: {e}"))
}

fn flag(name: &str) -> bool {
    matches!(std::env::var(name).ok().as_deref(), Some("1") | Some("true"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = std::env::var("CONDUIT_ADDR").unwrap_or_else(|_| "127.0.0.1:8099".to_string());
    let accounts_json = read_json(&env_required("CONDUIT_ACCOUNTS")?)?;
    let accounts = StaticAccounts::from_json(&accounts_json)
        .map_err(|e| format!("{}: {e:?}", e.code()))?;
    if accounts.is_empty() {
        return Err("CONDUIT_ACCOUNTS contains no accounts: every call would 401".into());
    }

    let card = match std::env::var("CONDUIT_RATE_CARD") {
        Ok(spec) => serde_json::from_str::<RateCard>(&read_json(&spec)?)?,
        Err(_) => RateCard::hosted_default(),
    };

    let models = env_required("CONDUIT_MODELS")?;
    let local_models: Vec<String> = std::env::var("CONDUIT_LOCAL_MODELS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .map(str::to_string)
        .collect();
    let rows: Vec<ModelRow> = models
        .split(',')
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .map(|m| {
            if local_models.iter().any(|l| l == m) {
                ModelRow::local(m, "chat")
            } else {
                ModelRow::new(m, "chat", 0, None)
            }
        })
        .collect();
    if rows.is_empty() {
        return Err("CONDUIT_MODELS names no model".into());
    }
    // A model that is served but not priced would be refused at settle time;
    // refuse it at startup instead, where an operator sees it.
    for row in &rows {
        if !card.models.contains_key(&row.tool.id) {
            return Err(format!("{} is not on the rate card", row.tool.id).into());
        }
    }

    let upstream = HttpUpstream::new(
        env_required("CONDUIT_UPSTREAM")?,
        env_required("CONDUIT_UPSTREAM_KEY")?,
    );
    // Our own inference stack. `ai-gateway` serves the same OpenAI shape on
    // servelet and routes to webtrainer / apeiron / modelfold; conduit only needs
    // its base URL, and a local model is never sent to a paid provider.
    let local_upstream = match std::env::var("CONDUIT_LOCAL_UPSTREAM") {
        Ok(base) => Some(Arc::new(HttpUpstream::new(base, String::new())) as Arc<dyn Upstream>),
        Err(_) => None,
    };
    if !rows.iter().any(|r| r.local) {
        // Nothing local: fine, the deployment only resells rented models.
    } else if local_upstream.is_none() {
        return Err("CONDUIT_LOCAL_UPSTREAM is required when CONDUIT_LOCAL_MODELS is set".into());
    }

    // The default policy: an account with the role may chat and may read its own
    // usage. An operator replaces this with the tenant's own rules; the shape is
    // the same `scope::Rule` list the tool catalog uses.
    let policy = vec![
        Rule::allow()
            .for_capability("chat")
            .for_role("chat:invoke")
            .requiring_agent(),
        Rule::allow().for_capability("usage").for_role("usage:read"),
    ];

    let gw = Arc::new(Gateway {
        card,
        rows,
        policy,
        upstream: Arc::new(upstream),
        local_upstream,
        accounts: Arc::new(accounts) as Arc<dyn Accounts>,
        store: Mutex::new(Default::default()),
        allow_byok: flag("CONDUIT_ALLOW_BYOK"),
        allow_byo_inference: flag("CONDUIT_ALLOW_BYO_INFERENCE"),
    });

    let router = gw.router();
    eprintln!("conduit gateway listening on {addr}");
    servelet_h1::serve(addr, router).await?;
    Ok(())
}
