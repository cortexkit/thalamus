//! Best-effort runner account relay. The manifest intentionally omits
//! role_declarations["routing/v1"].runner until its supported wire_api names
//! are agreed with the routing provider; authorization therefore still refuses us.
use async_trait::async_trait;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

mod live;
#[cfg(test)]
pub(crate) mod tests;

const TIMEOUT: Duration = Duration::from_secs(2);

#[async_trait]
pub(crate) trait Provider: Send + Sync {
    async fn call(&self, module: &str, method: &str, params: Value) -> Result<Value, Value>;
    async fn discover(&self) -> Option<String>;
}

#[derive(Clone)]
struct Admission {
    id: String,
    account: Value,
    run: String,
    module: String,
    origin: Option<String>,
}

pub(crate) struct Relay {
    provider: Arc<dyn Provider>,
    latest: Mutex<BTreeMap<String, Admission>>,
    admissions: Mutex<BTreeMap<(String, String), Vec<Admission>>>,
    reports: tokio::sync::mpsc::Sender<(String, Value)>,
}

impl Relay {
    pub(crate) fn live(
        connection: std::path::PathBuf,
        root: std::path::PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
    ) -> Arc<Self> {
        Self::new(Arc::new(live::Live::new(connection, root, nonce)))
    }

    pub(crate) fn new(provider: Arc<dyn Provider>) -> Arc<Self> {
        let (reports, mut rx) = tokio::sync::mpsc::channel::<(String, Value)>(128);
        let transport = provider.clone();
        tokio::spawn(async move {
            while let Some((module, params)) = rx.recv().await {
                if !matches!(
                    tokio::time::timeout(
                        TIMEOUT,
                        transport.call(&module, "route.account_observe", params)
                    )
                    .await,
                    Ok(Ok(_))
                ) {
                    tracing::warn!(target: "routing", "account observation failed; not retried");
                }
            }
        });
        Arc::new(Self {
            provider,
            latest: Mutex::new(BTreeMap::new()),
            admissions: Mutex::new(BTreeMap::new()),
            reports,
        })
    }

    pub(crate) async fn account_for(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        now: impl Fn() -> u64,
    ) -> Value {
        // An origin must describe the API actually served, not a URL supplied by a plugin.
        let origin = match provider {
            "anthropic" => Some("https://api.anthropic.com".to_owned()),
            _ => None,
        };
        let id = uuid::Uuid::new_v4().to_string();
        let result = tokio::time::timeout(TIMEOUT, async {
            let module = self.provider.discover().await.ok_or(Value::Null)?;
            let answer = self.provider.call(&module, "route.account_for", json!({
                "provider":provider,"model":model,"conversation_key":session,"admission_id":id
            })).await?;
            Ok::<_, Value>((module, answer))
        })
        .await;
        match result {
            Ok(Ok((module, answer))) => {
                let account = &answer["account"];
                if !account["account_id"].is_string() || !account["credential_id"].is_string() {
                    return Value::Null;
                }
                let choice = json!({"account_id":account["account_id"],"credential_id":account["credential_id"]});
                let admission = Admission {
                    id,
                    account: choice.clone(),
                    run: run.into(),
                    module,
                    origin,
                };
                self.latest
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(session.into(), admission.clone());
                self.admissions
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .entry((session.into(), run.into()))
                    .or_default()
                    .push(admission);
                choice
            }
            Ok(Err(error)) if error["code"] == "account_hold" => {
                let Some(until) = error["detail"]["until_ms"].as_u64() else {
                    return Value::Null;
                };
                let Some(mut choice) = self
                    .latest
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(session)
                    .map(|a| a.account.clone())
                else {
                    return Value::Null;
                };
                choice["hold"] = json!({"retry_after_ms":until.saturating_sub(now())});
                choice
            }
            _ => Value::Null,
        }
    }

    fn observe(&self, admission: &Admission, sequence: &str, kind: &str, mut fields: Value) {
        fields["kind"] = json!(kind);
        fields["admission_id"] = json!(admission.id);
        fields["event_id"] = json!(format!("{}:{sequence}:{kind}", admission.id));
        if self
            .reports
            .try_send((admission.module.clone(), fields))
            .is_err()
        {
            tracing::warn!(target: "routing", "account observation queue full; observation dropped");
        }
    }

    pub(crate) fn report(&self, session: &str, sequence: u64, report: &Value) {
        if report["outcome"] == "auth_failed" {
            return;
        }
        let Some(admission) = self
            .latest
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session)
            .cloned()
        else {
            return;
        };
        if report["account_id"] != admission.account["account_id"]
            || (report
                .get("credential_id")
                .is_some_and(|c| !c.is_null() && *c != admission.account["credential_id"]))
        {
            return;
        }
        // Keep reports ahead of the matching run_finished in the send queue, and
        // ignore delayed reports after that run released its admissions.
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        if !admissions
            .get(&(session.into(), admission.run.clone()))
            .is_some_and(|list| list.iter().any(|a| a.id == admission.id))
        {
            return;
        }
        let seq = sequence.to_string();
        match report["outcome"].as_str() {
            Some("served") => {
                self.observe(
                    &admission,
                    &seq,
                    "admission_started",
                    json!({"run_id":admission.run}),
                );
                let Some(headers) = report["headers"].as_object() else {
                    return;
                };
                let headers: serde_json::Map<String, Value> = headers
                    .iter()
                    .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
                    .collect();
                let mut attempt = json!({"headers":headers});
                if let Some(origin) = &admission.origin {
                    attempt["upstream_origin"] = json!(origin);
                }
                self.observe(&admission, &seq, "attempt", attempt);
            }
            Some("exhausted") => {
                let Some(window) = report["window"].as_str() else {
                    return;
                };
                let mut fields =
                    json!({"limit_window": if window == "5h" { "five_hour" } else { "seven_day" }});
                if !matches!(window, "5h" | "7d") {
                    fields["pool"] = json!(window.to_ascii_lowercase());
                }
                if let Some(reset) = report["resets_at"].as_u64() {
                    fields["resets_at_ms"] = json!(reset);
                    fields["resets_at_source"] = json!("header");
                }
                self.observe(&admission, &seq, "account_limit_exhausted", fields);
            }
            _ => {}
        }
    }

    pub(crate) fn run_finished(&self, session: &str, run: &str) {
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        for admission in admissions
            .remove(&(session.into(), run.into()))
            .unwrap_or_default()
        {
            self.observe(&admission, "end", "run_finished", json!({"run_id":run}));
        }
    }
}
