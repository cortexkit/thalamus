use async_trait::async_trait;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness_module::{
    management::SessionScope,
    native_tools::{OpenedRoute, Outcome, Provider, Route},
};

pub struct Providers {
    pub catalogs: BTreeMap<String, Value>,
    pub requests: Arc<Mutex<Vec<(String, Value)>>>,
    pub open_errors: BTreeMap<String, Outcome>,
    pub preset_catalogs: BTreeMap<(String, String), Value>,
}
impl Default for Providers {
    fn default() -> Self {
        Self {
            catalogs: BTreeMap::from([("aft".into(), catalog())]),
            requests: Default::default(),
            open_errors: Default::default(),
            preset_catalogs: Default::default(),
        }
    }
}
pub fn catalog() -> Value {
    let tools: Vec<_> = [("read", "code.read/v1"), ("edit", "code.edit/v1"), ("bash", "shell.exec/v1"), ("status", "")].into_iter().map(|(name, tag)| {
        json!({"name":name,"description":name,"semantics":1,"schema_digest":"a".repeat(64),"capabilities":if tag.is_empty() { vec![] } else { vec![tag] },"input_schema":{"type":"object","properties":{}}})
    }).collect();
    json!({"generation":"vector","catalog_digest":"vector","tools":tools})
}
struct CatalogRoute {
    module_id: String,
    catalog: Value,
    preset_catalogs: BTreeMap<(String, String), Value>,
    requests: Arc<Mutex<Vec<(String, Value)>>>,
}
#[async_trait]
impl Route for CatalogRoute {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        assert_eq!(body["name"], "tool.catalog");
        self.requests
            .lock()
            .unwrap()
            .push((self.module_id.clone(), body.clone()));
        if body["arguments"]["preset"]
            .as_str()
            .is_some_and(|p| !["head", "worker", "reader"].contains(&p))
        {
            return Err(Outcome::ProviderError {
                code: "invalid_request".into(),
                message: "unknown preset".into(),
                detail: json!({"field":"preset"}),
            });
        }
        Ok(self
            .preset_catalogs
            .get(&(
                self.module_id.clone(),
                body["arguments"]["preset"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
            ))
            .unwrap_or(&self.catalog)
            .clone())
    }
    async fn close(&self) {}
}
#[async_trait]
impl Provider for Providers {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(self.catalogs.keys().cloned().collect())
    }
    async fn open(
        &self,
        module_id: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        assert!(bind.is_some());
        assert!(scope.is_some());
        if let Some(error) = self.open_errors.get(module_id) {
            return Err(error.clone());
        }
        Ok(OpenedRoute {
            route: Arc::new(CatalogRoute {
                module_id: module_id.into(),
                catalog: self.catalogs[module_id].clone(),
                preset_catalogs: self.preset_catalogs.clone(),
                requests: self.requests.clone(),
            }),
            pushes: tokio::sync::mpsc::channel(1).1,
        })
    }
}
