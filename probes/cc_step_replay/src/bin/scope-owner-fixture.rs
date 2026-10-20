//! Attested private-test identity used only to request an observer credential.
use async_trait::async_trait;
use serde_json::json;
use std::path::PathBuf;
use subc_client_rs::{serve_with, HandlerOutcome, ModuleHandler, RequestCtx};
use subc_protocol::manifest::{ModuleManifest, ProviderRole};

struct Fixture;
#[async_trait]
impl ModuleHandler for Fixture {
    async fn handle(&self, _: RequestCtx, _: Vec<u8>) -> HandlerOutcome {
        HandlerOutcome::Error {
            code: "fixture_only".into(),
            message: "no public operations".into(),
        }
    }
}
#[tokio::main]
async fn main() {
    let connection = PathBuf::from(
        std::env::args_os()
            .skip_while(|a| a != "--subc")
            .nth(1)
            .expect("--subc connection"),
    );
    let nonce = subc_os::launch_nonce()
        .unwrap()
        .expect("supervised fixture");
    std::fs::write(
        std::env::var_os("FIXTURE_EVIDENCE").expect("evidence path"),
        json!({"consumer_identity":{"launch_nonce":nonce.value()}}).to_string(),
    )
    .unwrap();
    let manifest = ModuleManifest::builder("prefrontal-core", "0.0.0")
        .provides(vec![ProviderRole::ToolProvider {
            tools: vec![],
            identity_scope: vec![],
            concurrency: subc_protocol::manifest::Concurrency::StatelessParallel,
            emits_push: false,
            sub_supervises: false,
        }])
        .build();
    serve_with(&connection, manifest, Fixture).await.unwrap();
}
