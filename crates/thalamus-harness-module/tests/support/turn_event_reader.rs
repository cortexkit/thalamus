use serde_json::{json, Value};
use std::path::Path;
use subc_client_rs::{
    CallError, CallOptions, HandlerOutcome, ModuleHandler, RequestCtx, SubcConsumer,
};
use subc_protocol::{manifest::ModuleManifest, BindIdentity, RouteTarget};

struct Reader;

#[subc_client_rs::async_trait]
impl ModuleHandler for Reader {
    async fn handle(&self, _: RequestCtx, _: Vec<u8>) -> HandlerOutcome {
        unreachable!("the turn-event reader does not provide any data routes")
    }
}

pub async fn run(
    connection: &Path,
    id: &str,
    key: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let manifest = ModuleManifest::builder(id, "0.1.0").build();
    let (_, serve) = subc_client_rs::serve_with_handle(connection, manifest, Reader).await?;
    let registration = tokio::spawn(serve);
    // The SDK proves the reader's module ID on this new connection using a claim
    // minted over the registration channel the daemon passed to the reader at launch.
    let consumer = SubcConsumer::connect(connection, Default::default()).await?;
    let fetch = |name| {
        consumer.call(
            RouteTarget::ManagementSurface {
                module_id: thalamus_harness_module::MODULE_ID.into(),
            },
            BindIdentity::new("astrocyte", "runs-reader"),
            json!({"method":"events_get", "params":{
                "event_key":key, "event_name":name, "version":1,
            }})
            .to_string()
            .into_bytes(),
            CallOptions::default(),
        )
    };
    let result = |reply: Result<Vec<u8>, CallError>| match reply {
        Ok(body) => serde_json::from_slice::<Value>(&body).expect("JSON events_get response"),
        Err(CallError::Module(error)) => json!(error),
        Err(error) => json!({"client_error":error.to_string()}),
    };
    let evidence = json!({
        "right_name":result(fetch("turn_ended").await),
        "wrong_name":result(fetch("turn_started").await),
    });
    std::fs::write(
        std::env::var_os("FIXTURE_EVIDENCE").unwrap(),
        evidence.to_string(),
    )?;
    registration.await??;
    Ok(())
}
