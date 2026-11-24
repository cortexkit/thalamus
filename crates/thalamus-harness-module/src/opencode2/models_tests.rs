use super::prompt_tests::{host, server, Server};
use super::*;
use crate::runner::host::{Host, ModelsUnknown};

const FOLDER: &str = "/project with spaces";
const MODEL: &str = "claude-test";
const PROVIDER: &str = "anthropic";

fn host_for_catalog(root: &std::path::Path, server: &Server) -> Opencode2Host {
    let host = host(root, false);
    std::fs::create_dir_all(&host.state_dir).unwrap();
    std::fs::write(
        host.state_dir.join("opencode.json"),
        json!({"plugin":["file:///bridge", "file:///auth%20plugin"]}).to_string(),
    )
    .unwrap();
    let client = server.client.clone();
    assert!(host
        .seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .is_ok());
    host
}

fn model() -> OpenModel {
    OpenModel {
        provider: PROVIDER.into(),
        id: MODEL.into(),
    }
}

fn bridge() -> Value {
    json!({"id":"thalamus", "source":{"type":"local","path":"/bridge"},
        "state":{"status":"active"}})
}

fn settled_plugins() -> Value {
    // A plugin that failed before declaring an id is still accounted for by its path.
    json!({"data":[bridge(), {"source":{"type":"local","path":"/auth plugin"},
        "state":{"status":"failed", "error":"disabled", "ref":"err_test"}}]})
}

fn catalog(provider: &str, id: &str) -> Value {
    json!({"data":[{"providerID":provider,"id":id,"limit":{"context":200000,"output":32000}}]})
}

fn requests(server: &Server) -> Vec<&'static str> {
    server
        .asked
        .lock()
        .unwrap()
        .iter()
        .map(|request| {
            let path = request
                .strip_prefix("GET ")
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap();
            let (route, query) = path.split_once('?').unwrap();
            assert_eq!(query, "location[directory]=%2Fproject%20with%20spaces");
            match route {
                "/api/plugin" => "plugin",
                "/api/model" => "model",
                _ => panic!("unexpected request: {request}"),
            }
        })
        .collect()
}

/// A failed catalog read is tried once more, so a transient error does not hide a model.
#[tokio::test]
async fn a_model_list_that_fails_once_is_read_on_the_second_try() {
    let root = tempfile::tempdir().unwrap();
    let server = server(vec![
        (200, settled_plugins()),
        (503, Value::Null),
        (200, settled_plugins()),
        (200, catalog(PROVIDER, MODEL)),
    ])
    .await;
    let host = host_for_catalog(root.path(), &server);
    let route = host
        .model_route(&model(), FOLDER)
        .await
        .expect("the second model read succeeded");
    assert_eq!(route.as_deref(), Some("anthropic.messages"));
    assert_eq!(requests(&server), ["plugin", "model", "plugin", "model"]);
}

#[tokio::test]
async fn a_cold_model_catalog_waits_for_every_plugin_and_the_requested_provider() {
    let root = tempfile::tempdir().unwrap();
    let server = server(vec![
        (200, json!({"data":[]})),
        (200, json!({"data":[bridge()]})),
        (200, settled_plugins()),
        (200, json!({"data":[]})),
        (200, settled_plugins()),
        (200, catalog("built-in", "fallback")),
        (200, settled_plugins()),
        (200, catalog(PROVIDER, MODEL)),
    ])
    .await;
    let host = host_for_catalog(root.path(), &server);
    let route = host
        .model_route(&model(), FOLDER)
        .await
        .expect("the requested provider became ready");
    assert_eq!(route.as_deref(), Some("anthropic.messages"));
    assert_eq!(
        requests(&server),
        ["plugin", "plugin", "plugin", "model", "plugin", "model", "plugin", "model"]
    );
}

#[tokio::test]
async fn a_settled_catalog_can_refuse_an_unlisted_model_of_a_registered_provider() {
    let root = tempfile::tempdir().unwrap();
    let server = server(vec![
        (200, settled_plugins()),
        (200, catalog(PROVIDER, "different")),
    ])
    .await;
    let host = host_for_catalog(root.path(), &server);
    assert_eq!(host.model_route(&model(), FOLDER).await.unwrap(), None);
    assert_eq!(requests(&server), ["plugin", "model"]);
}

#[tokio::test]
async fn a_provider_that_never_registers_leaves_the_model_unknown() {
    let root = tempfile::tempdir().unwrap();
    let answers = std::iter::repeat_with(|| {
        [
            (200, settled_plugins()),
            (200, catalog("built-in", "fallback")),
        ]
    })
    .take(8)
    .flatten()
    .collect();
    let server = server(answers).await;
    let host = host_for_catalog(root.path(), &server);
    // Observe a retry before advancing time to expire the readiness budget.
    let model = model();
    let mut route = std::pin::pin!(host.model_route(&model, FOLDER));
    let expiring = std::cell::Cell::new(false);
    let expire = async {
        while requests(&server).len() < 4 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        tokio::time::pause();
        expiring.set(true);
        tokio::time::advance(thalamus_harness_opencode::v2::MODEL_READ_BUDGET).await;
    };
    let route = tokio::select! {
        answer = &mut route => {
            assert!(expiring.get(), "the reply did not wait for readiness: {answer:?}");
            answer
        }
        () = expire => route.await,
    };
    assert!(matches!(route, Err(ModelsUnknown)), "{route:?}");
}
