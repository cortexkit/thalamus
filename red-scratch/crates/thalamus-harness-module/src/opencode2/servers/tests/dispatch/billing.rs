use super::*;
use std::{fs, path::Path};

pub(super) fn roots(root: &Path) -> Value {
    serde_json::from_slice(&fs::read(root.join("opencode-sessions/roots.json")).unwrap()).unwrap()
}

fn store_suffix(role: ServerRole) -> PathBuf {
    Path::new(role.handle_id()).join("data/opencode")
}

pub(super) fn entry(roots: &Value, role: ServerRole) -> &Value {
    roots["roots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| {
            entry["kind"] == "shared"
                && Path::new(entry["path"].as_str().unwrap()).ends_with(store_suffix(role))
        })
        .unwrap_or(&Value::Null)
}

pub(super) fn item<'a>(entry: &'a Value, native: &str) -> &'a Value {
    entry["sessions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|item| item["session"] == native)
        .unwrap_or(&Value::Null)
}

#[tokio::test]
async fn worker_item_is_published_between_native_creation_and_first_prompt() {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let binding = binding(&rig, "bill-then-send", ScopeKind::Worker);
    let reference = binding.session_ref().unwrap();
    let _heads = serve(&rig.host, MODEL).await;
    let worker = rig.workers();
    let (created, mut at_create) = tokio::sync::mpsc::unbounded_channel();
    let (prompted, mut at_prompt) = tokio::sync::mpsc::unbounded_channel();
    let root = rig.root.clone();
    let mut exists = false;
    let _workers = serve_answering(worker, MODEL, move |request| {
        let path = request.split_ascii_whitespace().nth(1).unwrap();
        if request.starts_with("GET ") && path.starts_with("/api/session/ses_") && !exists {
            return Some((404, Value::Null));
        }
        if request == "POST /api/session HTTP/1.1" {
            created.send(roots(&root)).unwrap();
            exists = true;
        } else if request.starts_with("POST ") && path.ends_with("/prompt") {
            prompted.send(roots(&root)).unwrap();
        }
        None
    })
    .await;
    worker.runner.set(Arc::downgrade(&rig.runner)).ok().unwrap();
    rig.runner.enable_billing(&rig.root, None).unwrap();
    send(&rig, &binding, "bill-then-send", true).await.unwrap();
    assert!(entry(&at_create.try_recv().unwrap(), ServerRole::Workers).is_null());
    let at_prompt = at_prompt
        .try_recv()
        .expect("the first prompt reached the workers server");
    let record = assert_server(&rig, &binding, worker);
    let native = &record.host.unwrap().native_id.0;
    assert_eq!(
        item(entry(&at_prompt, ServerRole::Workers), native),
        &json!({
            "session": native, "session_ref": reference, "owner_principal": "prefrontal-core",
            "state": "active", "done_at_ms": null,
        })
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_symlinked_workers_store_holds_only_workers_until_repair() {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let heads = serve(&rig.host, MODEL).await;
    let workers = serve(rig.workers(), MODEL).await;
    let _worker_endpoint = Publication::new(rig.workers(), &workers);
    rig.workers()
        .runner
        .set(Arc::downgrade(&rig.runner))
        .ok()
        .unwrap();
    rig.runner.enable_billing(&rig.root, None).unwrap();

    let earlier = binding(&rig, "earlier-worker", ScopeKind::Worker);
    send(&rig, &earlier, "earlier", true).await.unwrap();
    assert!(!entry(&roots(&rig.root), ServerRole::Workers).is_null());
    assert!(rig.runner.billing_health_reason().is_none());
    let path = rig.root.join(store_suffix(ServerRole::Workers));
    let moved = path.with_file_name("moved");
    fs::rename(&path, &moved).unwrap();
    std::os::unix::fs::symlink(&moved, &path).unwrap();

    let head = binding(&rig, "unblocked-head", ScopeKind::Head);
    send(&rig, &head, "head", true).await.unwrap();
    let head_native = assert_server(&rig, &head, &rig.host)
        .host
        .unwrap()
        .native_id
        .0;
    assert!(hit(&asked(&heads), "POST", &head_native, "/prompt"));
    let degraded = roots(&rig.root);
    assert!(entry(&degraded, ServerRole::Workers).is_null());
    assert_eq!(
        item(entry(&degraded, ServerRole::Heads), &head_native)["state"],
        "active"
    );
    assert_eq!(
        rig.runner.billing_health_reason().as_deref(),
        Some(
            format!(
                "OpenCode 2 workers billing store is unavailable: {}",
                path.display()
            )
            .as_str()
        )
    );

    let worker = binding(&rig, "held-worker", ScopeKind::Worker);
    let reference = worker.session_ref().unwrap();
    send(&rig, &worker, "held", true).await.unwrap();
    let worker_native = assert_server(&rig, &worker, rig.workers())
        .host
        .unwrap()
        .native_id
        .0;
    assert!(!hit(&asked(&workers), "POST", &worker_native, "/prompt"));
    assert_eq!(roots(&rig.root), degraded);

    fs::remove_file(&path).unwrap();
    fs::rename(&moved, &path).unwrap();
    rig.runner.observe_for_test(&reference).await;
    assert!(hit(&asked(&workers), "POST", &worker_native, "/prompt"));
    assert_eq!(
        item(
            entry(&roots(&rig.root), ServerRole::Workers),
            &worker_native
        )["session_ref"],
        reference
    );
    assert!(rig.runner.billing_health_reason().is_none());
}
