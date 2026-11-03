//! A plan's `readers` (llm-runner `app_readers`): with a list, only the listed modules,
//! the owner and the compaction provider read the session, and a refresh's senders and
//! readers govern admission from the moment it is accepted.
use super::*;

fn ordered(id: &str, modes: Value) -> Value {
    json!({"send_id": id, "prompt": "from an app", "delivery": modes})
}

async fn reads(f: &Fixture, caller: &Binding) -> Vec<Result<(), String>> {
    let mut out = Vec::new();
    for method in ["session.read", "session.head", "session.history"] {
        out.push(
            f.call(caller, method, json!({}))
                .await
                .map(|_| ())
                .map_err(|e| e.code),
        );
    }
    out
}

fn all_ok(results: &[Result<(), String>]) -> bool {
    results.iter().all(Result::is_ok)
}

fn all_refused(results: &[Result<(), String>]) -> bool {
    results
        .iter()
        .all(|r| r.as_ref().err().map(String::as_str) == Some("scope_owner_mismatch"))
}

/// With `readers`, a listed module reads, while an unlisted one, a plan sender that isn't
/// listed and Thalamus's own app reader are refused before any work. A reader may not
/// send.
#[tokio::test]
async fn readers_restrict_session_reads_to_listed_modules() {
    let f = fixture();
    let mut first = send("hello", "first");
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module": "magic-context"}]);
    plan["readers"] = json!(["occipital"]);
    first["plan"] = plan;
    f.call(&owner(), "session.send", first).await.unwrap();
    assert!(all_ok(&reads(&f, &owner()).await));
    assert!(all_ok(&reads(&f, &binding_as("occipital")).await));
    assert!(all_refused(&reads(&f, &binding_as("aft")).await));
    assert!(
        all_refused(&reads(&f, &binding_as("magic-context")).await),
        "a sender reads only when listed"
    );
    assert!(
        all_refused(&reads(&f, &binding_as(crate::MODULE_ID)).await),
        "Thalamus's own reader reads only when listed"
    );
    let refused = f
        .call(
            &binding_as("occipital"),
            "session.send",
            ordered("app-1", json!(["steer"])),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "scope_owner_mismatch");
    // A media read is admitted exactly as a read of the session: the listed reader
    // gets past admission to the digest check, an unlisted module doesn't.
    let probe = json!({"sha256": "0".repeat(64), "offset": 0, "length": 0});
    for (caller, code) in [
        ("occipital", "unknown_media"),
        ("aft", "scope_owner_mismatch"),
    ] {
        let refused = f
            .call(&binding_as(caller), "session.media_read", probe.clone())
            .await
            .unwrap_err();
        assert_eq!(refused.code, code, "{caller}");
    }
}

/// Without `readers`, the runner's own admission stands: its app reader reads, and a
/// plan sender reads the head.
#[tokio::test]
async fn without_readers_admission_is_unchanged() {
    let f = fixture();
    let mut first = send("hello", "first");
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module": "magic-context"}]);
    first["plan"] = plan;
    f.call(&owner(), "session.send", first).await.unwrap();
    assert!(all_ok(&reads(&f, &binding_as(crate::MODULE_ID)).await));
    f.call(&binding_as("magic-context"), "session.head", json!({}))
        .await
        .unwrap();
    assert!(all_refused(&reads(&f, &binding_as("occipital")).await));
}

/// A malformed `readers` is refused by name, with nothing written.
#[tokio::test]
async fn malformed_readers_are_refused_by_name() {
    let f = fixture();
    let before = f.sessions_written();
    for readers in [
        json!(null),
        json!("occipital"),
        json!([1]),
        json!(["a", "a"]),
    ] {
        let mut first = send("hello", "first");
        let mut plan = worker_plan();
        plan["readers"] = readers;
        first["plan"] = plan;
        let refused = f.call(&owner(), "session.send", first).await.unwrap_err();
        assert_eq!(refused.code, "invalid_params");
        assert_eq!(refused.detail.unwrap()["field"], "plan.readers");
        assert_eq!(f.sessions_written(), before);
    }
}

/// A refresh's senders and readers govern admission once it is accepted, though the
/// rest of the plan waits for its rung.
#[tokio::test]
async fn a_deferred_refresh_names_its_senders_and_readers_at_acceptance() {
    let f = fixture();
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "answer", None);
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let refused = f
        .call(
            &binding_as("occipital"),
            "session.send",
            ordered("app-1", json!(["steer"])),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "scope_owner_mismatch");
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module": "occipital"}]);
    plan["readers"] = json!(["occipital"]);
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": plan, "policy": "on_prefix_rebuild", "generation": 1}),
        )
        .await
        .unwrap();
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    let baseline = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(
        baseline["baseline"]["applied_generation"], 0,
        "the change is still pending"
    );
    f.call(
        &binding_as("occipital"),
        "session.send",
        ordered("app-1", json!(["steer"])),
    )
    .await
    .unwrap();
    assert!(all_ok(&reads(&f, &binding_as("occipital")).await));
    assert!(all_refused(&reads(&f, &binding_as(crate::MODULE_ID)).await));
}
