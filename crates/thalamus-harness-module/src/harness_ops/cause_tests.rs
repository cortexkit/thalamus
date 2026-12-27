use super::*;
use crate::{
    causes::{HarnessCause, Thing},
    harness_install::InstallError,
    health::Health,
    runner::causes::with_causes_for_test,
    wire::{health_answer_for_test, start_hold::VaultWait},
};
use std::path::Path;

const INSTALL: &[u8] = br#"{"harness":"claude-code"}"#;

fn healthy() -> Arc<Health> {
    let health = Arc::new(Health::default());
    health.storage(None);
    health.connected(true);
    health
}

fn assert_cause(causes: &Value, code: &str, values: Value) {
    assert_eq!(causes.as_array().unwrap().len(), 1, "{causes}");
    let actual = &causes[0];
    assert_eq!(actual["module"], "thalamus-harness", "{actual}");
    assert_eq!(actual["code"], code, "{actual}");
    assert_eq!(actual["values"], values, "{actual}");
}

fn program() -> Value {
    json!({"program":{"id":"claude-code"}})
}

fn strip_causes(mut value: Value) -> Value {
    let object = value.as_object_mut().unwrap();
    object.remove("causes");
    if let Some(detail) = object.get_mut("detail").and_then(Value::as_object_mut) {
        detail.remove("causes");
        if detail.is_empty() {
            object.remove("detail");
        }
    }
    value
}

async fn health_case(health: &Arc<Health>, code: &str, values: Value) -> Value {
    async fn stable(health: &Arc<Health>) -> Value {
        let mut report = health_answer_for_test(health).await;
        // Other tests in the same process can update these global counters.
        report["metrics"]
            .as_object_mut()
            .unwrap()
            .remove("host_orphans");
        report
    }
    let off = stable(health).await;
    assert!(off.get("causes").is_none());
    let on = with_causes_for_test(stable(health)).await;
    assert_cause(&on["causes"], code, values);
    assert_eq!(strip_causes(on.clone()), off);
    on
}

async fn status_case(rig: &Rig, code: &str) -> Value {
    async fn claude(reader: &StatusReader) -> Value {
        let rows = reader.status(b"{}").await.unwrap().result.harnesses;
        serde_json::to_value(&rows[0]).unwrap()
    }
    let before = claude(&rig.reader).await;
    assert!(before.get("causes").is_none());
    let after = with_causes_for_test(claude(&rig.reader)).await;
    assert_cause(&after["causes"], code, program());
    assert_eq!(strip_causes(after.clone()), before);
    after
}

async fn refuse_install(rig: &Rig) -> Value {
    let refused = rig.reader.install(INSTALL).await.unwrap_err();
    serde_json::to_value(refused).unwrap()
}

#[tokio::test]
async fn health_and_program_causes_preserve_the_old_wire_bodies() {
    let health = healthy();
    assert!(with_causes_for_test(health_answer_for_test(&health))
        .await
        .get("causes")
        .is_none());
    health.host_for(
        "claude-code:fixture",
        Some("a fixture program is starting".into()),
        HarnessCause::ProgramNotReady {
            program: Some(Thing("claude-code")),
        },
    );
    health.daemon_features(vec!["fixture.operation"]);
    let service = health_case(&health, "service_too_old", Value::Null).await;
    assert_eq!(service["detail"], "missing daemon ops: fixture.operation");
    assert_eq!(
        service["summary"],
        "The daemon doesn't support all the operations the runner needs"
    );
    health.daemon_features(Vec::new());
    let host = health_case(&health, "program_not_ready", program()).await;
    assert_eq!(host["detail"], "a fixture program is starting");
    assert_eq!(host["summary"], "Claude Code isn't ready");

    let rig = Rig::for_wire(None);
    rig.store()
        .fail(CLAUDE, "failure from /home/private/fixture");
    let failed = with_causes_for_test(rig.reader.status(b"{}"))
        .await
        .unwrap();
    let row = serde_json::to_value(&failed.result.harnesses[0]).unwrap();
    assert_eq!(row["state"], "failed");
    assert!(row.get("causes").is_none());
    let bad = with_causes_for_test(rig.reader.install(br#"{"harness":"typo"}"#))
        .await
        .unwrap_err();
    assert_eq!(bad.code, "invalid_params");
    assert!(bad.detail.is_none());
}

#[tokio::test]
async fn program_causes_keep_a_refusal_distinct_from_a_status_setting() {
    let rig = Rig::for_wire(None);
    rig.reader.set_switched_off(vec![Harness::ClaudeCode]);
    let before = rig.reader.status(b"{}").await.unwrap();
    let after = with_causes_for_test(rig.reader.status(b"{}"))
        .await
        .unwrap();
    let off = serde_json::to_value(&before.result.harnesses[0]).unwrap();
    let on = serde_json::to_value(&after.result.harnesses[0]).unwrap();
    assert_eq!(on["state"], "not_installed");
    assert_eq!(on["switched_off"], true);
    assert_cause(&on["causes"], "program_switched_off", program());
    assert_eq!(strip_causes(on), off);

    let ready = rig.script("explicit/old", "echo '2.1.1 (Claude Code)'");
    rig.config(json!({"format":2,"claude_code":{"executable":ready,"version":"2.1.1"}}));
    let refused = with_causes_for_test(refuse_install(&rig)).await;
    assert_eq!(refused["code"], "harness_broken");
    assert_cause(
        &refused["detail"]["causes"],
        "program_too_old",
        json!({
            "program":{"id":"claude-code"},"version":"2.1.1","needed":"2.1.330"
        }),
    );
    assert_eq!(strip_causes(refused), refuse_install(&rig).await);
}

const CLAUDE: DiscoverableHarness = DiscoverableHarness::ClaudeCode;

#[tokio::test]
async fn record_thalamus_health_and_program_causes() {
    use std::collections::BTreeMap;
    let mut samples = BTreeMap::new();
    let health = healthy();
    health.settings(
        Some("NoApprovedConfig: no approved settings on this computer; running on the built-in defaults until they are approved".into()),
        "Settings aren't approved; the runner is using defaults",
        vec![],
        Some(HarnessCause::SettingsNotApproved),
    );
    samples.insert(
        "settings-not-approved.health",
        health_case(&health, "settings_not_approved", Value::Null).await,
    );

    let health = healthy();
    crate::wire::settings_health_for_test(&health);
    samples.insert(
        "setting-unusable.health",
        health_case(
            &health,
            "setting_unusable",
            json!({"setting":"/pi/enabeld", "effect":"not_started"}),
        )
        .await,
    );

    let health = healthy();
    let serving = watch::Sender::new(crate::wire::Serving::Starting);
    let _vault = VaultWait::new(&health, &serving);
    samples.insert(
        "vault-not-answering.health",
        health_case(&health, "vault_not_answering", Value::Null).await,
    );
    health.preflight_passed();
    health.daemon_features(vec!["fixture.operation"]);
    samples.insert(
        "service-too-old.health",
        health_case(&health, "service_too_old", Value::Null).await,
    );
    health.daemon_features(Vec::new());
    health.host_for(
        "claude-code:fixture",
        Some("a fixture program is starting".into()),
        HarnessCause::ProgramNotReady {
            program: Some(Thing("claude-code")),
        },
    );
    samples.insert(
        "program-not-ready.health",
        health_case(&health, "program_not_ready", program()).await,
    );
    health.host_for(
        "claude-code:fixture",
        None,
        HarnessCause::ProgramNotReady { program: None },
    );
    health.connected(false);
    samples.insert(
        "service-not-connected.health",
        health_case(&health, "service_not_connected", Value::Null).await,
    );

    let rig = Rig::for_wire(None);
    rig.config(json!({"format":2,"claude_code":{"executable":rig.path("missing-claude"),"version":"2.1.9"}}));
    samples.insert(
        "program-missing.row",
        status_case(&rig, "program_missing").await,
    );

    let rig = Rig::for_wire(None);
    for (sample, cause, reason) in [
        (
            "download-failed.row",
            FailureCause::DownloadFailed,
            "artifact request failed: fixture connection closed",
        ),
        (
            "download-damaged.row",
            FailureCause::ChecksumMismatch,
            "downloaded bytes did not match the listed SHA-256",
        ),
    ] {
        rig.store()
            .fail_job(CLAUDE, InstallError::failed(cause, reason));
        let code = if cause == FailureCause::DownloadFailed {
            "download_failed"
        } else {
            "download_damaged"
        };
        samples.insert(sample, status_case(&rig, code).await);
    }

    let rig = Rig::for_wire(None);
    rig.script("bin/claude.exe", "echo '2.1.9 (Claude Code)'");
    let row = with_causes_for_test(rig.reader.status(b"{}"))
        .await
        .unwrap()
        .result
        .harnesses;
    let known = serde_json::to_value(&row[0]).unwrap();
    assert_cause(
        &known["causes"],
        "program_has_fault",
        json!({"program":{"id":"claude-code"},"version":"2.1.9"}),
    );
    samples.insert("program-has-fault.row", known);

    let rig = Rig::for_wire(None);
    rig.expire_list();
    let old = with_causes_for_test(refuse_install(&rig)).await;
    assert_eq!(old["code"], "list_expired");
    assert_cause(
        &old["detail"]["causes"],
        "version_list_old",
        json!({"since": 2_209_075_200_000u64}),
    );
    samples.insert("version-list-old.refusal", old);

    rig.set_clock("2039-12-05T12:00:00Z".parse().unwrap());
    let clock = with_causes_for_test(refuse_install(&rig)).await;
    assert_eq!(clock["code"], "clock_wrong");
    assert_cause(
        &clock["detail"]["causes"],
        "clock_wrong",
        json!({"shown": 2_206_699_200_000u64}),
    );
    assert_eq!(strip_causes(clock.clone()), refuse_install(&rig).await);
    samples.insert("clock-wrong.refusal", clock);

    rig.selected("echo '2.1.10 (Claude Code)'");
    let pin = rig
        .store()
        .selected(CLAUDE, SelectionMode::Launch)
        .unwrap()
        .unwrap()
        .guard
        .unwrap();
    let refused = with_causes_for_test(rig.reader.remove(INSTALL))
        .await
        .unwrap_err();
    let refused = serde_json::to_value(refused).unwrap();
    assert_eq!(refused["code"], "busy");
    assert_cause(&refused["detail"]["causes"], "program_in_use", program());
    drop(pin);
    samples.insert("program-in-use.refusal", refused);

    let output = std::env::var_os("THALAMUS_HEALTH_CAUSES_VECTOR_OUTPUT");
    let pinned =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/thalamus-causes-health-v1");
    if let Some(output) = &output {
        fs::create_dir(output).unwrap();
    }
    let from = rig.path("");
    for (name, value) in samples {
        let file = format!("{name}.json");
        let mut body = serde_json::to_string_pretty(&value).unwrap() + "\n";
        // Status samples have a synthetic executable path; remove the rig's temporary root.
        if let Some(path) = value["path"].as_str() {
            let root = Path::new(path).parent().unwrap();
            body = body.replace(root.to_str().unwrap(), "/fixture");
        }
        assert!(!body.contains(from.to_str().unwrap()), "{name}: {body}");
        if let Some(output) = &output {
            fs::write(Path::new(output).join(file), body).unwrap();
        } else {
            assert_eq!(
                body,
                fs::read_to_string(pinned.join(file)).unwrap(),
                "{name}"
            );
        }
    }
}
