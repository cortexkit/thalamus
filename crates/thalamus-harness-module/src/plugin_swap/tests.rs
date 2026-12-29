use super::*;
use hyper::StatusCode;

fn configured() -> (tempfile::TempDir, Arc<Reports>) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("index.ts"), "export default {};").unwrap();
    let reports = Reports::configured(Some(dir.path()), dir.path());
    (dir, reports)
}

#[test]
fn plugin_loader_version_is_measured_once_and_off_answers_are_unchanged() {
    let (dir, reports) = configured();
    let reply = reports.answer((StatusCode::OK, json!({"managed":true})));
    let version = reply.1["plugin"]["version"].as_str().unwrap();
    assert!(version.starts_with("sha256:"));
    assert_eq!(
        reply.1["plugin"]["entry"],
        dir.path()
            .join("index.ts")
            .canonicalize()
            .unwrap()
            .to_str()
            .unwrap()
    );
    std::fs::write(dir.path().join("index.ts"), "different").unwrap();
    assert_eq!(
        reports.answer((StatusCode::OK, json!({}))).1["plugin"]["version"],
        version
    );
    let disabled = Reports::configured(None, Path::new("/missing"));
    let old = (StatusCode::OK, json!({"managed":true}));
    assert_eq!(disabled.answer(old.clone()), old);
}

#[test]
fn plugin_loader_recovers_when_its_version_folder_appears() {
    let dir = tempfile::tempdir().unwrap();
    let version = dir.path().join("version");
    let reports = Reports::configured(Some(dir.path()), &version);
    let answer = || reports.answer((StatusCode::OK, json!({"managed":true})));
    assert_eq!(answer().1, json!({"error":"plugin_unavailable"}));
    assert!(reports.health().0[0].contains(version.to_str().unwrap()));

    std::fs::create_dir(&version).unwrap();
    let entry = version.join("index.ts");
    std::fs::write(&entry, "export default {};").unwrap();
    reports.desired.as_ref().unwrap().lock().unwrap().retry_at = Instant::now() + RETRY_DELAY;
    assert_eq!(answer().0, StatusCode::SERVICE_UNAVAILABLE);

    reports.desired.as_ref().unwrap().lock().unwrap().retry_at = Instant::now();
    let (status, body) = answer();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["plugin"]["entry"],
        json!(entry.canonicalize().unwrap())
    );
    assert!(reports.health().0.is_empty());
}

#[test]
fn plugin_loader_reports_accumulate_failures_and_only_old_versions_are_info() {
    let (_dir, reports) = configured();
    reports.hear("/one", &[]);
    assert!(!reports.reported("/one"));
    reports.hear(
        "/one",
        &[
            ("x-thalamus-loader".into(), "starting".into()),
            ("x-thalamus-plugin".into(), "none".into()),
        ],
    );
    assert!(!reports.reported("/one"));
    assert_eq!(reports.health().1[0]["version"], "none");
    reports.hear(
        "/one",
        &[
            ("x-thalamus-loader".into(), "loader-a".into()),
            ("x-thalamus-plugin".into(), "old".into()),
            ("x-thalamus-plugin-failed".into(), "bad, worse".into()),
        ],
    );
    reports.hear(
        "/one",
        &[
            ("x-thalamus-loader".into(), "loader-a".into()),
            ("x-thalamus-plugin".into(), "old".into()),
        ],
    );
    assert!(reports.reported("/one"));
    let (errors, detail) = reports.health();
    assert_eq!(
        errors,
        [
            "/one: plugin version bad failed",
            "/one: plugin version worse failed"
        ]
    );
    assert_eq!(detail[0]["failed"], json!(["bad", "worse"]));
    assert_eq!(detail[0]["loader"], "loader-a");
    assert!(detail[0]["last_heard"].as_u64().unwrap() > 0);
    reports.state.lock().unwrap().started = Instant::now() - Duration::from_secs(3601);
    assert_eq!(reports.health().1[0]["level"], "info");
    reports.reset();
    assert!(!reports.reported("/one"));
    reports.hear(
        "/two",
        &[
            ("x-thalamus-loader".into(), "other".into()),
            ("x-thalamus-plugin".into(), "new".into()),
        ],
    );
    assert_eq!(reports.health().1.as_array().unwrap().len(), 2);
}

#[test]
fn plugin_loader_readiness_rejects_missing_and_failed_duplicates_without_ids() {
    let dir = tempfile::tempdir().unwrap();
    let active_entry = json!({"id":"thalamus", "source":{"type":"local", "path":dir.path()}, "state":{"status":"active"}});
    let failed = json!({"source":{"type":"local", "path":dir.path()}, "state":{"status":"failed", "error":"bad"}});
    assert!(active(
        &json!({"location":{"directory":"/one"}, "data":[active_entry.clone()]}),
        dir.path()
    ));
    assert!(!active(
        &json!({"data":[active_entry.clone(), failed.clone()]}),
        dir.path()
    ));
    assert!(!active(&json!({"data":[failed]}), dir.path()));
    assert!(!active(&json!({"data":[]}), dir.path()));
    assert!(!active(&json!([active_entry]), dir.path()));
}

#[test]
fn plugin_loader_health_degrades_on_failed_version_but_not_an_old_one() {
    let (_dir, reports) = configured();
    let health = crate::health::Health::default();
    health.storage(None);
    health.connected(true);
    health.loader_reports(&reports);
    reports.hear(
        "/one",
        &[
            ("x-thalamus-loader".into(), "loader".into()),
            ("x-thalamus-plugin".into(), "old".into()),
        ],
    );
    reports.state.lock().unwrap().started = Instant::now() - Duration::from_secs(3601);
    assert_eq!(health.report().0, subc_protocol::session::HealthStatus::Ok);
    reports.hear(
        "/one",
        &[
            ("x-thalamus-loader".into(), "loader".into()),
            ("x-thalamus-plugin".into(), "old".into()),
            ("x-thalamus-plugin-failed".into(), "broken".into()),
        ],
    );
    assert_eq!(
        health.report().0,
        subc_protocol::session::HealthStatus::Degraded
    );
    assert!(health.report().1.unwrap().contains("broken"));
}
