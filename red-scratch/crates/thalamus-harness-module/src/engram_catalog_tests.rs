/// The failure has to be readable from health, not only from a log line nobody may
/// have enabled, and it must not turn a serving module into a degraded one.
#[test]
fn failed_write_is_reported_without_degrading_health() {
    let health = crate::health::Health::default();
    health.storage(None);
    health.connected(true);
    health.engram_catalog(Some(
        "engram_catalog_write_failed: permission_denied".into(),
    ));
    let (status, detail, metrics) = health.report();
    assert_eq!(
        metrics["components"]["engram_catalog"]["reason"],
        "engram_catalog_write_failed: permission_denied"
    );
    // Serving is unaffected, so supervision must not see a failure to restart over.
    assert_eq!(status, subc_protocol::session::HealthStatus::Ok);
    assert_eq!(detail, None);
}
