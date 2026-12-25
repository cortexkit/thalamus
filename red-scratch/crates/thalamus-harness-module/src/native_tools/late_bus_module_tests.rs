use serde_json::json;

#[tokio::test]
async fn late_bus_health_counts_events_even_without_a_route_and_logs_first_reader_once() {
    let log = crate::native_tools::test_log::Log::default();
    let _guard = log.enter();
    let root = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&root.path().join("ledger.db"));
    assert!(!crate::native_tools::read_late_event(&ledger, "aft").await);
    assert!(!crate::native_tools::read_late_event(&ledger, "aft").await);
    let health = crate::health::Health::default();
    health.late_results(&ledger);
    let component = health.report().2["components"]["late_results"].clone();
    assert_eq!(
        component,
        json!({"providers":{"aft":{"events":2,"reads":0}}, "reader":{"failures":0,"reason":null}})
    );
    assert_eq!(
        log.events("a provider's late-results stream reader first ran")
            .len(),
        1
    );
    if let Some(path) = std::env::var_os("THALAMUS_RECORD_DIR") {
        std::fs::create_dir_all(&path).unwrap();
        let bytes = format!("{}\n", serde_json::to_string_pretty(&component).unwrap());
        std::fs::write(std::path::Path::new(&path).join("health.json"), bytes).unwrap();
    }
}
