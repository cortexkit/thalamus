/// An instance attaches above every generation its holders took, even when its lease's
/// epoch is lower (a lease file lost), and at its epoch when that is higher.
#[test]
fn an_instance_attaches_above_every_holders_generation_and_its_lease_epoch() {
    let root = tempfile::tempdir().unwrap();
    assert_eq!(super::attach_generation(root.path(), 5), 5);
    let dir = thalamus_holder::holders_dir(root.path());
    thalamus_holder::record::private_dir(&dir).unwrap();
    let identity = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    for (host, highest) in [("opencode2", 7u64), ("pi-demo", 3)] {
        let record: thalamus_holder::record::HolderRecord = serde_json::from_value(serde_json::json!({
            "version": 1, "host_id": host,
            "holder": {"identity": identity, "exe_digest": "image", "protocol": "thalamus-holder/1"},
            "control_endpoint": "127.0.0.1:1", "pin": "pinned-image",
            "launch_digest": "launch", "plugin": {"digest": "plugin"},
            "highest_generation": highest,
        }))
        .unwrap();
        thalamus_holder::record::write_record(
            &thalamus_holder::record::record_path(&dir, host),
            &record,
        )
        .unwrap();
    }
    std::fs::write(dir.join("unreadable.json"), "not a record").unwrap();
    assert_eq!(super::attach_generation(root.path(), 5), 8);
    assert_eq!(super::attach_generation(root.path(), 20), 20);
}
