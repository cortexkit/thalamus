use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_plugin_loader_launches_the_fixed_entry_and_runs_a_turn() {
    let rig = rig().await;
    let version = rig.data.join(format!("pi-extension-{}", rig.commit));
    let loader = rig.data.join("pi-loader");
    std::fs::create_dir(&loader).unwrap();
    let source = format!("export default async function(pi) {{ const entry = {}; const version = await import(entry); return version.default(pi); }}\n", serde_json::to_string(&version.join("index.ts")).unwrap());
    std::fs::write(loader.join("index.ts"), source).unwrap();
    let health = crate::health::Health::default();
    rig.f.endpoint.configure_loader(&loader, &version, &health);
    let mut settings = rig.settings(open_tests::host(&rig.f));
    settings.hosted.loader = Some(loader.clone());
    let hosted = start_with(settings);
    until("the loader's Pi head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let record = crate::holder::record::read_record(&crate::holder::record::record_path(
        &crate::holder::holders_dir(&rig.data),
        "pi-demo",
    ))
    .unwrap()
    .unwrap();
    assert_eq!(
        record.plugin.digest,
        crate::holder::digest::content_digest(&loader).unwrap()
    );
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(&runner, &core, &json!({"send_id":"loader-first", "prompt":"PI_LOADER_TURN", "model":{"provider":"probe", "model":"probe"}})).await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    stored(&rig.session_file, "PI_LOADER_TURN", &rig.stderr).await;
    hosted.shutdown().await;
}
