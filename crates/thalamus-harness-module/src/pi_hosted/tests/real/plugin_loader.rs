use super::*;
use crate::tests::loader_versions::{request_bodies, Versions};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_hosted_pi_deployment_turn_with_placed_and_bundled_extensions() {
    for placed in [true, false] {
        let rig = rig_with_commit("012345678".into()).await;
        if !placed {
            std::fs::remove_file(rig.data.join("pi-extension-012345678")).unwrap();
        }
        let settings = rig.settings(open_tests::host(&rig.f));
        let hosted = start_with(settings);
        until("the Pi head to attach", 60, &rig.stderr, || {
            open_tests::attached(&rig.f, &rig.session)
        })
        .await;
        let runner = open_tests::runner(&rig.f);
        let core = rig.core();
        rig.adopt(&runner, false).await;
        let turn = open_tests::went_out(
            &runner,
            &core,
            &json!({"send_id":"deployment-first",
            "prompt":"PI_DEPLOYMENT_TURN", "model":{"provider":"probe", "model":"probe"}}),
        )
        .await;
        let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
        assert_eq!(status["state"], "completed", "placed={placed}: {status}");
        if !placed {
            assert!(crate::runtime_trees::RuntimeTree::Pi
                .folder(&rig.data)
                .join("index.ts")
                .is_file());
        }
        hosted.shutdown().await;
    }
}

struct RealLoader {
    rig: Rig,
    versions: Versions,
    health: std::sync::Arc<crate::health::Health>,
}

impl RealLoader {
    async fn new(forks: bool) -> (Self, Hosted) {
        let rig = rig().await;
        if forks {
            use std::os::unix::fs::PermissionsExt;
            // The extension saves fork requests beside the journal and requires an
            // owner-only journal folder.
            let folder = rig.session_file.parent().unwrap();
            std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let versions = Versions::new("pi-extension");
        let health = std::sync::Arc::new(crate::health::Health::default());
        let this = Self {
            rig,
            versions,
            health,
        };
        let hosted = this.start(&this.versions.a, "a").await;
        let runner = open_tests::runner(&this.rig.f);
        this.rig.adopt(&runner, false).await;
        if forks {
            open_tests::allow_head_forks(&this.rig.f, &this.rig.reference(), "prefrontal-core");
        }
        (this, hosted)
    }

    async fn start(&self, version: &Path, tag: &str) -> Hosted {
        std::os::unix::fs::symlink(version, self.rig.data.join(format!("pi-extension-{tag}")))
            .unwrap();
        let loader = TestLoader {
            folder: self.versions.loader.clone(),
            version: version.to_owned(),
            health: self.health.clone(),
        };
        let mut settings = self.rig.settings_for_loader(
            open_tests::host(&self.rig.f),
            &self.rig.f.endpoint,
            Some(&loader),
        );
        settings.commit = Some(tag.into());
        let hosted = start_with(settings);
        until(
            "the real loader's head to attach",
            60,
            &self.rig.stderr,
            || open_tests::attached(&self.rig.f, &self.rig.session),
        )
        .await;
        hosted
    }

    async fn restart(&mut self, hosted: Hosted, version: &Path, tag: &str) -> Hosted {
        self.rig.go_away(hosted).await;
        self.health = std::sync::Arc::new(crate::health::Health::default());
        let host = open_tests::host(&self.rig.f);
        crate::pi_hosted::recovering(&self.rig.data, &host);
        tokio::spawn(open_tests::runner(&self.rig.f).background_recovery());
        self.rig
            .generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.start(version, tag).await
    }

    async fn turn(&self, id: &str) {
        let runner = open_tests::runner(&self.rig.f);
        let core = self.rig.core();
        let turn = open_tests::went_out(&runner, &core, &json!({"send_id":id,
            "prompt":format!("PI_REAL_LOADER {id}"), "model":{"provider":"probe", "model":"probe"}})).await;
        let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
        assert_eq!(status["state"], "completed", "{status}");
        assert!(status["reason"].is_null(), "{status}");
    }

    fn report(&self, version: &Path) -> Value {
        let health = self.health.report().2;
        let reports = &health["components"]["plugin_loaders"]["reports"];
        let row = reports
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["loader"] == "pi-loader/1")
            .unwrap_or_else(|| panic!("no real Pi loader report: {health}"))
            .clone();
        assert_eq!(row["version"], Versions::digest(version), "{health}");
        row
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; real loader"]
async fn real_hosted_pi_real_loader_switch_at_run_start_preserves_requests() {
    let (mut switched, hosted) = RealLoader::new(false).await;
    switched.turn("one").await;
    switched.report(&switched.versions.a);
    let pid = running_pid(&switched.rig.data).unwrap();
    let identity = read_identity(pid).unwrap().unwrap();
    let b = switched.versions.b.clone();
    let hosted = switched.restart(hosted, &b, "b").await;
    switched.turn("two").await;
    assert_eq!(running_pid(&switched.rig.data), Some(pid));
    assert_eq!(read_identity(pid).unwrap(), Some(identity));
    switched.report(&b);
    let changed = request_bodies(switched.rig.mock.1);
    let (control, control_hosted) = RealLoader::new(false).await;
    control.turn("one").await;
    control.turn("two").await;
    let unchanged = request_bodies(control.rig.mock.1);
    // The rig makes FIRST_CONTACT while creating its session, before hosting it.
    assert_eq!(changed.len(), 3, "{changed:?}");
    assert_eq!(unchanged.len(), 3, "{unchanged:?}");
    assert_eq!(
        changed[2].as_bytes(),
        unchanged[2].as_bytes(),
        "second run changed"
    );
    hosted.shutdown().await;
    control_hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; real loader"]
async fn real_hosted_pi_real_loader_broken_version_keeps_a() {
    let (mut loader, hosted) = RealLoader::new(false).await;
    loader.turn("before").await;
    let pid = running_pid(&loader.rig.data).unwrap();
    let c = loader.versions.broken.clone();
    let hosted = loader.restart(hosted, &c, "c").await;
    for id in ["after", "retry"] {
        loader.turn(id).await;
        let row = loader.report(&loader.versions.a);
        assert_eq!(row["failed"], json!([Versions::digest(&c)]), "{row}");
        loader.versions.assert_imported_once();
    }
    assert_eq!(running_pid(&loader.rig.data), Some(pid));
    hosted.shutdown().await;
}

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
    let record = thalamus_holder::record::read_record(&thalamus_holder::record::record_path(
        &thalamus_holder::holders_dir(&rig.data),
        "pi-demo",
    ))
    .unwrap()
    .unwrap();
    assert_eq!(
        record.plugin.digest,
        crate::holder_launch::digest::content_digest(&loader).unwrap()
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN, Node and python3; real loader"]
async fn real_hosted_pi_real_loader_fork_after_switch() {
    let (mut loader, hosted) = RealLoader::new(true).await;
    loader.turn("before-fork-switch").await;
    let b = loader.versions.b.clone();
    let hosted = loader.restart(hosted, &b, "b").await;
    loader.turn("after-fork-switch").await;
    loader.report(&b);
    let runner = open_tests::runner(&loader.rig.f);
    let core = loader.rig.core();
    let prepared = open_tests::call_as(
        &runner,
        &core,
        cortexkit_role_llm_runner::ops::SESSION_FORK_PREPARE,
        json!({}),
    )
    .await
    .unwrap();
    let params = json!({"fork_id":prepared["fork_id"], "ask_id":"after-switch",
        "question":"PI_REAL_LOADER_FORK_QUESTION"});
    let answer = tokio::time::timeout(
        Duration::from_secs(60),
        open_tests::call_as(
            &runner,
            &core,
            cortexkit_role_llm_runner::ops::SESSION_FORK_ASK,
            params.clone(),
        ),
    )
    .await
    .unwrap();
    let answer = match answer {
        Ok(answer) => {
            eprintln!("Pi fork after real loader switch: answered immediately");
            answer
        }
        Err(refusal) => {
            assert_eq!(refusal.code, "fork_base_unavailable", "{refusal:?}");
            eprintln!(
                "Pi fork after real loader switch: fork_base_unavailable until next head run"
            );
            loader.turn("refresh-fork-base").await;
            tokio::time::timeout(
                Duration::from_secs(60),
                open_tests::call_as(
                    &runner,
                    &core,
                    cortexkit_role_llm_runner::ops::SESSION_FORK_ASK,
                    params,
                ),
            )
            .await
            .unwrap()
            .unwrap()
        }
    };
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    assert_eq!(answer["answer"], "PROBE_DONE", "{answer}");
    hosted.shutdown().await;
}
