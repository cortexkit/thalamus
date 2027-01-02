use super::*;

#[test]
fn failed_sign_ins_degrade_health_until_an_all_good_start() {
    let root = crate::tests::scratch::scratch("sign-in-health");
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Arc::new(Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.join("opencode"),
            plugin: root.join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: Hosts::default(),
        },
        &root,
    ));
    let health = crate::health::Health::default();
    health.storage(None);
    health.connected(true);
    health.opencode2(&host);
    assert_eq!(health.report().0, subc_protocol::session::HealthStatus::Ok);
    let outcome = |plugin: Option<&str>, provider: &str, method: &str, signed_in: bool| {
        launcher::LoginOutcome {
            plugin: plugin.map(str::to_owned),
            provider: provider.into(),
            method: method.into(),
            failure: (!signed_in).then_some(launcher::LoginFailure::Failed),
        }
    };
    *host.login_outcomes.lock().unwrap() = Arc::from([
        outcome(
            Some("antigravity-auth"),
            "google",
            "antigravity-vault",
            false,
        ),
        outcome(Some("openai-auth"), "openai", "vault", false),
        outcome(Some("anthropic-auth"), "anthropic", "vault", true),
        outcome(None, "custom", "headless", false),
    ]);
    let (status, reason, metrics) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Degraded);
    let expected = "auth plugin antigravity-auth failed to sign in (google, antigravity-vault) on the OpenCode 2 server; auth plugin openai-auth failed to sign in (openai, vault) on the OpenCode 2 server; auth plugin (unspecified) failed to sign in (custom, headless) on the OpenCode 2 server";
    assert_eq!(reason.as_deref(), Some(expected));
    assert_eq!(
        health.report_with_cause().1,
        Some(crate::causes::HarnessCause::LoginPartFailed {
            program: crate::causes::Thing("opencode"),
            provider: None,
        })
    );
    assert_eq!(
        metrics["components"]["opencode_sign_in"],
        json!({"ready":false,"reason":expected})
    );
    health.host(
        Some("server restarting".into()),
        Some(crate::causes::HarnessCause::ProgramNotReady { program: None }),
    );
    assert_eq!(health.report().1.as_deref(), Some("server restarting"));
    assert_eq!(
        health.report().2["components"]["opencode_sign_in"]["reason"],
        expected
    );
    health.host(None, None);
    *host.login_outcomes.lock().unwrap() = Arc::from([
        outcome(
            Some("antigravity-auth"),
            "google",
            "antigravity-vault",
            true,
        ),
        outcome(Some("openai-auth"), "openai", "vault", true),
    ]);
    let (status, reason, metrics) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Ok);
    assert_eq!(reason, None);
    assert_eq!(
        metrics["components"]["opencode_sign_in"],
        json!({"ready":true,"reason":null})
    );
    assert!(!host.state_dir.exists(), "health must not start a server");
}

#[test]
fn login_config_keeps_validated_optional_plugin_names() {
    let hosts: Hosts = serde_json::from_value(json!({"logins":[
        {"provider":"google","method":"vault","plugin":"antigravity-auth"},
        {"provider":"custom","method":"headless"}
    ]}))
    .unwrap();
    assert_eq!(hosts.logins[0].plugin.as_deref(), Some("antigravity-auth"));
    assert_eq!(hosts.logins[1].plugin, None);
    assert!(serde_json::from_value::<Hosts>(
        json!({"logins":[{"provider":"a","method":"vault","plugin":"unknown"}]})
    )
    .is_err());
}

#[tokio::test]
async fn adoption_classification_follows_lifecycle_and_not_server_lock_contention() {
    use crate::runner::host::{HeldClassification, Host};
    let root = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&root.path().join("store.db"));
    let host = Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.path().join("opencode"),
            plugin: root.path().join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: Default::default(),
        },
        root.path(),
    );
    assert_eq!(
        host.held_classification("s"),
        HeldClassification::NotClassified
    );
    let mut server = host.server.lock().await;
    host.mark_unknown("holder did not answer".into());
    assert_eq!(host.held_classification("s"), HeldClassification::Unknown);
    assert_eq!(host.unknown().as_deref(), Some("holder did not answer"));
    // A proven absence permits lazy launch, just as an answering attachment does.
    host.mark_known();
    assert_eq!(host.held_classification("s"), HeldClassification::Attached);
    assert_eq!(host.unknown(), None);
    assert!(host.server.try_lock().is_err());
    assert_eq!(
        host.held_classification("another session"),
        HeldClassification::Attached
    );
    host.stop_server(&mut server);
    assert_eq!(
        host.held_classification("s"),
        HeldClassification::NotClassified
    );
    host.mark_known();
    assert_eq!(host.held_classification("s"), HeldClassification::Attached);
    drop(server);
    host.release().await;
    assert_eq!(
        host.held_classification("s"),
        HeldClassification::NotClassified
    );
}

fn row(id: &str, text: &str) -> Value {
    json!({"id": id, "type": "user", "text": text})
}

/// A model is reported unselectable only from a model list the server answered. When
/// the list can't be read (here the server is Unknown, so no client is handed out; a
/// server too busy to answer within the read's budget fails the same way), the answer
/// is that the models are unknown for now, which a send is refused as retryable, not
/// as naming a model the host can't select. A model learned from an earlier read
/// still routes without a read.
#[tokio::test]
async fn a_model_list_that_cant_be_read_leaves_the_model_unknown_not_unselectable() {
    use crate::runner::host::Host;
    let root = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&root.path().join("store.db"));
    let host = Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.path().join("opencode"),
            plugin: root.path().join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: Default::default(),
        },
        root.path(),
    );
    host.mark_unknown("holder did not answer".into());
    let model = OpenModel {
        provider: "anthropic".into(),
        id: "claude-opus-5".into(),
    };
    let route = host.model_route(&model, "/work").await;
    assert!(
        route.is_err(),
        "a model list that couldn't be read answered {:?}, as if the server had listed it or not",
        route.ok()
    );
    host.limits.lock().unwrap().insert(
        ModelInFolder::new("/work", &model.provider, &model.id),
        (200_000, 32_000),
    );
    assert_eq!(
        host.model_route(&model, "/work")
            .await
            .ok()
            .flatten()
            .as_deref(),
        Some("anthropic.messages")
    );
}

/// A dead holder's runs end once, by the one caller that claimed the ending, through the
/// next server, which is reached first and handed to no caller until those runs have
/// ended. A second caller that finds the holder gone meanwhile waits for that ending
/// rather than ending the runs again: a second, late ending would end the runs begun on
/// the next server, since ending a held host's runs ends every live OpenCode 2 run.
#[tokio::test]
async fn a_dead_holders_runs_end_once_and_spare_the_next_servers_runs() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    let root = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&root.path().join("store.db"));
    let host = Arc::new(Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.path().join("opencode"),
            plugin: root.path().join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: Default::default(),
        },
        root.path(),
    ));
    // The server's holder record names a holder that has exited: Gone.
    let mut exited = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let identity = thalamus_harness::process_identity::read_identity(exited.id())
        .unwrap()
        .unwrap();
    exited.kill().unwrap();
    exited.wait().unwrap();
    let record = thalamus_holder::record::HolderRecord {
        version: thalamus_holder::record::RECORD_VERSION,
        host_id: held::HOST_ID.into(),
        holder: thalamus_holder::record::HolderEntry {
            identity,
            exe_digest: "sha256:aa".into(),
            protocol: thalamus_holder::protocol::HOLDER_PROTOCOL.into(),
        },
        keeper: None,
        host: None,
        control_endpoint: "127.0.0.1:1".into(),
        launch_digest: String::new(),
        digest_algorithm: None,
        relay_provisioned: false,
        plugin: thalamus_holder::record::PluginEntry::default(),
        highest_generation: 0,
        instance: None,
        pi: None,
        pin: "/proc/self/exe".into(),
        stopped: false,
        exit_reason: None,
        exit_status: None,
    };
    std::fs::create_dir_all(&host.holders_dir).unwrap();
    thalamus_holder::record::write_record(&host.record_path(), &record).unwrap();

    // The runs on the servers, by name: live or ended.
    let runs = Arc::new(Mutex::new(BTreeMap::<&str, bool>::from([(
        "on the dead server",
        true,
    )])));
    let ends = Arc::new(AtomicUsize::new(0));
    let launches = Arc::new(AtomicUsize::new(0));
    let (entered, entered_seen) = tokio::sync::oneshot::channel::<()>();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let first = Mutex::new(Some((entered, released)));
    let seam_runs = runs.clone();
    let seam_ends = ends.clone();
    let set = host.seams.end_runs.set(Box::new(move |_reason| {
        let runs = seam_runs.clone();
        let ends = seam_ends.clone();
        // The first ending is held at its start until the test lets it go.
        let first = first.lock().unwrap().take();
        Box::pin(async move {
            ends.fetch_add(1, SeqCst);
            if let Some((entered, released)) = first {
                let _ = entered.send(());
                let _ = released.await;
            }
            // As ending a held host's runs does: every run live now ends.
            for live in runs.lock().unwrap().values_mut() {
                *live = false;
            }
            Ok(())
        })
    }));
    assert!(set.is_ok());
    let seam_launches = launches.clone();
    let set = host.seams.launch.set(Box::new(move || {
        seam_launches.fetch_add(1, SeqCst);
        Ok(Arc::new(
            Client::new(thalamus_harness_opencode::http::ServerEndpoint {
                base_url: "http://127.0.0.1:9/".into(),
                password: "unused".into(),
            })
            .unwrap(),
        ))
    }));
    assert!(set.is_ok());

    // A caller that gets the server begins a run on it straight away.
    let reach = |host: &Arc<Opencode2Host>, run: &'static str| {
        let host = host.clone();
        let runs = runs.clone();
        tokio::spawn(async move {
            host.client().await.map(|_| {
                runs.lock().unwrap().insert(run, true);
            })
        })
    };
    let first_caller = reach(&host, "the first caller's");
    tokio::time::timeout(std::time::Duration::from_secs(10), entered_seen)
        .await
        .expect("the first caller never began ending the runs")
        .unwrap();
    let second_caller = reach(&host, "the second caller's");
    // The second caller either waits for the first one's ending, or finishes without.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while host.seams.waits.load(SeqCst) == 0 && !second_caller.is_finished() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the second caller neither waited nor finished");
    let second_waited = !second_caller.is_finished();
    let launched_during_the_ending = launches.load(SeqCst);
    let recorded_during_the_ending = ending::read(&host.ending_path()).unwrap();
    release.send(()).unwrap();
    first_caller.await.unwrap().unwrap();
    second_caller.await.unwrap().unwrap();
    // A later caller reaches a server again, and ends nothing either.
    reach(&host, "a later caller's").await.unwrap().unwrap();

    assert_eq!(
        *runs.lock().unwrap(),
        BTreeMap::from([
            ("on the dead server", false),
            ("the first caller's", true),
            ("the second caller's", true),
            ("a later caller's", true),
        ]),
        "a run on the next server was ended by the dead holder's ending"
    );
    assert_eq!(ends.load(SeqCst), 1, "the dead holder's runs ended twice");
    assert!(
        second_waited,
        "the second caller didn't wait for the ending"
    );
    // The next server is reached before the dead one's runs end, for the prompts the
    // dead one left waiting to be withdrawn through it, and is handed to no caller
    // until they have ended.
    assert_eq!(
        launched_during_the_ending, 1,
        "the next server wasn't reached first"
    );
    assert_eq!(
        recorded_during_the_ending.map(|ended| ended.holder),
        Some(record.holder.identity.clone()),
        "the dead holder's ending wasn't recorded while its runs were open"
    );
    assert_eq!(ending::read(&host.ending_path()).unwrap(), None);
}

/// While the vault relay is switched on, the server and its logins load the vault
/// accessor plugin from the plugin version folder before the auth plugins, whether the
/// relay started or not, and also when a loader loads that version: the loader folder
/// holds no accessor. Off, the launch names none and loads only the configured plugins.
#[test]
fn the_vault_accessor_plugin_loads_only_while_the_relay_is_on() {
    let host = |label: &str, loader: bool| {
        let root = crate::tests::scratch::scratch(label);
        let (_store, ledger) = crate::tests::open(&root.join("store.db"));
        Opencode2Host::new(
            ledger,
            Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                loader: loader.then(|| root.join("loader")),
                providers: json!({}),
                hosts: Hosts {
                    plugins: vec![root.join("auth")],
                    ..Default::default()
                },
            },
            &root,
        )
    };
    let off = host("opencode2-accessor-off", false);
    let launch = off.host_config(&off.config);
    assert_eq!(launch.vault_accessor, None);
    assert_eq!(launch.plugins, off.config.hosts.plugins);
    for (vault, loader) in [
        (
            crate::vault_relay::HostVault::Relay(crate::vault_relay::HostedRelay::stand_in()),
            false,
        ),
        (crate::vault_relay::HostVault::Unavailable, false),
        (
            crate::vault_relay::HostVault::Relay(crate::vault_relay::HostedRelay::stand_in()),
            true,
        ),
    ] {
        let on = host("opencode2-accessor-on", loader);
        on.set_vault_relay(vault.clone());
        let launch = on.host_config(&on.config);
        assert_eq!(
            launch.vault_accessor,
            Some(on.config.plugin.join("vault-accessor")),
            "{vault:?} loader={loader}"
        );
        assert_eq!(launch.plugins, on.config.hosts.plugins);
    }
}

#[test]
fn model_selection_never_sends_persistent_reasoning() {
    let astra = OpenModel {
        provider: "openai".into(),
        id: "gpt-6.3-astra".into(),
    };
    assert!(!selectable_variant("persistent"));
    assert!(selectable_variant("medium"));
    assert_eq!(
        model_ref(Some(&astra), Some("persistent")),
        model_ref(Some(&astra), None)
    );
    assert_eq!(
        model_ref(Some(&astra), Some("medium")).unwrap()["variant"],
        "medium"
    );
}

/// A session OpenCode 2.2.3 put on a model with no variant reports it as variant
/// `default`: that is the model a delivery naming no variant asks for, so nothing is
/// switched and a busy session doesn't hold the delivery back. Any other difference
/// is a change.
#[test]
fn the_default_variant_is_the_model_without_one() {
    let model = |id: &str| OpenModel {
        provider: "probe".into(),
        id: id.into(),
    };
    let stored = |id: &str, variant: Option<&str>| {
        let mut stored = json!({"providerID": "probe", "id": id});
        if let Some(variant) = variant {
            stored["variant"] = json!(variant);
        }
        stored
    };
    let wanted = |id: &str, variant: Option<&str>| model_ref(Some(&model(id)), variant).unwrap();
    for (on, asked) in [
        (stored("blind", Some("default")), wanted("blind", None)),
        (stored("blind", None), wanted("blind", Some("default"))),
        (stored("blind", None), wanted("blind", None)),
        (stored("blind", Some("high")), wanted("blind", Some("high"))),
    ] {
        assert!(same_model(&on, &asked), "{on} and {asked} are one model");
    }
    for (on, asked) in [
        (stored("blind", Some("high")), wanted("blind", None)),
        (
            stored("blind", Some("default")),
            wanted("blind", Some("high")),
        ),
        (stored("probe", Some("default")), wanted("blind", None)),
        (
            json!({"providerID": "other", "id": "blind", "variant": "default"}),
            wanted("blind", None),
        ),
        (Value::Null, wanted("blind", None)),
    ] {
        assert!(!same_model(&on, &asked), "{on} and {asked} differ");
    }
}

/// A kept transcript over its own budget of JSON keeps only its newest rows, and when
/// every kept transcript together takes more memory than the total, the one kept
/// longest ago goes.
#[test]
fn kept_transcripts_stay_within_their_budgets() {
    let one = row("msg_a00", &"x".repeat(80));
    let size = json_size(&one);
    let heap = kept_row_heap(&one);
    let mut transcripts = Transcripts {
        per_session: size * 4,
        total: heap * 10,
        ..Transcripts::default()
    };
    let rows = |session: &str, count: usize| {
        (0..count)
            .map(|n| row(&format!("msg_{session}{n:02}"), &"x".repeat(80)))
            .collect::<Vec<_>>()
    };
    transcripts.keep("ses_a", Held::new(rows("a", 6), true, None));
    let held = transcripts.take("ses_a").unwrap();
    let ids: Vec<&str> = held.rows.iter().filter_map(|r| r["id"].as_str()).collect();
    assert_eq!(ids, ["msg_a02", "msg_a03", "msg_a04", "msg_a05"]);
    assert!(
        !held.whole,
        "a cut transcript is no longer the whole session"
    );
    assert_eq!(held.bytes, size * 4);
    assert_eq!(held.heap, heap * 4);
    transcripts.keep("ses_a", held);
    transcripts.keep("ses_b", Held::new(rows("b", 4), false, None));
    // Reading `ses_a` again makes `ses_b` the one kept longest ago.
    let held = transcripts.take("ses_a").unwrap();
    transcripts.keep("ses_a", held);
    transcripts.keep("ses_c", Held::new(rows("c", 4), false, None));
    assert!(transcripts.held.contains_key("ses_a"));
    assert!(!transcripts.held.contains_key("ses_b"));
    assert!(transcripts.held.contains_key("ses_c"));
    assert_eq!(transcripts.heap, heap * 8);
    assert!(transcripts.heap <= transcripts.total);
}

/// A server is taken for hung only once its probes have gone unanswered for the whole
/// budget, enough of them in a row: a slow answer or two never is, and any answer
/// starts the count again.
#[test]
fn a_server_is_hung_only_after_its_probes_fail_for_the_whole_budget() {
    use std::time::Duration;
    let watch = Watch::default();
    let start = tokio::time::Instant::now();
    let at = |seconds: u64| start + Duration::from_secs(seconds);
    let mut liveness = Liveness::default();
    assert_eq!(
        liveness.probed(true, at(0), &watch),
        Probe::Answered { after: 0 }
    );
    // Silent for less than the budget, however many probes.
    for n in 0..20 {
        assert_eq!(
            liveness.probed(false, at(15 + n * 5), &watch),
            Probe::Missed {
                missed: n as u32 + 1
            }
        );
    }
    assert_eq!(
        liveness.probed(true, at(130), &watch),
        Probe::Answered { after: 20 }
    );
    // Silent for the budget but too few probes in a row: not yet.
    assert!(matches!(
        liveness.probed(false, at(200), &watch),
        Probe::Missed { missed: 1 }
    ));
    assert!(matches!(
        liveness.probed(false, at(200 + 130), &watch),
        Probe::Missed { missed: 2 }
    ));
    let mut hung = None;
    for n in 3..=watch.hung_probes {
        hung = Some(liveness.probed(false, at(330 + u64::from(n)), &watch));
    }
    assert_eq!(
        hung,
        Some(Probe::Hung {
            silent: Duration::from_secs(130 + u64::from(watch.hung_probes)),
            missed: watch.hung_probes,
        })
    );
}

/// Failed starts wait a growing backoff before the next, up to its longest.
#[test]
fn failed_server_starts_back_off_to_the_longest_wait() {
    use std::time::Duration;
    let watch = Watch::default();
    let now = tokio::time::Instant::now();
    let mut retry = Retry::default();
    assert!(retry.due(now));
    let waits: Vec<u64> = (0..9)
        .map(|_| retry.failed(now, &watch).as_secs())
        .collect();
    assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
    assert!(!retry.due(now + Duration::from_secs(59)));
    assert!(retry.due(now + Duration::from_secs(60)));
}

/// A driver pass's messages become the kept transcript's newest rows: everything after
/// the survivor is replaced by the pass's finished messages, so new messages are
/// added, a message the runner doesn't store is taken as the server serves it now,
/// messages an undo removed go, and a reply still being written waits. A transcript
/// that doesn't hold the survivor can't take them, and nor can one holding a message
/// after the survivor that the pass didn't read with no undo to remove it: the server
/// lists that message before the survivor now, and cutting it would lose it. A message
/// OpenCode rewrote is taken in place. Each time the sizes add up.
#[test]
fn a_kept_transcript_takes_what_a_pass_read() {
    let kept = || {
        Held::new(
            (0..4).map(|n| row(&format!("msg_{n}"), "text")).collect(),
            false,
            None,
        )
    };
    let ids = |held: &Held| -> Vec<String> {
        held.rows
            .iter()
            .filter_map(|row| row["id"].as_str().map(str::to_owned))
            .collect()
    };
    let sums_hold = |held: &Held| {
        assert_eq!(held.sizes.len(), held.rows.len());
        assert_eq!(
            held.bytes,
            held.rows.iter().map(|row| json_size(row)).sum::<usize>()
        );
        let heap: usize = held.rows.iter().map(|row| kept_row_heap(row)).sum();
        assert_eq!(held.heap, heap);
    };
    let idle = json!({"id": "msg_3", "type": "idle", "outcome": "done"});
    // Appended after the survivor, the newest row a non-model row the pass reads again.
    let mut held = kept();
    let fresh = [idle.clone(), row("msg_4", "new"), row("msg_5", "newer")];
    assert!(held.passed("msg_2", &fresh, false));
    assert_eq!(
        ids(&held),
        ["msg_0", "msg_1", "msg_2", "msg_3", "msg_4", "msg_5"]
    );
    assert_eq!(*held.rows[3], idle);
    sums_hold(&held);
    // An undo removed the newest two; the survivor is the oldest of them and the next
    // turn's prompt follows it.
    assert!(held.passed("msg_1", &[row("msg_6", "after the undo")], true));
    assert_eq!(ids(&held), ["msg_0", "msg_1", "msg_6"]);
    sums_hold(&held);
    // A reply still being written waits, and so does everything after it.
    let writing = json!({"id": "msg_7", "type": "assistant", "time": {"created": 1}});
    assert!(held.passed("msg_6", &[writing, row("msg_8", "later")], false));
    assert_eq!(ids(&held), ["msg_0", "msg_1", "msg_6"]);
    sums_hold(&held);
    // Nothing new.
    assert!(held.passed("msg_6", &[], false));
    assert_eq!(ids(&held), ["msg_0", "msg_1", "msg_6"]);
    // The server now lists the survivor after the message kept after it, with nothing
    // undone: the pass met the survivor first and never read the other one.
    let mut held = kept();
    assert!(!held.passed("msg_2", &[], false));
    let mut held = kept();
    assert!(!held.passed("msg_2", &[row("msg_4", "new")], false));
    // The survivor is before what is kept (an undo reached past the window's start).
    let mut held = kept();
    assert!(!held.passed("msg_older", &[row("msg_4", "new")], true));
    // A rewritten message is replaced in place; one gone or being written again can't
    // be; one not held needs nothing.
    let mut held = kept();
    assert!(held.rewrite("msg_1", Some(&row("msg_1", "a longer rewritten text"))));
    assert_eq!(*held.rows[1], row("msg_1", "a longer rewritten text"));
    sums_hold(&held);
    assert!(held.rewrite("msg_9", None));
    assert!(!held.rewrite("msg_2", None));
    let writing = json!({"id": "msg_3", "type": "assistant", "time": {"created": 1}});
    assert!(!held.rewrite("msg_3", Some(&writing)));
}

fn host_in(root: &std::path::Path) -> Opencode2Host {
    let (_store, ledger) = crate::tests::open(&root.join("store.db"));
    Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.join("opencode"),
            plugin: root.join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: Default::default(),
        },
        root,
    )
}

/// All kept transcripts together stay within a twentieth of the installed memory, and one
/// that nothing used for the given time goes when its session is idle. A read starts that
/// time again.
#[tokio::test(start_paused = true)]
async fn an_idle_sessions_transcript_goes_after_its_time() {
    let root = crate::tests::scratch::scratch("opencode2-idle-rows");
    let host = host_in(&root);
    let installed = thalamus_harness::memory::installed().unwrap();
    assert!(host.transcripts.lock().await.total as u64 <= installed / 20);
    let session = SessionId("ses_a".into());
    let minutes = |minutes: u64| std::time::Duration::from_secs(60 * minutes);
    let kept = Held::new(vec![row("msg_1", "text")], false, None);
    host.transcripts.lock().await.keep("ses_a", kept);
    tokio::time::advance(minutes(9)).await;
    let read = host.transcripts.lock().await.take("ses_a").unwrap();
    host.transcripts.lock().await.keep("ses_a", read);
    tokio::time::advance(minutes(9)).await;
    host.let_go_of_window(&session, minutes(10)).await;
    assert!(host.transcripts.lock().await.heap > 0);
    tokio::time::advance(minutes(1)).await;
    host.let_go_of_window(&session, minutes(10)).await;
    let transcripts = host.transcripts.lock().await;
    assert!(transcripts.held.is_empty());
    assert_eq!(transcripts.heap, 0);
}

/// What a pass read reaches the kept transcript only when it was read under the
/// event stream's current connection. Once the stream connects again, a transcript
/// stays only when the driver read what its session missed meanwhile; nothing else
/// kept before is trusted, fed or not.
#[tokio::test]
async fn a_reconnected_event_stream_keeps_only_the_transcripts_whose_missed_changes_were_read() {
    let root = crate::tests::scratch::scratch("opencode2-reconnect");
    let host = host_in(&root);
    let kept = || {
        Held::new(
            (0..3).map(|n| row(&format!("msg_{n}"), "text")).collect(),
            false,
            None,
        )
    };
    host.transcripts.lock().await.keep("ses_a", kept());
    host.passed(
        "ses_a",
        Some("msg_2"),
        &[row("msg_3", "new")],
        Some(&[]),
        false,
    )
    .await;
    assert_eq!(host.transcripts.lock().await.held["ses_a"].0.rows.len(), 4);
    // A rewritten message is taken as the server serves it now.
    let rewritten = [("msg_1".to_owned(), Some(row("msg_1", "rewritten")))];
    host.passed("ses_a", Some("msg_3"), &[], Some(&rewritten), false)
        .await;
    assert_eq!(
        *host.transcripts.lock().await.held["ses_a"].0.rows[1],
        row("msg_1", "rewritten")
    );
    // One that couldn't be read drops what is kept.
    host.passed("ses_a", Some("msg_3"), &[], None, false).await;
    assert!(host.transcripts.lock().await.held.is_empty());
    // So does a pass that met no stored message: it can't place what it read.
    host.transcripts.lock().await.keep("ses_a", kept());
    host.passed("ses_a", None, &[row("msg_4", "new")], Some(&[]), false)
        .await;
    assert!(host.transcripts.lock().await.held.is_empty());
    host.transcripts.lock().await.keep("ses_a", kept());
    host.transcripts.lock().await.keep("ses_b", kept());
    // The stream connects again, and the driver read what `ses_a` missed meanwhile but
    // not what `ses_b` did: only `ses_a`'s transcript stays, under the new connection,
    // and a pass feeds it.
    host.events_connected(&["ses_a".to_owned()]).await;
    let transcripts = host.transcripts.lock().await;
    assert_eq!(transcripts.held.keys().collect::<Vec<_>>(), ["ses_a"]);
    assert_eq!(transcripts.held["ses_a"].0.epoch, 1);
    assert_eq!(transcripts.heap, kept().heap);
    assert_eq!(transcripts.epoch, 1);
    drop(transcripts);
    host.passed(
        "ses_a",
        Some("msg_2"),
        &[row("msg_3", "new")],
        Some(&[]),
        false,
    )
    .await;
    assert_eq!(host.transcripts.lock().await.held["ses_a"].0.rows.len(), 4);
    // It connects again, and nothing missed was read: nothing kept before is trusted.
    host.events_connected(&[]).await;
    let transcripts = host.transcripts.lock().await;
    assert!(transcripts.held.is_empty());
    assert_eq!(transcripts.heap, 0);
    assert_eq!(transcripts.epoch, 2);
    drop(transcripts);
    // One read under the connection before (taken out while the stream connected)
    // isn't fed when it comes back, nor kept at the next connection.
    let mut stale = kept();
    stale.epoch = 1;
    host.transcripts.lock().await.keep("ses_a", stale);
    host.passed(
        "ses_a",
        Some("msg_2"),
        &[row("msg_3", "new")],
        Some(&[]),
        false,
    )
    .await;
    assert!(host.transcripts.lock().await.held.is_empty());
    let mut stale = kept();
    stale.epoch = 1;
    host.transcripts.lock().await.keep("ses_a", stale);
    host.events_connected(&["ses_a".to_owned()]).await;
    assert!(host.transcripts.lock().await.held.is_empty());
}

#[test]
fn an_existing_session_gets_one_startup_wake_in_either_order() {
    let root = crate::tests::scratch::scratch("opencode2-catch-up-order");
    let (_store, ledger) = crate::tests::open(&root.join("store.db"));
    let host = || {
        Opencode2Host::new(
            ledger.clone(),
            Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                loader: None,
                providers: json!({}),
                hosts: Default::default(),
            },
            &root,
        )
    };
    let binding = || Attached {
        session: SessionId("ses_existing".into()),
        reference: "ref-existing".into(),
        directory: root.to_string_lossy().into_owned(),
    };

    let early = host();
    assert!(!early.attach_session("key", binding(), false));
    assert_eq!(early.catch_up_sessions(), ["ses_existing"]);

    let late = host();
    assert!(late.catch_up_sessions().is_empty());
    assert!(late.attach_session("key", binding(), false));
    assert!(!late.attach_session("key", binding(), false));
    assert!(!late.attach_session("new-key", binding(), true));
}

#[test]
fn looking_up_a_native_session_does_not_visit_unrelated_attachments() {
    let root = tempfile::tempdir().unwrap();
    let host = super::prompt_tests::host(root.path(), false);
    let attachment = |native: String, reference: String| Attached {
        session: SessionId(native),
        reference,
        directory: "/project".into(),
    };
    for n in 0..100 {
        host.attach_session(
            &format!("key-{n:03}"),
            attachment(format!("ses_{n:03}"), format!("reference-{n:03}")),
            false,
        );
    }
    host.attach_session(
        "zz-target",
        attachment("ses_target".into(), "ref".into()),
        false,
    );
    NATIVE_COMPARISONS.with(|count| count.set(0));
    assert!(host.hosted("ses_missing").is_none());
    assert_eq!(
        host.hosted("ses_target"),
        Some(("zz-target".into(), "ref".into()))
    );
    NATIVE_COMPARISONS.with(|count| {
        assert!(
            count.get() <= 1,
            "two lookups inspected {} attachments",
            count.get()
        );
    });
    assert!(host.is_hosted("ses_target"));
    host.attach_session(
        "aa-alias",
        attachment("ses_target".into(), "alias".into()),
        false,
    );
    assert_eq!(
        host.hosted("ses_target"),
        Some(("aa-alias".into(), "alias".into()))
    );
    host.attach_session(
        "aa-alias",
        attachment("ses_other".into(), "new".into()),
        false,
    );
    assert_eq!(
        host.hosted("ses_target"),
        Some(("zz-target".into(), "ref".into()))
    );
    host.attached.lock().unwrap().remove("zz-target");
    assert!(!host.is_hosted("ses_target"));
    assert_eq!(
        host.hosted("ses_other"),
        Some(("aa-alias".into(), "new".into()))
    );
}

#[tokio::test]
async fn a_transcript_window_refuses_a_repeating_cursor_without_returning_partial_rows() {
    let root = tempfile::tempdir().unwrap();
    let host = super::prompt_tests::host(root.path(), false);
    let mut pages = 0;
    let server = super::prompt_tests::server_replying(10, false, false, move |request| {
        assert!(request.contains("/message?"), "{request}");
        pages += 1;
        if pages <= 2 {
            (
                200,
                json!({"data": [row("msg_one", "one")], "cursor": {"next": "same"}}),
            )
        } else {
            (200, json!({"data": []}))
        }
    })
    .await;
    let client = server.client.clone();
    host.seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .ok()
        .unwrap();
    assert!(matches!(
        host.finished_messages_after("ses_prompt", None).await,
        Err(ReadError::TransportUnavailable)
    ));
    assert_eq!(server.asked.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_window_over_budget_does_not_fetch_its_cached_suffix_again() {
    let root = tempfile::tempdir().unwrap();
    let host = Arc::new(super::prompt_tests::host(root.path(), false));
    let driver = driver::Driver::start(host.clone(), std::sync::Weak::new());
    host.driver.set(Arc::downgrade(&driver)).unwrap();
    let text = "x".repeat(128);
    let anchor = row("msg_0", &text);
    let prefix = row("msg_1", &text);
    let tail = [row("msg_3", &text), row("msg_2", &text)];
    host.transcripts.lock().await.per_session = tail.iter().map(json_size).sum();
    let mut continuations = 0;
    let server = super::prompt_tests::server_replying(10, false, false, move |request| {
        if request.starts_with("GET /api/session/ses_prompt/message/msg_0 ") {
            (200, json!({"data": anchor}))
        } else if request.contains("cursor=before_tail") {
            continuations += 1;
            if continuations == 3 {
                (400, json!({"error": "cursor expired"}))
            } else {
                (200, json!({"data": [prefix, anchor]}))
            }
        } else if request.contains("order=desc") {
            (200, json!({"data": tail,"cursor":{"next":"before_tail"}}))
        } else {
            panic!("unexpected request: {request}");
        }
    })
    .await;
    let client = server.client.clone();
    host.seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .ok()
        .unwrap();

    for expected_desc_reads in [1, 1, 2] {
        let window = host
            .finished_messages_after("ses_prompt", Some("msg_0"))
            .await
            .unwrap()
            .unwrap();
        let expected = [
            row("msg_1", &text),
            row("msg_2", &text),
            row("msg_3", &text),
        ];
        assert!(window.iter().map(|row| &**row).eq(expected.iter()));
        let requests = server.asked.lock().unwrap();
        assert_eq!(requests.iter().filter(|line| line.contains("order=desc")).count(), expected_desc_reads,
            "the newest page should be fetched only on a cold read or after the cursor fails: {requests:?}");
    }
    let transcripts = host.transcripts.lock().await;
    assert!(transcripts.held["ses_prompt"].0.bytes <= transcripts.per_session);
}

/// Stopping or deleting a session drops the transcript the host kept for it.
#[tokio::test]
async fn a_stopped_or_deleted_session_leaves_no_kept_transcript() {
    let root = crate::tests::scratch::scratch("opencode2-detach");
    let (_store, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.join("opencode"),
            plugin: root.join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: Default::default(),
        },
        &root,
    );
    for (key, native) in [("key_stop", "ses_stopped"), ("key_delete", "ses_deleted")] {
        host.attached.lock().unwrap().insert(
            key.into(),
            Attached {
                session: SessionId(native.into()),
                reference: format!("ref-{native}"),
                directory: root.to_string_lossy().into_owned(),
            },
        );
        host.transcripts
            .lock()
            .await
            .keep(native, Held::new(vec![row("msg_1", "hello")], true, None));
    }
    Host::stop(&host, "key_stop", &SessionId("ses_stopped".into()))
        .await
        .unwrap();
    // No server runs here, so the delete itself can't reach one; the host forgets
    // the session all the same.
    Host::delete(&host, "key_delete", &SessionId("ses_deleted".into())).await;
    let transcripts = host.transcripts.lock().await;
    assert!(transcripts.held.is_empty(), "{:?}", transcripts.held.keys());
    assert_eq!(transcripts.heap, 0);
}

/// A run whose newest prompt opened a turn OpenCode failed itself ends with that
/// turn's error, read as OpenCode 2 errors are; a turn the driver later reads going on
/// (or ending otherwise) is no longer reported, and nor is any other session's.
#[tokio::test]
async fn a_failed_turn_is_reported_for_the_run_whose_newest_prompt_opened_it() {
    use crate::runner::host::TurnEnding;
    let root = crate::tests::scratch::scratch("opencode2-failed-turns");
    let (_store, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Opencode2Host::new(
        ledger,
        Config {
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: root.join("opencode"),
            plugin: root.join("plugin"),
            loader: None,
            providers: json!({}),
            hosts: Default::default(),
        },
        &root,
    );
    host.attached.lock().unwrap().insert(
        "key".into(),
        Attached {
            session: SessionId("ses_a".into()),
            reference: "ref-a".into(),
            directory: root.to_string_lossy().into_owned(),
        },
    );
    let session = SessionId("ses_a".into());
    // The answer comes from memory, so the runner asks it under the session's lock.
    assert!(Host::turn_endings_local(&host));
    let ending = |latest: &'static str| {
        let host = &host;
        let session = session.clone();
        async move { Host::local_turn_ending(host, "key", &session, &[], Some(latest)) }
    };
    let error = json!({"type": "unknown", "message": "Cannot send this request"});
    host.turns_ended(
        "ses_a",
        vec![
            (
                vec!["msg_switch".into(), "msg_prompt".into()],
                Some(driver::IdleEnding::Failed(error)),
            ),
            (vec!["msg_next".into()], None),
        ],
    );
    let Some(TurnEnding::Failed(failed)) = ending("msg_prompt").await else {
        panic!("the failed turn was not reported");
    };
    assert_eq!(failed.message, "Cannot send this request");
    assert_eq!(failed.class, "permanent");
    assert_eq!(failed.provider_code, "unknown");
    // The runner may read a switch written during the turn as its newest prompt.
    assert!(ending("msg_switch").await.is_some());
    // Asked the other way, the host answers the same.
    assert!(
        Host::turn_ending(&host, "key", &session, &[], Some("msg_prompt"))
            .await
            .is_some()
    );
    assert_eq!(ending("msg_next").await, None);
    assert_eq!(
        Host::turn_ending(
            &host,
            "key",
            &SessionId("ses_b".into()),
            &[],
            Some("msg_prompt")
        )
        .await,
        None
    );
    assert_eq!(
        Host::turn_ending(&host, "key", &session, &[], None).await,
        None
    );
    // A later pass reads the turn going on: it is no failure any more.
    host.turns_ended("ses_a", vec![(vec!["msg_prompt".into()], None)]);
    assert_eq!(ending("msg_prompt").await, None);
    assert!(!host.keeps_ended_turns("ses_a"));
    // A turn OpenCode interrupted is reported interrupted.
    host.turns_ended(
        "ses_a",
        vec![(
            vec!["msg_stopped".into()],
            Some(driver::IdleEnding::Interrupted),
        )],
    );
    assert_eq!(ending("msg_stopped").await, Some(TurnEnding::Interrupted));
    host.turns_ended("ses_a", vec![(vec!["msg_stopped".into()], None)]);
    // Only the newest few are kept.
    let error = json!({"type": "unknown", "message": "failed"});
    host.turns_ended(
        "ses_a",
        (0..super::ended_turns::ENDED_TURNS_KEPT + 2)
            .map(|n| {
                (
                    vec![format!("msg_{n}")],
                    Some(driver::IdleEnding::Failed(error.clone())),
                )
            })
            .collect(),
    );
    assert_eq!(
        host.ended_turns.lock().unwrap()["ses_a"].len(),
        super::ended_turns::ENDED_TURNS_KEPT
    );
    assert_eq!(ending("msg_0").await, None);
    assert!(ending("msg_9").await.is_some());
    // A session the host forgets leaves nothing kept.
    host.forget("ses_a").await;
    assert!(!host.keeps_ended_turns("ses_a"));
}

/// A window of a coding session as OpenCode 2.2.3 stores it, about `bytes` of JSON:
/// turns of a prompt and four model steps, each step with reasoning, a short text and
/// one tool call whose output runs from a line to a long file read. Every text is
/// `shorter` times shorter than a coding session's.
fn coding_window(bytes: usize, shorter: usize) -> Vec<String> {
    let prose = |seed: usize, len: usize| -> String {
        let words = [
            "the ", "runner ", "reads ", "a ", "file ", "then ", "edits ", "it ",
        ];
        (0..)
            .map(|n| words[(seed + n * 7) % words.len()])
            .flat_map(str::chars)
            .take(len / shorter)
            .collect()
    };
    let outputs = [150, 800, 3_000, 12_000, 400, 25_000, 1_500, 200];
    let mut rows = Vec::new();
    let mut total = 0;
    let mut n = 0usize;
    while total < bytes {
        let row = if n.is_multiple_of(5) {
            json!({"id": format!("msg_{n:026}"), "type": "user",
                "metadata": {"cortexkit_delivery": {"delivery_id": format!("llmr:{n:064}"),
                    "mode": "idle_start"}},
                "text": prose(n, 200 + n % 7 * 300), "time": {"created": 1_793_716_614_039u64 + n as u64}})
        } else {
            json!({"agent": "build", "cost": 0.0123, "finish": "tool-calls",
            "id": format!("msg_{n:026}"), "type": "assistant", "rawFinish": "tool_calls",
            "model": {"id": "claude-sonnet-5", "providerID": "anthropic", "variant": "default"},
            "time": {"completed": 1_793_716_614_084u64 + n as u64, "created": 1_793_716_614_064u64,
                "streamed": 1_793_716_614_077u64},
            "tokens": {"cache": {"read": 120_000, "write": 1_000}, "input": 2_000,
                "output": 300, "reasoning": 120},
            "content": [
                {"type": "reasoning", "text": prose(n + 1, 300 + n % 5 * 400),
                    "time": {"created": 1_793_716_614_065u64, "completed": 1_793_716_614_066u64}},
                {"type": "text", "text": prose(n + 2, 100 + n % 3 * 350)},
                {"type": "tool", "executed": true, "id": format!("toolu_{n:024}"), "name": "read",
                    "state": {"status": "completed",
                        "input": {"filePath": format!("/project/src/module_{n}.rs"), "offset": 1, "limit": 400},
                        "content": [{"type": "text", "text": prose(n + 3, outputs[n % outputs.len()])}],
                        "metadata": {"truncated": false, "preview": prose(n + 4, 120)},
                        "title": format!("src/module_{n}.rs")},
                    "time": {"completed": 1_793_716_614_082u64, "created": 1_793_716_614_072u64,
                        "ran": 1_793_716_614_076u64}},
            ]})
        };
        let text = row.to_string();
        total += text.len();
        rows.push(text);
        n += 1;
    }
    rows
}

/// The test process's resident memory, in bytes, as Linux reports it.
fn resident_bytes() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let kib: usize = status
        .lines()
        .find(|line| line.starts_with("VmRSS"))
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap()
        .parse()
        .unwrap();
    kib << 10
}

/// How much memory a kept transcript really takes, per byte of its JSON and against
/// [`kept_row_heap`]'s estimate: a session's window, parsed as a page from the server is,
/// held 16 times over, against the process's resident memory before and after. Two
/// windows: a coding session's, and one of short messages, whose small objects weigh
/// more against their text. Run alone (Linux, release mode, `--nocapture`): it starts
/// a process of its own, where no other test allocates meanwhile.
#[test]
#[ignore = "a measurement: Linux, release mode, --nocapture"]
fn kept_transcript_memory_per_json_byte() {
    const ISOLATED: &str = "THALAMUS_TRANSCRIPT_MEMORY_ISOLATED";
    const TEST: &str = "opencode2::tests::kept_transcript_memory_per_json_byte";
    if std::env::var_os(ISOLATED).is_none() {
        for shape in ["coding", "short"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    TEST,
                    "--nocapture",
                    "--ignored",
                    "--test-threads=1",
                ])
                .env(ISOLATED, shape)
                .output()
                .unwrap();
            println!("{}", String::from_utf8_lossy(&output.stdout));
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    }
    const COPIES: usize = 16;
    let shape = std::env::var(ISOLATED).unwrap();
    let texts = coding_window(4 << 20, if shape == "coding" { 1 } else { 20 });
    let encoded: usize = texts.iter().map(String::len).sum();
    let page = format!("{{\"data\":[{}]}}", texts.join(","));
    drop(texts);
    let before = resident_bytes();
    let mut held = Vec::with_capacity(COPIES);
    let (mut counted, mut estimated) = (0, 0);
    for _ in 0..COPIES {
        // As the client reads a page: the reply parsed, its rows cloned out of it.
        let reply: Value = serde_json::from_str(&page).unwrap();
        let rows = reply["data"].as_array().cloned().unwrap();
        drop(reply);
        let kept = Held::new(rows, false, None);
        counted += kept.bytes;
        estimated += kept.heap;
        held.push(kept);
    }
    let grown = resident_bytes().saturating_sub(before);
    println!(
        "kept transcript memory: shape={shape} messages={} json_bytes={encoded} json_size={} heap_estimate={} copies={COPIES} resident_growth={grown} ratio_to_json_size={:.2} ratio_to_json_bytes={:.2} ratio_to_estimate={:.2}",
        held[0].rows.len(),
        held[0].bytes,
        held[0].heap,
        grown as f64 / counted as f64,
        grown as f64 / (encoded * COPIES) as f64,
        grown as f64 / estimated as f64,
    );
}
