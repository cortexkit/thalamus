//! Preparation before install for OpenCode 2 and Pi sources: `import.prepare`,
//! `import.install` with `prepare_id`, and `import.discard`.
//!
//! Set `THALAMUS_TEST_IMPORT_PREPARE_SAMPLES_DIR` (with `PI_CODING_AGENT_DIR` and
//! `XDG_DATA_HOME` naming fresh directories) to record the dispatcher's examples.

use super::*;
use crate::runner::{
    import::{
        app::{self, Prepare},
        install::prepared::{self, LIFETIME_MS},
    },
    stand_in,
};
use rusqlite::OptionalExtension;

fn prepare_params(harness: &str, native: &str, key: &str) -> Value {
    json!({"request_key":key,"import_id":"test-import",
           "source":{"harness":harness,"session":native},"tag_floor":41})
}

fn prepare_request(harness: &str, native: &str, key: &str) -> Prepare {
    serde_json::from_value(prepare_params(harness, native, key)).unwrap()
}

fn install_of(harness: &str, native: &str, key: &str, id: &str) -> Install {
    let mut params = prepare_params(harness, native, key);
    params["prepare_id"] = json!(id);
    serde_json::from_value(params).unwrap()
}

fn encoded(reply: &Reply) -> Vec<u8> {
    serde_json::to_vec(reply).unwrap()
}

type State = Option<(String, Option<String>, bool)>;

fn state(name: &str, ended: Option<&str>, cleaned: bool) -> State {
    Some((name.into(), ended.map(Into::into), cleaned))
}

impl Rig {
    async fn prepare_source(&self, harness: &str, native: &str, key: &str) -> Reply {
        self.prepare_call(prepare_request(harness, native, key))
            .await
    }

    async fn prepare_call(&self, request: Prepare) -> Reply {
        prepared::serve_from(
            &self.f.runner,
            request,
            Some(self.location.clone()),
            self.hosts.clone(),
            || {},
        )
        .await
    }

    async fn prepared_id(&self, harness: &str, native: &str, key: &str) -> String {
        let reply = self.prepare_source(harness, native, key).await.unwrap();
        reply["prepared"]["prepare_id"].as_str().unwrap().to_owned()
    }

    async fn discard(&self, id: &str) -> Reply {
        let body = json!({"method":app::DISCARD,"params":{"prepare_id":id}});
        let request = app::decode(&serde_json::to_vec(&body).unwrap())?;
        app::serve(&self.f.runner, request, false).await
    }

    fn staging_of(&self, id: &str) -> PathBuf {
        self.root().join("imports").join("staging").join(id)
    }

    fn preparation(&self, id: &str) -> State {
        self.f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT state, ended, cleaned FROM thalamus_import_preparation WHERE prepare_id=?1",
                    [id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
            })
            .unwrap()
    }

    fn rows(&self, table: &str) -> i64 {
        self.f
            .store
            .with_read(|conn| {
                conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
            })
            .unwrap()
    }

    fn advance(&self, ms: u64) {
        self.f.clock.fetch_add(ms, Ordering::SeqCst);
    }

    /// Register a preparation as a prepare that stopped part way leaves it.
    fn abandoned(&self, id: &str, key: &str, digest: &str, native: &str) {
        self.f
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO thalamus_import_preparation (prepare_id, request_key,
                        request_digest, import_id, harness, session, tag_floor, state)
                     VALUES (?1,?2,?3,'test-import','pi',?4,41,'preparing')",
                    params![id, key, digest, native],
                )
            })
            .unwrap();
        fs::create_dir_all(self.staging_of(id)).unwrap();
        fs::write(self.staging_of(id).join("image"), "partial").unwrap();
    }

    fn assert_nothing_created(&self) {
        for table in [
            "thalamus_import_preparation",
            "thalamus_import_claim",
            "thalamus_import_installed",
            "harness_runner_pending_import",
        ] {
            assert_eq!(self.rows(table), 0, "{table}");
        }
        assert_eq!(self.receipts(), 1);
        let staging = self.root().join("imports").join("staging");
        assert!(!staging.exists() || fs::read_dir(&staging).unwrap().next().is_none());
        assert!(self.hosts.posted.lock().unwrap().is_empty());
    }
}

#[test]
fn import_prepare_and_discard_admit_only_unbound_prefrontal() {
    let prefrontal = stand_in::owner().principal.unwrap();
    let magic_context = subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    };
    for (op, method) in [
        (app::Op::Prepare, app::PREPARE),
        (app::Op::Discard, app::DISCARD),
    ] {
        let body = json!({"method":method,"params":{}}).to_string();
        assert_eq!(app::operation(body.as_bytes()), Some(op));
        assert!(app::admit(op, Some(&prefrontal), false, false).is_ok());
        for (principal, bound) in [
            (Some(&prefrontal), true),
            (Some(&magic_context), false),
            (None, false),
        ] {
            assert_eq!(
                app::admit(op, principal, false, bound).unwrap_err().code,
                "caller_forbidden"
            );
        }
    }
}

#[test]
fn import_install_decodes_prepare_id_strictly_and_keeps_the_legacy_digest() {
    // An install without a preparation has the digest earlier builds stored for it.
    let legacy = request("pi", PI_ID, "legacy");
    let stored = format!(
        r#"{{"request_key":"legacy","import_id":"test-import","source":{{"harness":"pi","session":"{PI_ID}"}},"tag_floor":41}}"#
    );
    assert_eq!(
        request_digest(&legacy).unwrap(),
        format!("{:x}", Sha256::digest(stored.as_bytes()))
    );
    let decode = |method: &str, params: Value| {
        app::decode(&serde_json::to_vec(&json!({"method":method,"params":params})).unwrap())
            .err()
            .map(|refusal| refusal.code)
    };
    let valid = format!("prep_{}", "0123456789abcdef".repeat(4));
    let mut install = prepare_params("pi", PI_ID, "install");
    install["prepare_id"] = json!(valid);
    assert_eq!(decode(app::INSTALL, install.clone()), None);
    assert_eq!(decode(app::PREPARE, prepare_params("pi", PI_ID, "k")), None);
    assert_eq!(
        decode(app::PREPARE, install.clone()).as_deref(),
        Some("invalid_params")
    );
    for id in [
        Value::Null,
        json!(""),
        json!(7),
        json!("prep_"),
        json!(format!("prep_{}", "A".repeat(64))),
        json!(format!("prep_{}", "a".repeat(65))),
        json!(format!("prep_{}/..", "a".repeat(61))),
        json!(format!("imp_{}", "a".repeat(64))),
    ] {
        install["prepare_id"] = id.clone();
        assert_eq!(
            decode(app::INSTALL, install.clone()).as_deref(),
            Some("invalid_params"),
            "{id}"
        );
        assert_eq!(
            decode(app::DISCARD, json!({"prepare_id":id})).as_deref(),
            Some("invalid_params"),
            "{id}"
        );
    }
    assert_eq!(decode(app::DISCARD, json!({"prepare_id":valid})), None);
    assert_eq!(
        decode(app::DISCARD, json!({"prepare_id":valid,"request_key":"k"})).as_deref(),
        Some("invalid_params")
    );
}

#[tokio::test]
async fn import_prepare_refuses_an_old_converter_before_anything_exists() {
    let mut rig = Rig::new();
    let conn = opencode_source(&rig.location);
    conn.execute("UPDATE session_v2 SET version = '1.19.6'", [])
        .unwrap();
    add_oc_row(
        &conn,
        1,
        "msg_user",
        "user",
        json!({"time":{"created":100},"text":"prompt"}),
        false,
    );
    add_oc_row(
        &conn,
        2,
        "msg_old",
        "assistant",
        json!({"content":[{"type":"text","state":{}}]}),
        false,
    );
    let call = || prepare_request("opencode2", OC_ID, "prepare-old");
    let refused = rig.prepare_call(call()).await.unwrap_err();
    assert_eq!(refused.code, "unsupported");
    assert_eq!(
        refused.detail,
        Some(json!({"code":"unproven_version","entry":null}))
    );
    rig.assert_nothing_created();
    // The refusal stays this key's reply, also after the source changes and a restart.
    conn.execute("DELETE FROM session_message WHERE id = 'msg_old'", [])
        .unwrap();
    rig.restart();
    assert_eq!(
        encoded(&rig.prepare_call(call()).await),
        encoded(&Err(refused))
    );
    rig.assert_nothing_created();
    // A new key checks the whole source again.
    let id = rig.prepared_id("opencode2", OC_ID, "prepare-new").await;
    assert!(rig.staging_of(&id).join("list.json").exists());
    assert!(rig.hosts.posted.lock().unwrap().is_empty());

    let mut rig = Rig::new();
    let journal = rig.pi_source(&[pi_row("first", None)]);
    let current = fs::read_to_string(&journal).unwrap();
    fs::write(&journal, current.replace("\"version\":3", "\"version\":2")).unwrap();
    let refused = rig
        .prepare_source("pi", PI_ID, "prepare-old")
        .await
        .unwrap_err();
    assert_eq!(refused.code, "unsupported");
    assert_eq!(
        refused.detail,
        Some(json!({"code":"unproven_version","entry":null}))
    );
    rig.assert_nothing_created();
    fs::write(&journal, current).unwrap();
    rig.restart();
    assert_eq!(
        encoded(&rig.prepare_source("pi", PI_ID, "prepare-old").await),
        encoded(&Err(refused))
    );
    assert!(rig.prepare_source("pi", PI_ID, "prepare-new").await.is_ok());
}

#[tokio::test]
async fn import_pi_install_publishes_the_prepared_journal_after_the_source_changes() {
    for removed in [false, true] {
        let mut rig = Rig::new();
        let journal = rig.pi_source(&[pi_row("first", None)]);
        let original = fs::read(&journal).unwrap();
        let now = rig.f.runner.now();
        let prepare = || prepare_request("pi", PI_ID, "prepare");
        let prepared = rig.prepare_call(prepare()).await.unwrap();
        let id = prepared["prepared"]["prepare_id"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(prepared["prepared"]["expires_at_ms"], now + LIFETIME_MS);
        let install = || install_of("pi", PI_ID, "install", &id);
        // Preparing writes only its own staging folder.
        assert_eq!(
            fs::read(rig.staging_of(&id).join("image")).unwrap(),
            original
        );
        assert!(!rig.pi_destination(&install()).exists());
        assert!(!rig.dest(&install()).list().exists());
        assert_eq!(rig.rows("thalamus_import_claim"), 0);
        assert_eq!(rig.preparation(&id), state("ready", None, false));
        rig.restart();
        assert_eq!(
            encoded(&rig.prepare_call(prepare()).await),
            encoded(&Ok(prepared))
        );
        if removed {
            fs::remove_file(&journal).unwrap();
        } else {
            append_pi(&journal, pi_row("next", Some("first")));
        }
        let reply = rig.serve(install()).await.unwrap();
        assert_eq!(reply["installed"]["tag_highest"], 42, "removed={removed}");
        assert_eq!(fs::read(rig.pi_destination(&install())).unwrap(), original);
        assert!(!rig.staging_of(&id).exists());
        assert_eq!(rig.preparation(&id), state("claimed", None, true));
        rig.restart();
        assert_eq!(encoded(&rig.serve(install()).await), encoded(&Ok(reply)));
        // The used id installs nothing else, and discarding it changes nothing.
        assert_eq!(
            rig.serve(install_of("pi", PI_ID, "again", &id))
                .await
                .unwrap_err(),
            already_installed(&rig.dest(&install()).reference)
        );
        assert_eq!(rig.discard(&id).await.unwrap(), json!({"discarded": false}));
        assert_eq!(rig.preparation(&id), state("claimed", None, true));
    }
}

/// Without its program neither step leaves anything behind, so the very same request goes on
/// once the person installed it.
#[tokio::test]
async fn an_import_without_the_program_is_refused_before_anything_is_written() {
    let rig = Rig::new();
    let _conn = opencode_db(&rig.location);
    let install = |missing: bool| rig.f.host.not_installed.store(missing, Ordering::SeqCst);
    let refused = |reply: Reply| {
        let refusal = reply.unwrap_err();
        assert_eq!(refusal.code, "harness_not_installed", "{refusal:?}");
        assert_eq!(
            refusal.detail,
            Some(json!({"subject": {"harness": "opencode2"}}))
        );
    };
    let nothing = || {
        for table in [
            "thalamus_import_preparation",
            "thalamus_import_claim",
            "thalamus_import_receipt",
        ] {
            assert_eq!(rig.rows(table), 0, "{table}");
        }
        assert!(!rig.root().join("imports").exists());
    };
    install(true);
    refused(rig.prepare_source("opencode2", OC_ID, "prepare").await);
    nothing();
    install(false);
    let id = rig.prepared_id("opencode2", OC_ID, "prepare").await;

    install(true);
    // An answer that was given stays the answer.
    assert_eq!(rig.prepared_id("opencode2", OC_ID, "prepare").await, id);
    let request = || install_of("opencode2", OC_ID, "install", &id);
    refused(rig.serve(request()).await);
    assert_eq!(rig.rows("thalamus_import_claim"), 0);
    assert_eq!(rig.preparation(&id), state("ready", None, false));
    install(false);
    let reply = rig.serve(request()).await.unwrap();
    install(true);
    assert_eq!(encoded(&rig.serve(request()).await), encoded(&Ok(reply)));
}

/// The old chats are only there once OpenCode 2 has converted them, which no install of
/// CortexKit's own does.
#[tokio::test]
async fn an_import_says_what_to_do_with_an_opencode_that_is_too_old() {
    use crate::runner::program_refusal::NoProgram;
    let rig = Rig::new();
    let _conn = opencode_db(&rig.location);
    let host = &rig.f.host;
    *host.program.lock().unwrap() = Some(Some(NoProgram::Outdated {
        reason: "It is too old.".into(),
        import: "Convert the chats first.".into(),
    }));
    let refused = rig
        .prepare_source("opencode2", OC_ID, "prepare")
        .await
        .unwrap_err();
    assert_eq!(
        (refused.code.as_str(), refused.message.as_str()),
        ("harness_broken", "Convert the chats first.")
    );
    assert_eq!(host.program_needed.load(Ordering::SeqCst), 0);
    // A program that nothing was started from yet is needed from here on.
    *host.program.lock().unwrap() = Some(None);
    rig.prepared_id("opencode2", OC_ID, "prepare").await;
    assert_eq!(host.program_needed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn import_opencode_install_posts_the_prepared_body_after_the_source_is_removed() {
    let rig = Rig::new();
    let conn = opencode_db(&rig.location);
    let id = rig.prepared_id("opencode2", OC_ID, "prepare").await;
    let staged = fs::read(rig.staging_of(&id).join("list.json")).unwrap();
    let image = fs::read(rig.staging_of(&id).join("image")).unwrap();
    assert!(rig.hosts.posted.lock().unwrap().is_empty());
    conn.execute_batch(
        "DELETE FROM session_part; DELETE FROM session_message; DELETE FROM session_v2;",
    )
    .unwrap();
    drop(conn);
    let install = install_of("opencode2", OC_ID, "install", &id);
    let dest = rig.dest(&install);
    let reply = rig.serve(install).await.unwrap();
    assert_eq!(fs::read(dest.list()).unwrap(), staged);
    assert_eq!(
        reply["installed"]["list"]["sha256"],
        format!("{:x}", Sha256::digest(&staged))
    );
    let posted = rig.hosts.posted.lock().unwrap();
    assert_eq!(posted.len(), 1);
    assert_eq!(posted[0].as_bytes(), image);
}

#[tokio::test]
async fn import_install_refuses_a_preparation_made_for_another_request() {
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let id = rig.prepared_id("pi", PI_ID, "prepare").await;
    for (field, value) in [
        ("import_id", json!("other-import")),
        ("tag_floor", json!(40)),
        ("session", json!("00000000-0000-4000-8000-000000000001")),
        ("harness", json!("opencode2")),
    ] {
        let mut params = prepare_params("pi", PI_ID, &format!("install-{field}"));
        params["prepare_id"] = json!(id);
        if matches!(field, "session" | "harness") {
            params["source"][field] = value;
        } else {
            params[field] = value;
        }
        let request: Install = serde_json::from_value(params).unwrap();
        assert_eq!(
            rig.serve(request).await.unwrap_err(),
            prepared::mismatch(),
            "{field}"
        );
    }
    assert_eq!(rig.preparation(&id), state("ready", None, false));
    assert_eq!(rig.rows("thalamus_import_claim"), 0);
    assert_eq!(rig.receipts(), 1);
    assert!(rig
        .serve(install_of("pi", PI_ID, "install", &id))
        .await
        .is_ok());
}

#[tokio::test]
async fn import_prepare_and_install_keys_never_cross_flows() {
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let id = rig.prepared_id("pi", PI_ID, "prepare").await;
    let mut changed = prepare_params("pi", PI_ID, "prepare");
    changed["tag_floor"] = json!(40);
    assert_eq!(
        rig.prepare_call(serde_json::from_value(changed).unwrap())
            .await
            .unwrap_err()
            .code,
        "request_key_conflict"
    );
    // While the preparation waits for its install, an install that reads the source is busy.
    assert_eq!(
        rig.serve(request("pi", PI_ID, "legacy"))
            .await
            .unwrap_err()
            .code,
        "busy"
    );
    let install = || install_of("pi", PI_ID, "install", &id);
    rig.serve(install()).await.unwrap();
    // An install key names one request, with or without a preparation.
    assert_eq!(
        rig.serve(request("pi", PI_ID, "install"))
            .await
            .unwrap_err()
            .code,
        "request_key_conflict"
    );
    let other = format!("prep_{}", "b".repeat(64));
    assert_eq!(
        rig.serve(install_of("pi", PI_ID, "install", &other))
            .await
            .unwrap_err()
            .code,
        "request_key_conflict"
    );

    // An unprepared claim of the older flow holds the source against a preparation and
    // can't be finished by an install of one.
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    assert!(matches!(
        rig.begin(&request("pi", PI_ID, "legacy")),
        Claim::NewOrClaimed
    ));
    assert_eq!(
        rig.prepare_source("pi", PI_ID, "prepare")
            .await
            .unwrap_err()
            .code,
        "busy"
    );
    assert_eq!(rig.rows("thalamus_import_preparation"), 0);
    assert_eq!(
        rig.serve(install_of("pi", PI_ID, "legacy", &other))
            .await
            .unwrap_err()
            .code,
        "request_key_conflict"
    );
    let reply = rig.serve(request("pi", PI_ID, "legacy")).await.unwrap();
    assert_eq!(reply["installed"]["tag_highest"], 42);
}

#[tokio::test]
async fn import_preparation_of_a_busy_source_is_refused_and_the_first_stays_installable() {
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let id = rig.prepared_id("pi", PI_ID, "first").await;
    assert_eq!(
        rig.prepare_source("pi", PI_ID, "second")
            .await
            .unwrap_err()
            .code,
        "busy"
    );
    let install = || install_of("pi", PI_ID, "install", &id);
    {
        let _gate = Gate::take(&rig.f.runner, "pi", PI_ID).unwrap();
        for reply in [
            rig.prepare_source("pi", PI_ID, "first").await,
            rig.discard(&id).await,
            rig.serve(install()).await,
        ] {
            assert_eq!(reply.unwrap_err().code, "busy");
        }
    }
    assert_eq!(rig.preparation(&id), state("ready", None, false));
    assert_eq!(rig.rows("thalamus_import_preparation"), 1);
    assert_eq!(rig.receipts(), 1);
    let reply = rig.serve(install()).await.unwrap();
    assert_eq!(reply["installed"]["tag_highest"], 42);
    assert_eq!(
        rig.prepare_source("pi", PI_ID, "second").await.unwrap_err(),
        already_installed(&rig.dest(&install()).reference)
    );
}

#[tokio::test]
async fn import_lost_install_reply_finishes_the_claimed_snapshot_after_expiry() {
    let mut rig = Rig::new();
    let conn = opencode_db(&rig.location);
    let id = rig.prepared_id("opencode2", OC_ID, "prepare").await;
    let staged = fs::read(rig.staging_of(&id).join("list.json")).unwrap();
    let install = || install_of("opencode2", OC_ID, "install", &id);
    rig.hosts.lose_reply.store(true, Ordering::SeqCst);
    assert_eq!(
        rig.serve(install()).await.unwrap_err().code,
        "host_unavailable"
    );
    rig.hosts.lose_reply.store(false, Ordering::SeqCst);
    assert_eq!(rig.preparation(&id), state("claimed", None, false));
    // Neither discard nor expiry takes a snapshot that an install has claimed.
    assert_eq!(rig.discard(&id).await.unwrap(), json!({"discarded": false}));
    rig.advance(2 * LIFETIME_MS);
    assert_eq!(rig.f.runner.clean_import_preparations().await, 0);
    assert!(rig.staging_of(&id).join("list.json").exists());
    append_oc(
        &conn,
        "user",
        r#"{"time":{"created":200},"text":"source has grown"}"#,
    );
    rig.restart();
    let reply = rig.serve(install()).await.unwrap();
    assert_eq!(fs::read(rig.dest(&install()).list()).unwrap(), staged);
    assert_eq!(rig.hosts.posted.lock().unwrap().len(), 1);
    assert!(!rig.staging_of(&id).exists());
    rig.restart();
    assert_eq!(encoded(&rig.serve(install()).await), encoded(&Ok(reply)));
}

#[tokio::test]
async fn import_prepared_opencode_retry_refuses_an_unproven_session_before_post() {
    let mut rig = Rig::new();
    drop(opencode_db(&rig.location));
    let id = rig.prepared_id("opencode2", OC_ID, "prepare").await;
    let install = || install_of("opencode2", OC_ID, "interrupted", &id);
    rig.stop_before_post(install()).await;
    assert_eq!(rig.preparation(&id), state("claimed", None, false));
    fs::remove_file(&rig.location).unwrap();
    rig.restart();

    let unrelated = json!({"id": OC_ID, "title": "unrelated", "metadata": {
        (OC_MARKER_KEY): Uuid::new_v4()
    }});
    rig.assert_opencode_retry_refuses_unproven_session(install, unrelated)
        .await;
    rig.assert_opencode_retry_refuses_unproven_session(install, json!({"id": OC_ID}))
        .await;
    let image: Value =
        serde_json::from_slice(&fs::read(rig.dest(&install()).image()).unwrap()).unwrap();
    let mut info = image["info"].clone();
    let marker = info["metadata"][OC_MARKER_KEY].clone();
    info["metadata"][OC_MARKER_KEY] = json!([marker]);
    rig.assert_opencode_retry_refuses_unproven_session(install, info)
        .await;
    let mut info = image["info"].clone();
    info["id"] = json!("ses_different");
    rig.assert_opencode_retry_refuses_unproven_session(install, info)
        .await;
    assert_eq!(rig.preparation(&id), state("claimed", None, false));
    assert!(rig.staging_of(&id).join("image").exists());
    *rig.hosts.destination.lock().unwrap() = None;
    assert!(rig.serve(install()).await.is_ok());
    assert_eq!(rig.hosts.posted.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn import_prepared_transfer_rechecks_the_key_after_preflight() {
    assert_prepared_preflight_key_conflict(false).await;
}

#[tokio::test]
async fn import_prepared_refusal_rechecks_the_key_after_preflight() {
    assert_prepared_preflight_key_conflict(true).await;
}

async fn assert_prepared_preflight_key_conflict(prepared_destination_occupied: bool) {
    let mut rig = Rig::new();
    let _source = opencode_db(&rig.location);
    let id = rig.prepared_id("opencode2", OC_ID, "prepare").await;
    rig.pi_source(&[pi_row("other source", None)]);
    let prepared = install_of("opencode2", OC_ID, "shared", &id);
    let direct = || request("pi", PI_ID, "shared");
    if prepared_destination_occupied {
        *rig.hosts.destination.lock().unwrap() = Some(json!({"id": OC_ID, "title": "existing"}));
    } else {
        // A refusal leaves a receipt but no claim that would stop a duplicate key on insert.
        let target = rig.pi_destination(&direct());
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::write(target, "occupied").unwrap();
    }

    let (entered, in_preflight) = oneshot::channel();
    let (resume, wait_for_direct) = oneshot::channel();
    *rig.hosts.session_lookup_pause.lock().unwrap() = Some((entered, wait_for_direct));
    let finish_direct = async {
        in_preflight.await.unwrap();
        let reply = rig.serve(direct()).await;
        if prepared_destination_occupied {
            assert!(reply.is_ok(), "{reply:?}");
        } else {
            assert_eq!(reply, Err(destination_exists()));
        }
        resume.send(()).unwrap();
        reply
    };
    let (loser, winner) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(rig.serve(prepared), finish_direct)
    })
    .await
    .expect("the direct install should finish while prepared preflight is paused");

    let posts = rig.hosts.posted.lock().unwrap().len();
    let refusal = loser.unwrap_err();
    assert_eq!((refusal.code.as_str(), posts), ("request_key_conflict", 0));
    assert_eq!(rig.preparation(&id), state("ready", None, false));
    assert!(rig.staging_of(&id).join("image").exists());
    assert_eq!(rig.receipts(), 2);
    assert_eq!(
        rig.rows("thalamus_import_claim"),
        i64::from(prepared_destination_occupied)
    );
    assert_eq!(encoded(&rig.serve(direct()).await), encoded(&winner));
    *rig.hosts.destination.lock().unwrap() = None;
    rig.serve(install_of("opencode2", OC_ID, "fresh", &id))
        .await
        .unwrap();
}

#[tokio::test]
async fn import_discard_is_idempotent_and_a_discarded_id_stays_gone() {
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let prepare = || prepare_request("pi", PI_ID, "prepare");
    let prepared = rig.prepare_call(prepare()).await.unwrap();
    let id = prepared["prepared"]["prepare_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(rig.discard(&id).await.unwrap(), json!({"discarded": true}));
    assert!(!rig.staging_of(&id).exists());
    assert_eq!(rig.preparation(&id), state("gone", Some("discarded"), true));
    rig.restart();
    assert_eq!(rig.discard(&id).await.unwrap(), json!({"discarded": true}));
    assert_eq!(
        rig.discard(&format!("prep_{}", "0".repeat(64)))
            .await
            .unwrap(),
        json!({"discarded": true})
    );
    let install = || install_of("pi", PI_ID, "install", &id);
    assert_eq!(rig.serve(install()).await.unwrap_err(), prepared::gone());
    // Replaying the prepare key answers as before but can't bring the id back.
    assert_eq!(
        encoded(&rig.prepare_call(prepare()).await),
        encoded(&Ok(prepared))
    );
    assert_eq!(rig.serve(install()).await.unwrap_err(), prepared::gone());
    assert!(!rig.pi_destination(&install()).exists());
    assert_eq!(rig.rows("thalamus_import_claim"), 0);
    // A fresh key prepares the source again under a new id.
    let fresh = rig.prepared_id("pi", PI_ID, "prepare-again").await;
    assert_ne!(fresh, id);
    assert!(rig
        .serve(install_of("pi", PI_ID, "install-again", &fresh))
        .await
        .is_ok());
    // Installing the same source from a fresh preparation does not revive the discarded id.
    assert_eq!(rig.serve(install()).await.unwrap_err(), prepared::gone());
}

#[tokio::test]
async fn import_preparations_expire_and_their_staging_is_cleaned_once() {
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let id = rig.prepared_id("pi", PI_ID, "prepare").await;
    rig.advance(LIFETIME_MS - 1);
    assert_eq!(rig.f.runner.clean_import_preparations().await, 0);
    assert_eq!(rig.preparation(&id), state("ready", None, false));
    rig.advance(1);
    let install = || install_of("pi", PI_ID, "install", &id);
    assert_eq!(rig.serve(install()).await.unwrap_err(), prepared::gone());
    assert!(rig.staging_of(&id).exists());
    assert_eq!(rig.f.runner.clean_import_preparations().await, 1);
    assert!(!rig.staging_of(&id).exists());
    assert_eq!(rig.preparation(&id), state("gone", Some("expired"), true));
    assert_eq!(rig.f.runner.clean_import_preparations().await, 0);
    assert_eq!(rig.discard(&id).await.unwrap(), json!({"discarded": true}));
    assert_eq!(rig.serve(install()).await.unwrap_err(), prepared::gone());

    // A new preparation of the source releases an expired one before the cleanup pass.
    let second = rig.prepared_id("pi", PI_ID, "second").await;
    rig.advance(LIFETIME_MS);
    let third = rig.prepared_id("pi", PI_ID, "third").await;
    assert_eq!(
        rig.preparation(&second),
        state("gone", Some("expired"), true)
    );
    assert!(!rig.staging_of(&second).exists());
    assert!(rig
        .serve(install_of("pi", PI_ID, "install-third", &third))
        .await
        .is_ok());
}

#[tokio::test]
async fn import_expired_preparation_stays_gone_while_another_install_holds_the_source() {
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let id = rig.prepared_id("pi", PI_ID, "prepare").await;
    rig.advance(LIFETIME_MS);
    let direct = request("pi", PI_ID, "direct");
    assert!(matches!(rig.begin(&direct), Claim::NewOrClaimed));
    let expired = || install_of("pi", PI_ID, "expired-install", &id);
    assert_eq!(rig.serve(expired()).await.unwrap_err(), prepared::gone());
    rig.serve(direct).await.unwrap();
    assert_eq!(rig.preparation(&id), state("ready", None, false));
    assert_eq!(rig.serve(expired()).await.unwrap_err(), prepared::gone());
}

#[tokio::test]
async fn import_an_abandoned_preparation_restarts_or_is_cleaned() {
    let mut rig = Rig::new();
    let journal = rig.pi_source(&[pi_row("first", None)]);
    let request = prepare_request("pi", PI_ID, "prepare");
    let digest = request_digest(&request).unwrap();
    let id = prepared::prepare_id(&digest);
    rig.abandoned(&id, "prepare", &digest, PI_ID);
    rig.restart();
    // The same key never answered, so it starts again from the source.
    let reply = rig.prepare_call(request).await.unwrap();
    assert_eq!(reply["prepared"]["prepare_id"], id);
    assert_eq!(
        fs::read(rig.staging_of(&id).join("image")).unwrap(),
        fs::read(&journal).unwrap()
    );
    // Another source's abandoned preparation is ended and cleaned by the cleanup pass.
    let other = format!("prep_{}", "c".repeat(64));
    rig.abandoned(
        &other,
        "other",
        "digest",
        "00000000-0000-4000-8000-000000000009",
    );
    assert_eq!(rig.f.runner.clean_import_preparations().await, 1);
    assert_eq!(
        rig.preparation(&other),
        state("gone", Some("abandoned"), true)
    );
    assert!(!rig.staging_of(&other).exists());
    assert_eq!(rig.preparation(&id), state("ready", None, false));
    assert_eq!(
        rig.discard(&other).await.unwrap(),
        json!({"discarded": true})
    );
}

#[tokio::test]
async fn import_a_restarted_preparation_expires_after_a_failed_cleanup() {
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let request = || prepare_request("pi", PI_ID, "prepare");
    let digest = request_digest(&request()).unwrap();
    let id = prepared::prepare_id(&digest);
    // An attempt stopped part way, and its staging path holds something a folder removal
    // can't take, so the first cleanup pass ends it but can't clean it.
    rig.abandoned(&id, "prepare", &digest, PI_ID);
    fs::remove_dir_all(rig.staging_of(&id)).unwrap();
    fs::write(rig.staging_of(&id), "not a folder").unwrap();
    rig.restart();
    assert_eq!(rig.f.runner.clean_import_preparations().await, 0);
    assert_eq!(
        rig.preparation(&id),
        state("gone", Some("abandoned"), false)
    );
    // The obstruction goes and the same key, which never answered, prepares again.
    fs::remove_file(rig.staging_of(&id)).unwrap();
    let reply = rig.prepare_call(request()).await.unwrap();
    assert_eq!(reply["prepared"]["prepare_id"], id);
    assert_eq!(rig.preparation(&id), state("ready", None, false));
    // Its expiry is found by the next pass like any other's.
    rig.advance(LIFETIME_MS);
    assert_eq!(rig.f.runner.clean_import_preparations().await, 1);
    assert_eq!(rig.preparation(&id), state("gone", Some("expired"), true));
    assert!(!rig.staging_of(&id).exists());
}

#[tokio::test]
async fn import_install_of_a_preparation_refuses_an_occupied_destination() {
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let id = rig.prepared_id("pi", PI_ID, "prepare").await;
    let install = || install_of("pi", PI_ID, "install", &id);
    let target = rig.pi_destination(&install());
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, "occupied").unwrap();
    let refusal = rig.serve(install()).await.unwrap_err();
    assert_eq!(refusal, destination_exists());
    assert_eq!(fs::read_to_string(&target).unwrap(), "occupied");
    assert_eq!(rig.rows("thalamus_import_claim"), 0);
    assert_eq!(rig.preparation(&id), state("ready", None, false));
    assert!(rig.staging_of(&id).join("image").exists());
    fs::remove_file(&target).unwrap();
    rig.restart();
    assert_eq!(encoded(&rig.serve(install()).await), encoded(&Err(refusal)));
    assert!(rig
        .serve(install_of("pi", PI_ID, "install-free", &id))
        .await
        .is_ok());

    let rig = Rig::new();
    let _source = opencode_db(&rig.location);
    let id = rig.prepared_id("opencode2", OC_ID, "prepare").await;
    *rig.hosts.destination.lock().unwrap() = Some(json!({"id": OC_ID, "title": "existing"}));
    assert_eq!(
        rig.serve(install_of("opencode2", OC_ID, "install", &id))
            .await
            .unwrap_err(),
        destination_exists()
    );
    assert!(rig.hosts.posted.lock().unwrap().is_empty());
    assert_eq!(rig.preparation(&id), state("ready", None, false));
}

#[tokio::test]
async fn import_install_of_a_preparation_refuses_a_corrupt_snapshot() {
    for file in ["image", "list.json", "entries.json", "ranges.json"] {
        let mut rig = Rig::new();
        rig.pi_source(&[pi_row("first", None)]);
        let id = rig.prepared_id("pi", PI_ID, "prepare").await;
        let path = rig.staging_of(&id).join(file);
        let mut content = fs::read(&path).unwrap();
        content.push(b' ');
        fs::write(&path, content).unwrap();
        let install = || install_of("pi", PI_ID, "install", &id);
        assert_eq!(
            rig.serve(install()).await.unwrap_err().code,
            "unavailable",
            "{file}"
        );
        assert!(!rig.pi_destination(&install()).exists(), "{file}");
        assert!(!rig.dest(&install()).list().exists(), "{file}");
        assert_eq!(rig.rows("thalamus_import_claim"), 0, "{file}");
        assert_eq!(rig.preparation(&id), state("ready", None, false), "{file}");
    }
    let rig = Rig::new();
    let _source = opencode_db(&rig.location);
    let id = rig.prepared_id("opencode2", OC_ID, "prepare").await;
    fs::write(rig.staging_of(&id).join("image"), "{}").unwrap();
    assert_eq!(
        rig.serve(install_of("opencode2", OC_ID, "install", &id))
            .await
            .unwrap_err()
            .code,
        "unavailable"
    );
    assert!(rig.hosts.posted.lock().unwrap().is_empty());
}

/// Put back the staging of a released preparation and mark its cleanup as not done, as a
/// crash between the install's commit and the removal leaves it. With `removable` false
/// the staging path is a plain file, which a folder removal can't take.
fn staging_left(rig: &Rig, id: &str, removable: bool) {
    let path = rig.staging_of(id);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    if removable {
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("image"), "left behind").unwrap();
    } else {
        // A removal of a folder fails on a plain file, deterministically.
        fs::write(&path, "not a folder").unwrap();
    }
    rig.f
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE thalamus_import_preparation SET cleaned=0 WHERE prepare_id=?1",
                [id],
            )
        })
        .unwrap();
}

#[tokio::test]
async fn import_cleanup_retries_released_staging_and_removes_only_staging() {
    let mut rig = Rig::new();
    let journal = rig.pi_source(&[pi_row("first", None)]);
    let other = "00000000-0000-4000-8000-000000000007";
    let text = fs::read_to_string(&journal).unwrap();
    fs::write(
        journal.with_file_name("other.jsonl"),
        text.replace(PI_ID, other),
    )
    .unwrap();
    let mut installed = Vec::new();
    for native in [PI_ID, other] {
        let id = rig
            .prepared_id("pi", native, &format!("prepare-{native}"))
            .await;
        let install = install_of("pi", native, &format!("install-{native}"), &id);
        let dest = rig.dest(&install);
        let target = rig.pi_destination(&install);
        let reply = rig.serve(install).await.unwrap();
        // The commit released the preparation and its staging went right after.
        assert_eq!(rig.preparation(&id), state("claimed", None, true));
        assert!(!rig.staging_of(&id).exists());
        installed.push((native, id, dest, target, reply));
    }
    let (receipts, claims) = (rig.receipts(), rig.rows("thalamus_import_claim"));
    let published: Vec<_> = installed
        .iter()
        .map(|(_, _, dest, target, _)| {
            [target.clone(), dest.list(), dest.entries()].map(|path| fs::read(path).unwrap())
        })
        .collect();
    // As if both removals never happened: the first one's staging can't be removed.
    let (stuck, freed) = (&installed[0].1, &installed[1].1);
    staging_left(&rig, stuck, false);
    staging_left(&rig, freed, true);
    rig.restart();
    assert_eq!(rig.f.runner.clean_import_preparations().await, 1);
    assert!(rig.staging_of(stuck).is_file());
    assert!(!rig.staging_of(freed).exists());
    assert_eq!(rig.preparation(stuck), state("claimed", None, false));
    assert_eq!(rig.preparation(freed), state("claimed", None, true));
    // A failed removal waits for a later pass instead of coming first in every pass.
    assert_eq!(rig.f.runner.clean_import_preparations().await, 0);
    assert!(rig.staging_of(stuck).is_file());
    fs::remove_file(rig.staging_of(stuck)).unwrap();
    staging_left(&rig, stuck, true);
    rig.advance(prepared::CLEANUP_EVERY.as_millis() as u64);
    assert_eq!(rig.f.runner.clean_import_preparations().await, 1);
    assert!(!rig.staging_of(stuck).exists());
    assert_eq!(rig.preparation(stuck), state("claimed", None, true));
    assert_eq!(rig.f.runner.clean_import_preparations().await, 0);
    // Only staging went: the published chats, receipts, claims and replies stay.
    assert_eq!(rig.receipts(), receipts);
    assert_eq!(rig.rows("thalamus_import_claim"), claims);
    assert_eq!(rig.rows("thalamus_import_installed"), 2);
    for ((native, id, dest, target, reply), files) in installed.into_iter().zip(published) {
        assert_eq!(
            [target, dest.list(), dest.entries()].map(|path| fs::read(path).unwrap()),
            files
        );
        let install = install_of("pi", native, &format!("install-{native}"), &id);
        assert_eq!(encoded(&rig.serve(install).await), encoded(&Ok(reply)));
        assert_eq!(rig.discard(&id).await.unwrap(), json!({"discarded": false}));
    }
}

#[tokio::test]
async fn import_install_refused_after_its_claim_releases_the_preparation() {
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let id = rig.prepared_id("pi", PI_ID, "prepare").await;
    let install = || install_of("pi", PI_ID, "install", &id);
    let digest = request_digest(&install()).unwrap();
    let dest = rig.dest(&install());
    // A stop right after the preparation was handed to the install's claim.
    rig.f
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE thalamus_import_preparation SET state='claimed', install_key='install'
                 WHERE prepare_id=?1",
                [&id],
            )?;
            tx.execute(
                "INSERT INTO thalamus_import_claim (harness, session, request_key, request_digest,
                    session_ref_new, phase, image_sha256, list_sha256, entries_sha256,
                    ranges_sha256, fingerprint)
                 SELECT harness, session, 'install', ?2, ?3, 'prepared', image_sha256, list_sha256,
                    entries_sha256, ranges_sha256, fingerprint
                 FROM thalamus_import_preparation WHERE prepare_id=?1",
                params![id, digest, dest.reference],
            )
        })
        .unwrap();
    // Expiry and discard leave the claimed snapshot alone.
    rig.advance(2 * LIFETIME_MS);
    assert_eq!(rig.f.runner.clean_import_preparations().await, 0);
    assert_eq!(rig.discard(&id).await.unwrap(), json!({"discarded": false}));
    assert!(rig.staging_of(&id).join("image").exists());
    // Another chat took the destination meanwhile: the retry refuses for good.
    let target = rig.pi_destination(&install());
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, "occupied").unwrap();
    rig.restart();
    let refusal = rig.serve(install()).await.unwrap_err();
    assert_eq!(refusal, destination_exists());
    assert_eq!(fs::read_to_string(&target).unwrap(), "occupied");
    assert_eq!(rig.rows("thalamus_import_claim"), 0);
    assert_eq!(rig.preparation(&id), state("claimed", None, true));
    assert!(!rig.staging_of(&id).exists());
    assert!(!dest.list().exists());
    rig.restart();
    assert_eq!(encoded(&rig.serve(install()).await), encoded(&Err(refusal)));
    assert_eq!(rig.discard(&id).await.unwrap(), json!({"discarded": false}));
    assert_eq!(
        rig.serve(install_of("pi", PI_ID, "install-again", &id))
            .await
            .unwrap_err(),
        prepared::gone()
    );
}

/// The dispatcher's reply to one management request from prefrontal, as a response or
/// error body.
#[cfg(feature = "test-support")]
async fn dispatch_sample(runner: &crate::runner::Runner, request: &Value) -> Value {
    let bytes = serde_json::to_vec(request).unwrap();
    let op = app::operation(&bytes).unwrap();
    let prefrontal = stand_in::owner().principal.unwrap();
    let reply = match app::admit(op, Some(&prefrontal), false, false) {
        Ok(()) => match app::decode(&bytes) {
            Ok(request) => app::serve(runner, request, false).await,
            Err(refusal) => Err(refusal),
        },
        Err(refusal) => Err(refusal),
    };
    match reply {
        Ok(result) => json!({"result": result}),
        Err(refusal) => json!({"error": refusal}),
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn import_record_prepare_samples_v1() {
    use thalamus_harness_runner::test_assembly::{
        use_module_assembly, ModuleAssembly, TEST_MOVE_FALLBACKS,
    };

    const CHILD: &str = "THALAMUS_TEST_IMPORT_PREPARE_SAMPLES_CHILD";
    let Some(output) = std::env::var_os("THALAMUS_TEST_IMPORT_PREPARE_SAMPLES_DIR") else {
        return;
    };
    // The sources and the stand-in hosts are process-wide, so a child process records.
    let Some(root) = std::env::var_os(CHILD) else {
        let isolated = tempfile::tempdir().unwrap();
        let root = isolated.path();
        let (_, module) = module_path!().split_once("::").unwrap();
        let test = format!("{module}::import_record_prepare_samples_v1");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture"])
            .env(CHILD, root)
            .env("HOME", root)
            .env("XDG_DATA_HOME", root)
            .env("PI_CODING_AGENT_DIR", root.join("pi"))
            .status()
            .unwrap();
        assert!(status.success() && root.join("checked").is_file());
        return;
    };
    let root = PathBuf::from(root);
    let output = PathBuf::from(output);
    fs::create_dir_all(&output).unwrap();
    let pi = root.join("pi/sessions/example");
    let opencode = root.join("opencode/opencode.db");
    fs::create_dir_all(&pi).unwrap();
    fs::create_dir_all(opencode.parent().unwrap()).unwrap();
    let chat = "b41066f2-a457-4af0-b448-84966ac0baeb";
    let expiring = "00000000-0000-4000-8000-000000000022";
    for (native, file) in [(chat, "sample.jsonl"), (expiring, "expiring.jsonl")] {
        let stamp = "2026-01-01T00:00:00Z";
        let rows = [
            json!({"type":"session","version":3,"id":native,"cwd":"/home/example/work/sample","timestamp":stamp}),
            json!({"type":"message","id":"demo-user","parentId":null,"timestamp":stamp,
                   "message":{"role":"user","content":[{"type":"text","text":"Read the example."}]}}),
            json!({"type":"message","id":"demo-answer","parentId":"demo-user","timestamp":stamp,
                   "message":{"role":"assistant","content":[{"type":"text","text":"The example has a heading."}]}}),
        ];
        let journal: String = rows.iter().map(|row| format!("{row}\n")).collect();
        fs::write(pi.join(file), journal).unwrap();
    }
    let conn = opencode_source(&opencode);
    conn.execute("UPDATE session_v2 SET version = '1.19.6'", [])
        .unwrap();
    add_oc_row(
        &conn,
        1,
        "msg_sample_user",
        "user",
        json!({"text":"Read the example."}),
        false,
    );
    add_oc_row(
        &conn,
        2,
        "msg_sample_old",
        "assistant",
        json!({"content":[{"type":"text","text":"Old converter output.","state":{}}]}),
        false,
    );
    drop(conn);

    // The destination checks ask a stand-in that reports no OpenCode chat exists,
    // without starting a host.
    use_module_assembly(ModuleAssembly {
        adapters: crate::runner_assembly::adapters(),
        move_hosts: |_| Box::new(Hosts::default()),
        fallbacks: TEST_MOVE_FALLBACKS,
    });
    let f = fixture_for("pi");
    f.runner.set_harness_move_root(f._dir.path().to_owned());
    f.clock.store(1_797_523_200_000, Ordering::SeqCst);
    let mut samples: Vec<(&str, Value)> = Vec::new();
    let mut record = |name: &'static str, value: Value| samples.push((name, value));
    let prepare = |key: &str, native: &str| {
        json!({"method":app::PREPARE,"params":{"request_key":key,"import_id":"import-example",
            "source":{"harness":"pi","session":native},"tag_floor":4821}})
    };
    let install = |key: &str, native: &str, id: &Value| {
        let mut request = prepare(key, native);
        request["method"] = json!(app::INSTALL);
        request["params"]["prepare_id"] = id.clone();
        request
    };
    let discard = |id: &Value| json!({"method":app::DISCARD,"params":{"prepare_id":id}});
    let runner = &f.runner;

    let request = prepare("prepare-example", chat);
    let prepared = dispatch_sample(runner, &request).await;
    let id = prepared["result"]["prepared"]["prepare_id"].clone();
    assert!(id.is_string(), "{prepared}");
    assert_eq!(dispatch_sample(runner, &request).await, prepared);
    record("prepare.request.json", request);
    record("prepare.reply.json", prepared);

    let request = prepare("prepare-second", chat);
    let busy = dispatch_sample(runner, &request).await;
    assert_eq!(busy["error"]["code"], "busy");
    record("busy.request.json", request);
    record("busy.reply.json", busy);

    let mut request = install("install-mismatch", chat, &id);
    request["params"]["tag_floor"] = json!(4820);
    let mismatch = dispatch_sample(runner, &request).await;
    assert_eq!(mismatch["error"]["code"], "prepare_mismatch");
    record("mismatch.request.json", request);
    record("mismatch.reply.json", mismatch);

    let request = install("install-example", chat, &id);
    let installed = dispatch_sample(runner, &request).await;
    assert!(installed["result"]["installed"].is_object(), "{installed}");
    assert_eq!(dispatch_sample(runner, &request).await, installed);
    record("install.request.json", request);
    record("install.reply.json", installed);

    let request = discard(&id);
    let kept = dispatch_sample(runner, &request).await;
    assert_eq!(kept, json!({"result":{"discarded":false}}));
    record("discard-installed.request.json", request);
    record("discard-installed.reply.json", kept);

    let request = json!({"method":app::PREPARE,"params":{"request_key":"prepare-old",
        "import_id":"sample-old-converter","source":{"harness":"opencode2","session":OC_ID},
        "tag_floor":100}});
    let unsupported = dispatch_sample(runner, &request).await;
    assert_eq!(unsupported["error"]["code"], "unsupported");
    assert_eq!(dispatch_sample(runner, &request).await, unsupported);
    record("unsupported.request.json", request);
    record("unsupported.reply.json", unsupported);

    let request = prepare("prepare-expiring", expiring);
    let prepared = dispatch_sample(runner, &request).await;
    let expired_id = prepared["result"]["prepared"]["prepare_id"].clone();
    record("prepare-expiring.request.json", request);
    record("prepare-expiring.reply.json", prepared);
    f.clock.fetch_add(LIFETIME_MS, Ordering::SeqCst);
    let request = install("install-expired", expiring, &expired_id);
    let gone = dispatch_sample(runner, &request).await;
    assert_eq!(gone["error"]["code"], "prepare_gone");
    record("expired.request.json", request);
    record("expired.reply.json", gone);

    let request = prepare("prepare-discard", expiring);
    let prepared = dispatch_sample(runner, &request).await;
    let discarded_id = prepared["result"]["prepared"]["prepare_id"].clone();
    record("prepare-discard.request.json", request);
    record("prepare-discard.reply.json", prepared);
    let request = discard(&discarded_id);
    let first = dispatch_sample(runner, &request).await;
    assert_eq!(first, json!({"result":{"discarded":true}}));
    assert_eq!(dispatch_sample(runner, &request).await, first);
    record("discard.request.json", request);
    record("discard.reply.json", first);
    let request = install("install-discarded", expiring, &discarded_id);
    let gone = dispatch_sample(runner, &request).await;
    assert_eq!(gone["error"]["code"], "prepare_gone");
    record("discarded.request.json", request);
    record("discarded.reply.json", gone);

    let request = json!({"method":app::INSTALL,"params":{"request_key":"install-null",
        "import_id":"import-example","source":{"harness":"pi","session":chat},
        "tag_floor":4821,"prepare_id":null}});
    let invalid = dispatch_sample(runner, &request).await;
    assert_eq!(invalid["error"]["code"], "invalid_params");
    record("null-prepare-id.request.json", request);
    record("null-prepare-id.reply.json", invalid);

    for (name, value) in samples {
        let mut bytes = serde_json::to_vec_pretty(&value).unwrap();
        bytes.push(b'\n');
        fs::write(output.join(name), bytes).unwrap();
    }
    fs::write(root.join("checked"), []).unwrap();
}
