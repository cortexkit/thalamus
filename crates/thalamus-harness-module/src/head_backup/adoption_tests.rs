//! Adopting an OpenCode head onto the Thalamus runner adds a runner binding to
//! Entorhinal's `agent.sessions` and writes compaction marker pairs into
//! OpenCode's database at a cut's logical, older, time. Head backup must keep
//! backing the head up under the same stream through both, and must name the
//! head in status when core's registry row stops describing it as an OpenCode
//! head, rather than quietly stop backing it up.
use super::*;

const MACHINE: &str = "11111111111111111111111111111111";

type CoreSource =
    source::CoreHeads<QueriesFake, source::RegistryRoots<QueriesFake, source::NativeEvidence>>;

/// Points the fixture's backup at core's registry. Each `listing()` call, made
/// directly or by a backup pass, consumes one page pushed with `list_once`.
fn core_source(f: &Fixture) -> (Arc<QueriesFake>, Arc<CoreSource>) {
    let q = Arc::new(QueriesFake::default());
    *q.enumeration.lock().unwrap() = enumeration(&[PathBuf::from(&f.head.project_root)]);
    let roots = source::RegistryRoots::new(
        q.clone(),
        source::NativeEvidence {
            store: None,
            opencode: Some(f.rows.clone()),
            pi_sessions: None,
        },
    );
    let heads = Arc::new(source::CoreHeads::new(
        q.clone(),
        roots,
        Some(subc_protocol::MachineId::parse(MACHINE).unwrap()),
    ));
    f.backup.set_source(heads.clone());
    (q, heads)
}

/// The registry row core holds for the fixture's head before adoption: agent
/// `head`, named like the fixture's head, resident live in OpenCode session `head`.
fn head_agent() -> Value {
    let mut row = agent("head", "head", "live");
    row["name"] = "operator".into();
    row
}

fn list_once(q: &QueriesFake, row: Value) {
    q.pages.lock().unwrap().push(json!({ "agents": [row] }));
}

fn head_backup_status(f: &mut Fixture) -> Value {
    let request = request("agent_data.status", &f.head);
    let door = f.door();
    let status = f
        .backup
        .dispatch(&mut f.ledger, &request, &door, |l, d| {
            l.agent_data(&request, &Idle, d)
        })
        .unwrap();
    status["head_backup"].clone()
}

fn stream_refs(f: &Fixture) -> Vec<String> {
    f.backup
        .store
        .with_read(|c| {
            let mut query = c.prepare("SELECT ref FROM hb_state ORDER BY ref")?;
            let rows = query.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap()
}

#[test]
fn runner_binding_keeps_the_head_listed_under_the_same_stream() {
    let mut f = Fixture::new("opencode");
    let (q, heads) = core_source(&f);
    let before = stream_ref("opencode", &f.head.project_root, "head");
    list_once(&q, head_agent());
    let listed = heads.listing().unwrap();
    assert_eq!(listed.heads, vec![f.head.clone()]);
    assert_eq!(listed.heads[0].reference(), before);
    list_once(&q, head_agent());
    f.tick(0);
    let first = f.state();

    // After adoption the head also has the runner's session binding. The
    // residence row head backup reads stays exactly as it was.
    let mut adopted = head_agent();
    adopted["sessions"] = json!([{
        "runner": "thalamus-harness", "session": "runner-session-1", "harness": "opencode",
        "ref": before, "ref_kind": "opencode-session", "project_root": f.head.project_root,
        "ended_at_ms": null,
    }]);
    list_once(&q, adopted.clone());
    let listed = heads.listing().unwrap();
    assert_eq!(listed.heads, vec![f.head.clone()]);
    assert_eq!(listed.heads[0].reference().as_bytes(), before.as_bytes());
    assert_eq!(
        listed.identities.get(&before).map(String::as_str),
        Some("head")
    );

    f.database()
        .execute(
            "UPDATE message SET data='after adoption',time_updated=2 WHERE id='msg-head'",
            [],
        )
        .unwrap();
    list_once(&q, adopted);
    // Past the backstop, so the pass hands pending bytes to Engram.
    f.tick(960);
    assert_eq!(stream_refs(&f), vec![before.clone()]);
    let after = f.state();
    assert!(after.stream.length > first.stream.length);
    assert!(after.uploaded > 0);
    let admits: Vec<_> = f
        .fake
        .calls()
        .into_iter()
        .filter(|(m, _)| m == "session.admit")
        .collect();
    assert!(!admits.is_empty());
    assert!(admits.iter().all(|(_, p)| p["sessionRef"] == before));
    let held = f.fake.stream(&before, STREAM);
    assert_eq!(held.len() as u64, after.uploaded);
    assert!(f.stream_bytes(&after.stream).starts_with(&held));
    assert_eq!(f.backup.pause_status().unwrap(), json!([]));
    assert_eq!(f.backup.retry_status().unwrap(), json!([]));
}

#[test]
fn marker_pair_written_at_an_older_time_is_still_backed_up() {
    let mut f = Fixture::new("opencode");
    let db = f.database();
    db.execute(
        "INSERT INTO message VALUES ('msg-newer','head',5000,5000,?1)",
        [r#"{"role":"assistant","time":{"created":5000,"completed":5000}}"#],
    )
    .unwrap();
    db.execute(
        "INSERT INTO part VALUES ('part-newer','msg-newer','head',5000,5000,?1)",
        [r#"{"type":"text","text":"newer"}"#],
    )
    .unwrap();
    drop(db);
    f.tick(0);
    let first = f.state();
    assert!(f.folded_keys().contains(&"part-newer".to_owned()));

    // A marker pair dated at the cut's logical time, before rows the stream
    // already holds: the compaction marker and the summary that follows it.
    let db = f.database();
    for (message, part, time, info, data) in [
        (
            "msg-marker",
            "part-marker",
            2,
            r#"{"role":"user","time":{"created":2}}"#,
            r#"{"type":"compaction","auto":false}"#,
        ),
        (
            "msg-summary",
            "part-summary",
            3,
            r#"{"role":"assistant","summary":true,"time":{"created":3,"completed":3}}"#,
            r#"{"type":"text","text":"summary of the window before the cut"}"#,
        ),
    ] {
        db.execute(
            "INSERT INTO message VALUES (?1,'head',?2,?2,?3)",
            params![message, time, info],
        )
        .unwrap();
        db.execute(
            "INSERT INTO part VALUES (?1,?2,'head',?3,?3,?4)",
            params![part, message, time, data],
        )
        .unwrap();
    }
    drop(db);
    f.tick(60);

    let keys = f.folded_keys();
    for key in ["msg-marker", "part-marker", "msg-summary", "part-summary"] {
        assert!(
            keys.contains(&key.to_owned()),
            "{key} missing from the stream"
        );
    }
    assert!(keys.contains(&"part-newer".to_owned()));
    assert!(f.state().stream.length > first.stream.length);
    assert_eq!(stream_refs(&f), vec![f.head.reference()]);
    assert_eq!(f.backup.pause_status().unwrap(), json!([]));
    assert_eq!(f.backup.retry_status().unwrap(), json!([]));
}

#[test]
fn a_rewritten_residence_is_reported_by_name_not_dropped() {
    let mut f = Fixture::new("opencode");
    let (q, _) = core_source(&f);
    let reference = f.head.reference();
    list_once(&q, head_agent());
    f.tick(0);
    assert!(f.backup.state(&reference).unwrap().is_some());

    let mut renamed = head_agent();
    renamed["residence"]["harness"] = "thalamus-harness".into();
    // The runner's session id names no OpenCode session, so no project root
    // holds it.
    let mut readdressed = head_agent();
    readdressed["residence"]["address_json"] =
        json!({"runner": "thalamus-harness", "session": "runner-session-1"});
    let mut now = 0;
    for (row, reason) in [
        (renamed, "head_harness_unknown"),
        (readdressed, "head_project_no_session_root"),
    ] {
        now += 60;
        list_once(&q, row);
        f.tick(now);
        assert_eq!(
            head_backup_status(&mut f)["unlisted"],
            json!([{"name": "operator", "ref": reference, "reason": reason}]),
            "{reason}"
        );
        // The backup itself is kept: the head is still core's, only unreadable.
        assert!(f.backup.state(&reference).unwrap().is_some());

        now += 60;
        list_once(&q, head_agent());
        f.tick(now);
        assert_eq!(head_backup_status(&mut f)["unlisted"], json!([]));
    }
    assert_eq!(stream_refs(&f), vec![reference]);
}
