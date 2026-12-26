use super::*;
use crate::agent_data::value;
use crate::agent_streams::door::Door;
use crate::runner::program_refusal::NoProgram;
use crate::runner_snapshot;
use cortexkit_role_agent_data::errors::ErrorBody;
use cortexkit_role_agent_data::errors::RefusalCode;
use cortexkit_role_agent_data::request::Request;
use rusqlite::params;
use rusqlite::Connection;
use serde_json::Value;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

const NATIVE_FILE: &str = "1ec13b40-d448-4ca2-8c4a-0f65f7babd84";

struct FileCut {
    local: crate::runner::stand_in::Fixture,
    door: Arc<StandInDoor>,
    reference: String,
    kind: &'static str,
    harness: crate::agent_data::receive::Kind,
    bytes: Vec<u8>,
    target: PathBuf,
}

impl FileCut {
    async fn new(
        kind: crate::agent_data::receive::Kind,
        version: &str,
        receiver: Option<&str>,
        trimmed: bool,
    ) -> Self {
        use crate::agent_data::receive::Kind::{ClaudeCode, Pi};
        let ref_kind = match kind {
            Pi => "pi-session",
            ClaudeCode => "claude-code-session",
            _ => unreachable!(),
        };
        let local = crate::runner::stand_in::fixture();
        let root = local._dir.path();
        let folder = root.join("receiver-project");
        fs::create_dir(&folder).unwrap();
        let reference =
            crate::move_sessions::session_ref(crate::MODULE_ID, kind.harness(), "file-head");
        let target = match kind {
            Pi => {
                crate::pi_hosted::sessions::plan_paths(root, &reference)
                    .unwrap()
                    .session_file
            }
            ClaudeCode => crate::claude_code::process::session_file(
                &root.join("claude-code/sessions").join(NATIVE_FILE),
                &folder,
                NATIVE_FILE.parse().unwrap(),
            ),
            _ => unreachable!(),
        };
        let mut source_db = Connection::open_in_memory().unwrap();
        for (_, chain) in crate::store_schema::CHAINS {
            for migration in chain {
                source_db.execute_batch(migration.statements).unwrap();
            }
        }
        let source = source_db.transaction().unwrap();
        let session = json!({"harness":kind.harness(),"session":"file-head","lineage":"line","lineage_no":1,"last_activity":100});
        source
            .execute(
                "INSERT INTO harness_runner_session VALUES (?1,?2,100)",
                params![reference, session.to_string()],
            )
            .unwrap();
        source.execute("INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,'line',0)", [&reference]).unwrap();
        source.execute("INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,'line',1)", [&reference]).unwrap();
        let snapshot = runner_snapshot::snapshot_with_source(
            &source,
            &reference,
            Some(runner_snapshot::Source {
                agent_id: "agent-1".into(),
                harness: kind.harness().into(),
                host_version: version.into(),
            }),
        )
        .unwrap();
        let header = json!({"format":1,"harness":kind.harness(),"session_ref":reference,"native_session":NATIVE_FILE,"host_version":"unknown"});
        let row = match kind {
            Pi => {
                json!({"type":"session","version":3,"id":NATIVE_FILE,"cwd":"/source","timestamp":"2026-01-01T00:00:00.000Z"})
            }
            ClaudeCode => {
                json!({"type":"user","uuid":"usr","parentUuid":null,"sessionId":NATIVE_FILE,"cwd":"/source","version":version,"message":{"role":"user","content":"hello"}})
            }
            _ => unreachable!(),
        };
        let bytes = format!("{row}\n").into_bytes();
        let expected = if kind == Pi {
            let mut relocated = row;
            relocated["cwd"] = json!(folder);
            format!("{relocated}\n").into_bytes()
        } else {
            bytes.clone()
        };
        let frames = [
            encode(Kind::Header, &serde_json::to_vec(&header).unwrap()),
            encode(Kind::FileSnapshot, &bytes),
            encode(Kind::RunnerState, &snapshot),
        ];
        let door = Arc::new(StandInDoor::uploading());
        let transport = Door::new(door.clone());
        let mut end = 0;
        for frame in &frames {
            end = transport
                .admit(&reference, end, frame)
                .await
                .unwrap()
                .durable_offset;
        }
        if trimmed {
            let floor = frames[0].len() as u64;
            transport
                .checkpoint(&reference, floor, floor + frames[1].len() as u64)
                .await
                .unwrap();
            assert_eq!(transport.trim(&reference, floor).await.unwrap().1, floor);
        }
        door.seal_for_move(CUT, &reference, end);
        let rig = Self {
            local,
            door,
            reference,
            kind: ref_kind,
            harness: kind,
            bytes: expected,
            target,
        };
        rig.configure(receiver);
        rig
    }

    fn configure(&self, receiver: Option<&str>) {
        self.configure_version(receiver.map(|version| Ok(version.to_owned())));
    }

    fn configure_version(&self, receiver: Option<Result<String, NoProgram>>) {
        let root = self.local._dir.path();
        let host = receiver.map(|version| {
            let host = Arc::new(crate::journal_hosts::FixtureHost {
                kind: self.harness,
                root: root.to_owned(),
                version,
            });
            if self.harness == crate::agent_data::receive::Kind::Pi {
                FileHost::Pi(host)
            } else {
                FileHost::ClaudeCode(host)
            }
        });
        let (pi, claude) = if self.harness == crate::agent_data::receive::Kind::Pi {
            (host, None)
        } else {
            (None, host)
        };
        self.local.runner.set_move_receiver(
            Receiver::new(
                root,
                self.door.clone(),
                Arc::new(TestInventory {
                    roots: vec![test_root(root.join("receiver-project"), "bound")],
                    resolves: "the-project",
                }),
                None,
            )
            .with_file_hosts(pi, claude),
        );
    }

    async fn call(&self, op: &str) -> Result<Value, ErrorBody> {
        self.local
            .runner
            .agent_data(
                Request::decode(
                    &format!("agent_data.{op}"),
                    &json!({"cutId":CUT,"refs":[{"ref_kind":self.kind,"ref":self.reference}]}),
                )
                .unwrap(),
            )
            .await
    }
}

const CASES: [(crate::agent_data::receive::Kind, &str, &str); 2] = [
    (crate::agent_data::receive::Kind::Pi, "1.7.0", "1.6.2"),
    (
        crate::agent_data::receive::Kind::ClaudeCode,
        "2.1.332",
        "2.1.331",
    ),
];

#[tokio::test]
async fn moved_file_billing_cut_is_the_installed_journal_length() {
    use crate::agent_data::receive::Kind::{ClaudeCode, Pi};
    for (kind, version) in [
        (Pi, "1.7.0"),
        (ClaudeCode, "2.1.357"),
        (ClaudeCode, "2.1.358"),
    ] {
        let rig = FileCut::new(kind, version, Some(version), false).await;
        rig.call("import").await.unwrap();
        assert!(billing_cut(&rig.local, &rig.reference).is_null());
        rig.call("activate").await.unwrap();
        let cut = json!({"bytes": rig.bytes.len()});
        assert_eq!(
            billing_cut(&rig.local, &rig.reference),
            cut,
            "{kind:?} {version}"
        );
        use std::io::Write;
        fs::OpenOptions::new()
            .append(true)
            .open(&rig.target)
            .unwrap()
            .write_all(b"{}\n")
            .unwrap();
        rig.call("activate").await.unwrap();
        assert_eq!(
            billing_cut(&rig.local, &rig.reference),
            cut,
            "{kind:?} {version}"
        );
    }
}

#[tokio::test]
async fn file_move_activates_several_refs_with_exact_pending_state_bytes() {
    let kind = crate::agent_data::receive::Kind::ClaudeCode;
    let rig = FileCut::new(kind, "2.1.358", Some("2.1.358"), false).await;
    let door = Door::new(rig.door.clone());
    let (page, _) = door.read_cut(CUT, &rig.reference, 0).await.unwrap();
    let frames = crate::agent_streams::frame::Decoder::new(0)
        .feed(&page.bytes)
        .unwrap();
    let mut expected = Vec::new();
    for (name, native) in [
        ("file-head", NATIVE_FILE),
        ("file-head-2", "1ec13b40-d448-4ca2-8c4a-0f65f7babd85"),
        ("file-head-3", "1ec13b40-d448-4ca2-8c4a-0f65f7babd86"),
    ] {
        let reference = crate::move_sessions::session_ref(crate::MODULE_ID, kind.harness(), name);
        let mut end = 0;
        for frame in &frames {
            let body = std::str::from_utf8(&frame.payload)
                .unwrap()
                .replace(&rig.reference, &reference)
                .replace("\"file-head\"", &format!("\"{name}\""))
                .replace(NATIVE_FILE, native);
            if frame.kind == Kind::RunnerState {
                expected.push((reference.clone(), body.as_bytes().to_vec()));
            }
            if reference != rig.reference {
                end = door
                    .admit(&reference, end, &encode(frame.kind, body.as_bytes()))
                    .await
                    .unwrap()
                    .durable_offset;
            }
        }
        if reference != rig.reference {
            rig.door.seal_for_move(CUT, &reference, end);
        }
    }
    let refs: Vec<_> = expected
        .iter()
        .map(|(key, _)| json!({"ref_kind":rig.kind,"ref":key}))
        .collect();
    for op in ["import", "activate"] {
        let request = Request::decode(
            &format!("agent_data.{op}"),
            &json!({"cutId":CUT,"refs":refs}),
        )
        .unwrap();
        rig.local.runner.agent_data(request).await.unwrap();
    }
    for (key, bytes) in expected {
        let stored = rig
            .local
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                    [&key],
                    |r| r.get::<_, Vec<u8>>(0),
                )
            })
            .unwrap();
        assert_eq!(stored, bytes);
    }
}

#[test]
fn file_move_changes_only_the_pi_header_cwd_value_and_measures_both_lines() {
    let tail = "{\"type\":\"message\",\"cwd\":\"/old\"}\n";
    let first = " { \"id\":\"test\", \"cwd\" : \"/old\", \"version\":3, \"type\":\"session\" }\r\n";
    let expected =
        " { \"id\":\"test\", \"cwd\" : \"/new/longer\", \"version\":3, \"type\":\"session\" }\r\n";
    let mut journal = format!("{first}{tail}").into_bytes();
    let edit = journal::pi_header(&journal, "/new/longer").unwrap();
    assert_eq!(
        value(edit.lengths),
        json!({"source_bytes":first.len(),"receiver_bytes":expected.len()})
    );
    edit.apply(&mut journal);
    assert_eq!(journal, format!("{expected}{tail}").into_bytes());
}

#[tokio::test]
async fn file_move_refuses_unavailable_hosts_by_name() {
    for (kind, pin, _) in CASES {
        let rig = FileCut::new(kind, pin, None, false).await;
        let error = rig.call("import").await.unwrap_err();
        assert_eq!(
            error
                .participant_failed_detail()
                .unwrap()
                .unwrap()
                .reason
                .as_deref(),
            Some("receiver_harness_missing"),
            "{kind:?}"
        );
        assert!(!rig.target.exists());
    }
}

#[tokio::test]
async fn file_move_refuses_mismatched_and_unproven_pairs() {
    for (kind, pin, old) in CASES {
        for receiver in [pin, old] {
            let rig = FileCut::new(kind, old, Some(receiver), false).await;
            let error = rig.call("import").await.unwrap_err();
            assert_eq!(error.code, RefusalCode::IncompatibleVersion, "{kind:?}");
            let format = |version| crate::agent_data::format(kind.harness(), version, 1);
            // A receiver whose own release supports no moves names the default release the
            // module would launch instead.
            let required = match (kind, receiver == old) {
                (crate::agent_data::receive::Kind::ClaudeCode, true) => "2.1.358",
                (crate::agent_data::receive::Kind::Pi, true) => "1.12.0",
                _ => pin,
            };
            assert_eq!(
                error.detail.unwrap(),
                json!({"found":format(old),"required":format(required)})
            );
            assert!(!rig.target.exists());
        }
    }
}

#[tokio::test]
async fn file_move_activates_a_pi_cut_on_a_matching_pi_host() {
    for version in ["1.8.0", "1.9.0", "1.9.1", "1.10.0", "1.11.0", "1.12.0"] {
        let rig = FileCut::new(
            crate::agent_data::receive::Kind::Pi,
            version,
            Some(version),
            false,
        )
        .await;
        rig.call("import").await.unwrap();
        assert!(!rig.target.exists(), "import must only stage the cut");
        rig.call("activate").await.unwrap();
        assert_eq!(fs::read(&rig.target).unwrap(), rig.bytes);
    }
}

#[tokio::test]
async fn file_move_rejects_a_pi_cut_against_a_different_pi_receiver_format() {
    for (writer, receiver) in [
        ("1.7.0", "1.8.0"),
        ("1.8.0", "1.9.0"),
        ("1.9.0", "1.8.0"),
        ("1.9.0", "1.9.1"),
        ("1.9.1", "1.9.0"),
        ("1.9.1", "1.10.0"),
        ("1.10.0", "1.9.1"),
        ("1.10.0", "1.11.0"),
        ("1.11.0", "1.10.0"),
        ("1.11.0", "1.12.0"),
        ("1.12.0", "1.11.0"),
    ] {
        let rig = FileCut::new(
            crate::agent_data::receive::Kind::Pi,
            writer,
            Some(receiver),
            false,
        )
        .await;
        let error = rig.call("import").await.unwrap_err();
        assert_eq!(error.code, RefusalCode::IncompatibleVersion);
        assert_eq!(
            error.detail.unwrap(),
            json!({"found":format!("pi/{writer}/1"),"required":format!("pi/{receiver}/1")})
        );
        assert!(!rig.target.exists());
    }
}

#[tokio::test]
async fn claude_move_formats_follow_the_receiver_without_allowing_cross_version_cuts() {
    let kind = crate::agent_data::receive::Kind::ClaudeCode;
    for (writer, receiver) in [
        ("2.1.335", "2.1.332"),
        ("2.1.332", "2.1.335"),
        ("2.1.336", "2.1.335"),
        ("2.1.335", "2.1.336"),
        ("2.1.337", "2.1.336"),
        ("2.1.336", "2.1.337"),
        ("2.1.341", "2.1.337"),
        ("2.1.337", "2.1.341"),
        ("2.1.346", "2.1.341"),
        ("2.1.341", "2.1.346"),
        ("2.1.347", "2.1.346"),
        ("2.1.346", "2.1.347"),
        ("2.1.348", "2.1.347"),
        ("2.1.347", "2.1.348"),
        ("2.1.349", "2.1.348"),
        ("2.1.348", "2.1.349"),
        ("2.1.350", "2.1.349"),
        ("2.1.349", "2.1.350"),
        ("2.1.351", "2.1.350"),
        ("2.1.350", "2.1.351"),
        ("2.1.352", "2.1.351"),
        ("2.1.351", "2.1.352"),
        ("2.1.353", "2.1.352"),
        ("2.1.352", "2.1.353"),
        ("2.1.354", "2.1.353"),
        ("2.1.353", "2.1.354"),
        ("2.1.355", "2.1.354"),
        ("2.1.354", "2.1.355"),
        ("2.1.356", "2.1.355"),
        ("2.1.355", "2.1.356"),
        ("2.1.357", "2.1.356"),
        ("2.1.356", "2.1.357"),
        ("2.1.358", "2.1.357"),
        ("2.1.357", "2.1.358"),
    ] {
        let rig = FileCut::new(kind, writer, Some(receiver), false).await;
        let description = rig
            .local
            .runner
            .agent_data(Request::decode("agent_data.describe", &json!({})).unwrap())
            .await
            .unwrap();
        let format = |version| format!("claude-code/{version}/1");
        assert_eq!(
            description["formats"],
            json!({
                "writes": {"claude-code-session": format(receiver)},
                "reads": [format(receiver)],
            })
        );
        let error = rig.call("import").await.unwrap_err();
        assert_eq!(error.code, RefusalCode::IncompatibleVersion);
        assert_eq!(
            error.detail.unwrap(),
            json!({
                "found": format(writer), "required": format(receiver),
            })
        );
        assert!(!rig.target.exists());
    }

    let unproven = FileCut::new(kind, "2.1.332", Some("2.1.331"), false).await;
    let description = unproven
        .local
        .runner
        .agent_data(Request::decode("agent_data.describe", &json!({})).unwrap())
        .await
        .unwrap();
    assert_eq!(description["formats"], json!({"writes": {}, "reads": []}));
}

/// The record of a restored store waits for its chat, which another computer has. The move
/// that brings the chat takes its place, unless the harness holds a journal of it here.
#[tokio::test]
async fn file_move_replaces_a_restored_record_that_waits_without_its_journal() {
    use crate::runner::store::harness_content::ContentLocator;
    for (kind, pin, _) in CASES {
        for held in [false, true] {
            let rig = FileCut::new(kind, pin, Some(pin), false).await;
            let file = rig.local._dir.path().join("restored-journal.jsonl");
            let session = NATIVE_FILE.to_owned();
            let content = match kind {
                crate::agent_data::receive::Kind::Pi => ContentLocator::Pi {
                    file: file.clone(),
                    session,
                },
                _ => ContentLocator::ClaudeCode {
                    file: file.clone(),
                    session,
                },
            };
            restored_elsewhere(&rig.local, &rig.reference, "file-head", content).await;
            if held {
                fs::write(&file, b"the journal is here").unwrap();
                assert!(!lets_a_move_in(&rig.local, rig.kind, &rig.reference).await);
                let refused = rig.call("import").await.unwrap_err();
                assert_eq!(refused.code, RefusalCode::LocalAdvanced, "{kind:?}");
                assert!(rig.local.runner.is_returning(&rig.reference));
                continue;
            }
            assert!(lets_a_move_in(&rig.local, rig.kind, &rig.reference).await);
            rig.call("import").await.unwrap();
            assert!(rig.local.runner.is_returning(&rig.reference));
            rig.call("activate").await.unwrap();
            assert!(!rig.local.runner.is_returning(&rig.reference), "{kind:?}");
            assert!(rig.local.runner.session(&rig.reference).unwrap().is_none());
            assert_eq!(fs::read(&rig.target).unwrap(), rig.bytes);
        }
    }
}

#[tokio::test]
async fn file_move_never_replaces_a_journal_present_before_import_or_activation() {
    for (kind, pin, _) in CASES {
        for staged in [false, true] {
            let rig = FileCut::new(kind, pin, Some(pin), false).await;
            if staged {
                rig.call("import").await.unwrap();
            }
            fs::create_dir_all(rig.target.parent().unwrap()).unwrap();
            fs::write(&rig.target, b"other journal").unwrap();
            let error = rig
                .call(if staged { "activate" } else { "import" })
                .await
                .unwrap_err();
            assert_eq!(error.code, RefusalCode::LocalAdvanced);
            assert_eq!(fs::read(&rig.target).unwrap(), b"other journal");
            if staged {
                rig.call("abort").await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn file_move_rolls_forward_after_the_journal_is_written() {
    for (kind, pin, _) in CASES {
        let mut rig = FileCut::new(kind, pin, Some(pin), true).await;
        rig.call("import").await.unwrap();
        assert!(!rig.target.exists());
        let db = &rig.local.store;
        db.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER test_import_cut BEFORE INSERT ON harness_runner_pending_import BEGIN SELECT RAISE(FAIL, 'test stops activation after native write'); END;")).unwrap();
        assert_eq!(
            rig.call("activate").await.unwrap_err().code,
            RefusalCode::Unavailable
        );
        assert_eq!(fs::read(&rig.target).unwrap(), rig.bytes);
        assert_eq!(
            rig.call("abort").await.unwrap_err().code,
            RefusalCode::Unavailable
        );
        assert_eq!(
            rig.call("status").await.unwrap(),
            json!({"step":"imported"})
        );
        db.with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER test_import_cut"))
            .unwrap();
        rig.local.restart();
        rig.configure(Some(pin));
        assert_eq!(rig.call("activate").await.unwrap(), json!({}));
        assert_eq!(
            rig.call("status").await.unwrap(),
            json!({"step":"activated"})
        );
        assert_eq!(fs::read(&rig.target).unwrap(), rig.bytes);
        assert_eq!(rig.call("activate").await.unwrap(), json!({}));
    }
}

#[tokio::test]
async fn file_move_keeps_activation_pending_when_the_version_probe_cannot_answer() {
    for (kind, pin, _) in CASES {
        let mut rig = FileCut::new(kind, pin, Some(pin), false).await;
        rig.call("import").await.unwrap();
        rig.local.restart();
        rig.configure_version(Some(Err(NoProgram::NoAnswer(
            "version probe timed out".into(),
        ))));
        assert_eq!(
            rig.call("activate").await.unwrap_err().code,
            RefusalCode::Unavailable
        );
        assert_eq!(
            rig.call("status").await.unwrap(),
            json!({"step": "imported"})
        );
        assert!(!rig.target.exists());
        rig.local.restart();
        rig.configure(Some(pin));
        rig.call("activate").await.unwrap();
        assert_eq!(fs::read(&rig.target).unwrap(), rig.bytes);
    }
}

#[tokio::test]
async fn file_move_checks_the_runtime_version_again_on_activate() {
    for (kind, pin, old) in CASES {
        let mut rig = FileCut::new(kind, pin, Some(pin), false).await;
        rig.call("import").await.unwrap();
        rig.local.restart();
        rig.configure(Some(old));
        let error = rig.call("activate").await.unwrap_err();
        assert_eq!(
            error
                .participant_failed_detail()
                .unwrap()
                .unwrap()
                .reason
                .as_deref(),
            Some("receiver_host_version_changed")
        );
        assert!(!rig.target.exists());
        rig.call("abort").await.unwrap();
    }
}
