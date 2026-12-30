use super::*;
use std::{fs, io::Write, time::Instant};

#[path = "notices/opening.rs"]
mod opening;

const WINDOW: u16 = 7;
const CALLER: u16 = 21;
const AT: &str = "2026-12-29T10:00:00.000Z";

struct Rig {
    root: tempfile::TempDir,
    app: tempfile::TempDir,
    harness: &'static str,
    daemon: Daemon,
}

struct Stopped {
    root: tempfile::TempDir,
    app: tempfile::TempDir,
    harness: &'static str,
}

impl Stopped {
    async fn start(self, channel: Option<u16>) -> Rig {
        let daemon = Rig::boot(self.root.path()).await;
        let mut rig = Rig {
            root: self.root,
            app: self.app,
            harness: self.harness,
            daemon,
        };
        if let Some(channel) = channel {
            rig.open_window(channel, WINDOW, None).await;
            rig.caller(CALLER, "chat", false, None).await;
        }
        rig
    }
}

impl Rig {
    async fn new(harness: &'static str) -> Self {
        Self::new_with_pid(harness, None).await
    }

    async fn new_with_pid(harness: &'static str, process: Option<(u32, Instant)>) -> Self {
        Self::new_with_sdk(harness, process, None).await
    }

    async fn new_with_sdk(
        harness: &'static str,
        process: Option<(u32, Instant)>,
        sdk: Option<crate::module_secrets::test_daemon::Extension>,
    ) -> Self {
        let root = crate::tests::module_data_dir();
        config(root.path(), true);
        let app = tempfile::tempdir().unwrap();
        if harness == "pi" {
            let sessions = app.path().join("sessions");
            fs::create_dir(&sessions).unwrap();
            fs::write(sessions.join("own.jsonl"), format!("{}\n{}\n{}\n",
                json!({"type":"session","version":3,"id":"chat","timestamp":AT,"cwd":app.path()}),
                json!({"type":"message","id":"first","parentId":null,"timestamp":AT,"message":{"role":"user","content":"first","timestamp":1}}),
                json!({"type":"message","id":"reply","parentId":"first","timestamp":AT,"message":{"role":"assistant","content":[{"type":"text","text":"reply"}],"stopReason":"stop","timestamp":2}}),
            )).unwrap();
        } else {
            let path = own_store(app.path());
            rusqlite::Connection::open(path)
                .unwrap()
                .execute_batch(
                    "ALTER TABLE session_v2 ADD COLUMN directory TEXT NOT NULL DEFAULT '/place';
                 ALTER TABLE session_v2 ADD COLUMN fork_session_id TEXT;
                 ALTER TABLE session_v2 ADD COLUMN fork_boundary TEXT;
                 ALTER TABLE session_v2 ADD COLUMN revert TEXT;
                 ALTER TABLE session_v2 ADD COLUMN version TEXT NOT NULL DEFAULT '2.7.0';
                 CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                    type TEXT NOT NULL, seq INTEGER NOT NULL, data TEXT NOT NULL,
                    time_created INTEGER DEFAULT 1, time_updated INTEGER DEFAULT 1,
                    UNIQUE(session_id,seq));
                 CREATE INDEX by_row_type ON session_message(session_id,type,seq);
                 CREATE TABLE session_part(session_id TEXT NOT NULL,message_id TEXT NOT NULL,
                    ordinal INTEGER NOT NULL,type TEXT NOT NULL,data TEXT NOT NULL);
                 CREATE INDEX by_message ON session_part(session_id,message_id,ordinal);",
                )
                .unwrap();
        }
        let daemon =
            Daemon::start_with_sdk(root.path(), &[crate::personal::SCOPE_CAPABILITY], sdk).await;
        let mut rig = Self {
            root,
            app,
            harness,
            daemon,
        };
        rig.open_window(WINDOW, WINDOW, process).await;
        rig.caller(CALLER, "chat", false, None).await;
        rig
    }

    async fn boot(root: &Path) -> Daemon {
        Daemon::start_with(root, &[crate::personal::SCOPE_CAPABILITY]).await
    }

    fn pi_file(&self) -> PathBuf {
        self.app.path().join("sessions/own.jsonl")
    }

    fn pi_offset(&self, key: &str) -> u64 {
        let offset: i64 = self
            .store()
            .query_row(
                "SELECT pi_offset FROM personal_notice WHERE send_id=?1",
                [key],
                |row| row.get(0),
            )
            .unwrap();
        u64::try_from(offset).unwrap()
    }

    fn age_receipt(&self, key: &str) {
        assert_eq!(self.store().execute("UPDATE personal_notice SET ended_at_ms=0 WHERE send_id=?1 AND state='delivered'", [key]).unwrap(), 1);
    }

    fn store(&self) -> rusqlite::Connection {
        let db = rusqlite::Connection::open(self.root.path().join("personal/personal.db")).unwrap();
        db.busy_timeout(Duration::from_secs(2)).unwrap();
        db
    }

    async fn open(&mut self, channel: u16) {
        self.open_window(channel, channel, None).await;
    }

    async fn open_window(&mut self, channel: u16, process: u16, identity: Option<(u32, Instant)>) {
        let harness = self.harness;
        let app = self.app.path();
        let (ty, answer) = self
            .daemon
            .ask(
                0,
                json!({"op":"route.bind","route_channel":channel,"epoch":1,
            "principal":subc_protocol::Principal::Direct,"confined":"no",
            "identity":{"harness":harness,"session":format!("own-app-fixture-{process}")},
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}}),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        let (mut attach, open) = if harness == "pi" {
            (
                json!({"method":"personal.attach","params":{"format":1,"app":{"harness":"pi","version":"1.12.0"},
                "plugin":"1.0.0","folder":app,"store":{"sessions":app.join("sessions"),"config":app}}}),
                json!({"method":"personal.open","params":{"session_id":"chat","file":self.pi_file()}}),
            )
        } else {
            (
                app_attach(app, &app.join("opencode.db")),
                chat("personal.open"),
            )
        };
        if let Some((pid, born)) = identity {
            attach["params"]["app"]["pid"] = json!(pid);
            attach["params"]["app"]["uptime_ms"] = json!(born.elapsed().as_millis() as u64);
        }
        for request in [attach, open] {
            let (ty, answer) = self.daemon.ask(channel, request).await;
            assert_eq!(ty, FrameType::Response, "{answer}");
        }
        // Stand in for a catalog answer admitting Agent Foundational Toolkit, keeping the rest
        // of the frozen plan intact. The store can keep that plan by reference.
        let db = self.store();
        let (reference, frozen): (String, String) = db
            .query_row(
                "SELECT session_ref,COALESCE(p.json,json_extract(s.record,'$.frozen'))
             FROM harness_runner_session s LEFT JOIN harness_runner_session_part p
             ON p.digest=json_extract(s.record,'$.frozen.\"$part\"')",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let mut frozen: Value = serde_json::from_str(&frozen).unwrap();
        frozen["personal_catalogs"] =
            json!({"answered":{"aft":{"tools":[],"digest":"fixture"}},"absent":{}});
        db.execute("UPDATE harness_runner_session SET record=json_set(record,'$.frozen',json(?1)) WHERE session_ref=?2",
            rusqlite::params![frozen.to_string(), reference]).unwrap();
    }

    async fn caller(
        &mut self,
        channel: u16,
        native: &str,
        bare: bool,
        patch: Option<(&str, Value)>,
    ) {
        let (session, scope) = self.daemon.scopes.iter().next().unwrap();
        let mut scope = serde_json::to_value(subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: crate::MODULE_ID.into(),
            },
            session,
            scope["scope_epoch"].as_u64().unwrap(),
            subc_protocol::scope::ScopeKind::Head,
        ))
        .unwrap();
        scope["attributes"]["personal"] = json!(true);
        if let Some((field, value)) = patch {
            scope[field] = value;
        }
        let harness = if self.harness == "pi" {
            "pi"
        } else {
            "opencode"
        };
        let mut request = json!({"op":"route.bind","route_channel":channel,"epoch":1,
            "principal":{"kind":"reserved","module_id":"aft"},"confined":"no",
            "identity":{"harness":harness,"session":native},"scope":scope,
            "target":{"kind":"management_surface","module_id":crate::MODULE_ID}});
        if bare {
            request["role_versions"] = json!({"compaction-runner":"v1"});
        }
        let (ty, answer) = self.daemon.ask(0, request).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
    }

    async fn status(&mut self, key: &str) -> Value {
        self.status_on(CALLER, key).await
    }

    async fn pending(&mut self, key: &str, modes: Value) {
        let (ty, answer) = self.daemon.ask(CALLER, send(key, modes)).await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"]["state"], "pending");
    }

    async fn status_on(&mut self, channel: u16, key: &str) -> Value {
        let (ty, answer) = self
            .daemon
            .ask(
                channel,
                request("session.send_status", json!({"send_id":key})),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        answer["result"].clone()
    }

    async fn expect(&mut self, key: &str, state: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let answer = self.status(key).await;
                if answer["state"] == state {
                    return answer;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{key} did not reach {state}"))
    }

    async fn next_notice(&mut self) -> (Frame, Value) {
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let frame = match self.daemon.app_requests.pop_front() {
                    Some(frame) => frame,
                    None => read_frame(&mut self.daemon.control)
                        .await
                        .unwrap()
                        .expect("module routing stopped"),
                };
                if frame.header.channel == 0 {
                    self.daemon.scope_request(frame).await;
                    continue;
                }
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                if body["method"] == "personal_app/notice" {
                    return (frame, body["params"].clone());
                }
                assert_eq!(body["method"], "personal_app/chat_changed", "{body}");
                self.reply(&frame, json!({})).await;
            }
        })
        .await
        .expect("the notice was not handed over")
    }

    async fn reply(&mut self, frame: &Frame, answer: Value) {
        let reply = super::super::reply(frame, FrameType::Response, answer).unwrap();
        write_frame(&mut self.daemon.control, &reply).await.unwrap();
    }

    async fn changed(&mut self, channel: u16) {
        let (ty, result) = self
            .daemon
            .ask(
                channel,
                request(
                    "personal.changed",
                    json!({"session_id":"chat","turn_ended":true}),
                ),
            )
            .await;
        assert_eq!(ty, FrameType::Response, "{result}");
    }

    // Drop the runtime between starts, as a stopped module process does.
    async fn stop(self) -> Stopped {
        self.daemon.end().await;
        Stopped {
            root: self.root,
            app: self.app,
            harness: self.harness,
        }
    }
}

fn request(method: &str, params: Value) -> Value {
    json!({"method":method,"params":params})
}

fn send(key: &str, delivery: Value) -> Value {
    request(
        "session.send",
        json!({"send_id":key,"notice":true,"prompt":"Command finished.\n","delivery":delivery}),
    )
}

fn pass_deadline(rig: &Rig, send_id: &str) {
    rig.store()
        .execute(
            "UPDATE personal_notice SET expires_at_ms=?2 WHERE send_id=?1",
            rusqlite::params![send_id, [0_u8; 8]],
        )
        .unwrap();
}

fn oc_entry(rig: &Rig, id: &str, kind: &str, data: Value) {
    rusqlite::Connection::open(rig.app.path().join("opencode.db"))
        .unwrap()
        .execute(
            "INSERT OR IGNORE INTO session_message(id,session_id,type,seq,data)
         SELECT ?1,'chat',?2,coalesce(max(seq),0)+1,?3 FROM session_message",
            rusqlite::params![id, kind, data.to_string()],
        )
        .unwrap();
}

fn pi_entry(rig: &Rig, notice: &Value) {
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(rig.pi_file())
        .unwrap();
    writeln!(
        file,
        "{}",
        json!({"type":"custom_message","id":"pi-entry","parentId":"reply","timestamp":AT,
        "customType":"cortexkit-notice","content":notice["text"],"display":true,
        "details":{"cortexkit":{"id":notice["message_id"],"source":notice["source"]}}})
    )
    .unwrap();
}

#[tokio::test]
async fn personal_notice_to_newest_idle_window_repeats_the_receipt_not_the_handover() {
    let mut rig = Rig::new("opencode2").await;
    rig.open(8).await;
    let send = send("wake", json!(["steer", "idle_start"]));
    assert_eq!(
        rig.daemon.ask(CALLER, send.clone()).await.0,
        FrameType::Response
    );
    let (frame, notice) = rig.next_notice().await;
    assert_eq!(frame.header.channel, 8);
    assert_eq!(notice["start"], true);
    assert_eq!(notice["text"], "Command finished.\n");
    assert_eq!(notice["label"], "Notice from Code Tools");
    assert_eq!(notice["source"], "aft");
    rig.reply(&frame, json!({"state":"in"})).await;
    let expected =
        json!({"state":"delivered","delivered":{"as":"step","ref":notice["message_id"]}});
    assert_eq!(rig.expect("wake", "delivered").await, expected);
    rig.age_receipt("wake");
    assert_eq!(rig.status("wake").await, expected);
    assert_eq!(rig.daemon.ask(CALLER, send).await.1["result"], expected);
    let (ty, alias) = rig
        .daemon
        .ask(CALLER, request("send.status", json!({"send_id":"wake"})))
        .await;
    assert_eq!(ty, FrameType::Response, "{alias}");
    assert_eq!(alias["result"], expected);
    assert!(rig.daemon.app_requests.is_empty());
    assert!(tokio::time::timeout(
        Duration::from_millis(100),
        read_frame(&mut rig.daemon.control)
    )
    .await
    .is_err());
    rig.daemon.end().await;
}

#[test]
fn personal_notice_unanswered_handover_survives_restart_with_one_message() {
    let (stopped, first) = runtime().block_on(async {
        let mut rig = Rig::new("opencode2").await;
        assert_eq!(
            rig.daemon
                .ask(CALLER, send("restart", json!(["idle_start"])))
                .await
                .0,
            FrameType::Response
        );
        let (_, first) = rig.next_notice().await;
        let mid = first["message_id"].as_str().unwrap();
        oc_entry(
            &rig,
            mid,
            "synthetic",
            json!({"text":first["text"],"time":{"created":1}}),
        );
        // The app took it but the module stops before hearing that. An idle row is
        // the app's completed turn, which makes the next idle_start possible.
        oc_entry(
            &rig,
            "idle",
            "idle",
            json!({"outcome":"succeeded","time":{"created":2}}),
        );
        assert_eq!(rig.status("restart").await["state"], "pending");
        (rig.stop().await, first)
    });
    runtime().block_on(async {
        let mut rig = stopped.start(Some(8)).await;
        let mid = first["message_id"].as_str().unwrap();
        let (retry, again) = rig.next_notice().await;
        assert_eq!(again["message_id"], mid);
        oc_entry(
            &rig,
            again["message_id"].as_str().unwrap(),
            "synthetic",
            json!({"text":again["text"],"time":{"created":3}}),
        );
        let count: i64 = rusqlite::Connection::open(rig.app.path().join("opencode.db"))
            .unwrap()
            .query_row(
                "SELECT count(*) FROM session_message WHERE type='synthetic'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        rig.reply(&retry, json!({"state":"in"})).await;
        assert_eq!(
            rig.expect("restart", "delivered").await["delivered"]["ref"],
            mid
        );
        rig.daemon.end().await;
    });
}

#[tokio::test]
async fn personal_notice_does_not_expire_while_the_app_may_have_it() {
    let mut rig = Rig::new("opencode2").await;
    rig.pending("fenced-expiry", json!(["idle_start"])).await;
    let (frame, _) = rig.next_notice().await;
    pass_deadline(&rig, "fenced-expiry");
    assert_eq!(rig.status("fenced-expiry").await["state"], "pending");
    rig.reply(&frame, json!({"state":"in"})).await;
    rig.expect("fenced-expiry", "delivered").await;
    rig.daemon.end().await;
}

#[tokio::test]
async fn personal_notice_cannot_be_retracted_while_the_app_may_have_it() {
    let mut rig = Rig::new("opencode2").await;
    let (ty, answer) = rig
        .daemon
        .ask(CALLER, send("fenced-retract", json!(["idle_start"])))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let (frame, notice) = rig.next_notice().await;
    let id = answer["result"]["submission_id"].as_str().unwrap();
    assert_eq!(notice["message_id"], id);
    let (ty, answer) = rig
        .daemon
        .ask(
            CALLER,
            request("session.retract", json!({"submission_id":id})),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"], "already_started");
    rig.reply(&frame, json!({"state":"in"})).await;
    rig.expect("fenced-retract", "delivered").await;
    rig.daemon.end().await;
}

#[tokio::test]
async fn personal_notice_steers_only_after_the_person_starts_a_turn() {
    let mut rig = Rig::new("opencode2").await;
    let (ty, description) = rig
        .daemon
        .ask(CALLER, request("role.describe", json!({})))
        .await;
    assert_eq!(ty, FrameType::Response, "{description}");
    assert_eq!(
        description["result"]["delivery_order_modes"],
        json!(["steer", "idle_start"])
    );
    cortexkit_role_llm_runner::describe::check_describe(&description["result"]).unwrap();
    let (ty, answer) = rig
        .daemon
        .ask(CALLER, send("no-wake", json!(["tool_result", "steer"])))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(answer["result"]["state"], "pending");
    // Let the idle dispatcher make a pass before the person starts a turn.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(rig.status("no-wake").await["state"], "pending");
    assert!(rig.daemon.app_requests.is_empty());
    oc_entry(
        &rig,
        "user",
        "user",
        json!({"text":"Continue","time":{"created":1}}),
    );
    let (ty, answer) = rig.daemon.ask(WINDOW, request("personal.exchange", json!({"path":"/own/step","body":{
        "session_id":"chat","request":"user","newest":"user","leaf":"user","wait_ms":2000,"provider":"fixture","model":"small","context":8000,"output":1000}}))).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let (frame, notice) = rig.next_notice().await;
    assert_eq!(notice["start"], false);
    rig.reply(&frame, json!({"state":"in"})).await;
    rig.expect("no-wake", "delivered").await;
    // The turn may end before the app has this one, which may start another.
    let (ty, answer) = rig
        .daemon
        .ask(CALLER, send("wake", json!(["steer", "idle_start"])))
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    let (frame, notice) = rig.next_notice().await;
    assert_eq!(notice["start"], true);
    rig.reply(&frame, json!({"state":"in"})).await;
    rig.expect("wake", "delivered").await;
    rig.daemon.end().await;
}

#[tokio::test]
async fn personal_notice_later_retries_and_gone_is_terminal() {
    let mut rig = Rig::new("opencode2").await;
    rig.pending("only-steer", json!(["steer"])).await;
    rig.pending("retry", json!(["idle_start"])).await;
    let (frame, first) = rig.next_notice().await;
    rig.reply(&frame, json!({"state":"later"})).await;
    assert_eq!(rig.status("retry").await["state"], "pending");
    rig.changed(WINDOW).await;
    let (frame, again) = rig.next_notice().await;
    assert_eq!(again, first);
    rig.reply(&frame, json!({"state":"gone"})).await;
    assert_eq!(rig.expect("retry", "not_delivered").await["reason"], "gone");
    assert_eq!(
        rig.status("only-steer").await,
        json!({"state":"not_delivered","reason":"gone"})
    );
    rig.daemon.end().await;
}

#[test]
fn personal_notice_pi_handed_is_pending_and_a_lost_connection_reuses_the_id() {
    let (stopped, first, offset) = runtime().block_on(async {
        let mut rig = Rig::new("pi").await;
        let (ty, answer) = rig
            .daemon
            .ask(CALLER, send("pi", json!(["steer", "idle_start"])))
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        let (frame, first) = rig.next_notice().await;
        assert_eq!(rig.pi_offset("pi"), fs::metadata(rig.pi_file()).unwrap().len());
        rig.reply(&frame, json!({"state":"handed"})).await;
        assert_eq!(rig.status("pi").await["state"], "pending");
        let mut file = fs::OpenOptions::new().append(true).open(rig.pi_file()).unwrap();
        writeln!(file, "{}", json!({"type":"session_info","id":"rename","parentId":"reply","timestamp":AT,"name":"Renamed"})).unwrap();
        let offset = file.metadata().unwrap().len();
        rig.changed(WINDOW).await;
        let (frame, retry) = rig.next_notice().await;
        assert_eq!(retry, first);
        assert_eq!(rig.pi_offset("pi"), offset);
        rig.reply(&frame, json!({"state":"handed"})).await;
        pass_deadline(&rig, "pi");
        (rig.stop().await, first, offset)
    });
    let stopped = runtime().block_on(async {
        let mut rig = stopped.start(Some(8)).await;
        let (frame, again) = rig.next_notice().await;
        assert_eq!(again, first);
        assert_eq!(rig.pi_offset("pi"), offset);
        rig.reply(&frame, json!({"state":"handed"})).await;
        pi_entry(&rig, &again);
        rig.changed(8).await;
        assert_eq!(
            rig.expect("pi", "delivered").await["delivered"]["ref"],
            "pi-entry"
        );
        rig.stop().await
    });
    runtime().block_on(async {
        let mut rig = stopped.start(Some(9)).await;
        rig.age_receipt("pi");
        let expected = json!({"state":"delivered","delivered":{"as":"step","ref":"pi-entry"}});
        assert_eq!(rig.status("pi").await, expected);
        let (ty, answer) = rig
            .daemon
            .ask(CALLER, send("pi", json!(["steer", "idle_start"])))
            .await;
        assert_eq!(ty, FrameType::Response, "{answer}");
        assert_eq!(answer["result"], expected);
        assert!(rig.daemon.app_requests.is_empty());
        rig.daemon.end().await;
    });
}

#[tokio::test]
async fn personal_notice_pi_close_and_file_end_allow_expiry() {
    let mut rig = Rig::new("pi").await;
    rig.pending("closing", json!(["idle_start"])).await;
    let (frame, _) = rig.next_notice().await;
    rig.reply(&frame, json!({"state":"handed"})).await;
    pass_deadline(&rig, "closing");
    assert_eq!(rig.status("closing").await["state"], "pending");
    let (ty, answer) = rig.daemon.ask(WINDOW, chat("personal.closed")).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    rig.open(8).await;
    rig.caller(22, "chat", false, None).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let answer = rig.status_on(22, "closing").await;
            if answer["state"] != "pending" {
                assert_eq!(answer, json!({"state":"not_delivered","reason":"expired"}));
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("closing Pi did not release its handover");
    assert!(rig.daemon.app_requests.is_empty());
    rig.daemon.end().await;
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn personal_notice_pi_keeps_its_live_process_until_that_process_exits() {
    let born = Instant::now();
    let mut first_process = tokio::process::Command::new("sh")
        .args(["-c", "read line"])
        .stdin(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut rig = Rig::new_with_pid("pi", Some((first_process.id().unwrap(), born))).await;
    rig.pending("first", json!(["idle_start", "steer"])).await;
    let (frame, first) = rig.next_notice().await;
    assert_eq!(frame.header.channel, WINDOW);
    rig.reply(&frame, json!({"state":"handed"})).await;

    const SECOND: u16 = 8;
    rig.open(SECOND).await;
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(rig.pi_file())
        .unwrap();
    writeln!(
        file,
        "{}",
        json!({"type":"message","id":"next","parentId":"reply","timestamp":AT,
        "message":{"role":"user","content":"Next turn","timestamp":3}})
    )
    .unwrap();
    let (ty, answer) = rig
        .daemon
        .ask(
            SECOND,
            request(
                "personal.exchange",
                json!({"path":"/own/step","body":{
        "session_id":"chat","request":"next","newest":"next","leaf":"next","wait_ms":2000,
        "provider":"fixture","model":"small","context":8000,"output":1000}}),
            ),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    // A later notice reaching the second window shows dispatch made it past the first.
    rig.pending("barrier", json!(["idle_start", "steer"])).await;
    loop {
        let (frame, notice) = rig.next_notice().await;
        if notice != first {
            assert_eq!(frame.header.channel, SECOND);
            rig.reply(&frame, json!({"state":"handed"})).await;
            break;
        }
        assert_eq!(
            frame.header.channel, WINDOW,
            "a second window took the queued notice"
        );
        rig.reply(&frame, json!({"state":"handed"})).await;
    }
    assert_eq!(rig.status("first").await["state"], "pending");

    first_process.kill().await.unwrap();
    rig.changed(SECOND).await;
    let (frame, retry) = rig.next_notice().await;
    assert_eq!(frame.header.channel, SECOND);
    assert_eq!(retry, first);
    pi_entry(&rig, &retry);
    rig.reply(&frame, json!({"state":"handed"})).await;
    rig.changed(SECOND).await;
    assert_eq!(
        rig.expect("first", "delivered").await["delivered"]["ref"],
        "pi-entry"
    );
    rig.daemon.end().await;
}

#[test]
fn personal_notice_pi_finds_a_written_entry_before_retrying() {
    let stopped = runtime().block_on(async {
        let mut rig = Rig::new("pi").await;
        rig.pending("written", json!(["idle_start"])).await;
        let (_, notice) = rig.next_notice().await;
        pi_entry(&rig, &notice);
        rig.stop().await
    });
    runtime().block_on(async {
        let mut rig = stopped.start(Some(8)).await;
        let expected = rig.expect("written", "delivered").await;
        assert_eq!(expected["delivered"]["ref"], "pi-entry");
        assert!(rig.daemon.app_requests.is_empty());
        rig.daemon.end().await;
    });
}

#[tokio::test]
async fn personal_notice_refuses_run_fields_and_wrong_routes_before_writing() {
    let mut rig = Rig::new("opencode2").await;
    let valid = send("refused", json!(["idle_start"]));
    let mut unmarked = valid.clone();
    unmarked["params"].as_object_mut().unwrap().remove("notice");
    let (ty, answer) = rig.daemon.ask(CALLER, unmarked).await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["detail"]["field"], "notice");
    for field in [
        "plan",
        "model",
        "content",
        "directives",
        "output",
        "template",
    ] {
        let mut bad = valid.clone();
        bad["params"][field] = json!({});
        let (ty, answer) = rig.daemon.ask(CALLER, bad).await;
        assert_eq!(ty, FrameType::Error, "{answer}");
        assert_eq!(answer["code"], "invalid_params", "{answer}");
        assert_eq!(answer["detail"]["field"], field);
    }
    let (ty, answer) = rig
        .daemon
        .ask(CALLER, send("mode", json!(["tool_result"])))
        .await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "delivery_unsupported");
    for (channel, native, bare, patch, code) in [
        (22, "other-chat", false, None, "caller_forbidden"),
        (23, "chat", true, None, crate::personal::AWAY),
        (
            24,
            "chat",
            false,
            Some(("ref", json!("own-another-store-chat"))),
            "caller_forbidden",
        ),
    ] {
        rig.caller(channel, native, bare, patch).await;
        let (ty, answer) = rig.daemon.ask(channel, valid.clone()).await;
        assert_eq!(ty, FrameType::Error, "channel {channel}: {answer}");
        assert_eq!(answer["code"], code, "{answer}");
    }
    let count: i64 = rig
        .store()
        .query_row("SELECT count(*) FROM personal_notice", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
    rig.daemon.end().await;
}

#[test]
fn personal_notice_waits_offline_until_the_next_open_request_and_skips_an_expired_send() {
    let stopped = runtime().block_on(async {
        let mut rig = Rig::new("opencode2").await;
        for key in ["next", "expired"] {
            let (ty, answer) = rig.daemon.ask(CALLER, send(key, json!(["steer"]))).await;
            assert_eq!(ty, FrameType::Response, "{answer}");
            assert_eq!(answer["result"]["state"], "pending");
        }
        rig.stop().await
    });
    runtime().block_on(async {
        let mut rig = stopped.start(None).await;
        pass_deadline(&rig, "expired");
        assert!(rig.daemon.app_requests.is_empty());
        oc_entry(
            &rig,
            "new-ask",
            "user",
            json!({"text":"Continue","time":{"created":1}}),
        );
        rig.open(8).await;
        rig.caller(CALLER, "chat", false, None).await;
        let (frame, notice) = rig.next_notice().await;
        assert_eq!(frame.header.channel, 8);
        assert_eq!(notice["start"], false);
        rig.reply(&frame, json!({"state":"in"})).await;
        assert_eq!(
            rig.expect("next", "delivered").await["delivered"]["ref"],
            notice["message_id"]
        );
        assert_eq!(
            rig.status("expired").await,
            json!({"state":"not_delivered","reason":"expired"})
        );
        assert!(rig.daemon.app_requests.is_empty());
        rig.daemon.end().await;
    });
}
