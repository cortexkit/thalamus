//! Import through the management and runner handlers, with real hosts and a loopback model.

mod opencode2;
#[cfg(any(all(target_os = "linux", target_arch = "x86_64"), windows))]
mod persons_pi;
#[cfg(unix)]
mod pi;

use super::app;
use crate::runner::{harness_move, stand_in, test_providers::Mc, Binding, Runner};
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{io::BufRead, path::Path, process, time::Duration};
use subc_protocol::{scope::ScopeKind, Principal};

const FLOOR: u64 = 40;

// The management handlers discover the person's files through the environment.
// Re-exec just this test so neither another test nor a live installation can supply them.
fn isolated(test: &str, variable: &str) -> Option<std::path::PathBuf> {
    const CHILD: &str = "THALAMUS_REAL_IMPORT_CHILD";
    if std::env::var(CHILD).as_deref() == Ok(test) {
        let level = std::env::var("THALAMUS_TEST_LOG_LEVEL")
            .ok()
            .and_then(|level| level.parse().ok())
            .unwrap_or(tracing::Level::WARN);
        let _ = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_test_writer()
            .try_init();
        return Some(std::env::var_os(variable).unwrap().into());
    }
    let source = tempfile::tempdir().unwrap();
    let home = source.path().join("home");
    std::fs::create_dir(&home).unwrap();
    let status = process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", test, "--nocapture"])
        .env(CHILD, test)
        .env("HOME", home)
        .env(variable, source.path())
        .status()
        .unwrap();
    assert!(status.success(), "isolated {test}: {status}");
    None
}

fn principal(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

async fn management(runner: &Runner, caller: &str, method: &str, params: Value) -> Value {
    let bytes = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    app::admit(
        app::operation(&bytes).unwrap(),
        Some(&principal(caller)),
        false,
        false,
    )
    .unwrap();
    app::serve(runner, app::decode(&bytes).unwrap(), false)
        .await
        .unwrap_or_else(|error| panic!("{method}: {error:?}"))
}

async fn call(runner: &Runner, binding: &Binding, method: &str, params: Value) -> Value {
    crate::pi_head::open::tests::call_as(runner, binding, method, params)
        .await
        .unwrap_or_else(|error| panic!("{method}: {error:?}"))
}

fn plan() -> Value {
    plan_with(&[])
}

fn plan_with(tool_providers: &[&str]) -> Value {
    let mut plan = crate::runner::tests_opencode2_real::plan(tool_providers);
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    plan
}

struct Model {
    child: process::Child,
    port: u16,
}

impl Model {
    fn start(probe: &str) -> Self {
        let mut child = process::Command::new("python3")
            .arg(
                Path::new(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../thalamus-harness-module"
                ))
                .join(format!("../../probes/{probe}/mock_provider.py")),
            )
            .stdout(process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        Self {
            child,
            port: line.trim().parse().expect("loopback model port"),
        }
    }

    fn captures(&self) -> Vec<Value> {
        crate::pi_head::open::tests::captures(self.port)
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Row<'a> {
    mid: &'a str,
    numbered: &'a [(usize, &'a str)],
}

struct Chat<'a> {
    binding: Binding,
    reference: String,
    native: &'a str,
    rows: &'a [Row<'a>],
    highest: u64,
}

impl<'a> Chat<'a> {
    async fn install(
        runner: &Runner,
        folder: &Path,
        harness: &str,
        native: &'a str,
        rows: &'a [Row<'a>],
        message_count: usize,
    ) -> Self {
        Self::install_with(
            runner,
            folder,
            harness,
            native,
            rows,
            message_count,
            |source| {
                if harness == "opencode2" {
                    let written = source["writer_version"].as_str().unwrap_or_default();
                    assert!(
                        super::list::classify_opencode2(Some(written)).is_ok(),
                        "{source}"
                    );
                }
            },
        )
        .await
        .0
    }

    async fn install_with(
        runner: &Runner,
        folder: &Path,
        harness: &str,
        native: &'a str,
        rows: &'a [Row<'a>],
        message_count: usize,
        check_source: impl FnOnce(&Value),
    ) -> (Self, Value) {
        let listed = management(
            runner,
            "magic-context",
            app::LIST_SOURCES,
            json!({"harness":harness}),
        )
        .await;
        assert_eq!(listed["source"]["state"], "ok", "{listed}");
        let source = listed["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["session"] == native)
            .unwrap_or_else(|| panic!("missing {native}: {listed}"));
        assert_eq!(source["supported"], true, "{source}");
        assert_eq!(source["message_count"], message_count, "{source}");
        check_source(source);
        let mut params = json!({
            "request_key":native, "import_id":"real-host-import", "tag_floor":FLOOR,
            "source":{"harness":harness, "session":native}
        });
        if harness == "opencode2" {
            // An OpenCode 2 install must name a preparation of the chat.
            let mut prepare = params.clone();
            prepare["request_key"] = json!(format!("{native}-prepare"));
            let prepared = loop {
                let answer =
                    management(runner, "prefrontal-core", app::PREPARE, prepare.clone()).await;
                if answer["state"] != "running" {
                    break answer;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            };
            params["prepare_id"] = prepared["prepared"]["prepare_id"].clone();
        }
        let reply = management(runner, "prefrontal-core", app::INSTALL, params).await;
        let installed = &reply["installed"];
        assert_eq!(installed["native_session"], native, "{reply}");
        assert_eq!(installed["tag_floor"], FLOOR, "{reply}");
        let mut binding = stand_in::owner();
        binding.identity.harness = harness.into();
        binding.identity.session = installed["session_id_new"].as_str().unwrap().into();
        binding.stamp.as_mut().unwrap().kind = ScopeKind::Head;
        binding.set_folder(folder.to_str().unwrap());
        let reference = binding.session_ref().unwrap();
        assert_eq!(installed["session_ref_new"], reference);
        let list = list_page(runner, &installed["list"]).await;

        let mut highest = FLOOR;
        let expected: Vec<_> = rows
            .iter()
            .enumerate()
            .map(|(index, row)| {
                let numbers: Vec<_> = row
                    .numbered
                    .iter()
                    .map(|(part, _)| {
                        highest += 1;
                        json!({"part":part, "number":highest})
                    })
                    .collect();
                json!({"entry":index+1,"mid":row.mid,"source_mid":row.mid,"numbers":numbers})
            })
            .collect();
        assert_list_rows(harness, &list["messages"], expected);
        assert_eq!(list["tag_floor"], FLOOR);
        assert_eq!(
            list["newest"],
            rows.last()
                .map_or(Value::Null, |row| json!({"entry":rows.len(),"mid":row.mid}))
        );
        assert_eq!(installed["list"]["messages"], rows.len());
        assert_eq!(
            installed["tag_highest"],
            json!((highest != FLOOR).then_some(highest))
        );
        (
            Self {
                binding,
                reference,
                native,
                rows,
                highest,
            },
            list,
        )
    }

    async fn start(&self, runner: &Runner, mc: &Mc, cut: usize, drop: Option<(&str, &str)>) {
        let view = self.install_view(runner, cut, drop).await;
        self.start_with(runner, mc, cut, view, plan()).await;
    }

    async fn install_view(&self, runner: &Runner, cut: usize, drop: Option<(&str, &str)>) -> Value {
        let mut edits = Vec::new();
        if cut > 0 {
            edits.push(Edit::new(
                1,
                EditOp::Cut {
                    through: self.rows[cut - 1].mid.into(),
                },
            ));
        }
        if let Some((mid, part)) = drop {
            edits.push(Edit::new(
                1,
                EditOp::Drop {
                    mid: mid.into(),
                    part: Some(part.into()),
                },
            ));
        }
        let view = serde_json::to_value(View::seal(1, edits)).unwrap();
        let reply = management(
            runner,
            "prefrontal-core",
            app::INSTALL_VIEW,
            json!({
                "request_key":self.native, "session_id_new":self.binding.identity.session,
                "view":view, "tag_checkpoint":self.highest,
            }),
        )
        .await;
        assert_eq!(reply, json!({"installed":true}));
        view
    }

    fn start_request(plan: &Value) -> Value {
        json!({"send_id":"import-start", "plan":plan,
            "model":{"provider":"probe","model":"probe"}})
    }

    async fn start_with(&self, runner: &Runner, mc: &Mc, cut: usize, view: Value, plan: Value) {
        let setup_before = mc.calls_to("compaction.setup").len();
        {
            let _guard = crate::runner::store::harness_content::HistoryReadGuard::arm(self.native);
            let started = call(
                runner,
                &self.binding,
                "harness.host_start",
                Self::start_request(&plan),
            )
            .await;
            assert_eq!(started["started"], true, "{started}");
        }
        let record = runner.session(&self.reference).unwrap().unwrap();
        assert_eq!(record.host.unwrap().id.0, self.native);
        let state = runner
            .compaction()
            .unwrap()
            .sessions
            .store
            .load(&self.reference)
            .unwrap();
        assert_eq!(serde_json::to_value(&state.views.applied).unwrap(), view);
        assert_eq!(state.views.import_tag_floor, Some(FLOOR));
        assert_eq!(
            state.views.base.as_ref().map(|base| base.ordinal as usize),
            (cut > 0).then_some(cut)
        );
        assert_eq!(mc.calls_to("compaction.setup").len(), setup_before);
        call(
            runner,
            &self.binding,
            "session.adopt",
            json!({"send_id":"import-adopt","plan":plan}),
        )
        .await;
    }

    /// Start the chat, which was installed in a folder that is gone, in `folder`. A first try is
    /// cut off after the host has put the chat there and before the runner has recorded it.
    async fn start_elsewhere(&mut self, runner: &Runner, mc: &Mc, cut: usize, folder: &Path) {
        self.binding.set_folder(folder.to_str().unwrap());
        let view = self.install_view(runner, cut, None).await;
        let plan = plan_with(&["aft"]);
        let sql = |sql: &str| {
            let write = |tx: &mut crate::runner::store::Tx<'_>| tx.tx.execute_batch(sql);
            runner.store.write(&self.reference, write).unwrap();
        };
        sql(
            "CREATE TRIGGER cut_off BEFORE UPDATE OF folder ON thalamus_import_installed
             BEGIN SELECT RAISE(ABORT, 'the module stopped here'); END;",
        );
        crate::pi_head::open::tests::call_as(
            runner,
            &self.binding,
            "harness.host_start",
            Self::start_request(&plan),
        )
        .await
        .unwrap_err();
        assert!(runner.session(&self.reference).unwrap().is_none());
        sql("DROP TRIGGER cut_off;");
        self.start_with(runner, mc, cut, view, plan.clone()).await;
        call(
            runner,
            &self.binding,
            "harness.host_start",
            Self::start_request(&plan),
        )
        .await;
        let record = runner.session(&self.reference).unwrap().unwrap();
        assert_eq!(Path::new(&record.project_root), folder);
    }

    /// The first turn after [`Self::start_elsewhere`]: the model gets the history from the cut
    /// on, in order and once, then `noted` numbered parts that the host wrote about the move,
    /// then the prompt. The call it makes runs under the scope that names the new folder.
    async fn assert_turn_elsewhere(
        &self,
        runner: &Runner,
        model: &Model,
        provider: &stand_in::FakeProvider,
        cut: usize,
        noted: u64,
    ) {
        const PROMPT: &str = "TOOL_TURN FIRST_AFTER_THE_MOVE";
        const RAN: &str = "RAN_FOR_THE_MOVED_CHAT";
        provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content":[{"type":"text","text":RAN}]}),
        );
        let first = self.turn(runner, model, PROMPT).await;
        self.assert_request(&first, cut, None, PROMPT, self.highest + noted + 1);
        self.assert_tags(&first, cut, None, noted + 1);
        let captures = model.captures();
        let last = captures.last().unwrap()["body"]["messages"].to_string();
        assert!(last.contains(RAN), "{last}");
        let scope = runner
            .session(&self.reference)
            .unwrap()
            .unwrap()
            .launch
            .scope
            .clone();
        let opened = provider.opened.lock().unwrap();
        let routes: Vec<_> = opened
            .iter()
            .filter(|(module, session, _)| module == "aft" && session.is_some())
            .collect();
        assert!(!routes.is_empty(), "no route for the chat's tools");
        for (_, _, used) in routes {
            assert_eq!(Some(used), scope.as_ref());
        }
    }

    async fn turn(&self, runner: &Runner, model: &Model, prompt: &str) -> String {
        let captured = model.captures().len();
        let sent = crate::pi_head::open::tests::went_out(
            runner,
            &self.binding,
            &json!({"send_id":prompt,"prompt":prompt}),
        )
        .await;
        assert!(sent["run_id"].is_string(), "{sent}");
        let finished = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let status = call(
                    runner,
                    &self.binding,
                    "run.status",
                    json!({"run_id":sent["run_id"]}),
                )
                .await;
                if !matches!(
                    status["state"].as_str(),
                    Some("active" | "pending" | "paused")
                ) {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the imported turn did not end");
        assert_eq!(finished["state"], "completed", "{finished}");
        let requests = model.captures();
        let messages = requests
            .get(captured)
            .unwrap_or_else(|| panic!("no new request: {requests:?}"))["body"]["messages"]
            .to_string();
        assert!(
            messages.contains(prompt),
            "not the first request of {prompt}: {messages}"
        );
        messages
    }

    fn assert_request(
        &self,
        messages: &str,
        cut: usize,
        dropped_text: Option<&str>,
        prompt: &str,
        new_tag: u64,
    ) {
        let mut number = FLOOR;
        let mut before = 0;
        for (index, row) in self.rows.iter().enumerate() {
            for (_, text) in row.numbered {
                number += 1;
                if index < cut || Some(*text) == dropped_text {
                    assert!(!messages.contains(text), "unexpected {text}: {messages}");
                } else {
                    let position = assert_tag(messages, text, number);
                    assert!(position >= before, "out of order: {messages}");
                    before = position;
                }
            }
        }
        assert!(
            assert_tag(messages, prompt, new_tag) >= before,
            "{messages}"
        );
    }

    fn assert_first_request(
        &self,
        messages: &str,
        cut: usize,
        dropped_text: Option<&str>,
        prompt: &str,
    ) {
        self.assert_request(messages, cut, dropped_text, prompt, self.highest + 1);
        self.assert_tags(messages, cut, dropped_text, 1);
    }

    /// The numbered parts of a request are those of the imported rows from the cut on, each
    /// once and in order, and then `new` more.
    fn assert_tags(&self, messages: &str, cut: usize, dropped_text: Option<&str>, new: u64) {
        let mut number = FLOOR;
        let mut expected = Vec::new();
        for (index, row) in self.rows.iter().enumerate() {
            for (_, text) in row.numbered {
                number += 1;
                if index >= cut && Some(*text) != dropped_text {
                    expected.push(number);
                }
            }
        }
        expected.extend(self.highest + 1..=self.highest + new);
        let actual: Vec<u64> = messages
            .split('\u{a7}')
            .skip(1)
            .step_by(2)
            .filter_map(|tag| tag.parse().ok())
            .collect();
        assert_eq!(actual, expected, "extra or missing part tags: {messages}");
    }

    fn assert_indexed(&self, runner: &Runner, first: usize, end: usize) {
        let mut highest = FLOOR;
        let expected: Vec<_> = self
            .rows
            .iter()
            .enumerate()
            .map(|(index, row)| {
                let count = row.numbered.len() as u64;
                let range = (count != 0).then_some((highest + 1, highest + count));
                highest += count;
                (index as u64 + 1, row.mid.to_owned(), range)
            })
            .collect();
        let actual = runner
            .store
            .read(&self.reference, |tx| tx.message_number_rows())
            .unwrap();
        for row in &expected[first..end] {
            assert!(actual.contains(row), "expected {row:?} in {actual:?}");
        }
    }

    async fn fill_prefix(&self, runner: &Runner, cut: usize) {
        // Ordinary host intake has indexed the prefix by the end of the first turn.
        // Check that before asking number fill to repair just the derived ranges.
        let record = runner.session(&self.reference).unwrap().unwrap();
        runner
            .store
            .read(&self.reference, |tx| {
                for (index, row) in self.rows[..cut].iter().enumerate() {
                    assert_eq!(
                        tx.entry_ordinal(&record.lineage, row.mid)?,
                        Some(index as u64 + 1),
                        "intake did not index pre-cut message {}",
                        row.mid
                    );
                }
                Ok(())
            })
            .unwrap();
        // Remove the derived rows, not the import's permanent ranges. Number fill
        // has to reconstruct the prefix through the real host reader.
        runner
            .store
            .write(&self.reference, |tx| {
                tx.refill_numbers_through(cut as u64 - 1)
            })
            .unwrap();
        runner.number_fills().gate.allow(None);
        runner.fill_numbers_now(&self.reference).await;
        self.assert_indexed(runner, 0, cut);
    }
}

fn assert_list_rows(harness: &str, actual: &Value, expected: Vec<Value>) {
    #[cfg(unix)]
    if harness == "pi" {
        pi::assert_list_rows(actual, expected);
        return;
    }
    #[cfg(windows)]
    if harness == "pi" {
        assert!(expected.is_empty(), "only an empty chat is imported here");
        assert_eq!(*actual, json!([]));
        return;
    }

    assert_eq!(harness, "opencode2");
    let actual = actual.as_array().unwrap();
    assert_eq!(actual.len(), expected.len());
    // This scenario compares the full imported native messages separately. Here,
    // check the entry identities and numbering used for the runner's views.
    for (actual, expected) in actual.iter().zip(expected) {
        for field in ["entry", "mid", "source_mid", "numbers"] {
            assert_eq!(actual[field], expected[field], "import list field {field}");
        }
    }
}

fn assert_tag(messages: &str, text: &str, number: u64) -> usize {
    let tagged = format!("\u{a7}{number}\u{a7} {text}");
    messages
        .find(&tagged)
        .unwrap_or_else(|| panic!("no {tagged:?}: {messages}"))
}

async fn list_page(runner: &Runner, list: &Value) -> Value {
    let mut bytes = Vec::new();
    let mut pages = 0;
    loop {
        let route = harness_move::admit(
            harness_move::LIST_PAGE,
            Some(&principal("magic-context")),
            false,
            None,
        )
        .unwrap();
        let request = json!({"method":harness_move::LIST_PAGE,
            "params":{"list_id":list["id"],"offset":bytes.len(),"limit":53}});
        let page = harness_move::serve_route(runner, route, request.to_string().as_bytes())
            .await
            .unwrap();
        let chunk = STANDARD
            .decode(page["data_base64"].as_str().unwrap())
            .unwrap();
        assert!(!chunk.is_empty(), "{page}");
        bytes.extend(chunk);
        pages += 1;
        if page["next_offset"].is_null() {
            break;
        }
        assert_eq!(page["next_offset"], bytes.len());
        assert!(bytes.len() < list["bytes"].as_u64().unwrap() as usize);
    }
    assert!(pages > 1);
    assert_eq!(list["bytes"], bytes.len());
    assert_eq!(list["sha256"], format!("{:x}", Sha256::digest(&bytes)));
    serde_json::from_slice(&bytes).unwrap()
}
