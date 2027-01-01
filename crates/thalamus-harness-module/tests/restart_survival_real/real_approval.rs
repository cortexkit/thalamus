//! Spending Tracker under the pinned daemon, with real Claude Code and Routing.
use super::routing_rig::{self, lines, plan, write_json, HOST, MODEL, SESSION};
use super::*;
use rusqlite::{params, types::ValueRef, Connection, OpenFlags, OptionalExtension};

const LIMIT: i64 = 1_000_000_000;
const PLACEMENT: i64 = 160_000_000;

pub(super) fn staged_tracker() -> PathBuf {
    staged(
        "THALAMUS_TRACKER_BIN",
        "the staged Spending Tracker (ck-astrocyte or ckdev-approval)",
    )
}

fn check_tracker_bundle(tracker: &Path, manifest: &Value) {
    let bundle = tracker.parent().unwrap();
    if tracker.file_name().and_then(|name| name.to_str()) == Some("ck-astrocyte") {
        // The installer manifest describes the stores, not the registration JSON
        // printed by the executable. Check each against the release it describes.
        let release: Value =
            serde_json::from_slice(&std::fs::read(bundle.join("release-manifest.json")).unwrap())
                .unwrap();
        let schema = &release["stores"]["store.db"];
        let (version, build) = match schema.as_u64() {
            Some(124) => ("0.1.3", "bb27d186"),
            Some(126) => ("0.1.7", "f518b1c0"),
            Some(130) => ("0.1.8", "1c6f223c"),
            _ => panic!("unsupported public Tracker release schema: {schema}"),
        };
        assert_eq!(manifest["module_version"], version);
        assert!(
            manifest["provenance"]["build_git_sha"]
                .as_str()
                .is_some_and(|revision| revision.starts_with(build)),
            "wrong public Tracker build: {manifest}"
        );
    } else {
        let expected: Value =
            serde_json::from_slice(&std::fs::read(bundle.join("approval-manifest.json")).unwrap())
                .unwrap();
        assert_eq!(manifest, &expected, "wrong private Tracker build");
    }
}

pub(super) struct Trial {
    pub(super) rig: Rig,
    _model: Mock,
    _relays: Vec<Mock>,
    runner_store: PathBuf,
    cards_sql: String,
    holds_sql: String,
}

#[derive(Debug)]
pub(super) struct Rows {
    pub(super) cards: Vec<Value>,
    pub(super) holds: Vec<Value>,
}

enum Mode {
    Approval {
        priced_steps: bool,
    },
    Outage {
        final_refusals: bool,
        lost_grant: bool,
    },
    DayChange {
        tracker_clock: Value,
        zone: String,
    },
    FirstStep {
        prior_nanos: i64,
        tool_steps: u32,
    },
}

impl Trial {
    async fn start(label: &str) -> Self {
        Self::start_with_keys(label, json!(["initial"])).await
    }

    async fn start_with_keys(label: &str, keys: Value) -> Self {
        Self::start_configured(label, keys, true).await
    }

    async fn start_configured(label: &str, keys: Value, priced_steps: bool) -> Self {
        Self::start_trial(label, keys, Mode::Approval { priced_steps }).await
    }

    pub(super) async fn start_outage(label: &str, final_refusals: bool) -> Self {
        Self::start_trial(
            label,
            json!(["initial"]),
            Mode::Outage {
                final_refusals,
                lost_grant: false,
            },
        )
        .await
    }

    pub(super) async fn start_lost_grant() -> Self {
        Self::start_trial(
            "lost-grant",
            json!(["initial"]),
            Mode::Outage {
                final_refusals: true,
                lost_grant: true,
            },
        )
        .await
    }

    pub(super) async fn start_day_change(label: &str, tracker_clock: Value, zone: String) -> Self {
        Self::start_trial(
            label,
            json!(["initial"]),
            Mode::DayChange {
                tracker_clock,
                zone,
            },
        )
        .await
    }

    pub(super) async fn start_first_step(label: &str, prior_nanos: i64, tool_steps: u32) -> Self {
        Self::start_trial(
            label,
            json!(["initial"]),
            Mode::FirstStep {
                prior_nanos,
                tool_steps,
            },
        )
        .await
    }

    async fn start_trial(label: &str, keys: Value, mode: Mode) -> Self {
        let tracker = staged_tracker();
        if matches!(mode, Mode::DayChange { .. }) {
            assert_eq!(
                tracker.file_name().unwrap(),
                "ck-astrocyte",
                "use the public Tracker bundle"
            );
        }
        let approvals = ckdev_binary(staged(
            "THALAMUS_APPROVALS_BIN",
            "the real-routing build of harness-native-fixture (controlled Approvals)",
        ));
        let bundle = tracker.parent().unwrap();
        let root = scratch::scratch(label);
        for dir in [
            "config/cortexkit",
            "home",
            "data/cortexkit",
            "runtime",
            "cache",
            "state",
        ] {
            scratch::create_private_dir_all(&root.join(dir)).unwrap();
        }
        let private_env = json!({"HOME":root.join("home"),"XDG_CONFIG_HOME":root.join("config"),
            "XDG_DATA_HOME":root.join("data"),"XDG_RUNTIME_DIR":root.join("runtime"),
            "XDG_CACHE_HOME":root.join("cache"),"XDG_STATE_HOME":root.join("state")});
        let mut manifest = Command::new(&tracker);
        manifest.env_clear().arg("--manifest");
        for (key, value) in private_env.as_object().unwrap() {
            manifest.env(key, value.as_str().unwrap());
        }
        let output = manifest.output().expect("Tracker --manifest");
        assert!(
            output.status.success(),
            "Tracker --manifest: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let manifest: Value = serde_json::from_slice(&output.stdout).unwrap();
        check_tracker_bundle(&tracker, &manifest);
        let first_step = matches!(mode, Mode::FirstStep { .. });
        if first_step {
            // The first Spending Tracker that no longer counts a hold given back as unused.
            assert_eq!(manifest["module_version"], "0.1.8");
            std::fs::write(root.join("first-step-trial"), "").unwrap();
            scratch::create_private_dir_all(&root.join("day-change-budget")).unwrap();
        }
        assert_eq!(manifest["module_id"], "astrocyte");
        assert_eq!(manifest["registration_channel"], true);
        for cap in [
            "budget-run-approval/v1",
            "budget-run-estimate/v1",
            "budget-strict-placement/v1",
        ] {
            assert!(
                manifest["capabilities"]["provides"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(cap)),
                "missing {cap}"
            );
        }
        eprintln!(
            "Tracker manifest: version={} build={} schema={}",
            manifest["module_version"],
            manifest["provenance"]["build_git_sha"],
            manifest["provenance"]["store_schema_version"]
        );
        std::fs::copy(
            bundle.join("astrocyte.jsonc"),
            root.join("config/cortexkit/astrocyte.jsonc"),
        )
        .unwrap();
        if let Mode::DayChange { zone, .. } = &mode {
            let config = root.join("config/cortexkit/astrocyte.jsonc");
            let mut body: Value = serde_json::from_slice(&std::fs::read(&config).unwrap()).unwrap();
            body["spend_limits"]["time_zone"] = json!(zone);
            write_json(config.parent().unwrap(), "astrocyte.jsonc", &body);
            scratch::create_private_dir_all(&root.join("day-change-budget")).unwrap();
        }
        write_json(&root, "keys.json", &keys);
        write_json(&root, "price.json", &json!(5));
        let prior_nanos = match mode {
            // Routing reserves enough for its 32K output bound. Leave room for that
            // placement, but not for the priced extension after the warm-up.
            Mode::Approval { priced_steps: true } => LIMIT - PLACEMENT,
            Mode::Approval {
                priced_steps: false,
            } => LIMIT,
            Mode::Outage { .. } | Mode::DayChange { .. } => 1,
            Mode::FirstStep { prior_nanos, .. } => prior_nanos,
        };
        let price_steps = !matches!(
            mode,
            Mode::Approval {
                priced_steps: false
            }
        );
        if price_steps {
            std::fs::write(root.join("stated-rates"), "").unwrap();
        }
        let tool_steps = match mode {
            Mode::Approval { .. } => 2,
            Mode::Outage { .. } | Mode::DayChange { .. } => 1,
            Mode::FirstStep { tool_steps, .. } => tool_steps,
        };
        std::fs::write(root.join("tool-steps"), tool_steps.to_string()).unwrap();
        std::fs::write(root.join("isolated-test"), "").unwrap();
        let store = root.join("data/cortexkit/config-store");
        let mut relays = Vec::new();
        if let Mode::Outage { lost_grant, .. } = mode {
            relays.push(routing_rig::start_route_relay(&root, "runner"));
            if lost_grant {
                std::fs::write(root.join("lost-grant-trial"), "").unwrap();
                relays.push(routing_rig::start_route_relay(&root, "striatum"));
            }
        }
        if first_step {
            relays.push(routing_rig::start_route_relay(&root, "runner"));
            relays.push(routing_rig::start_route_relay(&root, "striatum"));
        }
        let (rig, model) = routing_rig::start(&root, Some(&store), |modules, fixture| {
            modules[MODULE_ID]["env"]["THALAMUS_TEST_BUDGET_TRACE"] = json!(root.join("budget.jsonl"));
            modules["astrocyte"] = json!({"program":tracker,"reserved":true,"registration_channel":true,"env":private_env});
            if let Mode::DayChange { ref tracker_clock, .. } = mode {
                let env = modules["astrocyte"]["env"].as_object_mut().unwrap();
                env.extend(tracker_clock.as_object().unwrap().clone());
            }
            if price_steps {
                modules["aft"]["env"]["FIXTURE_APPROVAL_TOOL_GATE"] = json!(root);
            }
            if first_step {
                routing_rig::relay_module(&root, modules, MODULE_ID, "runner");
                routing_rig::relay_module(&root, modules, "striatum", "striatum");
            }
            if let Mode::Outage { final_refusals, lost_grant } = mode {
                routing_rig::relay_module(&root, modules, MODULE_ID, "runner");
                if lost_grant {
                    routing_rig::relay_module(&root, modules, "striatum", "striatum");
                }
                if !final_refusals {
                    std::fs::remove_file(root.join("name-final-refusals")).unwrap();
                }
            }
            let mut env = private_env;
            env["FIXTURE_APPROVAL_TRIAL"] = json!(root);
            modules["cingulate"] = json!({"program":approvals,"reserved":true,"registration_channel":true,"env":env});
            env["FIXTURE_APPROVAL_PRIOR_NANOS"] = json!(prior_nanos.to_string());
            modules["broca"] = json!({"program":fixture,"reserved":true,"registration_channel":true,"env":env});
        }).await;
        // The Tracker publishes its own backup catalog, so do not select a store
        // by the first catalog found under the private data directory.
        let runner_store = root.join("data/cortexkit").join(MODULE_ID).join("store.db");
        let trial = Self {
            rig,
            _model: model,
            _relays: relays,
            runner_store,
            cards_sql: std::fs::read_to_string(bundle.join("approval-inspect.sql")).unwrap(),
            holds_sql: std::fs::read_to_string(bundle.join("reservations.sql")).unwrap(),
        };
        let server = rpc(
            &mut trial.rig.control().await,
            1,
            json!({"op":"server.describe"}),
        )
        .await;
        assert!(
            server["machine_id"]
                .as_str()
                .is_some_and(|id| !id.is_empty()),
            "the private daemon has no computer ID"
        );
        routing_rig::routing_ready(&trial.rig, None).await;
        let deadline = Instant::now() + MODULE_START;
        for ready in ["cingulate-ready", "prior-ready"] {
            while !root.join(ready).is_file() {
                assert!(
                    Instant::now() < deadline,
                    "fixture did not publish {ready}\n{}",
                    logs(&root)
                );
                sleep(Duration::from_millis(100)).await;
            }
        }
        eprintln!(
            "Controlled Approvals version={}; runner version={}",
            std::fs::read_to_string(root.join("cingulate-ready")).unwrap(),
            version(&trial.rig.module_exe, &root.join("version-home"))
        );
        if matches!(mode, Mode::Approval { .. }) {
            // The Tracker refreshes its view of Approvals every two seconds.
            sleep(Duration::from_secs(2)).await;
        }
        let prior = lines(&root, "prior.jsonl").pop().unwrap();
        let hold_id = &prior["response"]["result"]["hold_id"];
        trial
            .wait_rows("the unrelated job's full reservation", |rows| {
                rows.holds.iter().any(|row| {
                    row["hold_id"] == *hold_id
                        && row["grant_nanos"] == prior_nanos
                        && !released(row)
                })
            })
            .await;
        trial.snapshot("before the turn");
        trial
    }

    pub(super) async fn call(&self, method: &str, params: Value) -> Value {
        self.rig
            .session_call_for(HOST, SESSION, method, params)
            .await
    }

    async fn send(&self, next: bool) -> Value {
        let sent = self
            .call(
                "session.send",
                if next {
                    json!({"send_id":"next", "prompt":"routing-next-turn"})
                } else {
                    json!({"send_id":"case", "prompt":"routing-case-prompt",
                "model":{"provider":"anthropic","model":MODEL}, "plan":plan(true)})
                },
            )
            .await;
        assert!(sent["run_id"].is_string(), "{sent}");
        sent["run_id"].clone()
    }

    pub(super) async fn wait_status(
        &self,
        run: &Value,
        state: &str,
        predicate: impl Fn(&Value) -> bool,
    ) -> Value {
        let deadline = Instant::now() + Duration::from_secs(85);
        loop {
            let status = self.call("run.status", json!({"run_id":run})).await;
            if status["state"] == state && predicate(&status) {
                return status;
            }
            assert!(
                Instant::now() < deadline
                    && !matches!(
                        status["state"].as_str(),
                        Some("completed" | "error" | "interrupted")
                    ),
                "run {run} did not reach {state}: {status}\n{}",
                logs(&self.rig.root)
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    pub(super) fn rows(&self) -> Rows {
        let path = self.rig.root.join("data/cortexkit/astrocyte/store.db");
        let mut connection =
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let snapshot = connection.transaction().unwrap();
        Rows {
            cards: read_rows(&snapshot, &self.cards_sql),
            holds: read_rows(&snapshot, &self.holds_sql),
        }
    }

    pub(super) async fn wait_rows(
        &self,
        expected: &str,
        predicate: impl Fn(&Rows) -> bool,
    ) -> Rows {
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            let rows = self.rows();
            if predicate(&rows) {
                return rows;
            }
            assert!(
                Instant::now() < deadline,
                "Tracker did not record {expected}: {rows:?}"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    pub(super) async fn release_retry_due(&self, hold: &Value) -> u64 {
        let connection =
            Connection::open_with_flags(&self.runner_store, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            let due = connection.query_row(
                "SELECT due_ms FROM harness_runner_budget_release WHERE hold_id=?1 AND due_ms>0",
                params![hold.as_str().unwrap()],
                |row| row.get::<_, i64>(0),
            ).optional().unwrap();
            if let Some(due) = due {
                return u64::try_from(due).expect("release retry due time is positive");
            }
            assert!(
                Instant::now() < deadline,
                "no scheduled release retry for hold {hold}"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    pub(super) fn account_release_rows(&self, run: &str, admission: &str) -> Value {
        let mut connection =
            Connection::open_with_flags(&self.runner_store, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let snapshot = connection.transaction().unwrap();
        let summary: String = snapshot
            .query_row(
                "SELECT json_object('run_id',run_id,'state',json_extract(summary,'$.state'),
                'open_account_questions',json_extract(summary,'$.open_account_questions'),
                'budget_hold_id',json_extract(summary,'$.budget_hold.hold_id'),
                'error',json_extract(summary,'$.error'))
             FROM harness_runner_run WHERE run_id=?1",
                [run],
                |row| row.get(0),
            )
            .unwrap();
        let outbox: Option<String> = snapshot
            .query_row(
                "SELECT json_object('event_id',event_id,'module',module,'kind',kind,
                'params',json(params),'stored_at_ms',stored_at_ms,'parked',parked)
             FROM harness_runner_routing_outbox WHERE event_id=?1",
                [format!("{admission}:account_release")],
                |row| row.get(0),
            )
            .optional()
            .unwrap();
        json!({"summary":serde_json::from_str::<Value>(&summary).unwrap(),
               "outbox":outbox.map(|row| serde_json::from_str::<Value>(&row).unwrap())})
    }

    pub(super) fn tracker_hold_lifetime(&self, hold_id: &str) -> Option<Value> {
        let store = self.rig.root.join("data/cortexkit/astrocyte/store.db");
        let db = Connection::open_with_flags(store, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let mut query = db
            .prepare("SELECT * FROM budget_hold WHERE hold_id=?1")
            .unwrap();
        let columns: Vec<_> = query.column_names().map(str::to_owned).collect();
        query
            .query_row([hold_id], |row| {
                let mut lifetime = serde_json::Map::new();
                for (index, name) in columns.iter().enumerate() {
                    if name.contains("expir") || name == "hold_id" || name == "released_at_ms" {
                        let value = match row.get_ref(index)? {
                            ValueRef::Null => Value::Null,
                            ValueRef::Integer(value) => json!(value),
                            ValueRef::Text(value) => json!(std::str::from_utf8(value).unwrap()),
                            _ => continue,
                        };
                        lifetime.insert(name.clone(), value);
                    }
                }
                Ok(Value::Object(lifetime))
            })
            .optional()
            .unwrap()
    }

    pub(super) fn requests(&self) -> Vec<Value> {
        lines(&self.rig.root, "requests.jsonl")
    }

    fn consent(&self) -> Vec<Value> {
        lines(&self.rig.root, "approvals.jsonl")
    }

    async fn checked_pause(&self, run: &Value, status: Value) -> Value {
        let head = self.call("session.head", json!({})).await;
        let last = &head["last_run_state"];
        assert_eq!(last["run_id"], *run, "{head}");
        assert_eq!(status["state"], "paused", "{status}");
        assert_eq!(status["reason"], "spend_limit", "{status}");
        assert!(status["awaits"].is_object(), "{status}");
        for field in ["state", "reason", "awaits"] {
            assert_eq!(
                last[field], status[field],
                "run.status={status}; session.head={head}"
            );
        }
        eprintln!("run.status: {status}; session.head: {head}");
        status
    }

    pub(super) async fn budget_exchange(
        &self,
        predicate: impl Fn(&Value, &Value) -> bool,
    ) -> (Value, Value) {
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            let trace = lines(&self.rig.root, "budget.jsonl");
            for ask in trace
                .iter()
                .filter(|entry| entry["module_id"] == "astrocyte")
            {
                if let Some(answer) = trace.iter().find(|entry| {
                    entry.get("reply").is_some()
                        && entry["pid"] == ask["pid"]
                        && entry["seq"] == ask["seq"]
                }) {
                    let reply: Value = answer["reply"]["response"].as_str().map_or_else(
                        || answer["reply"].clone(),
                        |raw| serde_json::from_str(raw).unwrap(),
                    );
                    if predicate(ask, &reply) {
                        eprintln!("Tracker wire exchange: {ask} -> {reply}");
                        return (ask.clone(), reply);
                    }
                }
            }
            assert!(
                Instant::now() < deadline,
                "expected Tracker wire exchange not recorded: {trace:?}"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    pub(super) fn snapshot(&self, stage: &str) {
        let rows = self.rows();
        let requests = self.requests();
        eprintln!(
            "{stage}: cards={}; reservations={}; model_sends={} {}",
            json!(rows.cards),
            json!(rows.holds),
            requests.len(),
            json!(requests)
        );
    }

    pub(super) async fn filed_card(&self, run: &Value) -> (Rows, Value) {
        let status = self
            .wait_status(run, "paused", |s| s["spend_limit"]["card_id"].is_string())
            .await;
        assert_eq!(status["reason"], "spend_limit", "{status}");
        let card = &status["spend_limit"]["card_id"];
        let rows = self
            .wait_rows("the filed card", |rows| {
                rows.cards
                    .iter()
                    .any(|row| &row["card_id"] == card && row["elicitation_id"].is_string())
            })
            .await;
        let row = rows
            .cards
            .iter()
            .find(|row| &row["card_id"] == card)
            .unwrap()
            .clone();
        (rows, row)
    }

    async fn paused(&self, run: &Value) -> Value {
        let (rows, row) = self.filed_card(run).await;
        self.snapshot("priced step paused before any answer");
        assert_eq!(row["run"], *run, "{row}");
        assert_eq!(row["spender"], MODULE_ID, "{row}");
        assert_eq!(row["require_presence"], 1, "{row}");
        assert_eq!(row["reusable"], 1, "{row}");
        assert!(
            row["estimated_nanos"].as_i64().is_some_and(|n| n > 0),
            "{row}"
        );
        assert!(
            row["offer"].as_i64().unwrap() >= row["estimated_nanos"].as_i64().unwrap(),
            "{row}"
        );
        assert!(row["first_use_ms"].is_null(), "{row}");
        assert!(
            rows.holds
                .iter()
                .any(|hold| hold["placement"] == row["hold_request_id"]
                    && hold["grant_nanos"] == PLACEMENT),
            "{rows:?}"
        );
        let (asked, _) = self
            .budget_exchange(|ask, reply| {
                ask["request"]["method"] == "budget.verdict"
                    && ask["request"]["params"]["request_id"] == row["request_id"]
                    && reply["result"]["decision"] == "pending"
                    && reply["result"]["card_id"] == row["card_id"]
            })
            .await;
        assert_eq!(asked["request"]["params"]["run_id"], *run, "{asked}");
        assert_eq!(
            asked["request"]["params"]["est_cost_nanos"], row["estimated_nanos"],
            "{asked}"
        );
        row
    }

    fn choose(&self, card: &Value, allow: bool) {
        let filed = self.filed_consent(card);
        let request = &filed["request"]["params"];
        assert_eq!(request["require_presence"], true, "{filed}");
        let options = request["options"].as_array().unwrap();
        let yes = if card["run"].is_string() {
            "allow_run"
        } else {
            "allow_once"
        };
        assert_eq!(options[0]["id"], yes, "{filed}");
        let choice = if allow {
            yes
        } else {
            assert_eq!(options.len(), 2, "{filed}");
            options[1]["id"].as_str().unwrap()
        };
        self.answer_card(card, choice);
    }

    /// What the Tracker asked Approvals to show for `card`.
    pub(super) fn filed_consent(&self, card: &Value) -> Value {
        self.consent()
            .into_iter()
            .find(|item| {
                item["request"]["method"] == "consent.request"
                    && item["response"]["result"]["elicitation_id"] == card["elicitation_id"]
            })
            .expect("the real Tracker requested consent for the card")
    }

    pub(super) fn answer_card(&self, card: &Value, choice: &str) {
        let id = card["elicitation_id"].as_str().unwrap();
        let filed = self.filed_consent(card);
        let options = filed["request"]["params"]["options"].as_array().unwrap();
        assert!(
            options.iter().any(|option| option["id"] == choice),
            "Tracker did not offer {choice}: {filed}"
        );
        eprintln!("synthetic consent choice {choice}: {filed}");
        let answer = self.rig.root.join(id);
        let temporary = answer.with_extension("pending");
        std::fs::write(&temporary, choice).unwrap();
        std::fs::rename(temporary, answer).unwrap();
    }

    async fn start_paused(&self, next: bool) -> (Value, Value, Vec<Value>) {
        let before = self.requests();
        let run = self.send(next).await;
        self.release_tool(&run, next, 1).await;
        let card = self.paused(&run).await;
        let pending = self.requests();
        // The placement admits the first step. Its usage prices the next step.
        let main: Vec<_> = pending
            .iter()
            .skip(before.len())
            .filter(|call| call["main"] == true || call["next"] == true)
            .collect();
        assert_eq!(
            main.len(),
            1,
            "unexpected model sends before approval: {pending:?}"
        );
        assert_eq!(main[0]["turn_tool_results"], 0, "{main:?}");
        (run, card, pending)
    }

    pub(super) async fn release_tool(&self, run: &Value, next: bool, ordinal: u32) {
        let turn = if next { "next" } else { "case" };
        self.wait_step_usage(run, ordinal).await;
        std::fs::write(
            self.rig
                .root
                .join(format!("synthetic-{turn}-{}.txt", ordinal - 1)),
            "",
        )
        .unwrap();
    }

    pub(super) async fn wait_step_usage(&self, run: &Value, ordinal: u32) {
        // A fast tool can finish before the runner records the preceding step's usage.
        // Wait for that real usage so the following check can read its price.
        let deadline = Instant::now() + Duration::from_secs(85);
        let connection =
            Connection::open_with_flags(&self.runner_store, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        loop {
            let usage = connection
                .query_row(
                    "SELECT usage FROM harness_runner_held_step WHERE run_id=?1 AND step_number=?2",
                    params![run.as_str().unwrap(), ordinal],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .unwrap();
            if let Some(usage) = usage {
                let usage: Value = serde_json::from_str(&usage).unwrap();
                assert!(
                    usage["input_tokens"].is_u64() && usage["output_tokens"].is_u64(),
                    "{usage}"
                );
                eprintln!("Held usage before step {}: {usage}", ordinal + 1);
                return;
            }
            assert!(
                Instant::now() < deadline,
                "no held usage for step {ordinal} of {run}\n{}",
                logs(&self.rig.root)
            );
            sleep(Duration::from_millis(25)).await;
        }
    }

    /// The turn is over: its hold is given back and its approval ends. The Tracker answers the
    /// release at once and writes both rows within about a second.
    async fn retired(&self, run: &Value, card: &Value, rows: &Rows) {
        let hold = &rows
            .holds
            .iter()
            .find(|row| row["placement"] == card["hold_request_id"])
            .unwrap()["hold_id"];
        let (release, _) = self
            .budget_exchange(|ask, reply| {
                ask["request"]["method"] == "budget.release"
                    && ask["request"]["params"]["hold_id"] == *hold
                    && reply["result"]["released"].is_boolean()
            })
            .await;
        assert_eq!(
            release["request"]["params"]["ended_run_id"], *run,
            "{release}"
        );
        let rows = self
            .wait_rows("the released hold and retired approval", |rows| {
                rows.cards.iter().any(|row| {
                    row["card_id"] == card["card_id"]
                        && row["state"] == "abandoned"
                        && !row["first_use_ms"].is_null()
                }) && rows
                    .holds
                    .iter()
                    .filter(|row| row["placement"] == card["hold_request_id"])
                    .all(released)
            })
            .await;
        // What Routing reserved for the turn, then one amount for each of its two priced steps.
        let grants: Vec<_> = rows
            .holds
            .iter()
            .filter(|row| row["placement"] == card["hold_request_id"])
            .map(|row| row["grant_nanos"].as_u64().unwrap())
            .collect();
        assert_eq!(grants, [160_000_000, 2_250_000, 2_250_000]);
    }

    async fn approve(&self, run: &Value, card: &Value, pending: &[Value]) -> Rows {
        assert_eq!(
            self.requests(),
            pending,
            "a request went out while the card was open"
        );
        self.choose(card, true);
        self.release_tool(run, false, 2).await;
        // Watch the loopback server first so a caller cannot wake the paused run.
        let deadline = Instant::now() + Duration::from_secs(85);
        while !self
            .requests()
            .iter()
            .skip(pending.len())
            .any(|call| call["turn_tool_results"] == 2)
        {
            assert!(
                Instant::now() < deadline,
                "the priced steps did not run by themselves\n{}",
                logs(&self.rig.root)
            );
            sleep(Duration::from_millis(100)).await;
        }
        self.wait_status(run, "completed", |_| true).await;
        let after = self.requests();
        let priced: Vec<_> = after
            .iter()
            .skip(pending.len())
            .filter(|call| call["main"] == true || call["next"] == true)
            .collect();
        assert_eq!(
            priced.len(),
            2,
            "expected the stopped step and one more: {after:?}"
        );
        assert!(
            priced
                .iter()
                .all(|call| call["key"] == "initial" && call["tool_result"] == true),
            "{priced:?}"
        );
        assert_eq!(priced[0]["turn_tool_results"], 1, "{priced:?}");
        assert_eq!(priced[1]["turn_tool_results"], 2, "{priced:?}");
        let rows = self
            .wait_rows(
                "the first use of the approval and both priced increments",
                |rows| {
                    rows.cards.iter().any(|row| {
                        row["card_id"] == card["card_id"] && !row["first_use_ms"].is_null()
                    }) && rows
                        .holds
                        .iter()
                        .filter(|row| {
                            row["placement"] == card["hold_request_id"]
                                && row["grant_request"] != row["placement"]
                                && row["grant_nanos"].as_i64().is_some_and(|n| n > 0)
                        })
                        .count()
                        == 2
                },
            )
            .await;
        assert_eq!(rows.cards.len(), 1, "{rows:?}");
        let used: Vec<_> = rows
            .holds
            .iter()
            .filter(|row| row["grant_request"] == card["request_id"])
            .collect();
        assert_eq!(
            used.len(),
            1,
            "the paused step must reserve only once: {rows:?}"
        );
        assert_eq!(used[0]["grant_nanos"], card["estimated_nanos"], "{rows:?}");
        self.snapshot("after automatic resumption");
        rows
    }

    async fn decline(&self, run: &Value, card: &Value, pending: &[Value]) -> Value {
        self.choose(card, false);
        let status = self
            .wait_status(run, "paused", |status| {
                status["reason"] == "spend_limit" && status["spend_limit"]["card_id"].is_null()
            })
            .await;
        self.budget_exchange(|ask, reply| {
            ask["request"]["params"]["request_id"] == card["request_id"]
                && reply["result"]["decision"] == "refuse"
        })
        .await;
        let rows = self.rows();
        assert_eq!(rows.cards.len(), 1, "{rows:?}");
        assert!(rows.cards[0]["first_use_ms"].is_null(), "{rows:?}");
        assert!(
            rows.holds
                .iter()
                .all(|row| row["grant_request"] != card["request_id"]),
            "{rows:?}"
        );
        assert_eq!(self.requests(), pending);
        self.snapshot("after the refusal");
        status
    }
}

impl Drop for Trial {
    fn drop(&mut self) {
        // Keep only the synthetic payloads, not the daemon's connection or identity files.
        for log in [
            "prior.jsonl",
            "account-asks.jsonl",
            "account-answers.jsonl",
            "account-release-asks.jsonl",
            "account-release-answers.jsonl",
            "placement-exchanges.jsonl",
            "placement-cleanup-asks.jsonl",
            "routing.jsonl",
            "budget.jsonl",
            "approvals.jsonl",
            "requests.jsonl",
        ] {
            eprintln!(
                "trial evidence {log}: {}",
                json!(lines(&self.rig.root, log))
            );
        }
        let catalog: Vec<_> = lines(&self.rig.root, "fusiform.jsonl")
            .into_iter()
            .filter(|entry| entry["caller"]["module_id"] == MODULE_ID)
            .collect();
        eprintln!("trial evidence runner catalog: {}", json!(catalog));
    }
}

fn read_rows(connection: &Connection, sql: &str) -> Vec<Value> {
    let mut statement = connection.prepare(sql).unwrap();
    let names: Vec<_> = statement.column_names().map(str::to_owned).collect();
    statement
        .query_map([], |row| {
            let mut entry = serde_json::Map::new();
            for (index, name) in names.iter().enumerate() {
                let value = match row.get_ref(index)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(value) => json!(value),
                    ValueRef::Text(value) => json!(std::str::from_utf8(value).unwrap()),
                    other => panic!("unexpected SQLite value for {name}: {other:?}"),
                };
                entry.insert(name.clone(), value);
            }
            Ok(Value::Object(entry))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

pub(super) fn released(row: &Value) -> bool {
    row["released_at_ms"].as_i64().is_some_and(|ms| ms > 0)
}

#[tokio::test]
#[ignore = "needs Linux, Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn one_verified_yes_covers_two_priced_steps_of_the_turn() {
    let trial = Trial::start("approval-one-yes").await;
    let (run, card, pending) = trial.start_paused(false).await;
    trial.approve(&run, &card, &pending).await;
}

#[tokio::test]
#[ignore = "needs Linux, Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn the_next_turn_in_the_same_chat_needs_its_own_card() {
    let trial = Trial::start("approval-next-turn").await;
    let (run, card, pending) = trial.start_paused(false).await;
    trial.approve(&run, &card, &pending).await;
    trial
        .wait_rows("the first turn's released placement", |rows| {
            rows.holds
                .iter()
                .any(|row| row["placement"] == card["hold_request_id"] && released(row))
        })
        .await;
    let before = trial.requests();
    let next = trial.send(true).await;
    let (rows, fresh) = trial.filed_card(&next).await;
    assert_ne!(next, run);
    for field in ["request_id", "card_id", "elicitation_id"] {
        assert_ne!(fresh[field], card[field], "the next turn reused {field}");
    }
    assert_eq!(rows.cards.len(), 2, "{rows:?}");
    // The used placement still counts in this store, so the new turn is stopped
    // at its own Routing placement, before it can reach an extension.
    assert_eq!(fresh["spender"], "striatum", "{fresh}");
    assert!(
        fresh["run"].is_null() && fresh["first_use_ms"].is_null(),
        "{fresh}"
    );
    assert_eq!(
        trial.requests(),
        before,
        "the next turn used the first turn's yes"
    );
    trial.snapshot("the next turn waits for its own placement card");
}

#[tokio::test]
#[ignore = "needs Linux, Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn a_no_leaves_the_run_paused_and_sends_no_priced_step() {
    let trial = Trial::start("approval-no").await;
    let (run, card, pending) = trial.start_paused(false).await;
    trial.decline(&run, &card, &pending).await;
}

async fn routing_restart_with_open_card(yes: bool) {
    let trial = Trial::start(if yes {
        "routing-restart-yes"
    } else {
        "routing-restart-no"
    })
    .await;
    // Let the approved extension end the turn so there is just one possible send after yes.
    std::fs::write(trial.rig.root.join("tool-steps"), "1").unwrap();
    let (run, card, pending) = trial.start_paused(false).await;
    let rows = trial.rows();
    assert_eq!(rows.cards, std::slice::from_ref(&card));
    let placement = rows
        .holds
        .iter()
        .find(|row| row["placement"] == card["hold_request_id"])
        .expect("the placement behind the paused extension");
    let hold = &placement["hold_id"];
    assert!(hold.is_string() && !released(placement), "{placement}");
    let status = trial.call("run.status", json!({"run_id":run})).await;
    let original = trial.checked_pause(&run, status).await;
    assert_eq!(original["spend_limit"]["card_id"], card["card_id"]);

    let before = routing_rig::stop_routing(&trial.rig).await;
    for offline in [true, false] {
        if !offline {
            routing_rig::start_routing(&trial.rig, &before, None).await;
        }
        let status = trial.call("run.status", json!({"run_id":run})).await;
        let status = trial.checked_pause(&run, status).await;
        assert_eq!(status["awaits"], original["awaits"], "{status}");
        assert_eq!(status["spend_limit"], original["spend_limit"], "{status}");
        let now = trial.rows();
        assert_eq!(now.cards, rows.cards, "{now:?}");
        assert_eq!(now.holds, rows.holds, "{now:?}");
        assert_eq!(trial.requests(), pending);
    }
    trial.snapshot("after Routing restarted with the card still open");

    if yes {
        trial.choose(&card, true);
        // Wait for the autonomous resume before examining its wire exchange.
        // A public read might wake a run that did not resume on its own.
        let deadline = Instant::now() + MODULE_START;
        while trial.requests().len() == pending.len() {
            if Instant::now() >= deadline {
                trial.snapshot("approved step did not reach the model");
                let status = trial.call("run.status", json!({"run_id":run})).await;
                let head = trial.call("session.head", json!({})).await;
                panic!("approved step did not reach the model: run.status={status}; session.head={head}\n{}", logs(&trial.rig.root));
            }
            sleep(Duration::from_millis(100)).await;
        }
        let (asked, granted) = trial
            .budget_exchange(|asked, reply| {
                asked["request"]["method"] == "budget.verdict"
                    && asked["request"]["params"]["request_id"] == card["request_id"]
                    && reply["result"]["decision"] == "allow"
            })
            .await;
        assert_eq!(asked["request"]["params"]["hold_id"], *hold, "{asked}");
        assert_eq!(granted["result"]["hold_id"], *hold, "{granted}");
        let completed = trial.wait_status(&run, "completed", |_| true).await;
        eprintln!("completed after yes: run={run}; status={completed}");
        let sent = trial.requests();
        assert_eq!(sent.len(), pending.len() + 1, "{sent:?}");
        assert_eq!(&sent[..pending.len()], pending.as_slice());
        assert_eq!(sent.last().unwrap()["turn_tool_results"], 1, "{sent:?}");
        assert_eq!(sent.last().unwrap()["key"], "initial", "{sent:?}");
        let finished = trial
            .wait_rows("the original and extended hold released", |rows| {
                rows.holds
                    .iter()
                    .any(|row| row["grant_request"] == card["request_id"] && released(row))
            })
            .await;
        let grants: Vec<_> = finished
            .holds
            .iter()
            .filter(|row| row["placement"] == card["hold_request_id"])
            .collect();
        assert_eq!(grants.len(), 2, "{finished:?}");
        assert!(
            grants
                .iter()
                .all(|row| row["hold_id"] == *hold && released(row)),
            "{finished:?}"
        );
        assert!(!finished.cards[0]["first_use_ms"].is_null(), "{finished:?}");
        trial.snapshot("after the approved step ended the turn");
    } else {
        let refused = trial.decline(&run, &card, &pending).await;
        trial.checked_pause(&run, refused).await;
        assert_eq!(trial.rows().holds, rows.holds);
    }
    let cards = trial.rows().cards;
    assert_eq!(cards.len(), 1, "{cards:?}");
    for field in ["request_id", "card_id", "elicitation_id"] {
        assert_eq!(cards[0][field], card[field], "{cards:?}");
    }
    assert!(trial
        .consent()
        .iter()
        .filter(|item| item["request"]["method"] == "consent.request")
        .all(|item| item["response"]["result"]["elicitation_id"] == card["elicitation_id"]));
}

#[tokio::test]
#[ignore = "needs Linux, Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn restarting_routing_with_an_open_card_then_approving_sends_the_step_once() {
    routing_restart_with_open_card(true).await;
}

#[tokio::test]
#[ignore = "needs Linux, Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn restarting_routing_with_an_open_card_then_declining_leaves_the_step_paused() {
    routing_restart_with_open_card(false).await;
}

#[tokio::test]
#[ignore = "needs Linux, Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn restarting_the_runner_keeps_the_open_card_and_replays_once() {
    let trial = Trial::start("approval-restart").await;
    let (run, card, pending) = trial.start_paused(false).await;
    let before = trial.rig.module().await;
    let (original, response) = trial
        .budget_exchange(|ask, reply| {
            ask["pid"] == before.pid
                && ask["request"]["params"]["request_id"] == card["request_id"]
                && reply["result"]["decision"] == "pending"
        })
        .await;
    assert!(signal_process(&before, KILL).unwrap());
    let after = trial.rig.module_other_than(Some(&before)).await;
    trial.rig.wait_for_module_hello().await;
    let (retried, reply) = trial
        .budget_exchange(|ask, _| {
            ask["pid"] == after.pid && ask["request"]["params"]["request_id"] == card["request_id"]
        })
        .await;
    assert_eq!(
        retried["request"], original["request"],
        "restart changed the Tracker question"
    );
    assert_eq!(reply["result"]["decision"], "pending", "{reply}");
    assert_eq!(
        reply["result"]["card_id"], response["result"]["card_id"],
        "{reply}"
    );
    let restored = trial.paused(&run).await;
    assert_eq!(restored, card, "restart changed the saved question or card");
    assert_eq!(trial.requests(), pending);
    trial.choose(&card, true);
    let deadline = Instant::now() + MODULE_START;
    let extra_pause = loop {
        let sent = trial.requests();
        if sent.len() > pending.len() {
            assert_eq!(sent.len(), pending.len() + 1, "{sent:?}");
            assert_eq!(sent.last().unwrap()["turn_tool_results"], 1, "{sent:?}");
            break None;
        }
        let status = trial.call("run.status", json!({"run_id":run})).await;
        if status["state"] == "paused"
            && status["spend_limit"]["card_id"].is_string()
            && status["spend_limit"]["card_id"] != card["card_id"]
        {
            trial.filed_card(&run).await;
            trial.snapshot("restart asked for a new card after the verified yes");
            break Some(status);
        }
        assert!(
            Instant::now() < deadline,
            "the approved step did not replay: {status}"
        );
        sleep(Duration::from_millis(100)).await;
    };
    trial
        .budget_exchange(|ask, reply| {
            ask["pid"] == after.pid
                && ask["request"] == original["request"]
                && reply["result"]["decision"] == "allow"
        })
        .await;
    if let Some(status) = extra_pause {
        panic!("the approved step did not replay: {status}");
    }
    trial.release_tool(&run, false, 2).await;
    trial.wait_status(&run, "completed", |_| true).await;
    assert_eq!(
        trial
            .requests()
            .iter()
            .filter(|call| call["turn_tool_results"] == 1)
            .count(),
        1
    );
    trial.retired(&run, &card, &trial.rows()).await;
    trial.snapshot("after replaying the approved step");
}

#[tokio::test]
#[ignore = "needs Linux, Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn finishing_the_turn_releases_its_hold_and_retires_its_approval() {
    let trial = Trial::start("approval-terminal-release").await;
    let (run, card, pending) = trial.start_paused(false).await;
    let approved = trial.approve(&run, &card, &pending).await;
    trial.retired(&run, &card, &approved).await;
    trial.snapshot("after the terminal release");
}

#[tokio::test]
#[ignore = "needs Linux, Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn exchanging_a_hold_does_not_retire_the_open_turns_approval() {
    let trial =
        Trial::start_with_keys("approval-exchanged-hold", json!(["initial", "approved"])).await;
    let (run, card, pending) = trial.start_paused(false).await;
    assert_eq!(trial.requests(), pending);
    // The first approved request meets a quota refusal, so Routing chooses another sign-in.
    std::fs::write(trial.rig.root.join("exhaust-initial"), "").unwrap();
    std::fs::write(trial.rig.root.join("hold-exchange-open"), "").unwrap();
    trial.choose(&card, true);
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut answered = vec![card["card_id"].clone()];
    let exchanged = loop {
        let rows = trial.rows();
        if rows
            .holds
            .iter()
            .any(|row| row["placement"] == card["hold_request_id"] && released(row))
        {
            break rows;
        }
        let status = trial.call("run.status", json!({"run_id":run})).await;
        assert!(
            Instant::now() < deadline
                && !matches!(
                    status["state"].as_str(),
                    Some("completed" | "error" | "cancelled" | "interrupted")
                ),
            "no exchange under the still-active run: {status}, {rows:?}"
        );
        let id = &status["spend_limit"]["card_id"];
        if id.is_string() && !answered.contains(id) {
            let rows = trial
                .wait_rows("the replacement placement's card", |rows| {
                    rows.cards
                        .iter()
                        .any(|row| row["card_id"] == *id && row["elicitation_id"].is_string())
                })
                .await;
            let replacement = rows.cards.iter().find(|row| row["card_id"] == *id).unwrap();
            trial.choose(replacement, true);
            answered.push(id.clone());
        }
        sleep(Duration::from_millis(100)).await;
    };
    trial.snapshot("after exchanging the hold");
    let hold = &exchanged
        .holds
        .iter()
        .find(|row| row["placement"] == card["hold_request_id"])
        .unwrap()["hold_id"];
    let (release, _) = trial
        .budget_exchange(|ask, reply| {
            ask["request"]["method"] == "budget.release"
                && ask["request"]["params"]["hold_id"] == *hold
                && reply["result"]["released"] == true
        })
        .await;
    assert!(
        release["request"]["params"].get("ended_run_id").is_none(),
        "{release}"
    );
    let routing = lines(&trial.rig.root, "routing.jsonl");
    assert!(
        routing.iter().any(|call| {
            let Some(raw) = call["reply"]["response"].as_str() else {
                return false;
            };
            let response: Value = serde_json::from_str(raw).unwrap();
            response["result"]["kind"] == "offer"
                && response["result"]["credential_id"] == routing_rig::key("approved")
        }),
        "Routing did not offer the replacement sign-in: {routing:?}"
    );
    let old = exchanged
        .cards
        .iter()
        .find(|row| row["card_id"] == card["card_id"])
        .unwrap();
    assert!(!old["first_use_ms"].is_null(), "{exchanged:?}");
    assert_ne!(
        old["state"], "abandoned",
        "the replacement release retired the open run's approval: {exchanged:?}"
    );
    let status = trial.call("run.status", json!({"run_id":run})).await;
    assert!(
        !matches!(
            status["state"].as_str(),
            Some("completed" | "error" | "cancelled" | "interrupted")
        ),
        "{status}"
    );
    std::fs::write(trial.rig.root.join("exchange-observed"), "").unwrap();
}

#[tokio::test]
#[ignore = "needs Linux, Spending Tracker, controlled Approvals, pinned daemon, Routing and Claude Code"]
async fn without_staging_the_turn_waits_for_each_answer_before_sending() {
    let trial =
        Trial::start_configured("approval-ordinary-placement", json!(["initial"]), false).await;
    let run = trial.send(false).await;
    trial
        .wait_status(&run, "paused", |status| {
            status["spend_limit"]["card_id"].is_string()
        })
        .await;
    assert!(
        trial.requests().is_empty(),
        "the model was called before the first approval"
    );
    let mut answered = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let status = trial.call("run.status", json!({"run_id":run})).await;
        if matches!(
            status["state"].as_str(),
            Some("completed" | "cancelled" | "error" | "interrupted")
        ) {
            trial.snapshot("ordinary placement trial finished");
            eprintln!(
                "ordinary placement: {} cards answered; final status {status}",
                answered.len()
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "ordinary placement trial did not settle: {status}"
        );
        let card_id = &status["spend_limit"]["card_id"];
        if card_id.is_string() && !answered.contains(card_id) {
            let before = trial.requests();
            let rows = trial
                .wait_rows("the ordinary trial's filed card", |rows| {
                    rows.cards
                        .iter()
                        .any(|row| row["card_id"] == *card_id && row["elicitation_id"].is_string())
                })
                .await;
            let card = rows
                .cards
                .iter()
                .find(|row| row["card_id"] == *card_id)
                .unwrap();
            if answered.is_empty() {
                assert_eq!(card["spender"], "striatum", "{card}");
                assert!(card["run"].is_null(), "{card}");
                assert!(before.is_empty(), "{before:?}");
            }
            trial.snapshot("ordinary placement trial paused for a card");
            assert_eq!(
                trial.requests(),
                before,
                "a model call escaped while the card was open"
            );
            trial.choose(card, true);
            answered.push(card_id.clone());
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        !answered.is_empty(),
        "the first placement never answered its card"
    );
}
