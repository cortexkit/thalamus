//! Shared assertions for the tool version lifecycle, driven by each real host.

use super::{store::tool_call_records::CallState, test_fakes::FakeProvider, Binding, Runner};
use crate::sqlite_integer::read_u64;
use cortexkit_role_tool_provider::catalog::{schema_digest, ToolVersion};
use cortexkit_store::SqliteStore;
use serde_json::{json, Value};
use std::time::Duration;

const INITIAL: Definition = Definition::new(2, 1, "initial_option");
const MINOR: Definition = Definition::new(2, 2, "minor_option");
const MAJOR: Definition = Definition::new(3, 0, "major_option");

#[derive(Clone, Copy)]
struct Definition {
    version: ToolVersion,
    option: &'static str,
}

impl Definition {
    const fn new(major: u64, minor: u64, option: &'static str) -> Self {
        Self {
            version: ToolVersion::new(major, minor, 0),
            option,
        }
    }

    fn schema(self) -> Value {
        json!({"type": "object", "properties": {
            "command": {"type": "string"}, "description": {"type": "string"},
            "text": {"type": "string"}, (self.option): {"type": "string"}
        }})
    }

    fn pin(self, tool: &str) -> String {
        format!(
            "tp2:{tool}:{}:{}",
            schema_digest(&self.schema()).unwrap(),
            self.version.major
        )
    }
}

pub(crate) struct Tools {
    pub provider: &'static str,
    pub versioned: &'static str,
    pub legacy: &'static str,
}

impl Tools {
    pub fn seed(&self, provider: &FakeProvider) {
        for name in [self.versioned, self.legacy] {
            provider.tool_replies.lock().unwrap().insert(
                (self.provider.into(), name.into()),
                json!({"content": [{"type": "text", "text": "TOOL_VERSION_PROBE_RAN"}]}),
            );
        }
        self.publish(provider, INITIAL);
    }

    fn publish(&self, provider: &FakeProvider, definition: Definition) {
        let key = (self.provider.into(), self.versioned.into());
        provider
            .tool_schemas
            .lock()
            .unwrap()
            .insert(key.clone(), definition.schema());
        provider
            .tool_versions
            .lock()
            .unwrap()
            .insert(key, definition.version);
        provider
            .catalog_salt
            .lock()
            .unwrap()
            .insert(self.provider.into(), definition.option.into());
    }
}

/// What the stand-in model saw on the first request of a settled run, and its run id.
pub(crate) struct Sent {
    pub run_id: Value,
    pub schema: Value,
}

pub(crate) struct Scenario<'a> {
    pub runner: &'a Runner,
    pub store: &'a SqliteStore,
    pub binding: &'a Binding,
    pub provider: &'a FakeProvider,
    pub harness: &'static str,
    pub tools: &'a Tools,
    pub plan: Value,
    pub installs_at_reconcile: bool,
}

impl Scenario<'_> {
    pub async fn exercise(&self, mut turn: impl AsyncFnMut(&'static str, &'static str) -> Sent) {
        // Hosts reduce settled call records to tombstones once they store the result in
        // history. On this disposable store, observe the committed outcome before that
        // reduction without blocking ingestion or modifying the call record.
        self.store
            .with_conn_fenced(|conn| {
                conn.execute_batch(
                    "CREATE TABLE observed_tool_outcome (call_key TEXT, outcome TEXT);
             CREATE TRIGGER observe_tool_outcome AFTER UPDATE OF state ON harness_runner_tool_call
             WHEN NEW.state = 'done' BEGIN
                INSERT INTO observed_tool_outcome VALUES (NEW.call_key, NEW.outcome);
             END;",
                )
            })
            .unwrap();
        let reference = self.binding.session_ref().unwrap();
        let tool = self.tools.versioned;
        let baseline = INITIAL.pin(tool);
        let legacy = format!("tp1:{}:{}:1", self.tools.legacy, "a".repeat(64));
        let minor = MINOR.pin(tool);
        let major = MAJOR.pin(tool);
        let legacy_turn = turn("version-legacy", self.tools.legacy).await;
        check_schema(&legacy_turn, INITIAL);
        self.assert_call(
            &reference,
            &legacy_turn,
            self.tools.legacy,
            &legacy,
            1,
            None,
        )
        .await;

        let initial = turn("version-initial", tool).await;
        check_schema(&initial, INITIAL);
        self.assert_call(&reference, &initial, tool, &baseline, 1, None)
            .await;
        for (label, catalog, count) in
            [("version-bump", MINOR, 2), ("version-rollback", INITIAL, 3)]
        {
            self.tools.publish(self.provider, catalog);
            let sent = turn(label, tool).await;
            check_schema(&sent, INITIAL);
            self.assert_call(&reference, &sent, tool, &baseline, count, None)
                .await;
        }

        self.tools.publish(self.provider, MINOR);
        // Complete the asynchronous catalog read before the host reaches the reconcile
        // point. Run start must still install and confirm the result through the real host.
        let probes = self.digest_probes();
        self.runner
            .warm_tool_catalogs_after_probe_interval_for_test(&reference)
            .await;
        self.call(
            json!({"method": "session.flush_prefix", "params": {"send_id": "version-flush"}}),
        )
        .await;
        let reconciled = turn("version-reconcile", tool).await;
        let (installed, pin) = if self.installs_at_reconcile {
            assert!(
                self.digest_probes() > probes,
                "the catalog was never probed"
            );
            (MINOR, minor.as_str())
        } else {
            assert_eq!(
                self.digest_probes(),
                probes,
                "a host without a run-start installer must not probe"
            );
            (INITIAL, baseline.as_str())
        };
        check_schema(&reconciled, installed);
        self.assert_call(&reference, &reconciled, tool, pin, 4, None)
            .await;
        let baseline = self
            .call(json!({"method": "session.baseline", "params": {}}))
            .await;
        assert_eq!(
            baseline["baseline"]["applied_generation"], 0,
            "discovery spent an owner generation: {baseline}"
        );

        let mut live = self
            .runner
            .subscribe(self.binding, &json!({}))
            .await
            .unwrap();
        let cursor = live.after.as_ref().unwrap().to_head();
        self.tools.publish(self.provider, MAJOR);
        let refused = turn("version-refused", tool).await;
        check_schema(&refused, installed);
        let detail = json!({"tool": tool, "expected": pin, "current": major});
        self.assert_call(&reference, &refused, tool, pin, 5, Some(&detail))
            .await;
        let mut changes = tool_changes(self.runner.poll(&mut live).unwrap());
        assert_eq!(changes.len(), 1, "expected one tool_changed: {changes:?}");
        let change = changes.remove(0);
        assert_eq!(change["kind"], "control", "{change}");
        assert!(change["cursor"].is_object(), "{change}");
        assert_eq!(
            change["event"],
            json!({"type": "tool_changed", "provider": self.tools.provider,
            "tool": tool, "expected": pin, "current": major})
        );

        let request = json!({"method": "session.refresh", "params": {
            "plan": self.plan, "policy": "immediately", "generation": 1,
            "refetch": [self.tools.provider],
        }});
        let reads = self.named_full_reads();
        let reply = self.call(request.clone()).await;
        assert_eq!(reply["accepted_generation"], 1, "{reply}");
        assert!(
            self.named_full_reads() > reads,
            "refetch did not read the named catalog"
        );
        let recovered = turn("version-recovered", tool).await;
        check_schema(&recovered, MAJOR);
        self.assert_call(&reference, &recovered, tool, &major, 6, None)
            .await;
        let baseline = self
            .call(json!({"method": "session.baseline", "params": {}}))
            .await;
        assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
        assert!(tool_changes(self.runner.poll(&mut live).unwrap()).is_empty());
        let mut replay = self
            .runner
            .subscribe(self.binding, &json!({"from": cursor}))
            .await
            .unwrap();
        let replayed = tool_changes(self.runner.poll(&mut replay).unwrap());
        let [replayed] = replayed.as_slice() else {
            panic!("expected one replayed tool change: {replayed:?}");
        };
        assert_eq!(replayed["cursor"], change["cursor"]);
        assert_eq!(replayed["event"], change["event"]);
        self.record(&change, &request, &reply);
    }

    async fn call(&self, request: Value) -> Value {
        let body = request.to_string();
        let reply = Box::pin(self.runner.dispatch(self.binding, body.as_bytes()))
            .await
            .unwrap_or_else(|refusal| panic!("{} refused: {refusal:?}", request["method"]));
        serde_json::from_str(&reply).unwrap()
    }

    async fn assert_call(
        &self,
        reference: &str,
        sent: &Sent,
        tool: &str,
        pin: &str,
        total: usize,
        refusal: Option<&Value>,
    ) {
        {
            let requests = self.provider.requests.lock().unwrap();
            let calls: Vec<_> = requests
                .iter()
                .filter(|(provider, body)| provider == self.tools.provider && body["name"] == tool)
                .collect();
            assert_eq!(
                calls.len(),
                total,
                "wrong dispatch count for {tool}: {calls:?}"
            );
            assert_eq!(
                calls[total - 1].1["schema_pin"],
                pin,
                "wrong wire pin for {tool}"
            );
        }

        // Claude Code can commit its last tool-calling message after reporting run end.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let call = loop {
            let page = self
                .call(json!({"method": "run.tool_calls", "params": {"run_id": sent.run_id}}))
                .await;
            let calls = page["calls"].as_array().unwrap_or_else(|| panic!("{page}"));
            if let Some(call) = calls.first().filter(|call| {
                calls.len() == 1 && call["call_key"].is_string() && call["result_ordinal"].is_u64()
            }) {
                break call.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no single settled call: {page}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(call["name"], tool, "{call}");
        let key = call["call_key"].as_str().unwrap();
        let record = self
            .runner
            .tool_call_record(reference, key)
            .unwrap()
            .unwrap();
        assert!(
            matches!(record.state, CallState::Done | CallState::Tombstone),
            "{record:?}"
        );
        assert_eq!(record.provider, self.tools.provider, "{record:?}");
        assert_eq!(record.schema_pin, pin, "{record:?}");
        assert_eq!(record.dispatches, 1, "{record:?}");
        let (settlements, observed): (u64, String) = self.store.with_read(|conn| conn.query_row(
            "SELECT COUNT(*), COALESCE(MAX(outcome), '') FROM observed_tool_outcome WHERE call_key=?1",
            [key],
            |row| Ok((read_u64(row, 0)?, row.get(1)?)),
        )).unwrap();
        assert_eq!(settlements, 1, "expected one committed result for {key}");
        let outcome: Value = serde_json::from_str(&observed).unwrap();
        if let Some(detail) = refusal {
            assert_eq!(outcome["outcome"], "provider_error", "{outcome}");
            assert_eq!(outcome["code"], "tool_major_changed", "{outcome}");
            assert_eq!(&outcome["detail"], detail, "{outcome}");
        } else {
            assert_eq!(outcome["outcome"], "completed", "{outcome}");
            assert_eq!(call["outcome"], "succeeded", "{call}");
        }
    }

    fn digest_probes(&self) -> usize {
        self.catalog_reads(true)
    }

    fn named_full_reads(&self) -> usize {
        self.catalog_reads(false)
    }

    fn catalog_reads(&self, digest_only: bool) -> usize {
        self.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(provider, body)| {
                provider == self.tools.provider
                    && body["name"] == "tool.catalog"
                    && (body["arguments"]["digest_only"] == true) == digest_only
            })
            .count()
    }

    fn record(&self, change: &Value, request: &Value, reply: &Value) {
        let Some(out) = std::env::var_os("THALAMUS_TOOL_VERSION_SAMPLES") else {
            return;
        };
        let out = std::path::PathBuf::from(out).join(self.harness);
        std::fs::create_dir_all(&out).unwrap();
        for (name, body) in [
            ("tool-changed.json", change),
            ("refetch-request.json", request),
            ("refetch-reply.json", reply),
        ] {
            let text = serde_json::to_string_pretty(body).unwrap();
            std::fs::write(out.join(name), format!("{text}\n")).unwrap();
        }
    }
}

fn check_schema(sent: &Sent, definition: Definition) {
    let props = &sent.schema["properties"];
    for candidate in [INITIAL, MINOR, MAJOR] {
        assert_eq!(
            props.get(candidate.option).is_some(),
            candidate.option == definition.option,
            "run {} was not offered exactly the {} schema: {}",
            sent.run_id,
            definition.option,
            sent.schema
        );
    }
}

fn tool_changes(frames: Vec<Value>) -> Vec<Value> {
    frames
        .into_iter()
        .filter(|frame| frame["event"]["type"] == "tool_changed")
        .collect()
}
