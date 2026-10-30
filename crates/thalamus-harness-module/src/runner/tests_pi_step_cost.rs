//! Pi's real batch ingest, with the same recorder used by the OpenCode cost gate.
//! The optional JSONL driver runs only this test in a release-built test process;
//! the ordinary suite runs the smaller, isolated counter comparison instead.
use super::*;
use crate::bridge::shim_v4::{Batch, WindowIngest};
use std::io::{BufRead, Write};

const TEST: &str = "runner::tests_pi_step_cost::pi_step_counters_do_not_depend_on_session_length";

struct Rig {
    _dir: tempfile::TempDir,
    runner: Arc<Runner>,
    reference: String,
    lineage: String,
}

impl Rig {
    async fn new() -> Self {
        // Admission is not part of this probe. Reuse the admitted record shape,
        // then attach a PiHeadHost in a separate store, without launching Pi.
        let template = tests::fixture();
        template
            .call(
                &tests::owner(),
                "session.send",
                json!({"prompt":"seed", "send_id":"pi-cost-template"}),
            )
            .await
            .unwrap();
        let mut record = template
            .runner
            .session(&tests::owner().session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = tests::owner();
        binding.identity.harness = "pi".into();
        binding.identity.session = "pi-cost".into();
        let reference = binding.session_ref().unwrap();
        record.harness = "pi".into();
        record.session = "pi-cost".into();
        record.key = "pi-cost-head".into();
        record.launch.session_ref = reference.clone();
        record.host.as_mut().unwrap().id = thalamus_harness::contract::SessionId("pi-cost".into());
        record.host.as_mut().unwrap().host.harness =
            thalamus_harness::contract::HarnessIdentity::Pi;
        record.host.as_mut().unwrap().native_id =
            thalamus_harness::contract::NativeSessionId("pi-cost".into());
        record.head = true;
        record.compaction = None;
        record.setup_lineage = None;
        record.render_tags = true;
        drop(template);
        let dir = tempfile::tempdir().unwrap();
        let (store, ledger) = crate::tests::open(&dir.path().join("pi.db"));
        let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
        let runner = Runner::with_mode_and_clock(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger,
            BTreeMap::from([("pi".into(), host.clone() as Arc<dyn host::Host>)]),
            None,
            Arc::new(|| 1_000_000),
            crate::config::ModuleMode::PiHeads,
        )
        .unwrap();
        runner
            .store
            .write(&reference, |tx| tx.put_session(&record, runner.now()))
            .unwrap();
        host.attach(
            &record.key,
            &reference,
            thalamus_harness::contract::SessionId("pi-cost".into()),
            crate::pi_head::Model {
                model: crate::management::OpenModel {
                    provider: "cost".into(),
                    id: "cost".into(),
                },
                context_window: 1_000_000,
                max_output_tokens: Some(4096),
            },
        )
        .unwrap();
        Self {
            _dir: dir,
            runner,
            reference,
            lineage: record.lineage,
        }
    }

    async fn batch(&self, mut value: Value) -> (Value, crate::step_cost::Totals) {
        value["lineage"] = json!(self.lineage);
        let bytes = value.to_string().len();
        let batch: Batch = serde_json::from_value(value).unwrap();
        crate::step_cost::start();
        let ack = crate::step_cost::record_batch(
            bytes,
            self.runner.batch(&self.reference, batch),
            |_| (200, 0),
        )
        .await
        .unwrap();
        let records = crate::step_cost::finish();
        assert_eq!(records.len(), 1);
        let mut ack = serde_json::to_value(ack).unwrap();
        ack["accepted"] = json!(true);
        (ack, records[0].counters)
    }

    fn cut(&self, first_mid: &str, marker: &str) -> u64 {
        let record = self.runner.session(&self.reference).unwrap().unwrap();
        self.runner
            .store
            .write(&self.reference, |tx| {
                let first_ordinal = tx.message_assignment(first_mid)?.unwrap().ordinal;
                tx.ingest_window(
                    &record,
                    &[],
                    Some(&store::window::WindowCut {
                        marker_written_at: None,
                        fold_seed: None,
                        head: None,
                        first_ordinal,
                        mid: marker.into(),
                        summary_mid: marker.into(),
                        first_mid: first_mid.into(),
                        digest: "a".repeat(64),
                    }),
                )?;
                Ok(first_ordinal)
            })
            .unwrap()
    }

    async fn seed(&self, path: &str) -> Value {
        let mut messages = Vec::new();
        let mut parent = Value::Null;
        // Pi admission is outside this fixture. Build its initial control state
        // from the acknowledgements and cuts committed while seeding the fixture.
        let mut initial = json!({"lineage":self.lineage,"first_ordinal":0,"acked":null,
            "view":{"view_version":0,"edits":[]},"render_tags":true});
        for line in std::io::BufReader::new(std::fs::File::open(path).unwrap()).lines() {
            let row: Value = serde_json::from_str(&line.unwrap()).unwrap();
            if row["type"] == "message" {
                messages.push(envelope(row.clone(), parent.clone()));
                parent = row["id"].clone();
            }
            if messages.len() == 500 || row["type"] == "compaction" {
                let (ack, _) = self
                    .batch(json!({"messages":messages,"steps":[],"base":null}))
                    .await;
                if let Some(last) = ack["assigned"].as_array().unwrap().last() {
                    initial["acked"] = last.clone();
                }
                messages.clear();
            }
            if row["type"] == "compaction" {
                let first = self.cut(
                    row["firstKeptEntryId"].as_str().unwrap(),
                    row["id"].as_str().unwrap(),
                );
                initial["first_ordinal"] = json!(first);
                initial["cut"] = json!({"mid":row["id"],"first_mid":row["firstKeptEntryId"],"first_ordinal":first});
            }
        }
        if !messages.is_empty() {
            let (ack, _) = self
                .batch(json!({"messages":messages,"steps":[],"base":null}))
                .await;
            initial["acked"] = ack["assigned"].as_array().unwrap().last().unwrap().clone();
        }
        initial
    }
}

fn envelope(row: Value, parent: Value) -> Value {
    json!({"mid":row["id"],"message":row,"parent_mid":parent,"digest":"0".repeat(64),"tags":[]})
}

async fn driver() {
    let rig = Rig::new().await;
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout();
    for line in stdin.lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let reply = match request["op"].as_str().unwrap() {
            "seed" => rig.seed(request["path"].as_str().unwrap()).await,
            "batch" => {
                let (ack, counters) = rig.batch(request["batch"].clone()).await;
                json!({"ack":ack,"counters":counters})
            }
            "quit" => break,
            op => panic!("unknown driver op {op}"),
        };
        writeln!(stdout, "PI_COST {reply}").unwrap();
        stdout.flush().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_step_counters_do_not_depend_on_session_length() {
    if std::env::var_os("THALAMUS_PI_COST_DRIVER").is_some() {
        driver().await;
        return;
    }
    const ISOLATED: &str = "THALAMUS_PI_COST_ISOLATED";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture"])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        println!("{}", String::from_utf8_lossy(&output.stdout));
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let _exclusive = crate::step_cost::EXCLUSIVE.lock().await;
    let mut cases = Vec::new();
    for n in [1000, 20_000] {
        let rig = Rig::new().await;
        for start in (0..n).step_by(500) {
            let messages: Vec<_> = (start..start + 500).map(|i| {
                envelope(json!({"type":"message","id":format!("m{i:08}"),
                    "parentId":if i == 0 { Value::Null } else { json!(format!("m{:08}",i-1)) },
                    "timestamp":"2026-10-30T00:00:00.000Z", "message":{"role":"user","content":"fixed body"}}),
                    if i == 0 { Value::Null } else { json!(format!("m{:08}",i-1)) })
            }).collect();
            rig.batch(json!({"messages":messages,"steps":[],"base":null}))
                .await;
        }
        if n > 1000 {
            rig.cut(&format!("m{:08}", n - 1000), "native-cut");
        }
        let mut counts = Vec::new();
        let mut parent = format!("m{:08}", n - 1);
        for step in 0..12 {
            let delta = step % 3 + 1;
            let mut messages = Vec::new();
            for d in 0..delta {
                let id = format!("new-{step}-{d}");
                messages.push(envelope(json!({"type":"message","id":id,"parentId":parent,
                    "timestamp":"2026-10-30T00:00:00.000Z", "message":{"role":"user","content":"fixed body"}}), json!(parent)));
                parent = id;
            }
            let (ack, counters) = rig.batch(json!({"messages":messages,"steps":[{"included_through_mid":parent}],"base":null})).await;
            assert_eq!(ack["assigned"].as_array().unwrap().len(), delta);
            assert_eq!(counters.store_rows_written, delta as u64, "{counters:?}");
            assert!(counters.store_rows_read <= delta as u64 + 4, "{counters:?}");
            assert_eq!(counters.host_history_reads, 0);
            assert_eq!(counters.shim_sync_calls, 0);
            counts.push(counters.store_rows_read);
        }
        println!("pi_step_cost N={n} deltas=1,2,3 rows_read={counts:?}");
        cases.push(counts);
    }
    assert_eq!(cases[0], cases[1]);
}
