use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub(crate) const CASES: [&str; 3] = ["refused-no-retry", "credited-retry", "plain-steps"];
pub(crate) const INTERLEAVED_CASE: &str = "credited-retry-interleaved";

/// One shape of Anthropic Auth's billing reports: the report fixtures the recorders replay
/// and the published sample set they record.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Shape {
    /// The folder under `tests/fixtures/` holding the reports to replay, per host and case.
    inputs: &'static str,
    /// The published folder under `test-vectors/`.
    samples: &'static str,
    /// Published files besides the README and the real-host captures of [`CASES`].
    extra: &'static [&'static str],
}

/// The shape of Anthropic Auth's release after 2.18.0, whose refusal fallback reports
/// carry a `fallback` member.
pub(crate) const NEXT_RELEASE: Shape = Shape {
    inputs: "payer-refusal-2.18",
    samples: "payer-refusal-fallback-2.18-v2",
    extra: &["oc2/credited-retry-interleaved.json"],
};

/// The shape the released Anthropic Auth 2.18.0 sends: the same reports without
/// `fallback`, so a refused send and its retry are told apart only by `attempt` and
/// `model`.
pub(crate) const RELEASED_2_18_0: Shape = Shape {
    inputs: "payer-refusal-2.18.0",
    samples: "payer-refusal-fallback-2.18.0-v1",
    extra: &[],
};

const SHAPES: [Shape; 2] = [NEXT_RELEASE, RELEASED_2_18_0];

impl Shape {
    /// The folder holding the reports one host replays in one case.
    pub(crate) fn inputs(&self, host: &str, case: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(self.inputs)
            .join(host)
            .join(case)
    }

    /// The published sample folder.
    pub(crate) fn pinned(&self) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("test-vectors")
            .join(self.samples)
    }
}

pub(crate) struct Replay {
    _provider: Provider,
    pub(crate) folder: tempfile::TempDir,
    pub(crate) port: u16,
    pub(crate) turns: Vec<Value>,
}

struct Provider(Child);

impl Drop for Provider {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Replay {
    pub(crate) fn start(shape: Shape, host: &str, case: &str) -> Self {
        let inputs = shape.inputs(host, case);
        let turn = |files: &[&str], reply: usize, refusal: bool| {
            let reports: Vec<Value> = files
                .iter()
                .map(|file| {
                    serde_json::from_slice(&std::fs::read(inputs.join(file)).unwrap()).unwrap()
                })
                .collect();
            json!({"reports": reports, "reply": reply, "refusal": refusal})
        };
        let turns = match case {
            "credited-retry" => vec![
                turn(
                    &["01-refused-attempt.json", "02-credited-retry.json"],
                    1,
                    false,
                ),
                turn(&["03-round-step.json"], 0, false),
            ],
            "refused-no-retry" => vec![turn(
                &["01-refused-attempt.json", "02-failed-retry.json"],
                0,
                true,
            )],
            "plain-steps" => vec![turn(&["01-ordinary-client-step.json"], 0, false)],
            _ => panic!("unknown billing replay case {case}"),
        };
        let folder = tempfile::tempdir().unwrap();
        let plan = folder.path().join("replay.json");
        std::fs::write(&plan, serde_json::to_vec(&turns).unwrap()).unwrap();
        let mut provider = Provider(
            Command::new(if cfg!(windows) { "python" } else { "python3" })
                .arg(
                    Path::new(env!("CARGO_MANIFEST_DIR"))
                        .join("tests/fixtures/payer-refusal-stream.py"),
                )
                .arg(&plan)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let mut line = String::new();
        std::io::BufReader::new(provider.0.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        Self {
            _provider: provider,
            folder,
            port: line.trim().parse().unwrap(),
            turns,
        }
    }

    pub(crate) fn reporter(&self, host: &str) -> PathBuf {
        let file = self.folder.path().join("index.mjs");
        let body = match host {
            "oc2" => include_str!("../../tests/fixtures/payer-refusal-2.18/oc2-reporter.mjs"),
            "pi" => include_str!("../../tests/fixtures/payer-refusal-2.18/pi-reporter.mjs"),
            _ => unreachable!("unknown billing replay host {host}"),
        };
        std::fs::write(&file, body).unwrap();
        file
    }

    pub(crate) fn prompt(n: usize) -> String {
        format!("Replay payer step {}.", n + 1)
    }

    pub(crate) async fn payer_rows(&self, payer: &crate::payer::Payer, native: &str) -> Vec<Value> {
        let expected: usize = self
            .turns
            .iter()
            .map(|turn| turn["reports"].as_array().unwrap().len())
            .sum();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        let rows = loop {
            let rows = read_payer_rows(payer, native);
            if rows.len() >= expected || tokio::time::Instant::now() >= deadline {
                break rows;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        assert_eq!(
            rows.len(),
            expected,
            "payer rows: {rows:?}; reports: {:?}",
            self.turns
        );
        rows
    }

    /// Validate the join using the real host keys before any ids are scrubbed for publication.
    pub(crate) fn verify(&self, rows: &[Value], replies: &[(String, Value)]) {
        assert_eq!(
            replies.len(),
            self.turns.len(),
            "stored replies: {replies:?}"
        );
        // A report without a transcript row can be persisted before a matched report.
        let mut by_attempt = std::collections::HashMap::new();
        for row in rows {
            let attempt_id = row["attempt_id"].as_str().unwrap();
            assert!(
                by_attempt.insert(attempt_id, row).is_none(),
                "duplicate payer attempt {attempt_id}"
            );
        }
        for (turn, (step_ref, usage)) in self.turns.iter().zip(replies) {
            let reply = turn["reply"].as_u64().unwrap() as usize;
            for (index, report) in turn["reports"].as_array().unwrap().iter().enumerate() {
                let attempt_id = report["attempt_id"].as_str().unwrap();
                let row = by_attempt
                    .remove(attempt_id)
                    .unwrap_or_else(|| panic!("missing payer attempt {attempt_id}"));
                for key in [
                    "attempt_id",
                    "model",
                    "provider_request_id",
                    "provider_response_id",
                ] {
                    assert_eq!(row[key], report[key], "{key} for {row:?}");
                }
                if index == reply {
                    assert_eq!(
                        report["usage"], *usage,
                        "the transcript must show the chosen send's counts: {row}"
                    );
                    assert_eq!(row["request_kind"], "main", "{row}");
                    assert_eq!(row["step_ref"], *step_ref, "{row}");
                    assert!(
                        row["usage_json"].is_null(),
                        "the transcript already supplies usage: {row}"
                    );
                } else {
                    assert!(row["step_ref"].is_null(), "{row}");
                    let usage = row["usage_json"].as_str().unwrap_or_else(|| {
                        panic!("a row without a transcript join needs usage: {row}")
                    });
                    let usage: Value = serde_json::from_str(usage).unwrap();
                    if report["usage"].is_null() {
                        assert_eq!(row["request_kind"], "failed_before_row", "{row}");
                        assert_eq!(usage, json!({"usage": {}}));
                    } else {
                        assert_eq!(row["request_kind"], "resend_first_attempt", "{row}");
                        assert_eq!(
                            usage,
                            json!({"usage": {
                                "input_tokens": report["usage"]["input"],
                                "output_tokens": report["usage"]["output"],
                                "cached_input_tokens": report["usage"]["cache_read"],
                                "cache_write_tokens": report["usage"]["cache_write"],
                            }})
                        );
                    }
                }
            }
        }
        assert!(
            by_attempt.is_empty(),
            "unexpected payer rows: {by_attempt:?}"
        );
    }
}

pub(crate) fn read_payer_rows(payer: &crate::payer::Payer, native: &str) -> Vec<Value> {
    let rows = payer.store().with_read(|c| {
        c.prepare("SELECT json_object('seq',seq,'attempt_id',attempt_id,'harness',harness,
            'session',session,'request_kind',request_kind,'step_ref',step_ref,'recorded_at_ms',recorded_at_ms,
            'provider',provider,'model',model,'charge_basis',charge_basis,'auth_selection',auth_selection,
            'account_ref',account_ref,'outcome',outcome,'provider_request_id',provider_request_id,
            'provider_response_id',provider_response_id,'usage_json',usage_json)
            FROM payer_record WHERE session=?1 ORDER BY seq")?
            .query_map([native], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()
    }).unwrap();
    rows.iter()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}

/// Write `capture` under `THALAMUS_PAYER_REFUSAL_SAMPLES`, in a folder named like the
/// shape's published one, so one run can record every shape. Does nothing when the
/// variable is unset.
pub(crate) fn record(shape: Shape, host: &str, case: &str, capture: &Value, scratch: &[&Path]) {
    let Some(output) = std::env::var_os("THALAMUS_PAYER_REFUSAL_SAMPLES") else {
        return;
    };
    let output = PathBuf::from(output).join(shape.samples);
    std::fs::create_dir_all(&output).unwrap();
    let pinned = shape.pinned();
    assert_ne!(
        output.canonicalize().unwrap(),
        pinned.canonicalize().unwrap_or_else(|_| pinned.clone()),
        "record to a separate directory; published samples must not be overwritten"
    );
    if pinned.join("SHA256SUMS").is_file() {
        assert_pinned_bytes(shape);
    }
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap();
    let mut text = serde_json::to_string_pretty(capture).unwrap() + "\n";
    for path in scratch {
        text = text.replace(path.to_str().unwrap(), "/scratch");
    }
    text = text.replace(repo.to_str().unwrap(), "/repo");
    let dir = output.join(host);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(format!("{case}.json")), text).unwrap();
}

#[test]
fn the_payer_refusal_samples_match_their_committed_byte_digests() {
    for shape in SHAPES {
        assert_pinned_bytes(shape);
    }
}

#[test]
fn the_payer_refusal_samples_use_the_production_provider_id() {
    for (shape, (host, transcript)) in SHAPES
        .into_iter()
        .flat_map(|shape| [("oc2", "session_message"), ("pi", "journal")].map(|host| (shape, host)))
    {
        for case in CASES {
            let file = shape.pinned().join(host).join(format!("{case}.json"));
            let capture: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
            let mut assistants = 0;
            for row in capture[transcript].as_array().unwrap() {
                let provider = match (host, row["type"].as_str()) {
                    ("oc2", Some("assistant")) => {
                        assistants += 1;
                        &row["data"]["model"]["providerID"]
                    }
                    ("pi", Some("message")) if row["message"]["role"] == "assistant" => {
                        assistants += 1;
                        &row["message"]["provider"]
                    }
                    ("pi", Some("model_change")) => &row["provider"],
                    _ => continue,
                };
                assert_eq!(*provider, "anthropic", "{host}/{case}: transcript");
            }
            assert_ne!(assistants, 0, "{host}/{case}: missing assistant replies");
            for row in capture["payer_record"].as_array().unwrap() {
                assert_eq!(row["provider"], "anthropic", "{host}/{case}: payer row");
            }
        }
    }
}

fn assert_pinned_bytes(shape: Shape) {
    let dir = shape.pinned();
    let mut files = vec!["README.md".to_owned()];
    files.extend(shape.extra.iter().map(|file| (*file).to_owned()));
    for host in ["oc2", "pi"] {
        for case in CASES {
            files.push(format!("{host}/{case}.json"));
        }
    }
    files.sort();
    let expected: String = files
        .into_iter()
        .map(|file| {
            let bytes =
                std::fs::read(dir.join(&file)).unwrap_or_else(|err| panic!("{file}: {err}"));
            format!("{:x}  {file}\n", Sha256::digest(&bytes))
        })
        .collect();
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        expected,
        "{}",
        shape.samples
    );
}
