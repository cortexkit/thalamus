//! Record the Claude Code journal and payer rows from one refusal and retry.

use super::refusal_fallback_probe::{reply, Answer, CREDIT, ORIGINAL};
use super::*;
use crate::payer::{Payer, CLAUDE_CODE};
use rusqlite::{types::ValueRef, Connection};
use sha2::{Digest, Sha256};
use std::fs;
use std::time::Duration;

const REFUSED: &str = "req_sample_refused";
const ANSWERED: &str = "req_sample_retry";
const SAMPLE_CONFIG: &str =
    "crates/thalamus-harness-module/test-vectors/cc-payer-refusal-v3/claude-session/config/";
const SAMPLE_ROOT: &str = "/scratch";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_records_refusal_and_retry_payer_sample() {
    let version = real_claude_version();
    let scratch = tempfile::Builder::new()
        .prefix("")
        .tempdir_in("/tmp")
        .unwrap();
    let rig = Rig::start_at(scratch.path().to_path_buf(), None, &json!({})).await;
    let payer = Payer::open_declaring(&rig.root, None, [CLAUDE_CODE].into()).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let routed = rig.route_through_gateway().await;
    routed.answer([
        reply(
            "sample_refused",
            Answer::Refuse {
                model: ORIGINAL,
                category: "cyber",
                token: Some(CREDIT),
            },
        ),
        reply("sample_retry", Answer::Normal(ORIGINAL)),
    ]);
    let binding = rig.binding("r");
    let reference = binding.session_ref().unwrap();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Stand-in prompt for payer accounting.", "send_id": "payer-refusal",
                "model": {"provider": "anthropic", "model": ORIGINAL}, "plan": plan()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["final_step_finish_reason"], "end_turn", "{status}");
    assert_eq!(routed.upstream.received.lock().unwrap().len(), 2);

    let roots_file = rig.root.join("claude-code/roots.json");
    let roots: Value = serde_json::from_slice(&fs::read(&roots_file).unwrap()).unwrap();
    let roots = roots["roots"].as_array().unwrap();
    assert_eq!(roots.len(), 1);
    let root = &roots[0];
    assert_eq!(root["session_ref"], reference);
    let native = root["session"].as_str().unwrap();
    let config = Path::new(root["path"].as_str().unwrap());
    let journal = media::session_file(&rig, &reference)
        .canonicalize()
        .unwrap();

    // Payer reports reach the separate store asynchronously after the runner commits.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let (sessions, records) = loop {
        let (sessions, records) = payer
            .store()
            .with_read(|conn| {
                Ok((
                    rows(
                        conn,
                        "SELECT * FROM payer_session WHERE harness=?1 AND session=?2",
                        native,
                    )?,
                    rows(
                        conn,
                    "SELECT seq,attempt_id,harness,session,request_kind,step_ref,recorded_at_ms,
                        provider,model,charge_basis,auth_selection,account_ref,outcome,
                        provider_request_id,provider_response_id,usage_json,admission_id
                     FROM payer_record WHERE harness=?1 AND session=?2 ORDER BY seq",
                        native,
                    )?,
                ))
            })
            .unwrap();
        if records.len() >= 2 || tokio::time::Instant::now() >= deadline {
            break (sessions, records);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(sessions.len(), 1, "{sessions:?}");
    assert_eq!(records.len(), 2, "{records:?}");
    for (row, id) in [(&records[0], REFUSED), (&records[1], ANSWERED)] {
        assert_eq!(row["request_kind"], "main", "{row}");
        assert_eq!(row["outcome"], "completed", "{row}");
        assert_eq!(row["provider_request_id"], id, "{row}");
        assert_eq!(row["step_ref"], id, "{row}");
        assert!(
            row["usage_json"].is_null(),
            "main-row usage comes from the transcript: {row}"
        );
    }
    assert_ne!(records[0]["attempt_id"], records[1]["attempt_id"]);
    for row in &records {
        // The vault's own credential id names the login; Thalamus states no charge basis.
        assert!(row["charge_basis"].is_null(), "{row}");
        assert!(
            row["auth_selection"]
                .as_str()
                .is_some_and(|id| id.starts_with("oauth:anthropic:")),
            "{row}"
        );
    }
    // With THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES set, the refused request's row and its
    // credited retry's are written there whole, as samples of refusal fallback rows.
    if let Some(dir) = std::env::var_os("THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES") {
        for (row, name) in records
            .iter()
            .zip(["claude-code-refused.json", "claude-code-refusal-retry.json"])
        {
            let id = row["attempt_id"].as_str().unwrap();
            let whole = crate::runner::stopped_usage_samples::payer_row(&payer, id, "main").await;
            crate::runner::stopped_usage_samples::write_sample(&dir, name, &whole);
        }
    }

    // Stop the writer before taking the copy, so the journal and its siblings are final.
    rig.host.shutdown().await;
    rig.watcher.abort();
    let entries: Vec<Value> = fs::read_to_string(&journal)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut messages = Vec::new();
    for (row, (reason, cache_read, cache_write)) in records
        .iter()
        .zip([("refusal", 12, 0), ("end_turn", 0, 12)])
    {
        let id = row["step_ref"].as_str().unwrap();
        let matching: Vec<_> = entries
            .iter()
            .filter(|entry| entry["type"] == "assistant" && entry["requestId"] == id)
            .collect();
        assert_eq!(matching.len(), 1, "expected one transcript entry for {id}");
        let message = &matching[0]["message"];
        assert_eq!(message["id"], row["provider_response_id"], "{id}");
        assert_eq!(message["stop_reason"], reason, "{id}");
        let usage = &message["usage"];
        assert_eq!(usage["input_tokens"], 17, "{id}: {usage}");
        assert_eq!(usage["output_tokens"], 6, "{id}: {usage}");
        assert_eq!(
            usage["cache_read_input_tokens"], cache_read,
            "{id}: {usage}"
        );
        assert_eq!(
            usage["cache_creation_input_tokens"], cache_write,
            "{id}: {usage}"
        );
        messages.push(message["id"].as_str().unwrap());
    }

    if let Some(output) = std::env::var_os("THALAMUS_PAYER_REFUSAL_SAMPLES") {
        let output = Path::new(&output);
        let revision = build_revision();
        fs::create_dir_all(output).unwrap();
        assert!(
            fs::read_dir(output).unwrap().next().is_none(),
            "the capture directory must be empty"
        );
        let session_dir = output.join("claude-session");
        let mut files = Vec::new();
        let relative_journal = write_session_sample(
            config,
            &journal,
            &roots_file,
            scratch.path().to_str().unwrap(),
            &session_dir,
            &mut files,
        );
        let payer_rows = output.join("payer-rows.json");
        let mut rows_json =
            serde_json::to_vec_pretty(&json!({"payer_session": sessions, "payer_record": records}))
                .unwrap();
        rows_json.push(b'\n');
        fs::write(&payer_rows, rows_json).unwrap();
        files.push(payer_rows);
        let readme = output.join("README.md");
        fs::write(
            &readme,
            readme_text(version, &revision, &relative_journal, &records, &messages),
        )
        .unwrap();
        files.push(readme);
        write_checksums(output, files);
    }
}

/// Use SQLite's names and values directly, including NULLs and the original usage JSON text.
fn rows(conn: &Connection, sql: &str, native: &str) -> rusqlite::Result<Vec<Value>> {
    conn.prepare(sql)?
        .query_map([CLAUDE_CODE, native], |row| {
            let columns = row.as_ref();
            let mut object = serde_json::Map::new();
            for index in 0..columns.column_count() {
                let name = columns.column_name(index)?;
                let value = match row.get_ref(index)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(n) => json!(n),
                    ValueRef::Text(_) => json!(row.get::<_, String>(index)?),
                    other => {
                        return Err(rusqlite::Error::InvalidColumnType(
                            index,
                            name.to_string(),
                            other.data_type(),
                        ));
                    }
                };
                object.insert(name.to_string(), value);
            }
            Ok(Value::Object(object))
        })?
        .collect()
}

fn write_session_sample(
    config: &Path,
    journal: &Path,
    roots: &Path,
    scratch: &str,
    destination: &Path,
    files: &mut Vec<PathBuf>,
) -> PathBuf {
    // Claude encodes the project path in the journal directory name as well as in JSON.
    let relative = journal.strip_prefix(config).unwrap().to_str().unwrap();
    let relative = relative.replace(&scratch.replace('/', "-"), "-scratch");
    assert!(
        SAMPLE_CONFIG.len() + relative.len() <= 160,
        "sample journal exceeds the repository path limit: {SAMPLE_CONFIG}{relative}",
    );
    let out = destination.join("config").join(&relative);
    fs::create_dir_all(out.parent().unwrap()).unwrap();

    // Export only the files needed to replay the journal, not Claude's startup backups.
    let mut settings: Value =
        serde_json::from_slice(&fs::read(config.join(".claude.json")).unwrap()).unwrap();
    for key in ["machineID", "userID"] {
        let id = settings[key].as_str().unwrap();
        assert!(id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()));
        settings[key] = json!("0".repeat(64));
    }
    for (path, text) in [
        (
            destination.join("config/.claude.json"),
            format!("{}\n", serde_json::to_string_pretty(&settings).unwrap()),
        ),
        (
            destination.join("roots.json"),
            fs::read_to_string(roots).unwrap(),
        ),
        (out, fs::read_to_string(journal).unwrap()),
    ] {
        fs::write(&path, text.replace(scratch, SAMPLE_ROOT)).unwrap();
        files.push(path);
    }
    PathBuf::from(relative)
}

#[test]
fn payer_sample_export_normalizes_host_metadata() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("config");
    let journal = config.join("projects/-tmp-capture-project-r/session.jsonl");
    let roots = temp.path().join("roots.json");
    let destination = temp.path().join("sample");
    fs::create_dir_all(config.join("backups")).unwrap();
    fs::write(config.join("backups/raw.json"), "{}").unwrap();
    fs::write(
        config.join(".claude.json"),
        json!({"machineID": "a".repeat(64), "userID": "b".repeat(64), "migrationVersion": 1})
            .to_string(),
    )
    .unwrap();
    fs::create_dir_all(journal.parent().unwrap()).unwrap();
    fs::write(
        &journal,
        r#"{"cwd":"/tmp/capture/project-r","rendered":[{"content":"Working directory: /tmp/capture/project-r"}]}"#,
    )
    .unwrap();
    fs::write(&roots, r#"{"roots":[{"path":"/tmp/capture/config"}]}"#).unwrap();

    let mut files = Vec::new();
    let relative = write_session_sample(
        &config,
        &journal,
        &roots,
        "/tmp/capture",
        &destination,
        &mut files,
    );

    let settings = destination.join("config/.claude.json");
    let output_roots = destination.join("roots.json");
    let output_journal = destination.join("config/projects/-scratch-project-r/session.jsonl");
    assert_eq!(
        files,
        [
            settings.clone(),
            output_roots.clone(),
            output_journal.clone()
        ]
    );
    assert_eq!(
        relative,
        Path::new("projects/-scratch-project-r/session.jsonl")
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(settings).unwrap()).unwrap(),
        json!({"machineID": "0".repeat(64), "userID": "0".repeat(64), "migrationVersion": 1})
    );
    assert_eq!(
        fs::read_to_string(output_journal).unwrap(),
        r#"{"cwd":"/scratch/project-r","rendered":[{"content":"Working directory: /scratch/project-r"}]}"#,
    );
    assert_eq!(
        fs::read_to_string(output_roots).unwrap(),
        r#"{"roots":[{"path":"/scratch/config"}]}"#,
    );
    assert!(!destination.join("config/backups").exists());
}

fn write_checksums(output: &Path, mut files: Vec<PathBuf>) {
    use std::fmt::Write as _;
    files.sort();
    let mut sums = String::new();
    for file in files {
        let path = file.strip_prefix(output).unwrap().to_str().unwrap();
        let digest = Sha256::digest(fs::read(&file).unwrap());
        writeln!(sums, "{digest:x}  {path}").unwrap();
    }
    fs::write(output.join("SHA256SUMS"), sums).unwrap();
}

fn build_revision() -> String {
    // A remote build snapshot has no Git metadata. In that case the capture command
    // must supply the full revision of the clean checkout it submitted.
    let revision = env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA");
    if !revision.is_empty() {
        assert_eq!(env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"), "clean");
        return revision.to_string();
    }
    let revision = std::env::var("THALAMUS_PAYER_REFUSAL_BUILD_COMMIT")
        .expect("set THALAMUS_PAYER_REFUSAL_BUILD_COMMIT for a build without Git metadata");
    assert!(revision.len() == 40 && revision.bytes().all(|b| b.is_ascii_hexdigit()));
    revision
}

fn readme_text(
    version: &str,
    revision: &str,
    journal: &Path,
    records: &[Value],
    messages: &[&str],
) -> String {
    let refused_seq = records[0]["seq"].as_i64().unwrap();
    let answered_seq = records[1]["seq"].as_i64().unwrap();
    let refused_message = messages[0];
    let answered_message = messages[1];
    let journal = journal.display();
    format!(
        "# Claude Code refusal and retry payer sample\n\n\
         Captured with real Claude Code {version} on Linux, Thalamus build `{revision}`,\n\
         and a loopback Anthropic stand-in (no signed-in account or real usage).\n\n\
         - Refused request: `payer_record.seq = {refused_seq}`, `{REFUSED}` (`stop_reason: refusal`).\n\
         - Answered retry: `payer_record.seq = {answered_seq}`, `{ANSWERED}` (`stop_reason: end_turn`).\n\n\
         Both requests appear in `claude-session/config/{journal}`. The refusal row joins\n\
         to assistant message `{refused_message}` with `requestId: {REFUSED}`; the retry\n\
         row joins to assistant message `{answered_message}` with `requestId: {ANSWERED}`.\n\
         Both are `main` payer rows. The refusal row's `outcome: completed` means the\n\
         response was delivered in full, not that the model answered the prompt.\n\
         By contract, these rows have NULL `usage_json`: Astrocyte gets\n\
         their usage from the matching assistant entry, joining by request id.\n\n\
         The capture replaces `machineID` and `userID` with 64 zeroes in `.claude.json`,\n\
         omits startup backups, and normalizes scratch paths in the journal and\n\
         `claude-session/roots.json` to `/scratch`. To replay elsewhere, point a working\n\
         copy of that roots entry at the copied config tree.\n\
         `payer-rows.json` contains the session declaration and its two payer records,\n\
         with every database column (including `usage_json` as stored text). Verify the\n\
         capture with `sha256sum -c SHA256SUMS` from this directory.\n",
    )
}
