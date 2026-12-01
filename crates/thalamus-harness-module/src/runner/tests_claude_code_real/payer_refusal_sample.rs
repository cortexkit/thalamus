//! Record the unedited Claude Code files and payer rows from one refusal and retry.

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
    "crates/thalamus-harness-module/test-vectors/cc-payer-refusal-v2/claude-session/config/";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_records_refusal_and_retry_payer_sample() {
    let version = real_claude_version();
    // Claude Code puts the absolute project path in the journal's directory name.
    // Use a short private path outside the checkout to leave room for Windows checkouts.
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
    let relative_journal = journal.strip_prefix(config).unwrap();
    assert!(
        SAMPLE_CONFIG.len() + relative_journal.to_str().unwrap().len() <= 160,
        "sample journal exceeds the repository path limit: {SAMPLE_CONFIG}{}",
        relative_journal.display(),
    );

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
                        "SELECT * FROM payer_record WHERE harness=?1 AND session=?2 ORDER BY seq",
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
        copy_tree(config, &session_dir.join("config"), &mut files);
        let roots_copy = session_dir.join("roots.json");
        fs::copy(roots_file, &roots_copy).unwrap();
        files.push(roots_copy);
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
            readme_text(version, &revision, relative_journal, &records, &messages),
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

fn copy_tree(source: &Path, destination: &Path, files: &mut Vec<PathBuf>) {
    fs::create_dir_all(destination).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let out = destination.join(entry.file_name());
        let ty = entry.file_type().unwrap();
        if ty.is_dir() {
            copy_tree(&entry.path(), &out, files);
        } else {
            assert!(ty.is_file(), "not a regular file: {:?}", entry.path());
            fs::copy(entry.path(), &out).unwrap();
            files.push(out);
        }
    }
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
         Captured with real Claude Code {version} on Linux, Agent Runner build `{revision}`,\n\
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
         `claude-session/config/` is the unedited Claude Code config tree from the capture,\n\
         including the journal, `.claude.json` and the backups written by Claude Code.\n\
         `claude-session/roots.json` preserves the capture-time absolute `path`; to replay\n\
         elsewhere, point a working copy of that roots entry at the copied config tree.\n\
         `payer-rows.json` contains the session declaration and its two payer records,\n\
         with every database column (including `usage_json` as stored text). Verify the\n\
         capture with `sha256sum -c SHA256SUMS` from this directory.\n",
    )
}
