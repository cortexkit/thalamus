//! Records `thalamus-around-message-v1`: the replies and run events a chat reader
//! needs to open either of two real replies by message id.
use super::{
    rig::{error, private_dir, Instance, Subject},
    route::Route,
};
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner_conformance::{
    LlmRunnerSubject, Reply, RunnerRoute, Script, ScriptedPart, ScriptedToolCall, ScriptedTurn,
};
use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Value};
use std::{
    io::Write as _,
    path::{Path, PathBuf},
    time::Duration,
};

const SESSION: &str = "around-message";
const UNKNOWN_MID: &str = "mid-around-message-never-existed";
const REPLY_TWO: &str = "AROUND_MESSAGE_REPLY_TWO";

pub(super) async fn capture(output: &Path) -> Result<(), HarnessError> {
    let subject = Subject::new();
    let scratch = std::env::var_os("THALAMUS_CONFORMANCE_SCRATCH")
        .map(PathBuf::from)
        .ok_or_else(|| error("set THALAMUS_CONFORMANCE_SCRATCH to private job storage"))?;
    private_dir(&scratch)?;
    let temporary = tempfile::Builder::new()
        .prefix("around-message-")
        .tempdir_in(scratch)
        .map_err(error)?;
    let root = temporary.path().join("instance");
    subject
        .install_script(
            SESSION,
            Script {
                turns: vec![
                    ScriptedTurn::new(vec![
                        ScriptedPart::Text("AROUND_MESSAGE_REPLY_ONE_CALL".into()),
                        ScriptedPart::ToolCall(ScriptedToolCall {
                            tool_call_id: "around-message-call".into(),
                            tool: "conformance_echo".into(),
                            arguments: json!({"marker":"AROUND_MESSAGE_TOOL_CALL"}),
                            result: json!({"marker":"AROUND_MESSAGE_TOOL_RESULT"}),
                            hold: false,
                        }),
                    ]),
                    ScriptedTurn::new(vec![ScriptedPart::Text(
                        "AROUND_MESSAGE_REPLY_ONE_DONE".into(),
                    )]),
                    ScriptedTurn::new(vec![ScriptedPart::Text(REPLY_TWO.into())]),
                ],
            },
        )
        .await?;
    let instance = subject.launch_with_events(&root, true).await?;
    let recorder = Recorder::new(output, &instance.root)?;
    let route = subject
        .session_route(&instance, SESSION, &subject.owner_stamp())
        .await?;

    let describe = request(&route, "role.describe", json!({})).await?;
    recorder.reply("01-role-describe.json", &describe)?;
    let rich_ui = describe["capabilities"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|group| group == "rich_ui_stamp");

    let mut opening = subject.send_fields(SESSION, true);
    opening.insert("prompt".into(), json!("AROUND_MESSAGE_PERSON_ONE"));
    opening.insert("send_id".into(), json!("around-message-one"));
    let first = send(&route, opening).await?;
    settle(&route, &first).await?;
    let first_steps = subject.raw_step_hints(&instance, SESSION).await?;
    check_steps(&first_steps, &first, 2)?;

    let mut follow_up = subject.send_fields(SESSION, false);
    follow_up.insert("prompt".into(), json!("AROUND_MESSAGE_PERSON_TWO"));
    follow_up.insert("send_id".into(), json!("around-message-two"));
    let second = send(&route, follow_up).await?;
    settle(&route, &second).await?;
    let second_steps = subject.raw_step_hints(&instance, SESSION).await?;
    check_steps(&second_steps, &second, 1)?;

    let mut read_params = json!({"from_ordinal":1,"limit":200,"include_display_facts":true});
    if rich_ui {
        read_params["include_rich_ui"] = json!(true);
    }
    let read = whole_chat(&route, &read_params, &first, &second).await?;
    recorder.reply("03-session-read.json", &read)?;
    let head = request(&route, "session.head", json!({})).await?;
    recorder.reply("02-session-head.json", &head)?;

    let first_mid = assistant_mid(&read, &first)?;
    let second_mid = assistant_mid(&read, &second)?;
    let first_start = message_mid(&read, &first, "user")?;
    let second_start = message_mid(&read, &second, "user")?;
    assert_eq!(
        step_message_id(&first_steps[0])?,
        first_mid,
        "the first turn's first step does not name its first assistant message"
    );
    assert_eq!(
        step_message_id(&second_steps[0])?,
        second_mid,
        "the second turn's step does not name its assistant message"
    );
    for (turn, mid) in [(1, first_mid), (2, second_mid)] {
        let history = request(&route, "session.history", json!({"from_mid":mid,"limit":1})).await?;
        assert_eq!(history["messages"][0]["mid"], mid, "{history}");
        recorder.reply(
            &format!(
                "0{}-turn-{turn}-history-from-first-assistant.json",
                turn + 3
            ),
            &history,
        )?;
    }
    match route
        .request("session.history", json!({"from_mid":UNKNOWN_MID,"limit":1}))
        .await
        .map_err(|failure| error(failure.message))?
    {
        Reply::Error(refusal) => {
            assert_eq!(refusal.code, "unknown_mid", "{refusal:?}");
            let refusal = serde_json::to_value(refusal).map_err(error)?;
            recorder.reply("06-unknown-mid-refusal.json", &refusal)?;
        }
        other => return Err(error(format!("an unknown mid was not refused: {other:?}"))),
    }

    let turns = retained_turns(&instance, &[&first, &second]).await?;
    record_turn(&recorder, 1, first_start, first_mid, &first_steps, &turns)?;
    record_turn(
        &recorder,
        2,
        second_start,
        second_mid,
        &second_steps,
        &turns,
    )?;

    println!("AROUND_MESSAGE_FIRST_MID {first_mid}");
    println!("AROUND_MESSAGE_SECOND_MID {second_mid}");
    drop(route);
    drop(instance);
    subject.assert_shutdown_succeeded();
    Ok(())
}

async fn request(route: &Route, method: &str, params: Value) -> Result<Value, HarnessError> {
    match route
        .request(method, params)
        .await
        .map_err(|failure| error(failure.message))?
    {
        Reply::Response(body) => Ok(body),
        other => Err(error(format!("{method} failed: {other:?}"))),
    }
}

async fn send(
    route: &Route,
    fields: serde_json::Map<String, Value>,
) -> Result<String, HarnessError> {
    let send_id = fields["send_id"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| error("capture send has no send_id"))?;
    let admission = request(route, "session.send", Value::Object(fields)).await?;
    if let Some(run) = admission["run_id"].as_str() {
        return Ok(run.to_owned());
    }
    if admission["state"] != "pending" {
        return Err(error(format!("session.send named no run: {admission}")));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let status = request(route, "session.send_status", json!({"send_id":send_id})).await?;
        if let Some(run) = status["run_id"].as_str() {
            return Ok(run.to_owned());
        }
        if tokio::time::Instant::now() >= deadline
            || !matches!(status["state"].as_str(), Some("pending" | "active"))
        {
            return Err(error(format!(
                "send never received its run id: admission={admission}, status={status}"
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn settle(route: &Route, run: &str) -> Result<(), HarnessError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let result = request(route, "run.result", json!({"run_id":run})).await?;
        match result["state"].as_str() {
            Some("completed") => return Ok(()),
            Some("active" | "pending") if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            _ => return Err(error(format!("run did not complete: {result}"))),
        }
    }
}

async fn whole_chat(
    route: &Route,
    params: &Value,
    first: &str,
    second: &str,
) -> Result<Value, HarnessError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let page = request(route, "session.read", params.clone()).await?;
        let complete = assistant_mid(&page, first).is_ok()
            && page["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|entry| {
                    entry["role"] == "assistant"
                        && entry["run"]["run_id"] == second
                        && entry.to_string().contains(REPLY_TWO)
                });
        if complete {
            return Ok(page);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(error(format!(
                "the host's final rows did not reach the reader: {page}"
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn assistant_mid<'a>(page: &'a Value, run: &str) -> Result<&'a str, HarnessError> {
    message_mid(page, run, "assistant")
}

fn message_mid<'a>(page: &'a Value, run: &str, role: &str) -> Result<&'a str, HarnessError> {
    page["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["role"] == role && entry["run"]["run_id"] == run)
        .and_then(|entry| entry["mid"].as_str())
        .ok_or_else(|| error(format!("read has no {role} message for {run}: {page}")))
}

fn step_message_id(step: &str) -> Result<String, HarnessError> {
    let body: Value = serde_json::from_str(step).map_err(error)?;
    body["message_id"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| error(format!("step hint has no message_id: {body}")))
}

fn check_steps(steps: &[String], run: &str, expected: usize) -> Result<(), HarnessError> {
    assert_eq!(
        steps.len(),
        expected,
        "wrong step count for {run}: {steps:?}"
    );
    for step in steps {
        let body: Value = serde_json::from_str(step).map_err(error)?;
        assert_eq!(body["run_id"], run, "{body}");
        step_message_id(step)?;
    }
    Ok(())
}

#[derive(Debug)]
struct TurnEvent {
    name: String,
    turn: String,
    body: String,
}

async fn retained_turns(
    instance: &Instance,
    runs: &[&str],
) -> Result<Vec<TurnEvent>, HarnessError> {
    let store = instance
        .root
        .join("data/cortexkit/thalamus-harness/store.db");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let connection =
            Connection::open_with_flags(&store, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(error)?;
        let mut statement = connection
            .prepare(
                "SELECT event_name,body FROM harness_event_body \
                 WHERE event_name IN ('turn_started','turn_ended') \
                 ORDER BY retained_at,rowid",
            )
            .map_err(error)?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(error)?;
        let mut events = Vec::new();
        for (name, body) in rows {
            let parsed: Value = serde_json::from_str(&body).map_err(error)?;
            let turn = parsed["turn_id"]
                .as_str()
                .ok_or_else(|| error(format!("turn event has no turn_id: {body}")))?;
            events.push(TurnEvent {
                name,
                turn: turn.to_owned(),
                body,
            });
        }
        if events.len() == runs.len() * 2
            && ["turn_started", "turn_ended"]
                .iter()
                .all(|name| events.iter().filter(|event| event.name == *name).count() == runs.len())
        {
            return Ok(events);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(error(format!(
                "the completed runs have no retained turn bodies: runs={runs:?}, events={events:?}"
            )));
        }
        drop(statement);
        drop(connection);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn record_turn(
    recorder: &Recorder,
    turn: usize,
    start_message: &str,
    first_reply: &str,
    steps: &[String],
    events: &[TurnEvent],
) -> Result<(), HarnessError> {
    let first_position = match turn {
        1 => 7,
        2 => 11,
        _ => return Err(error(format!("unknown capture turn {turn}"))),
    };
    let positions: Vec<usize> = (first_position..first_position + steps.len() + 2).collect();
    assert_eq!(positions.len(), steps.len() + 2);
    let ended = events
        .iter()
        .find(|event| {
            event.name == "turn_ended"
                && serde_json::from_str::<Value>(&event.body).is_ok_and(|body| {
                    body["start_message"] == start_message && body["first_reply"] == first_reply
                })
        })
        .ok_or_else(|| {
            error(format!(
                "missing turn_ended for turn {turn} with start {start_message} and reply {first_reply}"
            ))
        })?;
    let ended_body: Value = serde_json::from_str(&ended.body).map_err(error)?;
    assert_eq!(ended_body["session"], SESSION, "{ended_body}");
    assert_eq!(ended_body["outcome"], "completed", "{ended_body}");
    assert_eq!(ended_body["first_reply"], step_message_id(&steps[0])?);
    let token = &ended.turn;
    let event = |name: &str| {
        events
            .iter()
            .find(|event| event.turn == token.as_str() && event.name == name)
            .ok_or_else(|| error(format!("missing {name} for turn token {token}")))
    };
    recorder.event(
        &format!("{:02}-turn-{turn}-turn-started.json", positions[0]),
        &event("turn_started")?.body,
    )?;
    for (index, step) in steps.iter().enumerate() {
        recorder.event(
            &format!(
                "{:02}-turn-{turn}-step-{}-finished.json",
                positions[index + 1],
                index + 1
            ),
            step,
        )?;
    }
    recorder.event(
        &format!(
            "{:02}-turn-{turn}-turn-ended.json",
            positions[positions.len() - 1]
        ),
        &event("turn_ended")?.body,
    )?;
    Ok(())
}

struct Recorder {
    folder: PathBuf,
    replacements: Vec<(String, String)>,
}

impl Recorder {
    fn new(folder: &Path, root: &Path) -> Result<Self, HarnessError> {
        if folder.exists() {
            return Err(error(format!(
                "capture output already exists: {}",
                folder.display()
            )));
        }
        std::fs::create_dir_all(folder).map_err(error)?;
        let repository = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .map_err(error)?;
        let mut replacements = vec![
            (root.to_string_lossy().into_owned(), "/scratch".into()),
            (
                repository.to_string_lossy().into_owned(),
                "/scratch/repository".into(),
            ),
        ];
        for (variable, replacement) in [("HOME", "/scratch/home"), ("TMPDIR", "/scratch/tmp")] {
            if let Some(path) = std::env::var_os(variable).filter(|path| !path.is_empty()) {
                replacements.push((path.to_string_lossy().into_owned(), replacement.into()));
            }
        }
        replacements.sort_by_key(|(path, _)| std::cmp::Reverse(path.len()));
        Ok(Self {
            folder: folder.to_owned(),
            replacements,
        })
    }

    fn normalize(&self, text: &str) -> String {
        self.replacements
            .iter()
            .fold(text.to_owned(), |text, (from, to)| text.replace(from, to))
    }

    fn reply(&self, name: &str, value: &Value) -> Result<(), HarnessError> {
        let mut value = value.clone();
        normalize_value(&mut value, &self.replacements);
        self.write(name, serde_json::to_string_pretty(&value).unwrap() + "\n")
    }

    fn event(&self, name: &str, body: &str) -> Result<(), HarnessError> {
        let body = self.normalize(body);
        serde_json::from_str::<Value>(&body).map_err(error)?;
        self.write(name, body + "\n")
    }

    fn write(&self, name: &str, text: String) -> Result<(), HarnessError> {
        if let Some(found) = personal_data(&text) {
            return Err(error(format!("{name} contains personal data: {found}")));
        }
        let path = self.folder.join(name);
        std::fs::File::create_new(&path)
            .and_then(|mut file| file.write_all(text.as_bytes()))
            .map_err(error)
    }
}

fn normalize_value(value: &mut Value, replacements: &[(String, String)]) {
    match value {
        Value::String(text) => {
            for (from, to) in replacements {
                *text = text.replace(from, to);
            }
        }
        Value::Array(items) => {
            for item in items {
                normalize_value(item, replacements);
            }
        }
        Value::Object(items) => {
            for item in items.values_mut() {
                normalize_value(item, replacements);
            }
        }
        _ => {}
    }
}

fn personal_data(text: &str) -> Option<String> {
    for marker in [
        "/Users/",
        "/home/",
        "/root/",
        "/tmp/",
        "/private/var/",
        "/var/folders",
        "-Users-",
        "-home-",
    ] {
        if text.contains(marker) {
            return Some(marker.into());
        }
    }
    for variable in ["USER", "LOGNAME"] {
        if let Ok(user) = std::env::var(variable) {
            if user.len() > 2 && text.contains(&format!("/{user}/")) {
                return Some(format!("path for user {user}"));
            }
        }
    }
    email(text).map(str::to_owned)
}

/// An email-shaped token, excluding package names, local addresses and numeric domains.
fn email(text: &str) -> Option<&str> {
    text.split(|character: char| {
        character.is_whitespace()
            || matches!(
                character,
                '"' | '\'' | '<' | '>' | '(' | ')' | '[' | ']' | '{' | '}' | ',' | ';' | '\\'
            )
    })
    .find_map(|token| {
        let token = token.trim_matches(|character: char| matches!(character, ':' | '.'));
        let (local, domain) = token.rsplit_once('@')?;
        let tld = domain.rsplit('.').next()?;
        (domain.contains('.')
            && tld.len() >= 2
            && tld.bytes().all(|byte| byte.is_ascii_alphabetic())
            && !local.is_empty()
            && local.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'%' | b'+' | b'-')
            }))
        .then_some(token)
    })
}

#[cfg(test)]
mod tests {
    use super::personal_data;

    #[test]
    fn privacy_scan_refuses_machine_paths_and_addresses_but_not_package_names() {
        for text in [
            "cwd /home/runner/project",
            "cwd /Users/runner/project",
            "someone.else@example.org",
            "projects/-motor-home-tmp-tests-0/image.png",
        ] {
            assert!(personal_data(text).is_some(), "{text}");
        }
        for text in [
            "@anthropic-ai/claude-code",
            "a@b",
            "user@1.2",
            "/scratch/project",
        ] {
            assert_eq!(personal_data(text), None, "{text}");
        }
    }
}
