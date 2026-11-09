//! The live proof's session; the parent module's doc says what it proves.
//!
//! How Claude Code signs in. The host starts Claude Code with the session's private config
//! folder (`CLAUDE_CONFIG_DIR`), `--setting-sources ""`, a private `HOME` and the launch key
//! as its API key. Claude Code 2.1.318 doesn't reach its normal sign-in that way: an API key
//! takes precedence over a sign-in; with `CLAUDE_CONFIG_DIR` set it reads its sign-in from a
//! secure-storage entry named after that folder (the macOS keychain item
//! `Claude Code-credentials-<first 8 hex digits of the SHA-256 of the folder's path>`, or
//! `<folder>/.credentials.json` elsewhere), which a fresh folder doesn't have; and macOS's
//! `security` tool, which Claude Code reads the keychain with, finds the login keychain
//! under `$HOME`. `--setting-sources ""` plays no part: a sign-in isn't a setting.
//!
//! So the host starts a wrapper ([`write_wrapper`]) that runs Claude Code with the host's
//! arguments and environment but for four changes:
//! - no `ANTHROPIC_API_KEY`, so Claude Code uses its sign-in;
//! - `ANTHROPIC_CUSTOM_HEADERS` carrying the launch key in the header the pass-through
//!   gateway authenticates a request by ([`gateway::LAUNCH_KEY_HEADER`]);
//! - `CLAUDE_SECURESTORAGE_CONFIG_DIR` set to the empty string, which 2.1.318 reads as the
//!   default secure storage: the keychain item `Claude Code-credentials`, the one `claude`
//!   itself signs in to, or `$HOME/.claude/.credentials.json`;
//! - `HOME` the folder that sign-in is under: the test's own `HOME` live, and a scratch
//!   folder holding a stand-in sign-in against the stand-in model.
//!
//! Everything else stays private to the session: its config folder (its settings, its
//! session file, its `.claude.json`) and its temporary folder. A token Claude Code renews
//! is written back to that same default entry, so the session and the person's own
//! `claude` never hold two different renewal tokens. The test never reads, prints or
//! writes the credential: Claude Code reads it, and the gateway passes it on.

use super::super::compaction::{marker_rows, provider, texts_of, written_marker};
use super::super::*;
use super::private_at;
use crate::claude_code::gateway::{self, Gateway, Upstream};
use crate::runner::test_providers::{attach_to_runner, Mc};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use std::collections::BTreeSet;
use std::time::Duration;

/// A word in the loop turn's prompt, by which the test finds that prompt.
const LOOP_TAG: &str = "LIVE_LOOP";

const FIRST_PROMPT: &str =
    "This is a short automated test. Reply with exactly the word READY and nothing else.";

const LOOP_PROMPT: &str = "Next, a counting exercise (LIVE_LOOP). Call the echo tool four \
    times, one call per reply, and never two calls in one reply. Before each call, think \
    about which step comes next, then write one short sentence naming the step (Step 1, \
    Step 2, Step 3 or Step 4), then call echo with no arguments. Wait for each result \
    before the next call. After the fourth result, reply with exactly: LOOP DONE";

const AFTER_PROMPT: &str = "Reply with exactly the words AFTER MARKER and nothing else.";

/// What every `echo` call answers: no path, no name.
const ECHO_OUTPUT: &str = "Recorded.";

/// The view's two summary messages, which the model reads first.
const HEAD_ONE: &str = "Summary of the conversation so far: the user asked for the word \
    READY, and the assistant replied READY.";
const HEAD_TWO: &str =
    "Then the user asked for a four-step echo exercise, which is under way below.";

/// How long the model may take over one step or one turn, live.
const STEP_WAIT: Duration = Duration::from_secs(180);
const TURN_WAIT_SECS: u64 = 300;

/// Where the model requests go.
enum Target {
    /// Anthropic's API, on Claude Code's own sign-in.
    Live,
    /// The rig's stand-in model.
    StandIn,
    /// A Messages API at this `host:port`, over plain HTTP.
    At(String),
}

impl Target {
    /// `THALAMUS_TEST_CLAUDE_CODE_UPSTREAM` (`standin`, or a `host:port`) when it is set,
    /// else Anthropic when `THALAMUS_CC_LIVE` is `1`. Without either the test refuses to run.
    fn from_env() -> Self {
        match std::env::var("THALAMUS_TEST_CLAUDE_CODE_UPSTREAM") {
            Ok(value) if value == "standin" => Self::StandIn,
            Ok(value) if !value.is_empty() => Self::At(value),
            _ if std::env::var("THALAMUS_CC_LIVE").is_ok_and(|live| live == "1") => Self::Live,
            _ => panic!(
                "set THALAMUS_CC_LIVE=1 to send to Anthropic, or \
                 THALAMUS_TEST_CLAUDE_CODE_UPSTREAM=standin to send to the stand-in model"
            ),
        }
    }

    fn live(&self) -> bool {
        matches!(self, Self::Live)
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::StandIn => "standin",
            Self::At(_) => "upstream",
        }
    }

    /// `text` as sent: against a stand-in, after the script that scripts the stand-in's
    /// answers to it.
    fn prompt(&self, script: &str, text: &str) -> String {
        if self.live() {
            text.to_owned()
        } else {
            format!("[[script:{script}]] {text}")
        }
    }
}

/// The stand-in model's answers to the loop turn, as the live model is asked to answer:
/// four steps of signed thinking, a sentence and one `echo` call, then the last answer.
fn stand_in_plans() -> Value {
    let step = |n: u32| {
        json!({"thinking": format!("Step {n} comes next."), "text": format!("Step {n}."),
            "tools": [{"name": "echo", "input": {}}]})
    };
    json!({"cc-live-loop": [step(1), step(2), step(3), step(4),
        {"thinking": "All four steps are recorded.", "text": "LOOP DONE"}]})
}

/// A stand-in sign-in under `home`, where Claude Code reads one outside macOS: a token only
/// the stand-in model is ever sent, expiring in a year, so it is never renewed.
fn stand_in_login(home: &Path) -> PathBuf {
    let folder = home.join(".claude");
    crate::tests::scratch::create_private_dir_all(&folder).unwrap();
    let expires_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 365 * 24 * 3600 * 1000;
    std::fs::write(
        folder.join(".credentials.json"),
        json!({"claudeAiOauth": {
            "accessToken": "sk-ant-oat01-stand-in-sign-in",
            "refreshToken": "sk-ant-ort01-stand-in-renewal",
            "expiresAt": expires_at,
            "scopes": ["user:inference"],
            "subscriptionType": "max",
        }})
        .to_string(),
    )
    .unwrap();
    home.to_path_buf()
}

/// `text` quoted for `sh`.
fn sh_quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

/// Write the script the host starts as Claude Code: `claude` itself, signed in with the
/// sign-in under `home` (the module's doc says how and why). `user` is the account name
/// for a live run: 2.1.318 looks its keychain item up under `$USER`, which the host's
/// environment doesn't set, so without it a live run reads as not logged in.
fn write_wrapper(root: &Path, claude: &Path, home: &Path, user: Option<&str>) -> PathBuf {
    let user = user
        .map(|user| format!("export USER={}\n", sh_quote(user)))
        .unwrap_or_default();
    let script = root.join("claude-signed-in");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\n\
             launch_key=\"$ANTHROPIC_API_KEY\"\n\
             unset ANTHROPIC_API_KEY\n\
             export ANTHROPIC_CUSTOM_HEADERS=\"{header}: $launch_key\"\n\
             export CLAUDE_SECURESTORAGE_CONFIG_DIR=\n\
             export HOME={home}\n\
             {user}\
             exec {claude} \"$@\"\n",
            header = gateway::LAUNCH_KEY_HEADER,
            home = sh_quote(&home.to_string_lossy()),
            claude = sh_quote(&claude.to_string_lossy()),
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    script
}

/// The requests the gateway forwarded for session `reference`, each as Claude Code wrote
/// it (apart from tool names) and as it was sent.
fn forwarded(reference: &str) -> Vec<(Value, Value)> {
    gateway::FORWARDED
        .lock()
        .unwrap()
        .iter()
        .filter(|(session, _, _)| session == reference)
        .map(|(_, written, sent)| {
            (
                serde_json::from_slice(written).unwrap(),
                serde_json::from_slice(sent).unwrap(),
            )
        })
        .collect()
}

/// The provider's status for each request of session `reference` the gateway passed on.
fn answered(reference: &str) -> Vec<u16> {
    gateway::ANSWERED
        .lock()
        .unwrap()
        .iter()
        .filter(|(session, _)| session == reference)
        .map(|(_, status)| *status)
        .collect()
}

/// How many `echo` calls reached the tool provider.
fn echo_calls(rig: &Rig) -> usize {
    rig.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "prefrontal-core" && body["name"] == "echo")
        .count()
}

/// Wait until `count` `echo` calls have reached the tool provider.
async fn until_echo_calls(rig: &Rig, count: usize) {
    let deadline = tokio::time::Instant::now() + STEP_WAIT;
    while echo_calls(rig) < count {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the model made {} echo calls, not {count}",
            echo_calls(rig)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The session's entries after ordinal `after` (from the first without one), in full, as
/// the provider reads them.
async fn entries_after(
    rig: &Rig,
    provider: &super::super::super::Binding,
    after: Option<u64>,
) -> Value {
    let mut select = json!({"by": "after"});
    if let Some(after) = after {
        select["after_ordinal"] = json!(after);
    }
    rig.call(
        provider,
        "session.entries",
        json!({"select": select, "detail": "full"}),
    )
    .await
}

/// The entries of an entries page.
fn page_entries(page: &Value) -> Vec<Value> {
    page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("not an entries page: {page}"))
        .clone()
}

/// The parts of `entry` of kind `kind`.
fn parts_of<'a>(entry: &'a Value, kind: &str) -> Vec<&'a Value> {
    entry["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["kind"] == kind)
        .collect()
}

/// The signature of each signed thinking block of `messages`, in order: a thinking block's
/// `signature`, a redacted one's `data`.
fn signatures(messages: &[Value]) -> Vec<String> {
    messages
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter_map(|block| match block["type"].as_str() {
            Some("thinking") => block["signature"].as_str(),
            Some("redacted_thinking") => block["data"].as_str(),
            _ => None,
        })
        .filter(|signed| !signed.is_empty())
        .map(str::to_owned)
        .collect()
}

/// The signed thinking Claude Code stored in session file `file` from the loop turn on, in
/// order, each once.
fn stored_from_the_loop(file: &Path) -> Vec<String> {
    let mut stored = Vec::new();
    let mut in_loop = false;
    for row in std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
    {
        if row["type"] == "user" && row["message"].to_string().contains(LOOP_TAG) {
            in_loop = true;
        }
        if in_loop && row["type"] == "assistant" {
            for signed in signatures(std::slice::from_ref(&row["message"])) {
                if !stored.contains(&signed) {
                    stored.push(signed);
                }
            }
        }
    }
    stored
}

/// What one model request carried, for the summary.
struct Request {
    turn: &'static str,
    status: u16,
    under_view: bool,
    after_marker: bool,
    signed_sent: usize,
    left_out: usize,
}

/// Each forwarded request of the session, with the provider's status: whether it was
/// rendered from the view (its first message is the view's head) and came after the marker
/// (Claude Code's own first message is the marker), how many signed thinking blocks it
/// carried, and how many the model would have been sent without the view that the gateway
/// left out: those of the loop turn and later in Claude Code's request or, after the
/// marker (whose request starts from the marker), in the session file.
fn requests(reference: &str, stored: &[String], turns: &[(&'static str, usize)]) -> Vec<Request> {
    let bodies = forwarded(reference);
    let statuses = answered(reference);
    assert_eq!(
        bodies.len(),
        statuses.len(),
        "a request the gateway forwarded has no answer from the provider"
    );
    bodies
        .iter()
        .zip(statuses)
        .enumerate()
        .map(|(at, ((written, sent), status))| {
            let written = written["messages"].as_array().unwrap();
            let sent = sent["messages"].as_array().unwrap();
            let after_marker = texts_of(&written[0])
                .concat()
                .starts_with("<thalamus-marker");
            let expected: BTreeSet<String> = if after_marker {
                stored.iter().cloned().collect()
            } else {
                written
                    .iter()
                    .position(|message| texts_of(message).concat().contains(LOOP_TAG))
                    .map(|from| signatures(&written[from..]))
                    .unwrap_or_default()
                    .into_iter()
                    .collect()
            };
            let carried: BTreeSet<String> = signatures(sent).into_iter().collect();
            Request {
                turn: turns
                    .iter()
                    .find(|(_, through)| at < *through)
                    .map_or("later", |(turn, _)| *turn),
                status,
                under_view: texts_of(&sent[0]).concat().contains(HEAD_ONE),
                after_marker,
                signed_sent: carried.len(),
                left_out: expected.difference(&carried).count(),
            }
        })
        .collect()
}

/// Whether a refusal the gateway gave is one of a side request, which it never serves.
fn side_refusal(why: &str) -> bool {
    ["main-thread", "main-loop", "subagent"]
        .iter()
        .any(|side| why.contains(side))
}

/// Check every file for private text, then write them all into `folder`, which must not
/// exist yet. A file holding private text writes nothing and fails, naming where.
fn write_output(folder: &Path, files: &[(String, Value)]) {
    let user = std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .ok();
    for (name, value) in files {
        if let Some((pointer, what)) = private_at(value, user.as_deref()) {
            panic!("{name} holds {what} at {pointer:?}; nothing was written");
        }
    }
    assert!(
        !folder.exists(),
        "{} already exists; the output goes only into a new folder",
        folder.display()
    );
    for (name, value) in files {
        let file = folder.join(name);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, serde_json::to_string_pretty(value).unwrap() + "\n").unwrap();
    }
}

pub(super) async fn run() {
    let target = Target::from_env();
    let claude = PathBuf::from(
        std::env::var_os("THALAMUS_CLAUDE_CODE_BIN")
            .expect("set THALAMUS_CLAUDE_CODE_BIN to Claude Code 2.1.318"),
    );
    let root = crate::tests::scratch::scratch("real-claude-code-compaction-live");
    let home = if target.live() {
        PathBuf::from(
            std::env::var_os("HOME").expect("HOME names the folder Claude Code's sign-in is under"),
        )
    } else {
        stand_in_login(&root.join("login-home"))
    };
    let user = target
        .live()
        .then(|| std::env::var("USER").expect("USER names the account Claude Code's sign-in is under"));
    let wrapper = write_wrapper(&root, &claude, &home, user.as_deref());
    let rig = Rig::start_running(root.clone(), None, &stand_in_plans(), wrapper).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content": [{"type": "text", "text": ECHO_OUTPUT}]}),
    );
    let upstream = match &target {
        Target::Live => Upstream::anthropic(),
        Target::StandIn => Upstream::plain_http(&format!("127.0.0.1:{}", rig.port)).unwrap(),
        Target::At(authority) => Upstream::plain_http(authority).unwrap(),
    };
    let gateway = Gateway::start_pass_through(upstream, rig.host.clone())
        .await
        .unwrap();
    rig.host.set_gateway(gateway.base_url());
    let binding = rig.binding("cc-live");
    let reference = binding.session_ref().unwrap();
    let provider = provider(&binding);
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});

    // The first turn, which the view's cut takes out.
    let status = rig
        .turn(
            &binding,
            json!({"prompt": target.prompt("plain", FIRST_PROMPT), "send_id": "live-first",
                "model": model(), "plan": managed}),
        )
        .await;
    assert_eq!(status["state"], "completed", "the first turn: {status}");
    let first = page_entries(&entries_after(&rig, &provider, None).await);
    let cut = first.last().expect("the first turn's entries").clone();
    let cut_ordinal = cut["ordinal"].as_u64().unwrap();
    let after_first = forwarded(&reference).len();

    // The loop turn, its first two calls held: the first until it has reached the tool
    // provider, the second until the view is handed over. The runner applies the view at
    // the next step, the loop's third request, after the second call's result.
    let first_call = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(first_call.clone());
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": target.prompt("cc-live-loop", LOOP_PROMPT), "send_id": "live-loop"}),
        )
        .await;
    until_echo_calls(&rig, 1).await;
    let second_call = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(second_call.clone());
    first_call.add_permits(1);
    until_echo_calls(&rig, 2).await;
    assert_eq!(
        forwarded(&reference).len() - after_first,
        2,
        "the loop's first two calls came from two requests"
    );
    let mid_loop = page_entries(&entries_after(&rig, &provider, Some(cut_ordinal)).await);
    let prompt = mid_loop
        .iter()
        .find(|entry| entry["role"] == "user" && entry.to_string().contains(LOOP_TAG))
        .unwrap_or_else(|| panic!("no loop prompt among {mid_loop:?}"))
        .clone();
    let prompt_ordinal = prompt["ordinal"].as_u64().unwrap();
    let in_loop: Vec<&Value> = mid_loop
        .iter()
        .filter(|entry| entry["ordinal"].as_u64() > Some(prompt_ordinal))
        .collect();
    // The part the view drops: the text the first loop reply wrote beside its call.
    let (dropped_mid, dropped_part) = in_loop
        .iter()
        .filter(|entry| entry["role"] == "assistant" && !parts_of(entry, "tool").is_empty())
        .find_map(|entry| {
            parts_of(entry, "text")
                .first()
                .map(|part| (entry["mid"].clone(), part["id"].clone()))
        })
        .unwrap_or_else(|| panic!("no loop reply wrote text beside its call: {in_loop:?}"));
    let signed_before = in_loop
        .iter()
        .flat_map(|entry| parts_of(entry, "reasoning"))
        .filter(|part| part["seal"] == "signed")
        .count();
    let edits = vec![
        Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new("head-1", Role::User, vec![HEAD_ONE.into()]),
            },
        ),
        Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new("head-2", Role::User, vec![HEAD_TWO.into()]),
            },
        ),
        Edit::new(
            1,
            EditOp::Cut {
                through: cut["mid"].as_str().unwrap().to_owned(),
            },
        ),
        Edit::new(
            1,
            EditOp::Drop {
                mid: dropped_mid.as_str().unwrap().to_owned(),
                part: Some(dropped_part.as_str().unwrap().into()),
            },
        ),
    ];
    // Without `new_signed: "strip"` the view is refused: its edits invalidate the loop's
    // signed thinking (`SignedPartInvalid`), and nothing changes.
    let probe = if signed_before > 0 {
        let refused = rig
            .call(
                &provider,
                "session.apply_view",
                json!({"view": View::seal(1, edits.clone())}),
            )
            .await;
        assert_eq!(refused["answer"], "refused", "{refused}");
        let why = refused["refusal"].to_string();
        assert!(
            why.to_lowercase()
                .replace(['_', '-', ' '], "")
                .contains("signedpartinvalid"),
            "{refused}"
        );
        format!("refused: {why}")
    } else {
        "not tried: no signed thinking before the view".to_owned()
    };
    let view = View::seal_with_policy(
        1,
        edits,
        Some(prompt["mid"].as_str().unwrap().to_owned()),
        Some("strip".to_owned()),
    );
    let accepted = rig
        .call(&provider, "session.apply_view", json!({"view": view}))
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    *rig.provider.tool_gate.lock().unwrap() = None;
    second_call.add_permits(1);
    let status = settle(&rig.runner, &binding, &run, TURN_WAIT_SECS).await;
    assert_eq!(status["state"], "completed", "the loop turn: {status}");
    let after_loop = forwarded(&reference).len();
    let applied = rig.call(&provider, "session.applied_view", json!({})).await;
    assert_eq!(applied["view"]["version"], 1, "{applied}");
    let loop_page = entries_after(&rig, &provider, Some(cut_ordinal)).await;

    // The marker, then one more turn.
    let rows = marker_rows(&rig, &reference).await;
    written_marker(&rows);
    let compaction = rig.runner.compaction().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while compaction
        .sessions
        .awaited_marker(&reference)
        .unwrap()
        .is_some()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the marker was never counted written"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let status = rig
        .turn(
            &binding,
            json!({"prompt": target.prompt("plain", AFTER_PROMPT), "send_id": "live-after"}),
        )
        .await;
    assert_eq!(
        status["state"], "completed",
        "the turn after the marker: {status}"
    );
    let last_page = entries_after(&rig, &provider, Some(cut_ordinal)).await;

    // What each request carried.
    let file = match rig.runner.session(&reference).unwrap().unwrap().content {
        Some(crate::runner::store::harness_content::ContentLocator::ClaudeCode {
            file, ..
        }) => file,
        other => panic!("no session file: {other:?}"),
    };
    let stored = stored_from_the_loop(&file);
    let turns = [
        ("first", after_first),
        ("loop", after_loop),
        ("after the marker", usize::MAX),
    ];
    let requests = requests(&reference, &stored, &turns);
    let refusals: Vec<(u16, String)> = gateway::REFUSED
        .lock()
        .unwrap()
        .iter()
        .filter(|(session, _, _)| *session == reference)
        .map(|(_, status, why)| (*status, why.clone()))
        .collect();
    let (side, main): (Vec<_>, Vec<_>) = refusals.iter().partition(|(_, why)| side_refusal(why));
    let held = gateway::HELD
        .lock()
        .unwrap()
        .iter()
        .filter(|(session, _)| *session == reference)
        .count();
    let reasoning: usize = [&loop_page, &last_page]
        .iter()
        .flat_map(|page| page_entries(page))
        .map(|entry| parts_of(&entry, "reasoning").len())
        .sum();
    let viewed_from = requests.iter().position(|request| request.under_view);
    let summary = json!({
        "target": target.label(),
        "claude_code": crate::claude_code::process::PINNED_VERSION,
        "model": model()["model"],
        "model_requests": requests.len(),
        "requests": requests.iter().enumerate().map(|(at, request)| json!({
            "request": at + 1,
            "turn": request.turn,
            "status": request.status,
            "under_view": request.under_view,
            "after_marker": request.after_marker,
            "signed_thinking_sent": request.signed_sent,
            "signed_thinking_left_out": request.left_out,
        })).collect::<Vec<_>>(),
        "signed_thinking_stored_from_the_loop_on": stored.len(),
        "any_signed_thinking_left_out": requests.iter().any(|request| request.left_out > 0),
        "gateway_refusals": {"main_thread": main.len(), "side_requests": side.len()},
        "held": held,
        "view": {
            "version": 1,
            "head_messages": 2,
            "cut": "through the first turn's last entry",
            "dropped": "the text part of the first loop reply that has a call",
            "built_through": "the loop turn's prompt",
            "new_signed": "strip",
            "first_request_rendered_from_it": viewed_from.map(|at| at + 1),
        },
        "signed_part_invalid_probe": probe,
        "signed_thinking_in_the_loop_before_the_view": signed_before,
        "marker": "written",
        "reasoning_parts_in_the_pages": reasoning,
        "pages": ["pages/1-after-the-loop.json", "pages/2-after-the-marker-and-one-more-turn.json"],
    });
    let folder = std::env::var_os("THALAMUS_CC_LIVE_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("live-output"));
    write_output(
        &folder,
        &[
            ("pages/1-after-the-loop.json".to_owned(), loop_page.clone()),
            (
                "pages/2-after-the-marker-and-one-more-turn.json".to_owned(),
                last_page.clone(),
            ),
            ("summary.json".to_owned(), summary.clone()),
        ],
    );
    eprintln!(
        "{} model requests; wrote the pages and summary.json to {}",
        requests.len(),
        folder.display()
    );
    eprintln!("{}", serde_json::to_string_pretty(&summary).unwrap());

    // The pages hold only entries after the cut: never the first user message.
    for page in [&loop_page, &last_page] {
        for entry in page_entries(page) {
            assert!(entry["ordinal"].as_u64() > Some(cut_ordinal), "{entry}");
        }
    }
    // Every request was answered 200 and none was refused or held.
    assert!(
        requests.iter().all(|request| request.status == 200),
        "{summary}"
    );
    assert!(main.is_empty(), "the gateway refused: {main:?}");
    assert_eq!(held, 0, "the gateway held a request");
    // The loop's third request was the first rendered from the view, and every one after:
    // the head's two user messages, then the loop's prompt.
    assert_eq!(viewed_from, Some(after_first + 2), "{summary}");
    assert!(requests[after_first + 2..]
        .iter()
        .all(|request| request.under_view));
    let (_, first_viewed) = &forwarded(&reference)[after_first + 2];
    let messages = first_viewed["messages"].as_array().unwrap();
    for (message, head) in messages.iter().zip([HEAD_ONE, HEAD_TWO]) {
        assert_eq!(message["role"], "user", "{first_viewed}");
        assert!(texts_of(message).concat().contains(head), "{first_viewed}");
    }
    assert_eq!(messages[2]["role"], "user", "{first_viewed}");
    assert!(
        texts_of(&messages[2]).concat().contains(LOOP_TAG),
        "{first_viewed}"
    );
    if !target.live() {
        // The stand-in signs every step's thinking, so what the live model may or may not
        // do is certain here: the view without strip was refused, the loop's first two
        // replies' signed thinking left out of the first request under the view, and the
        // pages hold thinking.
        assert!(signed_before > 0, "{summary}");
        assert!(requests[after_first + 2].left_out >= 2, "{summary}");
        assert!(reasoning > 0, "{summary}");
    }
    if matches!(target, Target::StandIn) {
        // Claude Code sent its own sign-in, never the launch key as an API key, and the
        // gateway passed on only the former.
        let received: Vec<Value> = std::fs::read_to_string(rig.out.join("requests.jsonl"))
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|entry| entry["kind"] == "main")
            .collect();
        assert_eq!(received.len(), requests.len());
        for entry in &received {
            let headers = &entry["headers"];
            assert_eq!(headers["authorization"], "<masked>", "{headers}");
            assert!(headers.get("x-api-key").is_none(), "{headers}");
            assert!(
                headers.get(gateway::LAUNCH_KEY_HEADER).is_none(),
                "{headers}"
            );
        }
    }
    drop(gateway);
}
