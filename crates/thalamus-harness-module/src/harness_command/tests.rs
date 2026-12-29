use super::*;
use crate::harness_ops::{INSTALL, REMOVE};
use std::{
    collections::VecDeque,
    io::Write,
    sync::{Arc, Mutex},
};

#[derive(Clone, Default)]
struct Written(Arc<Mutex<Vec<u8>>>);

impl Written {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl Write for Written {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What the module answers next; the last answer repeats.
#[derive(Default)]
struct Stand {
    /// The program the command is about.
    harness: &'static str,
    answers: Mutex<VecDeque<Result<Value, Failed>>>,
    /// Each call's method, with what stood on the screen when it was made.
    calls: Mutex<Vec<(String, String)>>,
    out: Written,
    err: Written,
}

#[async_trait::async_trait]
impl Service for Stand {
    async fn call(&self, method: &str, params: Value) -> Result<Value, Failed> {
        let expected = if method == STATUS {
            json!({})
        } else {
            json!({"harness": self.harness})
        };
        assert_eq!(params, expected);
        // A person takes a while to confirm.
        if method != STATUS {
            tokio::time::sleep(Duration::from_secs(20)).await;
        }
        let shown = format!("{}{}", self.out.text(), self.err.text());
        self.calls.lock().unwrap().push((method.into(), shown));
        self.answers.lock().unwrap().pop_front().expect("an answer")
    }
}

fn refusal(code: &str, reason: Option<&str>) -> Result<Value, Failed> {
    let mut body = json!({"code": code, "message": "{\"internal\": \"text\"}"});
    if let Some(reason) = reason {
        body["detail"] = json!({"reason": reason});
    }
    Err(Failed::Refused(serde_json::from_value(body).unwrap()))
}

/// Claude Code's row, with `members` over a program that isn't there.
fn claude(members: Value) -> Value {
    let mut row = json!({"harness": "claude-code", "sign_ins": ["oauth:anthropic"],
        "state": "not_installed", "download_bytes": 210_000_000});
    for (name, value) in members.as_object().unwrap() {
        row[name] = value.clone();
    }
    row
}

fn status(members: Value) -> Result<Value, Failed> {
    Ok(json!({"result": {"harnesses": [
        claude(members),
        {"harness": "antigravity", "state": "not_installed", "sign_ins": ["antigravity:google"]},
        {"harness": "opencode", "state": "not_installed", "sign_ins": []},
        {"harness": "pi", "state": "ready", "source": "config", "sign_ins": []},
    ]}}))
}

fn reply(members: Value) -> Result<Value, Failed> {
    Ok(json!({"result": claude(members)}))
}

fn loading(received: u64) -> Value {
    json!({"state": "installing", "received_bytes": received, "total_bytes": 210_000_000})
}

fn ready(source: &str) -> Value {
    json!({"state": "ready", "source": source, "version": "2.1.358", "path": "/p/claude"})
}

#[derive(Clone, Copy, PartialEq)]
enum How {
    Terminal,
    Plain,
    /// As `Plain`, and nobody can type an answer.
    Unattended,
    Json,
}

struct Ran {
    code: i32,
    out: String,
    err: String,
    calls: Vec<(String, String)>,
}

impl Ran {
    fn methods(&self) -> Vec<&str> {
        self.calls.iter().map(|(method, _)| &**method).collect()
    }
}

/// Run `action`, with Ctrl-C after `interrupted` of the download.
async fn ran(
    action: Action,
    how: How,
    answers: impl IntoIterator<Item = Result<Value, Failed>>,
    interrupted: Option<Duration>,
) -> Ran {
    let stand = Stand {
        harness: match action {
            Action::Install(harness) | Action::Remove(harness) => harness,
            Action::Status => "",
        },
        answers: Mutex::new(answers.into_iter().collect()),
        ..Stand::default()
    };
    let (mut out, mut err) = (stand.out.clone(), stand.err.clone());
    let mut screen = Screen {
        out: &mut out,
        err: &mut err,
        terminal: how == How::Terminal,
        json: how == How::Json,
        output_error: None,
        unattended: how == How::Unattended,
    };
    let code = match action {
        Action::Status => flow::status(&stand, &mut screen).await,
        Action::Install(harness) => {
            flow::install(&stand, harness, &mut screen, || async {
                assert_eq!(
                    stand.calls.lock().unwrap().len(),
                    1,
                    "Ctrl-C is taken over only after the first answer"
                );
                match interrupted {
                    Some(after) => tokio::time::sleep(after).await,
                    None => std::future::pending().await,
                }
            })
            .await
        }
        Action::Remove(harness) => flow::remove(&stand, harness, &mut screen).await,
    };
    let (out, err) = (stand.out.text(), stand.err.text());
    Ran {
        code,
        out,
        err,
        calls: stand.calls.into_inner().unwrap(),
    }
}

const INSTALL_CLAUDE: Action = Action::Install("claude-code");
const REMOVE_CLAUDE: Action = Action::Remove("claude-code");

fn downloading() -> [Result<Value, Failed>; 7] {
    [
        reply(json!({"state": "installing", "received_bytes": 0})),
        status(loading(34_000_000)),
        status(loading(60_000_000)),
        status(loading(70_000_000)),
        status(loading(160_000_000)),
        status(loading(210_000_000)),
        status(ready("thalamus")),
    ]
}

#[test]
fn arguments_name_one_action_and_the_program_it_is_for() {
    let given = |line: &str| parse(line.split_whitespace().map(OsString::from).collect());
    let args = |action, json, connection: Option<&str>| Args {
        action,
        json,
        connection: connection.map(PathBuf::from),
    };
    for (line, expected) in [
        ("status", args(Action::Status, false, None)),
        ("status --json", args(Action::Status, true, None)),
        ("install claude-code", args(INSTALL_CLAUDE, false, None)),
        (
            "install --subc c.json antigravity --json",
            args(Action::Install("antigravity"), true, Some("c.json")),
        ),
        ("remove claude-code", args(REMOVE_CLAUDE, false, None)),
        (
            "remove opencode",
            args(Action::Remove("opencode"), false, None),
        ),
        ("install pi", args(Action::Install("pi"), false, None)),
    ] {
        assert_eq!(given(line), Ok(expected), "{line}");
    }
    for refused in [
        "",
        "--json",
        "update claude-code",
        "install",
        "install codex",
        "install claude-code antigravity",
        "remove --json",
        "status claude-code",
        "status --json --json",
        "status --subc",
        "status --subc --json",
        "status --subc a --subc b",
        "status --all",
    ] {
        assert!(given(refused).is_err(), "{refused}");
    }
}

#[tokio::test]
async fn status_says_where_each_program_comes_from_and_how_to_get_a_missing_one() {
    let shown = ran(Action::Status, How::Plain, [status(ready("person"))], None).await;
    assert_eq!(shown.code, 0);
    assert_eq!(
        shown.out,
        "Claude Code 2.1.358: found on this computer\n\
         Antigravity: not installed. To install it, run `ck harness install antigravity`.\n\
         OpenCode: not installed. To install it, run `ck harness install opencode`.\n\
         Pi: found on this computer, named in CortexKit's settings\n"
    );
    assert_eq!(shown.err, "");
    for (row, expected) in [
        (
            ready("thalamus"),
            "Claude Code 2.1.358: installed by CortexKit",
        ),
        (
            loading(34_000_000),
            "Claude Code: being installed now (34 of 210 MB)",
        ),
        (
            json!({"state": "needs_update", "source": "person", "version": "2.1.9",
                "reason": "Stalls before the first reply"}),
            "Claude Code 2.1.9: found on this computer, but this version doesn't work with CortexKit. To install one that does, run `ck harness install claude-code`.",
        ),
        (
            json!({"state": "failed", "reason": "No space left (os error 28)",
                "reason_code": "disk_full", "received_bytes": 0}),
            "Claude Code: the last install didn't work. This computer's disk is full. Free some space, then run `ck harness install claude-code` again.",
        ),
    ] {
        let shown = ran(Action::Status, How::Plain, [status(row)], None).await;
        assert_eq!(shown.out.lines().next(), Some(expected));
    }
}

/// Whether a version is tested, what the list has that is newer, and how to get it.
#[tokio::test]
async fn status_marks_an_untested_version_and_names_a_newer_tested_one() {
    let with = |mut row: Value, members: Value| {
        for (name, value) in members.as_object().unwrap() {
            row[name] = value.clone();
        }
        row
    };
    let unknown = json!({"label": "not_verified_yet"});
    let newer = json!({"label": "not_verified_yet", "newer_version": "2.1.360"});
    let known = json!({"label": "verified", "newer_version": "2.1.360"});
    let npm = "/usr/lib/node_modules/@anthropic-ai/claude-code/claude";
    let npm = with(newer.clone(), json!({"path": npm}));
    for (row, expected) in [
        (with(ready("person"), unknown), "found on this computer (not verified yet)"),
        (
            with(ready("person"), newer.clone()),
            "found on this computer (not verified yet). Version 2.1.360 is newer and tested. Update it the way you installed it.",
        ),
        (
            with(ready("person"), npm),
            "found on this computer (not verified yet). Version 2.1.360 is newer and tested. To update yours, run `npm install -g @anthropic-ai/claude-code@latest`.",
        ),
        (
            with(ready("thalamus"), known),
            "installed by CortexKit. Version 2.1.360 is newer and tested. To get it now, run `ck harness install claude-code`.",
        ),
        (
            with(ready("thalamus"), json!({"label": "verified", "update_available": true})),
            "installed by CortexKit. Newer sign-in plugins for it are there. To get them now, run `ck harness install claude-code`.",
        ),
        (
            with(ready("thalamus"), json!({"label": "verified", "waits_for_idle": true})),
            "installed by CortexKit. The running chats still use the version before it. CortexKit changes over when none of them is working.",
        ),
        (
            json!({"state": "failed", "source": "person", "version": null, "reason": "slow",
                "reason_code": "took_too_long"}),
            "",
        ),
    ] {
        let shown = ran(Action::Status, How::Plain, [status(row)], None).await;
        let line = shown.out.lines().next().unwrap();
        if expected.is_empty() {
            assert_eq!(line, "Claude Code: found on this computer, but it took too long to start. Close other programs, then run `ck harness status` again.");
        } else {
            assert_eq!(line, format!("Claude Code 2.1.358: {expected}"));
        }
    }
    let shown = pi_status(with(pi_in("ready"), newer));
    let shown = ran(Action::Status, How::Plain, [shown], None).await;
    assert_eq!(
        shown.out.lines().nth(3),
        Some("Pi 1.11.0: found on this computer (not verified yet). Version 2.1.360 is newer and tested. Update it the way you installed it.")
    );
}

/// The person's own OpenCode, as each step of its set-up shows it.
#[tokio::test(start_paused = true)]
async fn a_persons_own_opencode_is_set_up_and_not_installed() {
    let row = |state: &str, received: Option<u64>| {
        json!({"harness": "opencode", "state": state, "source": "person", "version": "2.6.7",
            "received_bytes": received, "total_bytes": received.map(|_| 12_000_000),
            "sign_ins": []})
    };
    let reply = |row: Value| Ok(json!({"result": row}));
    let status = |row: Value| Ok(json!({"result": {"harnesses": [row]}}));
    for (found, expected) in [
        (
            row("not_installed", None),
            "OpenCode 2.6.7: found on this computer, but CortexKit doesn't use it yet. To set it up, run `ck harness install opencode`.",
        ),
        (row("installing", Some(3_000_000)), "OpenCode: being set up now (3 of 12 MB)"),
        (row("ready", None), "OpenCode 2.6.7: found on this computer"),
        (
            json!({"harness": "opencode", "state": "needs_update", "source": "person",
                "version": "1.19.5", "sign_ins": []}),
            "OpenCode 1.19.5 is too old for CortexKit. It needs OpenCode 2. To install one for CortexKit, run `ck harness install opencode`. Yours stays as it is.",
        ),
    ] {
        let shown = ran(Action::Status, How::Plain, [status(found)], None).await;
        assert_eq!(shown.out.lines().next(), Some(expected));
    }

    let steps = [
        reply(row("installing", Some(0))),
        status(row("installing", Some(12_000_000))),
        status(row("ready", None)),
    ];
    let set_up = ran(Action::Install("opencode"), How::Plain, steps, None).await;
    assert_eq!(
        (set_up.code, &*set_up.out),
        (
            0,
            "Downloading the sign-in plugins for OpenCode: 0 of 12 MB\n\
             Unpacking and checking the sign-in plugins for OpenCode\n\
             CortexKit now uses OpenCode 2.6.7 on this computer.\n"
        )
    );
    let removed = [
        status(row("ready", None)),
        reply(row("not_installed", None)),
    ];
    let removed = ran(Action::Remove("opencode"), How::Plain, removed, None).await;
    assert_eq!(
        removed.out,
        "OpenCode 2.6.7 stays: CortexKit didn't install that copy. CortexKit has no copy of its own now.\n"
    );
}

#[tokio::test(start_paused = true)]
async fn an_install_shows_its_progress_and_ends_with_the_version() {
    let plain = ran(INSTALL_CLAUDE, How::Plain, downloading(), None).await;
    assert_eq!(plain.code, 0);
    assert_eq!(
        plain.out,
        "Downloading Claude Code: 0 of 210 MB\n\
         Downloading Claude Code: 60 of 210 MB\n\
         Downloading Claude Code: 160 of 210 MB\n\
         Unpacking and checking Claude Code\n\
         Claude Code 2.1.358 is installed.\n"
    );
    assert_eq!(plain.err, "");

    let terminal = ran(INSTALL_CLAUDE, How::Terminal, downloading(), None).await;
    assert_eq!(terminal.code, 0);
    assert_eq!(terminal.out.matches('\n').count(), 1, "{:?}", terminal.out);
    assert!(terminal
        .out
        .starts_with("\rDownloading Claude Code: 0 of 210 MB\rDownloading Claude Code: 34 of"));
    assert!(terminal
        .out
        .ends_with("\rClaude Code 2.1.358 is installed.\n"));
}

/// The daemon may ask for a password in this terminal until the module answers.
#[tokio::test(start_paused = true)]
async fn nothing_is_printed_before_the_first_answer() {
    for how in [How::Terminal, How::Plain, How::Json] {
        let installed = ran(INSTALL_CLAUDE, how, downloading(), None).await;
        assert_eq!(installed.calls[0], (INSTALL.into(), String::new()));
        let answers = [reply(json!({}))];
        let answers = (how != How::Json)
            .then(|| status(ready("thalamus")))
            .into_iter()
            .chain(answers);
        let removed = ran(REMOVE_CLAUDE, how, answers, None).await;
        assert_eq!(removed.calls.last(), Some(&(REMOVE.into(), String::new())));
    }
}

#[tokio::test(start_paused = true)]
async fn a_program_that_is_there_is_not_installed_again() {
    let there = ran(INSTALL_CLAUDE, How::Plain, [reply(ready("person"))], None).await;
    assert_eq!(
        (there.code, &*there.out),
        (0, "Claude Code 2.1.358 is already installed.\n")
    );
    assert_eq!(there.methods(), [INSTALL]);
}

#[tokio::test(start_paused = true)]
async fn a_refused_confirmation_ends_at_once_with_a_sentence() {
    let setup = "\"Verify it's you\" isn't set up on this computer. Run `ck setup operator-prompt`, then run this command again.\n";
    let nobody = "This computer couldn't ask whether it's you, so nothing was installed.\n";
    for (code, reason, sentence) in [
        (
            "operator_presence_unavailable",
            Some("operator_prompt_setup_required"),
            setup,
        ),
        ("operator_presence_unavailable", Some("queue_full"), nobody),
        ("operator_presence_unavailable", None, nobody),
        (
            "operator_presence_unavailable",
            Some("not_answered_in_time"),
            "Nobody confirmed within five minutes, so nothing was installed. Run `ck harness install claude-code` again.\n",
        ),
        (
            "busy",
            Some("already_asking"),
            "CortexKit is already asking you to confirm this. Answer that question first.\n",
        ),
        (
            "busy",
            Some("too_many_questions"),
            "CortexKit is already asking you to confirm several other things. Answer one of those questions first.\n",
        ),
        (
            "busy",
            None,
            "CortexKit has too much to do at the moment, so nothing was installed. Wait a minute, then run `ck harness install claude-code` again.\n",
        ),
        (
            "operator_declined",
            None,
            "It wasn't confirmed that it's you, so nothing was installed.\n",
        ),
    ] {
        let refused = ran(INSTALL_CLAUDE, How::Terminal, [refusal(code, reason)], None).await;
        assert_eq!((refused.code, &*refused.err), (1, sentence));
        assert_eq!(refused.out, "");
        assert_eq!(refused.methods(), [INSTALL], "it isn't asked again");
    }
    for (code, sentence) in [
        ("list_expired", "It ran out.\n"),
        (
            "clock_wrong",
            "It ran out. Set it right, then run `ck harness install claude-code` again.\n",
        ),
    ] {
        let body = json!({"code": code, "message": "It ran out."});
        let refused = Err(Failed::Refused(serde_json::from_value(body).unwrap()));
        let refused = ran(INSTALL_CLAUDE, How::Terminal, [refused], None).await;
        assert_eq!((refused.code, &*refused.err), (1, sentence));
    }
    let answers = [
        status(ready("thalamus")),
        refusal("operator_presence_unavailable", None),
    ];
    let refused = ran(REMOVE_CLAUDE, How::Plain, answers, None).await;
    assert_eq!(refused.code, 1);
    assert_eq!(
        refused.err,
        "This computer couldn't ask whether it's you, so nothing was removed.\n"
    );
}

#[tokio::test(start_paused = true)]
async fn a_question_that_didnt_come_up_is_explained() {
    let refused = async |code: &str, detail: Value| {
        let body = json!({"code": code, "message": "private", "detail": detail});
        let refusal = Err(Failed::Refused(serde_json::from_value(body).unwrap()));
        let ended = ran(INSTALL_CLAUDE, How::Terminal, [refusal], None).await;
        assert_eq!((ended.code, &*ended.out), (1, ""));
        ended.err
    };
    let stuck = json!({"reason": "provider_stuck"});
    assert_eq!(
        refused("operator_presence_unavailable", stuck).await,
        "An earlier \"Verify it's you\" question is still open on this computer's screen, maybe behind another window. Close it there, then run this command again.\n"
    );
    for (wait, words) in [
        (json!(29_001), "Wait 30 seconds,"),
        (json!(1), "Wait one second,"),
        (json!(600_000), "Wait 10 minutes,"),
        (Value::Null, "Wait a minute,"),
    ] {
        let detail = json!({"reason": "backoff", "retry_after_ms": wait});
        let said = refused("operator_declined", detail).await;
        assert!(said.starts_with("You weren't asked this time:"), "{said}");
        assert!(said.contains(words), "{said}");
    }
}

/// Whatever the module refuses with, a person reads a sentence, not its code or message.
#[tokio::test(start_paused = true)]
async fn no_refusal_shows_a_code_or_the_modules_own_message() {
    for code in [
        "busy",
        "harness_broken",
        "no_list",
        "not_listed",
        "list_damaged",
        "install_state_damaged",
        "unsafe_path",
        "unsupported_platform",
        "update_required",
        "unavailable",
        "something_new",
    ] {
        let refused = ran(INSTALL_CLAUDE, How::Plain, [refusal(code, None)], None).await;
        assert_eq!((refused.code, &*refused.out), (1, ""));
        assert!(refused.err.trim_end().ends_with('.'), "{}", refused.err);
        for raw in ["{", "internal", "_", code] {
            assert!(!refused.err.contains(raw), "{code}: {}", refused.err);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_install_that_fails_says_why_and_what_to_do() {
    let failed = |cause: &str| {
        status(
            json!({"state": "failed", "reason": "artifact request returned 503",
            "reason_code": cause, "received_bytes": 0}),
        )
    };
    let start = || reply(json!({"state": "installing", "received_bytes": 0}));
    let ended = ran(
        INSTALL_CLAUDE,
        How::Plain,
        [start(), failed("download_failed")],
        None,
    )
    .await;
    assert_eq!(ended.code, 1);
    assert_eq!(
        ended.err,
        "Claude Code wasn't installed. The download was cut off or refused. Check this computer's internet connection, then run `ck harness install claude-code` again.\n"
    );
    let slow = [start(), failed("took_too_long")];
    let slow = ran(INSTALL_CLAUDE, How::Plain, slow, None).await;
    assert_eq!(
        slow.err,
        "Claude Code wasn't installed. The program took too long to start. Close other programs, then run `ck harness install claude-code` again.\n"
    );
    for cause in ["checksum_mismatch", "doesnt_start", "internal", "new_cause"] {
        let ended = ran(INSTALL_CLAUDE, How::Plain, [start(), failed(cause)], None).await;
        assert_eq!(ended.code, 1);
        assert!(ended.err.contains("`ck doctor`"), "{}", ended.err);
        assert!(!ended.err.contains("503") && !ended.err.contains(cause));
    }

    for (connection, words) in [
        (
            "proxy_unreachable",
            "The proxy that is set on this computer can't be reached. Check the proxy's address",
        ),
        (
            "proxy_refused",
            "The proxy refused the connection. Check the proxy's address",
        ),
        (
            "proxy_wants_sign_in",
            "The proxy wants a sign-in. Ask whoever manages the network",
        ),
        (
            "tls_untrusted",
            "This computer doesn't trust the certificate",
        ),
        (
            "tls_expired",
            "has expired or isn't valid yet. Check this computer's clock",
        ),
        (
            "tls_wrong_host",
            "belongs to another address. You may be on a Wi-Fi",
        ),
        (
            "a_new_one",
            "The download found no connection. Check this computer's internet",
        ),
    ] {
        let Ok(mut row) = failed("download_failed") else {
            unreachable!("a reply")
        };
        row["result"]["harnesses"][0]["connection"] = json!(connection);
        let ended = ran(INSTALL_CLAUDE, How::Plain, [start(), Ok(row)], None).await;
        assert!(ended.err.contains(words), "{}", ended.err);
        let again = "run `ck harness install claude-code` again.\n";
        assert!(ended.err.ends_with(again), "{}", ended.err);
        assert!(!ended.err.contains(connection) && !ended.err.contains("503"));
    }

    // One look can miss an install that ends just then. Two of them mean it is gone.
    let again = [start(), status(json!({})), status(ready("thalamus"))];
    let ended = ran(INSTALL_CLAUDE, How::Plain, again, None).await;
    assert_eq!(ended.code, 0);
    let gone = [start(), status(json!({})), status(json!({}))];
    let ended = ran(INSTALL_CLAUDE, How::Plain, gone, None).await;
    assert_eq!(ended.code, 1);
    assert!(ended.err.starts_with("The install stopped before"));
}

/// The signed list named newer sign-in plugins for the OpenCode that CortexKit installed. The
/// program is the same version, so only the copy's folder tells that the install is done.
#[tokio::test(start_paused = true)]
async fn new_sign_in_plugins_for_the_same_opencode_end_the_install() {
    let row = |state: &str, revision: &str| {
        json!({"harness": "opencode", "sign_ins": [], "can_install": true, "state": state,
            "source": "thalamus", "version": "2.6.7", "label": "verified",
            "path": format!("/data/harnesses/opencode/2.6.7+{revision}/package/bin/opencode"),
            "update_available": revision == "20261224-1"})
    };
    for how in [How::Plain, How::Json] {
        let mut started = row("installing", "20261224-1");
        started["received_bytes"] = json!(0);
        started["total_bytes"] = json!(12_000_000);
        let new = json!({"result": {"harnesses": [row("ready", "20261225-1")]}});
        let steps = [Ok(json!({"result": started})), Ok(new)];
        let updated = ran(Action::Install("opencode"), how, steps, None).await;
        assert_eq!((updated.code, &*updated.err), (0, ""));
        assert_eq!(updated.methods(), [INSTALL, STATUS]);
        if how == How::Plain {
            assert!(updated.out.ends_with("\nOpenCode 2.6.7 is installed.\n"));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn ctrl_c_ends_only_the_command() {
    for how in [How::Terminal, How::Plain, How::Json] {
        let left = ran(
            INSTALL_CLAUDE,
            how,
            downloading(),
            Some(Duration::from_millis(2500)),
        )
        .await;
        assert_eq!(left.code, 1);
        assert_eq!(left.methods(), [INSTALL, STATUS, STATUS]);
        let last = "The install of Claude Code goes on without this command. Run `ck harness status` to see how far it is.\n";
        let shown = if how == How::Json {
            &left.err
        } else {
            &left.out
        };
        assert!(shown.ends_with(last), "{shown:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn remove_tells_the_copy_of_cortexkit_from_the_persons_own() {
    let none = ran(REMOVE_CLAUDE, How::Plain, [status(json!({}))], None).await;
    assert_eq!(none.code, 0);
    assert_eq!(
        none.out,
        "There is nothing to remove: CortexKit hasn't installed Claude Code on this computer.\n"
    );
    assert_eq!(none.methods(), [STATUS], "nothing to confirm");
    for (before, after, expected) in [
        ("thalamus", json!({}), "Claude Code was removed.\n"),
        (
            "thalamus",
            ready("person"),
            "CortexKit's own copy was removed. Claude Code 2.1.358 stays: CortexKit didn't install that copy.\n",
        ),
        (
            "person",
            ready("person"),
            "Claude Code 2.1.358 stays: CortexKit didn't install that copy. CortexKit has no copy of its own now.\n",
        ),
    ] {
        let removed = ran(
            REMOVE_CLAUDE,
            How::Plain,
            [status(ready(before)), reply(after)],
            None,
        )
        .await;
        assert_eq!((removed.code, &*removed.out), (0, expected));
        assert_eq!(removed.methods(), [STATUS, REMOVE]);
    }
}

#[tokio::test(start_paused = true)]
async fn json_prints_each_reply_and_nothing_else() {
    let values = |answers: &[Result<Value, Failed>]| -> Vec<Value> {
        answers
            .iter()
            .map(|answer| match answer {
                Ok(value) => value.clone(),
                Err(Failed::Refused(body)) => serde_json::to_value(body).unwrap(),
                Err(_) => unreachable!(),
            })
            .collect()
    };
    type Case = (Action, fn() -> Vec<Result<Value, Failed>>, i32);
    let cases: [Case; 6] = [
        (Action::Status, || vec![status(ready("person"))], 0),
        (INSTALL_CLAUDE, || downloading().into(), 0),
        (INSTALL_CLAUDE, || vec![reply(ready("person"))], 0),
        (
            INSTALL_CLAUDE,
            || {
                vec![refusal(
                    "operator_presence_unavailable",
                    Some("no_presence"),
                )]
            },
            1,
        ),
        (
            INSTALL_CLAUDE,
            || {
                vec![
                    reply(loading(0)),
                    status(json!({"state": "failed", "reason_code": "disk_full",
                        "received_bytes": 0})),
                ]
            },
            1,
        ),
        (REMOVE_CLAUDE, || vec![reply(json!({}))], 0),
    ];
    for (action, answers, code) in cases {
        let shown = ran(action, How::Json, answers(), None).await;
        let lines: Vec<Value> = shown
            .out
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines, values(&answers()));
        assert_eq!((shown.code, &*shown.err), (code, ""));
    }
}

/// A status reply whose Pi has `members` over one that isn't there.
fn pi_status(members: Value) -> Result<Value, Failed> {
    let mut reply = status(json!({}))?;
    reply["result"]["harnesses"][3] = pi_row(members);
    Ok(reply)
}

fn pi_row(members: Value) -> Value {
    let mut row = json!({"harness": "pi", "state": "not_installed", "sign_ins": []});
    for (name, value) in members.as_object().unwrap() {
        row[name] = value.clone();
    }
    row
}

fn pi_reply(members: Value) -> Result<Value, Failed> {
    Ok(json!({"result": pi_row(members)}))
}

fn pi_in(state: &str) -> Value {
    json!({"state": state, "source": "person", "path": "/p/pi", "version": "1.11.0"})
}

use crate::pi_program::Kept;

const INSTALL_PI: Action = Action::Install("pi");
const TOO_OLD: &str = "Pi 1.5.2 is too old for CortexKit. It needs Pi 1.6.0 or newer.";

#[tokio::test]
async fn status_says_whether_cortexkit_uses_the_persons_own_pi() {
    for (row, expected) in [
        (
            json!({}),
            "Pi: not installed. CortexKit uses the one you install. To get it, run `npm install -g @earendil-works/pi-coding-agent`.",
        ),
        (
            pi_in("not_installed"),
            "Pi 1.11.0: found on this computer, but CortexKit doesn't use it yet. To set it up, run `ck harness install pi`.",
        ),
        (pi_in("ready"), "Pi 1.11.0: found on this computer"),
        (
            json!({"state": "installing", "version": "1.11.0",
                "received_bytes": 2_000_000, "total_bytes": 10_000_000}),
            "Pi: being set up now (2 of 10 MB)",
        ),
        (
            json!({"state": "needs_update", "source": "person", "version": "1.5.2",
                "reason": TOO_OLD}),
            "Pi 1.5.2: found on this computer. Pi 1.5.2 is too old for CortexKit. It needs Pi 1.6.0 or newer.",
        ),
        (
            json!({"state": "failed", "source": "person", "path": "/p/pi",
                "reason": "Pi 1.11.0 needs Node.js 22.19.0 or newer, and this computer has none."}),
            "Pi: found on this computer (/p/pi), but it can't be used. Pi 1.11.0 needs Node.js 22.19.0 or newer, and this computer has none.",
        ),
        (
            json!({"state": "failed", "source": "person", "path": "/p/pi", "version": "1.11.0",
                "received_bytes": 0, "reason": "Pi was changed while CortexKit copied it"}),
            "Pi 1.11.0: the last set-up didn't work. Pi was changed while CortexKit copied it.",
        ),
    ] {
        let shown = ran(Action::Status, How::Plain, [pi_status(row)], None).await;
        assert_eq!(shown.out.lines().nth(3), Some(expected));
    }
}

/// Unlike an install, a set-up leaves the version as it was.
#[tokio::test(start_paused = true)]
async fn pi_is_set_up_and_given_back() {
    let mut begun = pi_in("installing");
    begun["received_bytes"] = json!(0);
    begun["total_bytes"] = json!(10_000_000);
    let mut half = begun.clone();
    half["received_bytes"] = json!(5_000_000);
    let answers = [
        pi_reply(begun),
        pi_status(half),
        // The models are asked for once the download is over.
        pi_status(pi_in("installing")),
        pi_status(pi_in("ready")),
    ];
    let ended = ran(INSTALL_PI, How::Plain, answers, None).await;
    assert_eq!(
        (ended.code, &*ended.out),
        (
            0,
            "Setting up Pi\nDownloading the sign-in plugins for Pi: 5 of 10 MB\nCortexKit now uses Pi 1.11.0 on this computer.\n"
        )
    );
    let answers = [pi_status(pi_in("ready")), pi_reply(pi_in("not_installed"))];
    let ended = ran(Action::Remove("pi"), How::Plain, answers, None).await;
    assert_eq!(
        (ended.code, &*ended.out),
        (
            0,
            "CortexKit doesn't use Pi any more. Pi 1.11.0 stays: CortexKit didn't install that copy.\n"
        )
    );
    for (kept, words) in [
        (
            Kept::Working,
            "A chat is working in Pi right now, so nothing was removed.",
        ),
        (
            Kept::Running,
            "A Pi is still running, so nothing was removed. Wait a minute,",
        ),
        (
            Kept::SettingUp,
            "Pi is being set up right now, so nothing was removed.",
        ),
    ] {
        let body = json!({"code": "busy", "message": kept.reason()});
        let refused = Err(Failed::Refused(serde_json::from_value(body).unwrap()));
        let answers = [pi_status(pi_in("ready")), refused];
        let ended = ran(Action::Remove("pi"), How::Plain, answers, None).await;
        assert!(ended.err.starts_with(words), "{}", ended.err);
        assert!(ended.err.ends_with("run `ck harness remove pi` again.\n"));
    }
    // Without the person's Pi only the service knows whether a copy of CortexKit's is left.
    let answers = [pi_status(json!({})), pi_reply(json!({}))];
    let ended = ran(Action::Remove("pi"), How::Plain, answers, None).await;
    assert_eq!(
        (ended.code, &*ended.out),
        (0, "CortexKit doesn't use a Pi on this computer.\n")
    );
    assert_eq!(ended.methods(), [STATUS, REMOVE]);
}

/// The person uninstalled their Pi first. A copy that CortexKit kept would make a Pi installed
/// later count as set up, though nobody asked for that.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[tokio::test]
async fn cortexkits_copy_of_pi_is_removed_when_the_persons_own_is_already_gone() {
    use crate::{
        config::HostedHeadsConfig,
        harness_install::download_tests::Registry,
        harness_ops::{tests::Rig, StatusReader},
        harness_programs::Programs,
    };

    /// The module's own operations, without the way to them.
    struct Served(Arc<StatusReader>);

    #[async_trait::async_trait]
    impl Service for Served {
        async fn call(&self, method: &str, params: Value) -> Result<Value, Failed> {
            let params = serde_json::to_vec(&params).unwrap();
            let reply = if method == STATUS {
                let reply = self.0.status(&params).await;
                reply.map(|reply| serde_json::to_value(reply).unwrap())
            } else {
                let reply = self.0.remove(&params).await;
                reply.map(|reply| serde_json::to_value(reply).unwrap())
            };
            reply.map_err(|why| {
                let body = json!({"code": why.code, "message": why.message});
                Failed::Refused(serde_json::from_value(body).unwrap())
            })
        }
    }

    let npm = Registry::start().await;
    let rig = Rig::searching(
        json!({"pi": {"default": "1.11.0", "sign_ins": [npm.pi_sign_ins("1", "*")],
            "versions": [{"version": "1.11.0", "label": "verified"}]}}),
        &["bin"],
    );
    let programs = Programs::new(rig.reader.clone());
    let service = Served(rig.reader.clone());
    for as_json in [false, true] {
        let pi = rig.npm_pi(".", "1.11.0", "v24.1.0");
        let set_up = programs.pi.launch(&HostedHeadsConfig::default()).await;
        let Ok((hosted, running)) = set_up else {
            panic!("Pi can't be set up");
        };
        std::fs::remove_file(pi).unwrap();
        let remove = async || {
            let (mut out, mut err) = (Vec::new(), Vec::new());
            let mut screen = Screen {
                out: &mut out,
                err: &mut err,
                terminal: false,
                json: as_json,
                output_error: None,
                unattended: false,
            };
            let code = flow::remove(&service, "pi", &mut screen).await;
            (code, String::from_utf8(out).unwrap())
        };
        assert_eq!(remove().await.0, 1, "a Pi runs from the copy");
        assert!(hosted.pi.is_file() && programs.pi.needed());
        drop(running);
        let (code, out) = remove().await;
        assert_eq!(code, 0, "{out}");
        if !as_json {
            assert_eq!(out, "CortexKit doesn't use a Pi on this computer.\n");
        }
        assert!(!hosted.pi.exists() && !programs.pi.needed());
    }
    rig.npm_pi(".", "1.11.0", "v24.1.0");
    let rows = serde_json::to_value(rig.reader.read().await.unwrap()).unwrap();
    assert_eq!(rows["harnesses"][3]["state"], "not_installed", "{rows}");
}

#[tokio::test(start_paused = true)]
async fn a_pi_that_cant_be_set_up_says_why() {
    let refused = |code: &str, message: &str| {
        let body = json!({"code": code, "message": message});
        Err(Failed::Refused(serde_json::from_value(body).unwrap()))
    };
    for (answer, expected) in [
        (
            refused("harness_not_installed", "internal"),
            "Pi isn't installed on this computer, so there is nothing to set up. CortexKit uses the one you install. Run `npm install -g @earendil-works/pi-coding-agent`, then run `ck harness install pi` again.\n".to_owned(),
        ),
        (
            refused("harness_broken", TOO_OLD),
            format!("CortexKit can't use the Pi on this computer. {TOO_OLD}\n"),
        ),
    ] {
        let ended = ran(INSTALL_PI, How::Plain, [answer], None).await;
        assert_eq!((ended.code, ended.err), (1, expected));
    }
    let mut failed = pi_in("failed");
    failed["received_bytes"] = json!(0);
    failed["reason_code"] = json!("doesnt_start");
    failed["reason"] = json!("Pi was changed while CortexKit copied it. Try again.");
    let answers = [pi_reply(pi_in("installing")), pi_status(failed)];
    let ended = ran(INSTALL_PI, How::Plain, answers, None).await;
    assert_eq!(
        (ended.code, &*ended.err),
        (
            1,
            "Pi wasn't set up. Pi was changed while CortexKit copied it. Try again.\n"
        )
    );
}

/// The daemon asks "Verify it's you" in the command's own terminal. Without one the person
/// sees nothing of it, and the command would look stuck.
#[tokio::test(start_paused = true)]
async fn without_a_terminal_a_command_says_that_it_waits_for_the_person() {
    for (remove, how, said) in [
        (false, How::Unattended, true),
        (false, How::Plain, false),
        (true, How::Unattended, true),
        (true, How::Plain, false),
    ] {
        let mut answers = vec![reply(json!({"state": "not_installed"}))];
        let mut action = INSTALL_CLAUDE;
        if remove {
            // A removal looks first whether there is anything to remove.
            answers.insert(0, status(ready("installed")));
            action = REMOVE_CLAUDE;
        }
        let ran = ran(action, how, answers, None).await;
        let (_, shown) = ran.calls.last().unwrap();
        assert_eq!(
            shown.contains(texts::WAITS_FOR_CONFIRMATION),
            said,
            "{shown}"
        );
    }
}

/// Such a program is there and fine, and still no chat runs in it: both commands say why.
#[tokio::test(start_paused = true)]
async fn a_program_that_is_switched_off_is_said_to_be() {
    let off = |mut row: Value| {
        row["switched_off"] = json!(true);
        row
    };
    for (row, line) in [
        (
            off(ready("person")),
            "Claude Code 2.1.358: installed, but switched off in Alfonso's settings\n",
        ),
        (
            off(json!({})),
            "Claude Code: not installed. To install it, run `ck harness install claude-code`. It is switched off in Alfonso's settings.\n",
        ),
        (
            off(loading(34_000_000)),
            "Claude Code: being installed now (34 of 210 MB). It is switched off in Alfonso's settings.\n",
        ),
    ] {
        let shown = ran(Action::Status, How::Plain, [status(row)], None).await;
        assert_eq!(shown.out.split_inclusive('\n').next(), Some(line));
        assert_eq!(shown.code, 0);
    }

    let switch = "Claude Code is switched off, so no chat can run in it. Switch it on in Alfonso's settings, under Third-Party Harnesses.\n";
    for answers in [
        vec![reply(off(ready("thalamus")))],
        vec![
            reply(off(loading(0))),
            status(off(loading(210_000_000))),
            status(off(ready("thalamus"))),
        ],
    ] {
        let installed = ran(INSTALL_CLAUDE, How::Plain, answers, None).await;
        assert_eq!(installed.code, 0, "{}", installed.err);
        assert!(installed.out.ends_with(switch), "{}", installed.out);
    }
    let on = ran(INSTALL_CLAUDE, How::Plain, [reply(ready("person"))], None).await;
    assert_eq!(on.out, "Claude Code 2.1.358 is already installed.\n");
}
