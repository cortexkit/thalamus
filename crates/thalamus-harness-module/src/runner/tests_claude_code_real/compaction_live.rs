//! A live proof, on a real Claude model, of what the stand-in model can't show of Claude
//! Code compaction: Anthropic accepts a request that starts with a view's inserted summary
//! head (two user messages) in front of Claude Code's own first message, and signed
//! thinking survives a view that lands in the middle of a tool loop, the view saying
//! `new_signed: "strip"` for the signed thinking its edits invalidate.
//!
//! One session of real Claude Code 2.1.326 on `claude-haiku-5-5` (adaptive thinking, as
//! Claude Code asks for it), through the module's gateway in pass-through mode
//! (`claude_code::gateway`'s `pass_through.rs`, built only with `test-support`): each
//! request goes out with the credential Claude Code's own sign-in sent, after the
//! gateway's own rendering and outbound checks. A first turn, then a turn that calls the
//! plan's `echo` tool four times; the second call is held while the stand-in compaction
//! provider hands over a view (two summary messages at the start, a cut through the first
//! turn, the first loop reply's text dropped, `new_signed: "strip"` anchored at the loop's
//! prompt), which the runner applies at the loop's third request. Then the marker, and one
//! more turn. About seven model requests: one for the first turn, five for the loop, one
//! after the marker.
//!
//! It runs only when asked to: `THALAMUS_CC_LIVE=1` sends to Anthropic, and
//! `THALAMUS_TEST_CLAUDE_CODE_UPSTREAM=standin` (or a `host:port` serving the Messages API
//! over plain HTTP) sends to the rig's stand-in model instead, proving everything but the
//! live request path. See `proof.rs` for how Claude Code is signed in.
//!
//! What it writes (`session.entries` pages after the view's cut, and a summary with the
//! request count) goes to `THALAMUS_CC_LIVE_OUT` or a folder under the test's scratch
//! folder, named on exit. The pages hold only entries after the cut, so never the first
//! user message, where Claude Code puts the account's email address. Before writing, every
//! string is scanned for an email address, a home or temporary folder and the machine's
//! user name; a match writes nothing and fails the test, naming where it was found.

#[cfg(feature = "test-support")]
mod proof;

/// The live proof (this module's doc). Built without `test-support` it can only say so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs THALAMUS_CC_LIVE=1 (a real Claude model on Claude Code's own sign-in) or THALAMUS_TEST_CLAUDE_CODE_UPSTREAM=standin, Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN, python3 and --features test-support"]
async fn real_claude_code_renders_a_view_mid_tool_loop_on_a_live_model() {
    #[cfg(feature = "test-support")]
    proof::run().await;
    #[cfg(not(feature = "test-support"))]
    panic!("build with --features test-support: the test needs the gateway's pass-through mode");
}

/// Folders a written page must never name: a macOS or Linux home folder, a macOS
/// temporary or private folder, each as a path and as Claude Code names a project's
/// folder after its path (each `/` made `-`).
const MACHINE_FOLDERS: [&str; 8] = [
    "/Users/",
    "/home/",
    "/var/folders",
    "/private/",
    "-Users-",
    "-home-",
    "-var-folders-",
    "-private-",
];

/// Where in `value` a written file would hold something private, and what: the JSON
/// pointer of the first string (or member name) holding an email address, one of
/// [`MACHINE_FOLDERS`], or `user` (the machine's user name, in any case). The private text
/// itself is never part of the answer, so a failure can print it.
fn private_at(value: &serde_json::Value, user: Option<&str>) -> Option<(String, String)> {
    use serde_json::Value;
    let found = |text: &str| -> Option<String> {
        if super::pages::email(text).is_some() {
            return Some("an email address".to_owned());
        }
        if let Some(folder) = MACHINE_FOLDERS
            .iter()
            .find(|folder| text.contains(**folder))
        {
            return Some(format!("the folder {folder:?}"));
        }
        user.filter(|user| !user.is_empty())
            .filter(|user| text.to_lowercase().contains(&user.to_lowercase()))
            .map(|_| "the machine's user name".to_owned())
    };
    let escape = |key: &str| key.replace('~', "~0").replace('/', "~1");
    match value {
        Value::String(text) => found(text).map(|what| (String::new(), what)),
        Value::Array(items) => items.iter().enumerate().find_map(|(at, item)| {
            private_at(item, user).map(|(pointer, what)| (format!("/{at}{pointer}"), what))
        }),
        Value::Object(members) => members.iter().find_map(|(key, member)| {
            if let Some(what) = found(key) {
                return Some((String::new(), format!("{what} in a member name")));
            }
            private_at(member, user)
                .map(|(pointer, what)| (format!("/{}{pointer}", escape(key)), what))
        }),
        _ => None,
    }
}

/// The scan names the place of each kind of private text it must refuse, without the text,
/// and passes what a page of the proof holds.
#[test]
fn the_live_pages_scan_names_where_it_found_private_text() {
    use serde_json::json;
    let page = |text: &str| json!({"entries": [{"parts": [{"kind": "text", "text": text}]}]});
    for (text, what) in [
        ("write to someone.else@example.org", "an email address"),
        ("cwd /Users/someone/x", "the folder \"/Users/\""),
        ("in /home/runner", "the folder \"/home/\""),
        ("/var/folders/ab/T/x", "the folder \"/var/folders\""),
        ("/private/tmp/x", "the folder \"/private/\""),
        ("projects/-Users-someone-x", "the folder \"-Users-\""),
        ("signed by SomeOne", "the machine's user name"),
    ] {
        assert_eq!(
            private_at(&page(text), Some("someone")),
            Some(("/entries/0/parts/0/text".to_owned(), what.to_owned())),
            "{text}"
        );
    }
    assert_eq!(
        private_at(&json!({"a/b": {"x@example.org": 1}}), None),
        Some((
            "/a~1b".to_owned(),
            "an email address in a member name".to_owned()
        ))
    );
    for fine in [
        "Step 1. I will call echo.",
        "@anthropic-ai/claude-code",
        "x@localhost",
        "LOOP DONE",
    ] {
        assert_eq!(private_at(&page(fine), Some("someone")), None, "{fine}");
    }
    assert_eq!(private_at(&page("someone"), None), None);
    assert_eq!(private_at(&page("anything"), Some("")), None);
}
