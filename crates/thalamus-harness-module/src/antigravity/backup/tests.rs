use super::*;
use crate::antigravity::layouts::tests as layouts;
use std::fs;

/// A chat under `data` with one recorded step, its agent file and the source that names it.
/// The program that wrote it is gone, as on another computer.
fn recorded(data: &Path, start: &str) -> Source {
    let program = data.join("agy");
    fs::write(&program, layouts::image("")).unwrap();
    let file = layouts::chat(data);
    let folder = history::chat_folder(&file).unwrap();
    let (sha256, _) = descriptor::load(
        &program,
        "1.7.0",
        descriptor::Releases::Any,
        &Layouts::beside(&file).unwrap(),
    )
    .unwrap();
    fs::remove_file(&program).unwrap();
    process::write_start_text(folder, folder_id(folder).unwrap(), start).unwrap();
    Source::Journal {
        native: file.file_stem().unwrap().to_str().unwrap().into(),
        file,
        program: Program {
            executable: program,
            version: "1.7.0".into(),
            sha256,
        },
    }
}

fn parts(source: &Source) -> (PathBuf, Uuid) {
    let Source::Journal { file, native, .. } = source else {
        unreachable!()
    };
    (
        history::chat_folder(file).unwrap().to_owned(),
        native.parse().unwrap(),
    )
}

/// Two rows of the agent that differ only in the order of a map's entries are the same. The
/// order of any other repeated member has a meaning, and bytes that aren't described as a
/// message can be anything.
#[test]
fn antigravity_only_the_order_of_a_maps_entries_is_ignored() {
    let entry = json!({"key":{"number":1}, "value":{"number":2, "message":".a.Row"}});
    let decoder: Decoder = serde_json::from_value(json!({
        ".a.Row": {
            "tool_names": {"number":1, "message":".a.Row.ToolNamesEntry"},
            "numbers": {"number":2},
            "opaque": {"number":3},
            "pairs": {"number":4, "message":".a.Pair"},
            "undescribed": {"number":5, "message":".a.Unknown"},
        },
        ".a.Row.ToolNamesEntry": entry.clone(),
        // It looks like the entry of a map, but isn't one of the member that holds it.
        ".a.Pair": entry,
    }))
    .unwrap();
    let field = |number: u32, value: &[u8]| {
        let mut out = Vec::new();
        crate::antigravity::steps::key(&mut out, number, 2);
        crate::antigravity::steps::varint(&mut out, value.len() as u64);
        out.extend_from_slice(value);
        out
    };
    let pair = |key: &[u8], value: &[u8]| [field(1, key), field(2, value)].concat();
    let same = |a: &[u8], b: &[u8]| {
        let ordered = |row| decoder.with_ordered_maps(".a.Row", row).unwrap();
        ordered(a) == ordered(b)
    };
    let twice = |a: &[u8], b: &[u8]| ([a, b].concat(), [b, a].concat());

    let numbers = twice(&[0x10, 0x01], &[0x10, 0x02]);
    let (one, two) = (
        field(1, &pair(b"a", &numbers.0)),
        field(1, &pair(b"b", b"")),
    );
    let maps = twice(&one, &two);
    assert!(same(&maps.0, &maps.1));
    // Also in a map's value, and with other members between the entries.
    let inner = |map: &[u8]| field(1, &pair(b"c", map));
    assert!(same(&inner(&maps.0), &inner(&maps.1)));
    let between = |a: &[u8], b: &[u8]| [a, &[0x10, 0x01], b].concat();
    assert!(same(&between(&one, &two), &between(&two, &one)));

    assert!(!same(&numbers.0, &numbers.1), "a repeated number");
    let changed = field(1, &pair(b"a", &numbers.1));
    assert!(!same(&one, &changed), "a repeated number in a map's value");
    for bytes in [&numbers, &maps] {
        assert!(!same(&field(3, &bytes.0), &field(3, &bytes.1)), "opaque");
        assert!(
            !same(&field(5, &bytes.0), &field(5, &bytes.1)),
            "a message that isn't described"
        );
    }
    let pairs = twice(&field(4, &pair(b"a", b"")), &field(4, &pair(b"b", b"")));
    assert!(!same(&pairs.0, &pairs.1), "repeated messages");
}

/// The stream gets the text the chat started with. Once that is gone it stops by name: the
/// text of the plan in effect in its place would restore a chat that sends its old text.
#[test]
fn antigravity_a_chat_without_its_start_text_is_not_streamed() {
    let data = crate::tests::module_data_dir();
    let source = recorded(data.path(), "The first plan.\n\n---\nstill the plan");
    let rules = Rules::open(&source).unwrap();
    let facts = rules.facts().unwrap();
    assert_eq!(facts[START_TEXT], "The first plan.\n\n---\nstill the plan");
    let (folder, native) = parts(&source);
    assert_eq!(facts[CONVERSATION], native.to_string());
    let sha256 = &rules.program.sha256;
    let layout = facts[LAYOUTS][sha256].as_str().unwrap();
    // Another computer takes the layout only as it was sent.
    let there = Layouts::new(&data.path().join("there"));
    there
        .take(sha256, &layout.replacen("\"number\":1", "\"number\":2", 1))
        .unwrap_err();
    assert!(there.read(sha256).is_none());
    there.take(sha256, layout).unwrap();
    assert!(there.read(sha256).is_some());

    let agents = process::home(&folder).join(".gemini/config/agents");
    fs::remove_dir_all(agents).unwrap();
    assert!(matches!(
        rules.facts(),
        Err(NoFacts::Missing {
            code: NO_START_TEXT,
            ..
        })
    ));
}

/// Only `media_<k>.<type>` files of exactly the step's own folder are its pictures, and no
/// link is followed to one.
#[cfg(unix)]
#[test]
fn antigravity_a_steps_pictures_are_the_media_files_of_its_own_folder() {
    let data = crate::tests::module_data_dir();
    let folder = data.path().join("chat");
    let native = Uuid::new_v4();
    let steps = process::home(&folder)
        .join(BRAIN)
        .join(native.to_string())
        .join(STEP_FOLDERS);
    fs::create_dir_all(steps.join("7/media_9.png")).unwrap();
    fs::create_dir_all(steps.join("8")).unwrap();
    for name in [
        "media_0.png",
        "media_1.jpg",
        "output.txt",
        "media_x.png",
        "media_2",
        "media_3.p-g",
    ] {
        fs::write(steps.join("7").join(name), name).unwrap();
    }
    fs::write(steps.join("8/media_0.png"), "another step's").unwrap();
    let secret = data.path().join("secret.png");
    fs::write(&secret, "secret").unwrap();
    std::os::unix::fs::symlink(&secret, steps.join("7/media_4.png")).unwrap();
    std::os::unix::fs::symlink(steps.join("7"), steps.join("9")).unwrap();
    let of = |conversation: Uuid, step: &str| -> Vec<(String, String)> {
        let uri = format!(
            "file:///elsewhere/brain/{conversation}/.system_generated/steps/{step}/output.txt"
        );
        step_files(&folder, native, &uri)
            .unwrap()
            .into_iter()
            .map(|file| (file.name, file.mime))
            .collect()
    };
    assert_eq!(
        of(native, "7"),
        [
            ("steps/7/media_0.png".into(), "image/png".into()),
            ("steps/7/media_1.jpg".into(), "image/jpeg".into())
        ]
    );
    for step in ["9", "10", "..", "7/..", ""] {
        assert_eq!(of(native, step), [], "{step}");
    }
    assert_eq!(of(Uuid::new_v4(), "7"), []);
    // A folder that is there and can't be read isn't one without pictures. (Root reads it.)
    use std::os::unix::fs::PermissionsExt;
    let mode = |mode| fs::set_permissions(steps.join("7"), fs::Permissions::from_mode(mode));
    mode(0).unwrap();
    let uri = format!("file:///x/brain/{native}/.system_generated/steps/7/output.txt");
    let unread = step_files(&folder, native, &uri).map(|found| found.len());
    mode(0o700).unwrap();
    if rustix::process::geteuid().is_root() {
        assert_eq!(unread.unwrap(), 2);
    } else {
        let error = unread.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    }
    // A folder on the way that is a link leads nowhere either.
    let brain = process::home(&folder).join(BRAIN);
    fs::rename(&brain, data.path().join("brain")).unwrap();
    std::os::unix::fs::symlink(data.path().join("brain"), &brain).unwrap();
    assert_eq!(of(native, "7"), []);
}

/// The releases a move takes are the ones this build knows the steps of.
#[test]
fn antigravity_moves_name_the_releases_this_build_knows() {
    use crate::agent_data::receive::{read_formats, Kind, ANTIGRAVITY_MOVE_VERSIONS};
    for version in ANTIGRAVITY_MOVE_VERSIONS {
        assert!(crate::antigravity::supports_version(version), "{version}");
    }
    assert_eq!(
        ANTIGRAVITY_MOVE_VERSIONS.last(),
        Some(&crate::antigravity::PINNED_VERSION)
    );
    assert_eq!(
        read_formats(Kind::Antigravity, "1.5.32"),
        ["antigravity/1.5.32/1", "antigravity/1.5.29/1"]
    );
    // A release that this build doesn't know reads its own chats and the known ones.
    assert_eq!(read_formats(Kind::Antigravity, "1.10.0").len(), 4);
    assert_eq!(
        read_formats(Kind::Antigravity, "nightly"),
        ["antigravity/nightly/1"]
    );
}

/// The runner's index has two kinds of names for steps. A name that carries the id of another
/// conversation is not a step of the conversation asked about.
#[test]
fn antigravity_a_message_names_only_a_step_of_its_own_conversation() {
    let dir = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let config = crate::antigravity::Config {
        executable: "/gone".into(),
        version: "1.6.1".into(),
        gateway: true,
    };
    let host = AntigravityHost::new(ledger, config, dir.path());
    let native = "a0d2ad85-1f3b-4c5d-8e9f-001122334455";
    for (mid, key) in [
        ("step-7", Some(Key::Number(7))),
        ("step-a0d2ad85-7", Some(Key::Number(7))),
        ("step-b0d2ad85-7", None),
        ("step-07", None),
        ("msg-7", None),
    ] {
        assert_eq!(host.step(native, mid), key, "{mid}");
    }
}

/// The newest model request goes out without the request's text, whatever else the row
/// holds, and the short row that the agent leaves of it is sent as it is.
#[test]
fn antigravity_the_newest_request_goes_out_as_the_agent_leaves_it() {
    let member = |name: &str, number: u32, kind: Option<&str>| {
        (name.to_owned(), json!({"number": number, "message": kind}))
    };
    let chat = ".exa.cortex_pb.ChatModelMetadata";
    let start = ".exa.cortex_pb.ChatStartMetadata";
    let window = ".exa.cortex_pb.ContextWindowMetadata";
    let decoder: Decoder = serde_json::from_value(json!({
        REQUEST: Map::from_iter([
            member("chat_model", 1, Some(chat)),
            member("step_indices", 2, None),
            member("planner_config", 3, None),
            member("execution_id", 4, None),
        ]),
        chat: Map::from_iter([
            member("system_prompt", 1, None),
            member("message_prompts", 2, None),
            member("usage", 4, None),
            member("tools", 8, None),
            member("chat_start_metadata", 9, Some(start)),
            member("message_metadata", 10, None),
            member("prompt_sections", 16, None),
        ]),
        start: Map::from_iter([
            member("start_step_index", 1, None),
            member("context_window_metadata", 10, Some(window)),
        ]),
        window: Map::from_iter([
            member("estimated_tokens_used", 1, None),
            member("token_breakdown", 3, None),
        ]),
    }))
    .unwrap();
    let field = |number: u32, value: &[u8]| {
        let mut out = Vec::new();
        crate::antigravity::steps::key(&mut out, number, 2);
        crate::antigravity::steps::varint(&mut out, value.len() as u64);
        out.extend_from_slice(value);
        out
    };
    // Member 1 with the number 300, which takes two bytes.
    let index = [0x08, 0xac, 0x02];
    let words = "a message of the chat ".repeat(20);
    let text = words.as_bytes();
    let whole = [
        field(2, b"7"),
        field(3, text),
        field(4, b"execution"),
        field(
            1,
            &[
                field(1, text),
                field(2, text),
                field(2, text),
                field(4, b"usage"),
                field(8, text),
                field(
                    9,
                    &[
                        index.to_vec(),
                        field(10, &[index.to_vec(), field(3, text)].concat()),
                    ]
                    .concat(),
                ),
                field(10, text),
                field(16, text),
                // A member that a later release adds.
                field(99, b"later"),
            ]
            .concat(),
        ),
    ]
    .concat();
    let short = [
        field(2, b"7"),
        field(4, b"execution"),
        field(
            1,
            &[
                field(4, b"usage"),
                field(9, &[index.to_vec(), field(10, &index)].concat()),
                field(99, b"later"),
            ]
            .concat(),
        ),
    ]
    .concat();
    let sent = |row: &[u8]| decoder.without(REQUEST, row, &ONLY_IN_THE_NEWEST);
    assert_eq!(sent(&whole), Some(short.clone()));
    assert_eq!(sent(&short), Some(short));
    // A row that can't be read, or a release without these names, is left as it is.
    assert_eq!(sent(&whole[..whole.len() - 1]), None);
    let other: Decoder = serde_json::from_value(json!({})).unwrap();
    assert_eq!(other.without(REQUEST, &whole, &ONLY_IN_THE_NEWEST), None);
}
