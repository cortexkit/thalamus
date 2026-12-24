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
