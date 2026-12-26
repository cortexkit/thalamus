use super::*;
use serde_json::json;

const FOLDER: &str = "/data/claude-code/sessions/1da62e06-4e27-4c6c-a368-5ed251f114af";

/// Where Claude Code 2.1.318 saves the `n`-th image of the session in [`FOLDER`].
fn saved(n: u32) -> String {
    format!(
        "{FOLDER}/tmp/claude-999/-work-project/1da62e06-4e27-4c6c-a368-5ed251f114af/images/{n}.png"
    )
}

fn notes() -> Notes {
    Notes::new(Path::new(FOLDER))
}

/// The three forms, as Claude Code's own function writes them for `path`.
fn plain(path: &str) -> String {
    format!("[Image: source: {path}]")
}
fn shrunk(path: &str) -> String {
    format!("[Image: source: {path}, original 4032x3024, displayed at 1568x1176. Multiply coordinates by 2.57 to map to original image.]")
}
fn sizeless(path: &str) -> String {
    format!("[Image source: {path}]")
}

const KEPT: &str = "[Image: original 4032x3024, displayed at 1568x1176. Multiply coordinates by 2.57 to map to original image.]";

fn image() -> Value {
    json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}})
}
fn document() -> Value {
    json!({"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": "JVBERi0x"}})
}
fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

/// `message` after [`Notes::strip_message`], and whether it changed.
fn stripped(mut message: Value) -> (Value, bool) {
    let changed = notes().strip_message(&mut message);
    (message, changed)
}

/// The constants are Claude Code's wording, and the size sentence rebuilt from a shrunk
/// image's note is exactly the note Claude Code writes without a path.
#[test]
fn the_forms_are_claude_codes_own_wording() {
    assert_eq!(SOURCE, "[Image: source: ");
    assert_eq!(SOURCE_UNSIZED, "[Image source: ");
    assert_eq!(
        fill(RESIZED, &["4032", "3024", "1568", "1176", "2.57"]),
        KEPT
    );
    assert_eq!(SINCE, 1);
}

/// Each of the three forms naming a copy in the session's folder, after the message's
/// files: the first and third go, and the shrunk image's note keeps its size sentence.
#[test]
fn each_form_after_the_files_is_taken_out() {
    let message = json!({"role": "user", "content": [
        text("Look at these."),
        image(),
        image(),
        image(),
        document(),
        text(&plain(&saved(1))),
        text(&shrunk(&saved(2))),
        text(&sizeless(&saved(3))),
    ]});
    let (message, changed) = stripped(message);
    assert!(changed);
    assert_eq!(
        message,
        json!({"role": "user", "content": [
            text("Look at these."), image(), image(), image(), document(), text(KEPT),
        ]})
    );
    // A send of a photo alone: the photo and nothing else.
    let (alone, changed) =
        stripped(json!({"role": "user", "content": [image(), text(&plain(&saved(1)))]}));
    assert!(changed);
    assert_eq!(alone, json!({"role": "user", "content": [image()]}));
}

/// The person's own text stays, even when it is a note's text word for word: it comes
/// before the files it was sent with, never among the notes after them.
#[test]
fn the_persons_own_identical_text_stays() {
    for typed in [plain(&saved(1)), shrunk(&saved(1)), sizeless(&saved(1))] {
        let message = json!({"role": "user", "content": [
            text(&typed), image(), text(&plain(&saved(1))),
        ]});
        let (message, _) = stripped(message);
        assert_eq!(
            message,
            json!({"role": "user", "content": [text(&typed), image()]}),
            "{typed}"
        );
        // Sent alone, with no file, it is the person's text and stays.
        let alone = json!({"role": "user", "content": typed});
        assert_eq!(stripped(alone.clone()), (alone, false));
        let alone = json!({"role": "user", "content": [text(&typed)]});
        assert_eq!(stripped(alone.clone()), (alone, false));
    }
}

/// A note naming anything outside the session's own folder stays: another session's
/// folder, a folder whose name merely starts the same, a path stepping out with `..`, and
/// a relative path.
#[test]
fn a_path_outside_the_sessions_folder_stays() {
    for path in [
        "/data/claude-code/sessions/other/tmp/images/1.png".to_owned(),
        format!("{FOLDER}x/tmp/images/1.png"),
        format!("{FOLDER}/../other/tmp/images/1.png"),
        format!("{FOLDER}/tmp/./images/1.png"),
        format!("{FOLDER}//tmp/images/1.png"),
        format!("{FOLDER}/"),
        FOLDER.to_owned(),
        "tmp/images/1.png".to_owned(),
        "/tmp/images/1.png".to_owned(),
    ] {
        for note in [plain(&path), shrunk(&path), sizeless(&path)] {
            let message = json!({"role": "user", "content": [image(), text(&note)]});
            assert_eq!(stripped(message.clone()), (message, false), "{note}");
        }
    }
}

/// With no image before it, a note's text stays: in a message with no file, after only a
/// document (Claude Code writes notes for images alone), and after some other block.
#[test]
fn without_an_image_before_it_a_note_stays() {
    let note = text(&plain(&saved(1)));
    for content in [
        json!([note]),
        json!([text("hi"), note]),
        json!([document(), note]),
        json!([image(), text("hi"), note]),
        json!([image(), {"type": "tool_result", "tool_use_id": "t", "content": "r"}, note]),
    ] {
        let message = json!({"role": "user", "content": content});
        assert_eq!(stripped(message.clone()), (message, false), "{content}");
    }
}

/// Only as many notes as the run of files has images are taken; a further one stays.
/// Each run of files counts its own notes, as when Claude Code merged two prompts' rows.
#[test]
fn no_more_notes_than_images_are_taken() {
    let message = json!({"role": "user", "content": [
        image(), text(&plain(&saved(1))), text(&plain(&saved(2))),
    ]});
    let (message, _) = stripped(message);
    assert_eq!(
        message,
        json!({"role": "user", "content": [image(), text(&plain(&saved(2)))]})
    );
    let merged = json!({"role": "user", "content": [
        text("first"), image(), text(&plain(&saved(1))),
        text("second"), image(), image(), text(&plain(&saved(2))), text(&sizeless(&saved(3))),
    ]});
    let (merged, _) = stripped(merged);
    assert_eq!(
        merged,
        json!({"role": "user", "content": [text("first"), image(), text("second"), image(), image()]})
    );
}

/// Only the exact forms are taken: a text block with another member, a near miss of each
/// form's wording, sizes that aren't whole numbers or a scale without two decimals, a
/// shrunk image's note whose sizes say it wasn't shrunk, and a note in a message that
/// isn't the person's.
#[test]
fn only_the_exact_forms_are_taken() {
    let path = saved(1);
    let mut near = vec![
        format!("[Image: source: {path}] "),
        format!(" [Image: source: {path}]"),
        format!("[Image: source: {path}"),
        format!("[Image: source:{path}]"),
        format!("[image: source: {path}]"),
        format!("[Image source: {path}"),
        format!("[Image: source: {path}\n]"),
        format!("[Image: source: {path}, original 4032x3024, displayed at 1568x1176. Multiply coordinates by 2.57 to map to original image.] "),
        format!("[Image: source: {path}, original 4032x3024, displayed at 1568x1176. Multiply coordinates by 2.5 to map to original image.]"),
        format!("[Image: source: {path}, original 4032x3024, displayed at 1568x1176. Multiply coordinates by 02.57 to map to original image.]"),
        format!("[Image: source: {path}, original 4032x03024, displayed at 1568x1176. Multiply coordinates by 2.57 to map to original image.]"),
        format!("[Image: source: {path}, original 4032.5x3024, displayed at 1568x1176. Multiply coordinates by 2.57 to map to original image.]"),
        format!("[Image: source: {path}, original 1568x1176, displayed at 1568x1176. Multiply coordinates by 1.00 to map to original image.]"),
        format!("[Image: source: {path}, original 4032x3024, shown at 1568x1176. Multiply coordinates by 2.57 to map to original image.]"),
        KEPT.to_owned(),
    ];
    near.push(format!("{}x", plain(&path)));
    for note in &near {
        let message = json!({"role": "user", "content": [image(), text(note)]});
        assert_eq!(stripped(message.clone()), (message, false), "{note}");
    }
    for block in [
        json!({"type": "text", "text": plain(&path), "citations": []}),
        json!({"type": "text", "text": [plain(&path)]}),
    ] {
        let message = json!({"role": "user", "content": [image(), block]});
        assert_eq!(stripped(message.clone()), (message, false));
    }
    for role in ["assistant", "system"] {
        let message = json!({"role": role, "content": [image(), text(&plain(&path))]});
        assert_eq!(stripped(message.clone()), (message, false), "{role}");
    }
}

/// A note carrying the request's cache marker passes it to the nearest block kept before
/// it, unless that block already has one; a kept shrunk image's note keeps its own.
#[test]
fn a_notes_cache_marker_moves_to_the_block_before_it() {
    let marker = json!({"type": "ephemeral"});
    let mut last = text(&plain(&saved(2)));
    last["cache_control"] = marker.clone();
    let message = json!({"role": "user", "content": [
        text("Look."), image(), image(), text(&sizeless(&saved(1))), last,
    ]});
    let (message, _) = stripped(message);
    let mut marked = image();
    marked["cache_control"] = marker.clone();
    assert_eq!(
        message,
        json!({"role": "user", "content": [text("Look."), image(), marked]})
    );
    let mut kept = text(&shrunk(&saved(1)));
    kept["cache_control"] = marker.clone();
    let (message, _) = stripped(json!({"role": "user", "content": [image(), kept]}));
    let mut expected = text(KEPT);
    expected["cache_control"] = marker;
    assert_eq!(
        message,
        json!({"role": "user", "content": [image(), expected]})
    );
}

/// A note's path is taken in the folder's canonical form too, as one that resolves a link
/// in the folder's path would write it.
#[test]
fn the_folders_canonical_form_is_its_own_folder_too() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    std::fs::create_dir_all(&real).unwrap();
    let linked = dir.path().join("linked");
    crate::tests::symlink_dir(&real, &linked).unwrap();
    let notes = Notes::new(&linked);
    let canonical = std::fs::canonicalize(&real).unwrap();
    for folder in [&linked, &canonical] {
        let note = plain(&format!("{}/tmp/images/1.png", folder.display()));
        assert_eq!(notes.change(&note), Some(Change::Remove), "{note}");
    }
}

/// A chat that was moved here, or that comes from another computer's backup, still holds the
/// notes with the paths of that computer.
#[test]
fn a_note_of_the_computer_the_chat_came_from_is_taken_out_too() {
    let id = "1da62e06-4e27-4c6c-a368-5ed251f114af";
    let there = |data: &str, id: &str, by: &str| {
        [
            data,
            "claude-code",
            "sessions",
            id,
            "tmp",
            "claude-1",
            "-p",
            id,
            "images",
            "1.png",
        ]
        .join(by)
    };
    for (path, taken) in [
        (
            there("/home/old/.local/share/cortexkit/thalamus-harness", id, "/"),
            true,
        ),
        (
            there("C:\\Users\\old\\cortexkit\\thalamus-harness", id, "\\"),
            true,
        ),
        (
            there("/home/old/thalamus-harness", "another-chat", "/"),
            false,
        ),
        (there("home/old/thalamus-harness", id, "/"), false),
        (
            format!("/home/old/claude-code/sessions/{id}/../x/1.png"),
            false,
        ),
        (format!("/home/old/claude-code/sessions/{id}"), false),
        (format!("/home/old/sessions/{id}/tmp/1.png"), false),
    ] {
        assert_eq!(
            notes().change(&plain(&path)),
            taken.then_some(Change::Remove),
            "{path}"
        );
        assert_eq!(
            notes().change(&shrunk(&path)),
            taken.then(|| Change::Text(KEPT.to_owned())),
            "{path}"
        );
    }
    // A folder that isn't where the host keeps them has no name that counts elsewhere.
    let own = Notes::new(Path::new("/work/claude-code/x/one"));
    assert_eq!(own.change(&plain("/b/claude-code/x/one/tmp/1.png")), None);
}

/// The rule applies from host-text rules version [`SINCE`] on, and only to a session file
/// where Claude Code keeps one in a session's private folder; its folder is that
/// session's.
#[test]
fn the_rule_follows_the_sessions_recorded_version() {
    let file = Path::new(FOLDER)
        .join("config/projects/-work-project/1da62e06-4e27-4c6c-a368-5ed251f114af.jsonl");
    assert_eq!(Notes::for_session(&file, 0), None);
    let notes = Notes::for_session(&file, 1).expect("version 1 takes notes out");
    assert_eq!(notes.change(&plain(&saved(1))), Some(Change::Remove));
    assert!(Notes::for_session(&file, 2).is_some());
    assert_eq!(Notes::for_session(Path::new("/tmp/session.jsonl"), 1), None);
}

/// From host-text rules [`IN_TOOL_RESULTS_SINCE`] on, the notes Claude Code writes inside
/// a tool's result, after its images, go the same way: whole, or keeping a shrunk image's
/// size sentence. A session recorded with version 1 keeps them there, and a note-like text
/// of the tool's own, not after an image, always stays.
#[test]
fn notes_in_a_tool_result_go_from_version_2_on() {
    let file = Path::new(FOLDER)
        .join("config/projects/-work-project/1da62e06-4e27-4c6c-a368-5ed251f114af.jsonl");
    let message = json!({"role": "user", "content": [
        {"type": "tool_result", "tool_use_id": "toolu_1", "content": [
            text("before-media"), image(), text(&plain(&saved(1))), text("after-media")]},
        {"type": "tool_result", "tool_use_id": "toolu_2", "content": [
            text(&plain(&saved(9))), image(), text(&shrunk(&saved(2)))]},
    ]});
    let mut kept = message.clone();
    let older = Notes::for_session(&file, 1).unwrap();
    assert!(!older.takes_tool_results());
    assert!(!older.strip_message(&mut kept));
    assert_eq!(kept, message);
    let newer = Notes::for_session(&file, IN_TOOL_RESULTS_SINCE).unwrap();
    assert!(newer.takes_tool_results());
    let mut stripped = message.clone();
    assert!(newer.strip_message(&mut stripped));
    assert_eq!(
        stripped,
        json!({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "toolu_1", "content": [
                text("before-media"), image(), text("after-media")]},
            {"type": "tool_result", "tool_use_id": "toolu_2", "content": [
                text(&plain(&saved(9))), image(), text(KEPT)]},
        ]})
    );
    assert!(
        !notes().takes_tool_results(),
        "a rule for user messages alone"
    );
}
