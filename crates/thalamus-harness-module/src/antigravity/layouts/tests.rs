use super::*;
use crate::antigravity::descriptor::Releases;
use crate::antigravity::history;
use crate::neutral::antigravity::StepNames;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::Value;
use std::fs;

fn recorded_step() -> Value {
    serde_json::from_str(include_str!("../history/agent-1.6.1-thinking-step.json")).unwrap()
}

fn decoded(value: &Value) -> Vec<u8> {
    STANDARD.decode(value.as_str().unwrap()).unwrap()
}

/// A file that starts with `program` and describes its steps as an Antigravity does. No two
/// are the same, since what is loaded is remembered by the file's hash.
pub(crate) fn image(program: &str) -> Vec<u8> {
    let mut bytes = format!("{program}\n# {}\n", uuid::Uuid::new_v4()).into_bytes();
    for descriptor in recorded_step()["descriptors"].as_array().unwrap() {
        bytes.push(0);
        bytes.extend(decoded(descriptor));
    }
    bytes
}

/// The step database of a chat under `data`, holding one step of Antigravity 1.6.1.
pub(crate) fn chat(data: &Path) -> PathBuf {
    let id = uuid::Uuid::new_v4();
    let folder = data.join(crate::antigravity::HARNESS).join(id.to_string());
    let file = history::path(&crate::antigravity::process::home(&folder), id);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    let step = recorded_step();
    let db = rusqlite::Connection::open(&file).unwrap();
    db.execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB)")
        .unwrap();
    db.execute(
        "INSERT INTO steps VALUES (?1, ?2)",
        rusqlite::params![step["index"].as_i64(), decoded(&step["payload"])],
    )
    .unwrap();
    file
}

/// The step of [`chat`], read by a module that has loaded no program yet.
fn read_again(file: &Path, program: &Path, version: &str, sha256: &str) -> Result<Value, String> {
    descriptor::forget(sha256);
    let step = history::mid(recorded_step()["index"].as_i64().unwrap());
    let reader = history::reader(file, program, version, sha256, StepNames::plain())?;
    Ok(reader.messages(&[&step])?.remove(&step).unwrap())
}

pub(crate) fn assert_reads_as_after_a_restart(
    file: &Path,
    program: &Path,
    version: &str,
    sha256: &str,
) {
    let body = read_again(file, program, version, sha256).unwrap();
    assert_eq!(body["parts"][0]["text"], "I will echo the third text.");
    assert_eq!(
        crate::runner::store::harness_content::entry_digest(&body),
        recorded_step()["digest"].as_str().unwrap()
    );
}

struct Chat {
    data: tempfile::TempDir,
    file: PathBuf,
    program: PathBuf,
    sha256: String,
}

impl Chat {
    /// A chat whose program was loaded once and then forgotten, as by a module restart.
    fn new() -> Self {
        let data = crate::tests::module_data_dir();
        let program = data.path().join("agy");
        fs::write(&program, image("")).unwrap();
        let file = chat(data.path());
        let layouts = Layouts::beside(&file).unwrap();
        let (sha256, _) = descriptor::load(&program, "1.7.0", Releases::Any, &layouts).unwrap();
        descriptor::forget(&sha256);
        Self {
            data,
            file,
            program,
            sha256,
        }
    }

    fn saved(&self) -> PathBuf {
        let folder = self.data.path().join("antigravity/step-layouts");
        folder.join(format!("{}.json", self.sha256))
    }

    fn read(&self) -> Result<Value, String> {
        read_again(&self.file, &self.program, "1.7.0", &self.sha256)
    }

    fn assert_reads(&self) {
        assert_reads_as_after_a_restart(&self.file, &self.program, "1.7.0", &self.sha256);
    }
}

#[test]
fn antigravity_a_chat_is_read_without_the_program_that_wrote_it() {
    let chat = Chat::new();
    fs::remove_file(&chat.program).unwrap();
    chat.assert_reads();
    // An update writes another program to the same place.
    fs::write(&chat.program, image("")).unwrap();
    chat.assert_reads();

    fs::remove_file(chat.saved()).unwrap();
    assert_eq!(
        chat.read().unwrap_err(),
        "Antigravity 1.7.0, which wrote this chat, is no longer installed"
    );
}

/// A layout with one changed field number would still parse, and show other words.
#[test]
fn antigravity_a_damaged_layout_is_not_trusted_and_is_written_again() {
    let chat = Chat::new();
    let intact = fs::read_to_string(chat.saved()).unwrap();
    let moved = fs::read(&chat.program).unwrap();
    fs::remove_file(&chat.program).unwrap();
    let field = intact.find("\"number\":").unwrap() + "\"number\":".len();
    let digit = if intact.as_bytes()[field] == b'9' {
        "8"
    } else {
        "9"
    };
    let mut changed = intact.clone();
    changed.replace_range(field..=field, digit);
    let other = intact.replace(&chat.sha256, &"0".repeat(64));
    let newer = intact.replacen("\"format\":1", "\"format\":2", 1);
    for damaged in [
        changed.as_str(),
        other.as_str(),
        newer.as_str(),
        &intact[..intact.len() / 2],
        "",
    ] {
        assert_ne!(damaged, intact);
        fs::write(chat.saved(), damaged).unwrap();
        chat.read().unwrap_err();
    }
    // The program is back, so the layout is saved again.
    fs::write(&chat.program, moved).unwrap();
    chat.assert_reads();
    assert!(Layouts::beside(&chat.file)
        .unwrap()
        .read(&chat.sha256)
        .is_some());
    fs::remove_file(&chat.program).unwrap();
    chat.assert_reads();
}

#[cfg(unix)]
#[test]
fn antigravity_layouts_are_private_and_leave_no_partial_file() {
    use std::os::unix::fs::PermissionsExt;
    let chat = Chat::new();
    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&chat.saved()), 0o600);
    let folder = chat.saved().parent().unwrap().to_owned();
    assert_eq!(mode(&folder), 0o700);
    assert_eq!(fs::read_dir(folder).unwrap().count(), 1);
}

#[test]
fn antigravity_a_named_program_must_be_a_known_release_and_a_found_one_need_not() {
    let data = crate::tests::module_data_dir();
    let program = data.path().join("agy");
    fs::write(&program, image("")).unwrap();
    let layouts = Layouts::new(data.path());
    let load =
        |version, releases| descriptor::load(&program, version, releases, &layouts).map(|_| ());
    assert_eq!(
        load("1.7.0", Releases::Known).unwrap_err().to_string(),
        "Antigravity version 1.7.0 is not supported"
    );
    if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        assert_eq!(
            load(crate::antigravity::PINNED_VERSION, Releases::Known)
                .unwrap_err()
                .to_string(),
            "Antigravity executable does not match the pinned Linux x64 release"
        );
    }
    load("1.7.0", Releases::Any).unwrap();
    // A program whose steps can't be read is refused before it writes any.
    fs::write(&program, "no descriptors").unwrap();
    assert!(load("1.7.1", Releases::Any).is_err());
}

/// A conversation of the agent on disk, in the folder a move gives it. Its steps are encoded as
/// a move encodes them, and the module reads them by the layout beside them, without a program.
pub(crate) struct Conversation {
    id: uuid::Uuid,
    file: PathBuf,
    sha256: String,
    decoder: Decoder,
}

impl Conversation {
    pub(crate) fn new(data: &Path, id: uuid::Uuid) -> Self {
        let folder = data.join(crate::antigravity::HARNESS).join(id.to_string());
        let file = history::path(&crate::antigravity::process::home(&folder), id);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        rusqlite::Connection::open(&file)
            .unwrap()
            .execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB)")
            .unwrap();
        let recorded: Value =
            serde_json::from_str(include_str!("../history/agent-1.5.29-steps.json")).unwrap();
        let descriptors = recorded["descriptors"].as_array().unwrap().iter();
        let decoder =
            Decoder::from_binary(&descriptors.map(decoded).collect::<Vec<_>>().join(&0)).unwrap();
        // The recorded fragment leaves out the times that a move writes with each step.
        let mut described = serde_json::to_value(&decoder).unwrap();
        for (name, number) in [("created_at", 1001), ("completed_at", 1002)] {
            described[".exa.cortex_pb.CortexStepMetadata"][name] =
                serde_json::json!({"number": number, "message": ".google.protobuf.Timestamp"});
        }
        let decoder: Decoder = serde_json::from_value(described).unwrap();
        // What is loaded is remembered by the program's hash, so each conversation has its own.
        let sha256 = format!("{:x}", Sha256::digest(id.as_bytes()));
        let layouts = Layouts::beside(&file).unwrap();
        layouts.save(&sha256, "1.5.29", &decoder).unwrap();
        Self {
            id,
            file,
            sha256,
            decoder,
        }
    }

    pub(crate) fn locator(&self) -> crate::runner::store::harness_content::ContentLocator {
        crate::runner::store::harness_content::ContentLocator::Antigravity {
            file: self.file.clone(),
            session: self.id.to_string(),
            executable: "/removed/agy".into(),
            version: "1.5.29".into(),
            sha256: self.sha256.clone(),
        }
    }

    /// Store `steps` after the first `kept` ones, which stay.
    pub(crate) fn store(&self, kept: usize, steps: &[crate::runner::move_hosts::AntigravityStep]) {
        let db = rusqlite::Connection::open(&self.file).unwrap();
        let kept = i64::try_from(kept).unwrap();
        db.execute("DELETE FROM steps WHERE idx >= ?1", [kept])
            .unwrap();
        for (idx, step) in (kept..).zip(steps) {
            let row = crate::antigravity::steps::encode(&self.decoder, step).unwrap();
            db.execute("INSERT INTO steps VALUES (?1, ?2)", (idx, row.payload))
                .unwrap();
        }
    }
}
