//! What the backup and the moves need to know about an Antigravity chat, for the runner's
//! journal source ([`crate::agent_streams::journal`]), which knows only SQLite.
//!
//! The rows of the chat's database travel as the agent wrote them, but for its newest model
//! request: what the agent itself takes out of that row at the next request is left out
//! ([`ONLY_IN_THE_NEWEST`]). Besides them go what a
//! rebuilt chat can't be read or continued without: the layout of the agent that wrote the
//! steps, the plan text the conversation started with (the agent keeps sending it, and the
//! gateway replaces exactly that text, [`super::gateway::system`]), and the pictures that
//! the agent put beside the database instead of into a step.

use super::descriptor::{self, Decoder};
use super::history::{self, STEP_CLEARED};
use super::host::AntigravityHost;
use super::layouts::Layouts;
use super::process;
use crate::agent_streams::journal::{
    ChatFolders, Column, JournalRules, Key, NoFacts, Row, Stand, StepFile, CONVERSATION,
};
use crate::agent_streams::sources::{Program, Source};
use crate::neutral::antigravity::StepNames;
use serde_json::{json, Map, Value};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const STEPS: &str = "steps";
const PAYLOAD: &str = "step_payload";
/// Where the agent puts what is too long for a step, below its home.
const BRAIN: &str = ".gemini/antigravity-cli/brain";
const STEP_FOLDERS: &str = ".system_generated/steps";

/// The table with one row for each model request.
const REQUESTS: &str = "gen_metadata";
pub(super) const REQUEST: &str = ".exa.cortex_pb.CortexStepGeneratorMetadata";
/// What only the newest row of [`REQUESTS`] holds: the request itself, whose messages are all
/// in the steps, too. The agent takes these members out when it writes the next row, and it
/// goes on from a chat without them. In a chat of a million tokens they are 5 MB.
const ONLY_IN_THE_NEWEST: [&str; 7] = [
    "planner_config",
    "chat_model.system_prompt",
    "chat_model.message_prompts",
    "chat_model.message_metadata",
    "chat_model.tools",
    "chat_model.prompt_sections",
    "chat_model.chat_start_metadata.context_window_metadata.token_breakdown",
];

const VERSION: &str = "version";
const PROGRAM: &str = "program";
const LAYOUTS: &str = "layouts";
const START_TEXT: &str = "start_text";

/// A kept part can be from a program that isn't installed. Use only its embedded
/// step layout and do not cache it beside the module's installed chats.
pub(crate) fn kept_part_journal(
    file: PathBuf,
    facts: &Map<String, Value>,
    native: &str,
    names: StepNames,
) -> Result<history::Journal, String> {
    let program = facts.get(PROGRAM).and_then(Value::as_str);
    let valid_id = facts
        .get(CONVERSATION)
        .and_then(Value::as_str)
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .filter(|id| uuid::Uuid::parse_str(native).ok() == Some(*id));
    let decoder = program.and_then(|program| {
        let layout = facts.get(LAYOUTS)?.get(program)?.as_str()?;
        super::layouts::checked(layout.as_bytes(), program)
    });
    valid_id.ok_or("the journal names another conversation")?;
    let decoder = decoder.ok_or("the part has no readable step layout")?;
    Ok(history::Journal::new(file, Arc::new(decoder), names))
}

/// The agent file that holds the plan text a chat started with is gone.
pub(crate) const NO_START_TEXT: &str = "agent_stream_start_text_missing";

#[cfg(test)]
pub(crate) fn kept_part_test_journal(root: &Path, id: Uuid) -> (Source, Arc<dyn JournalRules>) {
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;

    let fixture: Value =
        serde_json::from_str(include_str!("history/agent-1.5.29-steps.json")).unwrap();
    let decode = |value: &Value| STANDARD.decode(value.as_str().unwrap()).unwrap();
    let descriptors: Vec<_> = fixture["descriptors"]
        .as_array()
        .unwrap()
        .iter()
        .map(decode)
        .collect();
    let decoder = Decoder::from_binary(&descriptors.join(&0)).unwrap();
    let folder = root.join(id.to_string());
    let file = history::path(&process::home(&folder), id);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    process::write_start_text(&folder, id, "Test instructions.").unwrap();
    let program = Program {
        executable: std::path::PathBuf::new(),
        version: "1.5.29".into(),
        sha256: "1f".repeat(32),
    };
    Layouts::new(root)
        .save(&program.sha256, &program.version, &decoder)
        .unwrap();
    let database = rusqlite::Connection::open(&file).unwrap();
    database
        .execute_batch("CREATE TABLE steps(idx INTEGER PRIMARY KEY, step_payload BLOB NOT NULL)")
        .unwrap();
    for (index, key) in ["prompt", "call", "success"].into_iter().enumerate() {
        database
            .execute(
                "INSERT INTO steps VALUES (?1,?2)",
                (index as i64, decode(&fixture[key])),
            )
            .unwrap();
    }
    let source = Source::Journal {
        file,
        native: id.to_string(),
        program,
    };
    let rules = Arc::new(Rules::open(&source).unwrap());
    (source, rules)
}

struct Rules {
    /// The chat's folder and database, and its conversation's id.
    folder: PathBuf,
    native: Uuid,
    program: Program,
    decoder: Arc<Decoder>,
    layouts: Layouts,
    saved: Mutex<history::Kept>,
}

impl Rules {
    fn open(source: &Source) -> Result<Self, String> {
        let Source::Journal {
            file,
            native,
            program,
        } = source
        else {
            return Err("the chat isn't an Antigravity chat".into());
        };
        let folder =
            history::chat_folder(file).ok_or("the chat's database is in no chat folder")?;
        let layouts = Layouts::beside(file).ok_or("the chat's folder has no parent")?;
        let decoder = descriptor::recorded(
            &program.executable,
            &program.version,
            &program.sha256,
            Some(&layouts),
        )?;
        Ok(Self {
            folder: folder.to_owned(),
            native: conversation(native)?,
            program: program.clone(),
            decoder,
            layouts,
            saved: Mutex::new(history::Kept::beside(file)),
        })
    }
}

fn conversation(native: &str) -> Result<Uuid, String> {
    native
        .parse()
        .map_err(|_| "the conversation's id isn't one of Antigravity's".to_owned())
}

/// The id a chat's folder is named by, which its agent file is named by too.
fn folder_id(folder: &Path) -> Option<Uuid> {
    folder.file_name()?.to_str()?.parse().ok()
}

impl JournalRules for Rules {
    fn steps(&self) -> &str {
        STEPS
    }

    fn facts(&self) -> Result<Map<String, Value>, NoFacts> {
        let missing = |message: String| NoFacts::Missing {
            code: NO_START_TEXT,
            message,
        };
        let id = folder_id(&self.folder)
            .ok_or_else(|| missing("the chat's folder isn't named by an id".into()))?;
        // Never the text of the plan in effect instead: the restored chat would then send its
        // old text, and nothing would say so.
        let start = process::start_text(&self.folder, id)
            .map_err(|error| NoFacts::Later(format!("the chat's agent file: {error}")))?
            .ok_or_else(|| missing("the text the chat started with is no longer stored".into()))?;
        let layout = self.layouts.text(&self.program.sha256).ok_or_else(|| {
            NoFacts::Later("the layout of the chat's steps isn't saved yet".into())
        })?;
        let mut facts = Map::new();
        facts.insert(CONVERSATION.into(), json!(self.native.to_string()));
        facts.insert(VERSION.into(), json!(self.program.version));
        facts.insert(PROGRAM.into(), json!(self.program.sha256));
        facts.insert(LAYOUTS.into(), json!({ &self.program.sha256: layout }));
        facts.insert(START_TEXT.into(), json!(start));
        Ok(facts)
    }

    fn stand(&self, row: &mut Row) -> io::Result<Stand> {
        let invalid = |message| io::Error::new(io::ErrorKind::InvalidData, message);
        let Key::Number(idx) = row.key else {
            return Err(invalid("a step's key isn't a number".to_owned()));
        };
        let status = |payload: &[u8]| -> io::Result<u64> {
            Ok(self
                .decoder
                .step(payload)
                .map_err(invalid)?
                .number("status")
                .unwrap_or_default())
        };
        let Some(Column::Blob(payload)) = row.get(PAYLOAD) else {
            return Err(invalid(format!("step {idx} has no payload")));
        };
        let found = status(payload)?;
        if found != STEP_CLEARED {
            return Ok(if history::is_final(found) {
                Stand::Finished
            } else {
                Stand::Open
            });
        }
        let saved = self
            .saved
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .payload(idx)
            .map_err(io::Error::other)?;
        let Some(saved) = saved else {
            return Ok(Stand::Emptied);
        };
        // The agent keeps a step's metadata, error and status in columns of their own beside
        // the whole step, and shortens them with it.
        let (status, metadata, error) = {
            let step = self.decoder.step(&saved).map_err(invalid)?;
            let blob = |name: &str| {
                step.bytes(name)
                    .map_or(Column::Null, |b| Column::Blob(b.into()))
            };
            (
                step.number("status").unwrap_or_default(),
                blob("metadata"),
                blob("error"),
            )
        };
        if status == STEP_CLEARED || !history::is_final(status) {
            return Ok(Stand::Emptied);
        }
        row.set("status", Column::Integer(status as i64));
        row.set("metadata", metadata);
        row.set("error_details", error);
        row.set(PAYLOAD, Column::Blob(saved));
        Ok(Stand::Finished)
    }

    /// A member that the chat's release describes by another name stays in the row, while the
    /// others are taken out. A row in which none is found is sent whole.
    fn shorten(&self, table: &str, row: &Row) -> Option<Row> {
        let data = match row.get("data") {
            Some(Column::Blob(data)) if table == REQUESTS => data,
            _ => return None,
        };
        let short = self.decoder.without(REQUEST, data, &ONLY_IN_THE_NEWEST)?;
        if short.len() == data.len() {
            return None;
        }
        let columns = row.columns.iter().map(|(name, value)| {
            let value = match name.as_str() {
                "data" => Column::Blob(short.clone()),
                _ => value.clone(),
            };
            (name.clone(), value)
        });
        Some(Row {
            key: row.key.clone(),
            columns: columns.collect(),
        })
    }

    fn files(&self, row: &Row) -> io::Result<Vec<StepFile>> {
        let Some(Column::Blob(payload)) = row.get(PAYLOAD) else {
            return Ok(Vec::new());
        };
        let step = self
            .decoder
            .step(payload)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let Some(uri) = step.find_text("full_output_uri") else {
            return Ok(Vec::new());
        };
        step_files(&self.folder, self.native, uri)
    }
}

/// The pictures that the agent put into the folder of one step. `uri` is the step's
/// `full_output_uri`: `…/brain/<conversation>/.system_generated/steps/<n>/<file>`. Taken are
/// the regular files `media_<k>.<type>` of exactly that folder. No link is followed, neither
/// for a file nor for a folder between the chat's folder and the step's. A step folder that
/// isn't there has no pictures. One that can't be read is an error, because a step that was
/// sent without its pictures isn't looked at again.
fn step_files(folder: &Path, native: Uuid, uri: &str) -> io::Result<Vec<StepFile>> {
    let gone = |error: &io::Error| error.kind() == io::ErrorKind::NotFound;
    let beside = format!("/brain/{native}/{STEP_FOLDERS}/");
    let Some(step) = uri
        .rsplit_once(&beside)
        .map(|(_, rest)| rest.split_once('/').unwrap_or((rest, "")))
        .filter(|(step, file)| number(step) && !file.contains('/'))
        .map(|(step, _)| step)
    else {
        return Ok(Vec::new());
    };
    let mut at = folder.to_owned();
    let below = process::home(Path::new(""))
        .join(BRAIN)
        .join(native.to_string())
        .join(STEP_FOLDERS)
        .join(step);
    for part in below.components() {
        at.push(part);
        match at.symlink_metadata() {
            Ok(meta) if meta.is_dir() => {}
            Err(error) if !gone(&error) => return Err(error),
            _ => return Ok(Vec::new()),
        }
    }
    let entries = match std::fs::read_dir(&at) {
        Ok(entries) => entries,
        Err(error) if gone(&error) => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some((name, kind)) = name.to_str().and_then(|name| Some((name, picture(name)?))) else {
            continue;
        };
        if !entry.file_type()?.is_file() {
            continue;
        }
        found.push(StepFile {
            name: format!("steps/{step}/{name}"),
            mime: match kind {
                "jpg" => "image/jpeg".into(),
                kind => format!("image/{kind}"),
            },
            path: entry.path(),
        });
    }
    found.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(found)
}

fn number(text: &str) -> bool {
    !text.is_empty() && text.len() <= 19 && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// The type of a picture named `media_<k>.<type>`.
fn picture(name: &str) -> Option<&str> {
    let (stem, kind) = name.strip_prefix("media_")?.split_once('.')?;
    (number(stem)
        && (1..=8).contains(&kind.len())
        && kind.bytes().all(|byte| byte.is_ascii_alphanumeric()))
    .then_some(kind)
}

#[async_trait::async_trait]
impl ChatFolders for AntigravityHost {
    fn root(&self) -> &Path {
        self.chats()
    }

    fn folder(&self, file: &Path) -> Option<PathBuf> {
        history::chat_folder(file).map(Path::to_owned)
    }

    fn journal(&self, folder: &Path, native: &str) -> Result<PathBuf, String> {
        Ok(history::path(&process::home(folder), conversation(native)?))
    }

    fn file(&self, folder: &Path, native: &str, name: &str) -> Option<PathBuf> {
        let mut parts = name.split('/');
        let (Some("steps"), Some(step), Some(file), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return None;
        };
        let native = conversation(native).ok()?;
        (number(step) && picture(file).is_some()).then(|| {
            process::home(folder)
                .join(BRAIN)
                .join(native.to_string())
                .join(STEP_FOLDERS)
                .join(step)
                .join(file)
        })
    }

    fn steps(&self) -> &'static str {
        STEPS
    }

    fn step(&self, native: &str, mid: &str) -> Option<Key> {
        // A chat with closed messages names its steps `step-<8 hex digits>-<N>`, any other chat
        // `step-<N>`. No text is a name of both kinds, so `mid` itself tells which it is.
        let after_border = StepNames::after_border(conversation(native).ok()?);
        after_border
            .index(mid)
            .or_else(|| StepNames::plain().index(mid))
            .map(Key::Number)
    }

    fn idle(&self, folder: &Path) -> Result<(), String> {
        process::proven_idle(folder)
    }

    fn source(
        &self,
        folder: &Path,
        native: &str,
        facts: &Map<String, Value>,
    ) -> Result<Source, String> {
        let text = |name: &str| {
            facts
                .get(name)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| format!("the chat's {name} is missing"))
        };
        Ok(Source::Journal {
            file: ChatFolders::journal(self, folder, native)?,
            native: native.to_owned(),
            program: Program {
                // The program may never have been on this computer: its layout came along.
                executable: PathBuf::new(),
                version: text(VERSION)?,
                sha256: text(PROGRAM)?,
            },
        })
    }

    fn take_facts(
        &self,
        folder: &Path,
        place: &Path,
        native: &str,
        facts: &Map<String, Value>,
    ) -> Result<(), String> {
        let layouts = facts
            .get(LAYOUTS)
            .and_then(Value::as_object)
            .ok_or("the chat's step layouts are missing")?;
        for (sha256, layout) in layouts {
            let layout = layout.as_str().ok_or("a step layout isn't a text")?;
            self.layouts().take(sha256, layout)?;
        }
        let id = folder_id(place).ok_or("the chat's folder isn't named by an id")?;
        let start = facts
            .get(START_TEXT)
            .and_then(Value::as_str)
            .ok_or("the text the chat started with is missing")?;
        process::write_start_text(folder, id, start).map_err(|error| error.to_string())?;
        let Source::Journal { file, program, .. } = self.source(folder, native, facts)? else {
            unreachable!("an Antigravity chat is kept in a database")
        };
        self.reads_as_written(&file, &program)
    }

    fn rules(&self, source: &Source) -> Result<Arc<dyn JournalRules>, String> {
        Ok(Arc::new(Rules::open(source)?))
    }

    async fn prepare(&self) -> Result<(), cortexkit_role_agent_data::errors::ErrorBody> {
        use super::host::NoStart;
        use crate::runner::program_refusal::NoProgram;
        self.program().await.map(drop).map_err(|why| match why {
            NoStart::Unavailable(message) => crate::agent_data::unavailable(message),
            why @ NoStart::Missing(NoProgram::NoAnswer(_)) => {
                crate::agent_data::unavailable(String::from(why))
            }
            why => {
                crate::agent_data::receive::failed("receiver_harness_missing", String::from(why))
            }
        })
    }

    async fn version(&self) -> Result<Option<String>, String> {
        self.installed_version().await
    }
}

impl AntigravityHost {
    /// Refuse a chat whose newest steps the agent here would read otherwise than the agent
    /// that wrote them. Only a program that was already read is asked ([`Self::prepare`]);
    /// a restored chat's next start compares its steps with the runner's index in any case.
    fn reads_as_written(&self, file: &Path, program: &Program) -> Result<(), String> {
        let Some((sha256, here)) = self.read_program() else {
            return Ok(());
        };
        if sha256 == program.sha256 {
            return Ok(());
        }
        let there = descriptor::recorded(
            &program.executable,
            &program.version,
            &program.sha256,
            Some(&self.layouts()),
        )?;
        let read = |decoder| {
            history::Journal::new(file.to_owned(), decoder, StepNames::plain())
                .newest(history::PAGE)
        };
        if read(here)? != read(there)? {
            return Err(format!(
                "the Antigravity on this computer reads steps of {} differently",
                program.version
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests;
