//! Translate a frozen head into a pending admission on another harness.

mod files;
mod mapping;
mod move_in;
mod reverse;
mod state;
#[cfg(test)]
mod tests;
mod transcript;

use super::{
    agent_data::{durable_reason, reason},
    store::message_numbers::{Numbers, Stored},
    Refusal, Runner, SessionRecord,
};
use crate::{agent_data::cuts, claude_code, neutral::views::Moved, opencode2, runner_snapshot};
use cortexkit_role_agent_data::refs::{is_session_ref, Ref};
use files::Files;
use move_in::{MoveIn, Setup};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use state::{Intent, Phase, Ready};
use std::{
    collections::{BTreeMap, HashMap},
    io::{self, BufWriter, Write},
    path::PathBuf,
    sync::{Arc, Mutex},
};
use transcript::{Finished, MoveList, Transcript};
use uuid::Uuid;

pub(crate) const TRANSLATE: &str = "harness_move.translate";
pub(crate) const ABORT: &str = "harness_move.abort";
const SOURCE_PAGE: usize = 16;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Direction {
    ToClaude,
    ToOpenCode,
}

struct Target {
    direction: Direction,
    id: Uuid,
    limits: (u64, u64),
}

impl Direction {
    fn for_target(harness: &str) -> Result<Self, Refusal> {
        match harness {
            claude_code::HARNESS => Ok(Self::ToClaude),
            opencode2::HARNESS => Ok(Self::ToOpenCode),
            _ => Err(unsupported(
                "only OpenCode 2 and Claude Code heads can be translated",
            )),
        }
    }

    fn target(self) -> &'static str {
        match self {
            Self::ToClaude => claude_code::HARNESS,
            Self::ToOpenCode => opencode2::HARNESS,
        }
    }

    fn source(self) -> &'static str {
        match self {
            Self::ToClaude => opencode2::HARNESS,
            Self::ToOpenCode => claude_code::HARNESS,
        }
    }

    fn native(self, id: Uuid) -> String {
        match self {
            Self::ToClaude => id.to_string(),
            Self::ToOpenCode => format!("ses_{}", id.simple()),
        }
    }

    fn reference(self, id: Uuid) -> String {
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: crate::runner_module(self.target()),
            harness: self.target(),
            session: &self.native(id),
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Translate {
    session_ref: String,
    to: String,
    model: move_in::Model,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    through_mid: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    dry_run: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Abort {
    session_ref: String,
}

#[derive(Deserialize)]
struct Body {
    method: String,
    params: Value,
}

pub(crate) fn operation(bytes: &[u8]) -> Option<&'static str> {
    #[derive(Deserialize)]
    struct Method<'a> {
        #[serde(borrow)]
        method: &'a str,
    }
    match serde_json::from_slice::<Method<'_>>(bytes).ok()?.method {
        TRANSLATE => Some(TRANSLATE),
        ABORT => Some(ABORT),
        _ => None,
    }
}

pub(crate) fn admit(
    method: &str,
    principal: Option<&subc_protocol::Principal>,
    scoped: bool,
) -> Result<(), Refusal> {
    if method == ABORT
        && matches!(principal, Some(subc_protocol::Principal::Reserved { module_id }) if module_id == "prefrontal")
    {
        return Ok(());
    }
    crate::agent_streams::admit_operator(method, principal, scoped)
        .map_err(|(code, message)| Refusal::new(code, &message, None))
}

pub(crate) async fn serve(runner: &Runner, bytes: &[u8]) -> Result<Value, Refusal> {
    let body: Body = serde_json::from_slice(bytes).map_err(invalid)?;
    match body.method.as_str() {
        TRANSLATE => {
            runner
                .translate(serde_json::from_value(body.params).map_err(invalid)?)
                .await
        }
        ABORT => {
            runner
                .abort_translation(serde_json::from_value(body.params).map_err(invalid)?)
                .await
        }
        _ => Err(invalid("unknown harness_move method")),
    }
}

fn invalid(why: impl std::fmt::Display) -> Refusal {
    Refusal::new("invalid_request", &why.to_string(), None)
}

fn unavailable(why: impl std::fmt::Display) -> Refusal {
    Refusal::new("unavailable", &why.to_string(), None)
}

fn unsupported(why: &str) -> Refusal {
    Refusal::new("harness_move_not_supported", why, None)
}

fn disabled_target(direction: Direction) -> Refusal {
    let name = match direction {
        Direction::ToClaude => "Claude Code",
        Direction::ToOpenCode => "OpenCode 2",
    };
    unavailable(format!("the {name} host is not enabled"))
}

enum Destination<'a, W> {
    Claude(mapping::Mapping, Transcript<'a, W>),
    OpenCode(reverse::Transcript<'a, W>),
}

impl<'a, W: Write> Destination<'a, W> {
    fn new(
        out: W,
        reference: &'a str,
        source: &'a SessionRecord,
        target: &Target,
        setup: &Setup,
        floor: u64,
    ) -> Result<Self, Refusal> {
        match target.direction {
            Direction::ToClaude => Ok(Self::Claude(
                mapping::Mapping::default(),
                Transcript::new(out, target.id, &source.launch.project_root, floor),
            )),
            Direction::ToOpenCode => Ok(Self::OpenCode(
                reverse::Transcript::new(out, reference, target.id, source, &setup.model, floor)
                    .map_err(unavailable)?,
            )),
        }
    }

    fn push(
        &mut self,
        source: mapping::Source,
        body: Option<&Value>,
        rides: BTreeMap<String, String>,
    ) -> Result<(), Refusal> {
        match self {
            Self::Claude(mapping, transcript) => {
                for row in mapping
                    .push(
                        source,
                        body.expect("forward mapping reads runner rows"),
                        rides,
                    )
                    .map_err(unavailable)?
                {
                    transcript.push(row).map_err(unavailable)?;
                }
            }
            Self::OpenCode(transcript) => transcript.push(source, body).map_err(unavailable)?,
        }
        Ok(())
    }

    fn finish(self, numbers: Numbers) -> Result<Finished, Refusal> {
        match self {
            Self::Claude(mut mapping, mut transcript) => {
                for row in mapping.finish() {
                    transcript.push(row).map_err(unavailable)?;
                }
                transcript.finish(numbers)
            }
            Self::OpenCode(transcript) => transcript.finish(numbers),
        }
        .map_err(unavailable)
    }
}

fn recorded_model_mismatch() -> Refusal {
    Refusal::new(
        "harness_move_plan_mismatch",
        "a translation is already recorded for another target model",
        Some(json!({"field":"model"})),
    )
}

fn source_ref(reference: &str) -> Result<(), Refusal> {
    if is_session_ref(reference) {
        Ok(())
    } else {
        Err(invalid("session_ref must be a hosted session reference"))
    }
}

struct Head {
    session: SessionRecord,
    first: u64,
    end: u64,
    newest: Option<String>,
}

impl Head {
    fn read(
        tx: &super::store::Tx<'_>,
        direction: Direction,
    ) -> rusqlite::Result<Result<Self, Refusal>> {
        let session = tx.session::<SessionRecord>()?;
        let Some(session) = session.filter(crate::agent_streams::is_agent_head) else {
            return Ok(Err(Refusal::new(
                "session_not_found",
                "the runner does not hold this agent head",
                None,
            )));
        };
        if session.harness != direction.source() {
            return Ok(Err(unsupported(&format!(
                "this translation requires a {} source",
                direction.source()
            ))));
        }
        let entries = tx.entry_catalog(&session.lineage)?;
        Ok(Ok(Self {
            session,
            first: entries.first_ordinal,
            end: entries.end,
            newest: entries.last_mid,
        }))
    }

    fn through_refusal(&self, through: Option<&str>) -> Option<Refusal> {
        through
            .filter(|mid| self.newest.as_deref() != Some(*mid))
            .map(|_| {
                let newest = self.newest.as_deref().unwrap_or("no message");
                Refusal::new(
                    "harness_move_newer_message",
                    &format!("the fenced source's newest message is {newest}"),
                    Some(json!({"newest_mid": self.newest})),
                )
            })
    }

    /// The idle head's last entry must be an assistant answer. A user tail would
    /// merge with the next prompt on resume and lose its entry id and old numbers.
    fn tail_refusal(&self, translated: &Finished) -> Option<Refusal> {
        if translated.tail_has_tools {
            return Some(Refusal::new(
                "harness_move_newest_has_tools",
                "the newest entry has tool calls or tool results across the cut",
                None,
            ));
        }
        (translated.cut.is_none()
            || translated.tail_role != Some(mapping::Role::Assistant)
            || self.newest.as_deref() != translated.tail_source.as_ref().map(|s| s.mid.as_str()))
        .then(|| {
            Refusal::new(
                "harness_move_newest_not_standalone",
                "the newest message must map to a standalone assistant entry after a nonempty cut",
                None,
            )
        })
    }
}

pub(in crate::runner) use state::{admission, commit, seed};

impl Runner {
    pub(crate) fn translated_marker_cut(&self, reference: &str) -> Result<Option<String>, Refusal> {
        self.store
            .read(reference, |tx| {
                let Some(session) = tx.session::<SessionRecord>()? else {
                    return Ok(None);
                };
                state::cut(tx.tx, &session.lineage)
            })
            .map_err(Into::into)
    }
    pub(crate) fn set_harness_move_root(&self, root: PathBuf) {
        let _ = self.harness_move_root.set(root);
    }

    fn move_root(&self) -> Result<&std::path::Path, Refusal> {
        self.harness_move_root
            .get()
            .map(PathBuf::as_path)
            .ok_or_else(|| unavailable("no harness move data directory"))
    }

    fn move_opencode(&self) -> Result<&opencode2::Opencode2Host, Refusal> {
        self.hosts
            .get(opencode2::HARNESS)
            .and_then(|host| host.opencode2())
            .ok_or_else(|| disabled_target(Direction::ToOpenCode))
    }

    async fn move_target(
        &self,
        direction: Direction,
        id: Uuid,
        source: &SessionRecord,
        setup: &Setup,
    ) -> Result<Target, Refusal> {
        let model = setup.model.open();
        let limits = match direction {
            Direction::ToClaude => claude_code::host::model_limits(&model),
            Direction::ToOpenCode => self
                .move_opencode()?
                .listed_limits(&model, &source.launch.project_root)
                .await
                .map_err(|_| unavailable("the OpenCode 2 model catalog is not available"))?,
        }
        .ok_or_else(|| {
            Refusal::new(
                "invalid_params",
                "the destination host does not report limits for the target model",
                Some(json!({"field":"model"})),
            )
        })?;
        Ok(Target {
            direction,
            id,
            limits,
        })
    }

    async fn translate(&self, request: Translate) -> Result<Value, Refusal> {
        source_ref(&request.session_ref)?;
        let direction = Direction::for_target(&request.to)?;
        if direction == Direction::ToClaude
            && (request.model.provider != "anthropic"
                || claude_code::host::model_limits(&request.model.open()).is_none())
        {
            return Err(Refusal::new(
                "invalid_params",
                "the target must be an Anthropic model whose limits Claude Code reports",
                Some(json!({"field":"model"})),
            ));
        }
        if request.through_mid.as_deref() == Some("")
            || (!request.dry_run && request.through_mid.is_none())
        {
            return Err(invalid(
                "through_mid must name the newest source message after wrap-up",
            ));
        }
        let root = self.move_root()?;
        if request.dry_run {
            return self.preview_translation(root, direction, request).await;
        }
        if !self.hosts.contains_key(direction.target()) {
            return Err(disabled_target(direction));
        }
        let reference = &request.session_ref;
        let _source = self.send_gate(reference).await;
        if self
            .store
            .read(reference, |tx| state::at_source(tx.tx, reference))?
            .is_none()
        {
            // Observation can normally deliver queued work. Refuse work the store
            // already knows about rather than starting it while taking the cut.
            if let Some(refusal) = self
                .store
                .snapshot(reference, |tx| self.busy_translation(tx.tx, reference))?
            {
                return Err(refusal);
            }
            let mut guard = Some(self.lock(reference).await);
            self.observe_locked_at_send(reference, &mut guard).await;
            self.observed(reference)?;
        }
        let (head, intent, phase, ready) = self.freeze_translation(direction, &request)?;
        let _destination = self.send_gate(&intent.destination).await;
        let files = Files::new(root, &intent);
        let ready = match phase {
            Phase::Pending | Phase::Committed => {
                files.clear_staging()?;
                return Ok(intent.answer(&files));
            }
            Phase::Aborting => {
                return Err(unavailable(
                    "translation abort was interrupted; retry harness_move.abort",
                ))
            }
            Phase::Ready => {
                ready.ok_or_else(|| unavailable("ready translation has no recorded output"))?
            }
            Phase::Building => {
                let ready = self
                    .build_translation(&files, &head, reference, &intent)
                    .await?;
                let ready = match ready {
                    Ok(ready) => ready,
                    Err(refusal) => {
                        self.remove_translation(reference, &files, &intent, None)
                            .await?;
                        return Err(refusal);
                    }
                };
                self.store
                    .cuts
                    .db
                    .with_conn_fenced(|tx| {
                        state::stage(tx, &intent, Phase::Ready, Some(ready.clone()))
                    })
                    .map_err(unavailable)?;
                ready
            }
        };
        self.publish_translation(reference, &head, &files, &intent, &ready)
            .await?;
        files.clear_staging()?;
        Ok(intent.answer(&files))
    }

    fn freeze_translation(
        &self,
        direction: Direction,
        request: &Translate,
    ) -> Result<(Head, Intent, Phase, Option<Ready>), Refusal> {
        let reference = &request.session_ref;
        let cuts = &self.store.cuts;
        let (head, intent, phase, ready, reservation) = cuts
            .db
            .with_conn_fenced(|tx| {
                let head = match Head::read(&self.store.reading(tx, reference), direction)? {
                    Ok(head) => head,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                if let Some(refusal) = head.through_refusal(request.through_mid.as_deref()) {
                    return Ok(Err(refusal));
                }
                if let Some((intent, phase, ready)) = state::at_source(tx, reference)? {
                    if intent.setup.model != request.model {
                        return Ok(Err(recorded_model_mismatch()));
                    }
                    return Ok(Ok((head, intent, phase, ready, None)));
                }
                if let Some(refusal) = self.busy_translation(tx, reference)? {
                    return Ok(Err(refusal));
                }
                let Some(native) = &head.session.launch.native_id else {
                    return Ok(Err(unavailable(
                        "the source has no recorded native session",
                    )));
                };
                let setup = match Setup::source(&head.session, &request.model) {
                    Ok(setup) => setup,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                let intent = Intent::new(&head.session, direction, setup);
                let occupied: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1) OR EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)", [&intent.destination], |row| row.get(0))?;
                if occupied || intent.native() == head.session.session {
                    return Ok(Err(Refusal::new("harness_move_destination_not_fresh", "the destination must be a different, unused session", None)));
                }
                let cut = intent.cut_id();
                let reservation = match cuts.gate.reserve(&cut, &[reference]) {
                    Ok(reservation) => reservation,
                    Err(blocked) => {
                        let (code, text) =
                            reason(Some(blocked[0].1), None).expect("blocked reserve has a reason");
                        return Ok(Err(Refusal::new(code, text, None)));
                    }
                };
                let kind = crate::agent_data::REF_KINDS.iter()
                    .find(|(harness, _)| *harness == direction.source())
                    .map(|(_, kind)| *kind)
                    .expect("translation source has an agent-data ref kind");
                let refs = vec![Ref::new(kind, reference.as_str())]
                    .try_into()
                    .map_err(|_| rusqlite::Error::InvalidQuery)?;
                cuts::begin(
                    tx,
                    &cut,
                    &refs,
                    std::iter::once((
                        reference.as_str(),
                        head.session.session.as_str(),
                        native.0.as_str(),
                    )),
                )?;
                state::begin(tx, &intent, request)?;
                Ok(Ok((head, intent, Phase::Building, None, Some(reservation))))
            })
            .map_err(unavailable)??;
        if let Some(reservation) = reservation {
            reservation.committed();
        }
        Ok((head, intent, phase, ready))
    }

    fn busy_translation(
        &self,
        tx: &Connection,
        reference: &str,
    ) -> rusqlite::Result<Option<Refusal>> {
        let (durable, run) = durable_reason(tx, reference)?;
        Ok(
            reason(self.store.cuts.gate.blocked(reference, None), durable).map(
                |(code, message)| {
                    Refusal::new(code, message, run.map(|run_id| json!({"run_id": run_id})))
                },
            ),
        )
    }

    async fn preview_translation(
        &self,
        root: &std::path::Path,
        direction: Direction,
        request: Translate,
    ) -> Result<Value, Refusal> {
        let reference = &request.session_ref;
        let (head, busy, existing) = self.store.snapshot(reference, |tx| {
            let existing = state::at_source(tx.tx, reference)?
                .map(|(intent, phase, _)| (intent.setup.model, phase));
            let busy = if existing.is_none() {
                self.busy_translation(tx.tx, reference)?
            } else {
                None
            };
            Ok((Head::read(tx, direction)?, busy, existing))
        })?;
        let head = head?;
        let id = Uuid::new_v4();
        let setup = Setup::source(&head.session, &request.model)?;
        let target = self
            .move_target(direction, id, &head.session, &setup)
            .await?;
        let floor = self.tag_floor(reference, &head.session)?.unwrap_or(0);
        let numbers = self.source_numbers(reference, &head, floor);
        let translated = self
            .map_translation(
                reference,
                &head,
                Destination::new(io::sink(), reference, &head.session, &target, &setup, floor)?,
                numbers.as_ref().copied().unwrap_or(None),
            )
            .await?;
        let still_current = self
            .store
            .snapshot(reference, |tx| Head::read(tx, direction))??;
        if head.session.lineage != still_current.session.lineage
            || head.session.history_version != still_current.session.history_version
            || head.end != still_current.end
            || head.newest != still_current.newest
            || floor
                != self
                    .tag_floor(reference, &still_current.session)?
                    .unwrap_or(0)
        {
            return Err(unavailable(
                "the source changed while its move list was being read; retry",
            ));
        }
        let refusal = head
            .through_refusal(request.through_mid.as_deref())
            .or_else(|| {
                (!self.hosts.contains_key(direction.target())).then(|| disabled_target(direction))
            })
            .or(busy)
            .or_else(|| match existing {
                Some((model, _)) if model != request.model => Some(recorded_model_mismatch()),
                Some((_, Phase::Aborting)) => Some(unavailable(
                    "translation abort was interrupted; retry harness_move.abort",
                )),
                Some((_, Phase::Pending | Phase::Committed | Phase::Ready)) => None,
                Some((_, Phase::Building)) | None => head.tail_refusal(&translated),
            })
            .or_else(|| numbers.err());
        let list = root
            .join("harness-move-previews")
            .join(format!("{id}.json"));
        let move_in = MoveIn::new(self, &head.session, target, setup, translated.list).await;
        files::write(&list, &move_in)?;
        let mut reply = json!({"move_list": list});
        if let Some(refusal) = refusal {
            reply["would_refuse"] = json!(refusal);
        }
        Ok(reply)
    }

    async fn build_translation(
        &self,
        files: &Files,
        head: &Head,
        reference: &str,
        intent: &Intent,
    ) -> Result<Result<Ready, Refusal>, Refusal> {
        let target = match self
            .move_target(intent.direction(), intent.id, &head.session, &intent.setup)
            .await
        {
            Ok(target) => target,
            Err(refusal) => return Ok(Err(refusal)),
        };
        files.prepare()?;
        let floor = self.tag_floor(reference, &head.session)?.unwrap_or(0);
        let numbers = self.source_numbers(reference, head, floor);
        let mut file = crate::private_fs::temp_file_in(
            files
                .staged_file
                .parent()
                .expect("journal stage has a parent"),
        )
        .map_err(unavailable)?;
        let translated = self
            .map_translation(
                reference,
                head,
                Destination::new(
                    BufWriter::new(&mut file),
                    reference,
                    &head.session,
                    &target,
                    &intent.setup,
                    floor,
                )?,
                numbers.as_ref().copied().unwrap_or(None),
            )
            .await?;
        if let Some(refusal) = head.tail_refusal(&translated) {
            return Ok(Err(refusal));
        }
        let numbers = match numbers {
            Ok(numbers) => numbers,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let tail = translated
            .list
            .newest
            .clone()
            .expect("the translated tail was checked");
        let move_in = MoveIn::new(
            self,
            &head.session,
            target,
            intent.setup.clone(),
            translated.list,
        )
        .await;
        files::persist(file, &files.staged_file)?;
        files::write(&files.staged_list, &move_in)?;
        Ok(Ok(Ready {
            journal: files::digest(&files.staged_file)?,
            list: files::digest(&files.staged_list)?,
            cut: translated.cut.expect("the translated cut was checked").mid,
            tail,
            numbers,
            tag_floor: floor,
        }))
    }

    fn source_numbers(&self, reference: &str, head: &Head, floor: u64) -> Result<Numbers, Refusal> {
        let Some(newest) = &head.newest else {
            return Ok(None);
        };
        let numbers = self
            .store
            .read(reference, |tx| tx.message_numbers(&[newest]))?;
        match numbers.as_slice() {
            [Stored::Row(numbers)] => Ok(*numbers),
            _ if floor == 0 => Ok(None),
            _ => Err(unavailable(
                "the source's newest message has no recorded part numbers",
            )),
        }
    }

    async fn map_translation<W: Write>(
        &self,
        reference: &str,
        head: &Head,
        mut destination: Destination<'_, W>,
        numbers: Numbers,
    ) -> Result<Finished, Refusal> {
        let forward = matches!(destination, Destination::Claude(..));
        let parked = (!forward && head.session.host.is_none())
            .then(|| ParkedJournal::open(&head.session))
            .transpose()?;
        let mut next = head.first;
        while next < head.end {
            let page = self.store.snapshot(reference, |tx| {
                tx.entry_page_index(&head.session.lineage, next, SOURCE_PAGE, usize::MAX)
            })?;
            let entries = page
                .entries
                .into_iter()
                .take_while(|entry| entry.ordinal < head.end)
                .collect::<Vec<_>>();
            if entries.first().is_none_or(|entry| entry.ordinal != next) {
                return Err(unavailable(
                    "the source's message index changed while translating",
                ));
            }
            let wanted: Vec<_> = entries
                .iter()
                .filter(|entry| entry.origin == "host")
                .map(|entry| entry.mid.clone())
                .collect();
            let mut rides = if forward {
                let assistants: Vec<_> = entries
                    .iter()
                    .filter(|entry| entry.role == "assistant")
                    .map(|entry| entry.mid.as_str())
                    .collect();
                self.result_ride_suffixes(reference, &head.session.lineage, &assistants)?
            } else {
                BTreeMap::new()
            };
            let mut bodies = if let Some(journal) = &parked {
                journal.rows(wanted).await?
            } else {
                self.host_messages(reference, &head.session, &wanted)
                    .await
                    .map_err(unavailable)?
            };
            for entry in entries {
                next = entry.ordinal + 1;
                let body = if entry.origin == "host" {
                    Some(bodies.remove(&entry.mid).ok_or_else(|| {
                        unavailable(format!(
                            "{} did not return {}",
                            head.session.harness, entry.mid
                        ))
                    })?)
                } else if forward {
                    Some(serde_json::from_str(&entry.raw).map_err(unavailable)?)
                } else {
                    None
                };
                let source = mapping::Source {
                    mid: entry.mid,
                    ordinal: entry.ordinal,
                };
                let suffixes = rides.remove(&source.mid).unwrap_or_default();
                destination.push(source, body.as_ref(), suffixes)?;
            }
        }
        destination.finish(numbers)
    }

    async fn publish_translation(
        &self,
        reference: &str,
        head: &Head,
        files: &Files,
        intent: &Intent,
        ready: &Ready,
    ) -> Result<(), Refusal> {
        if intent.direction() == Direction::ToOpenCode {
            reverse::import(self.move_opencode()?, files, intent, ready).await?;
        }
        files.publish(&ready.journal, &ready.list)?;
        let list: MoveList = serde_json::from_reader(std::io::BufReader::new(
            std::fs::File::open(&files.list).map_err(unavailable)?,
        ))
        .map_err(unavailable)?;
        let newest = list
            .newest
            .as_ref()
            .ok_or_else(|| unavailable("published move list has no newest entry"))?;
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                runner_snapshot::stage_translation(
                    tx,
                    runner_snapshot::Translation {
                        source: reference,
                        destination: &intent.destination,
                        harness: intent.direction().target(),
                        session: &intent.native(),
                        lineage: &format!("lin_move_{}", intent.id.simple()),
                        last_activity: head.session.last_activity,
                        moved: Moved {
                            through: ready.cut.clone(),
                            checkpoint: list.tag_floor,
                        },
                        newest: &newest.mid,
                        ordinal: newest.ordinal,
                        numbers: ready.numbers,
                        message_ids: &list.message_ids(),
                    },
                )
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                state::stage(tx, intent, Phase::Pending, Some(ready.clone()))
            })
            .map_err(unavailable)
    }

    /// Abort is safe until scoped `harness.host_start` consumes the pending import.
    /// From then on the controller rolls forward by retrying `session.adopt`.
    async fn abort_translation(&self, request: Abort) -> Result<Value, Refusal> {
        let reference = &request.session_ref;
        source_ref(reference)?;
        let _source = self.send_gate(reference).await;
        let Some((intent, phase, ready)) = self
            .store
            .read(reference, |tx| state::at_source(tx.tx, reference))?
        else {
            return Ok(json!({"aborted": false}));
        };
        let _destination = self.send_gate(&intent.destination).await;
        if matches!(phase, Phase::Committed) || self.session(&intent.destination)?.is_some() {
            return Err(Refusal::new(
                "harness_move_committed",
                "scoped harness.host_start consumed the pending import; retry session.adopt",
                None,
            ));
        }
        let files = Files::new(self.move_root()?, &intent);
        self.remove_translation(reference, &files, &intent, ready.as_ref())
            .await?;
        Ok(json!({"aborted": true}))
    }

    async fn remove_translation(
        &self,
        reference: &str,
        files: &Files,
        intent: &Intent,
        ready: Option<&Ready>,
    ) -> Result<(), Refusal> {
        let cut = intent.cut_id();
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| state::stage(tx, intent, Phase::Aborting, ready.cloned()))
            .map_err(unavailable)?;
        if let Some(ready) = ready.filter(|_| intent.direction() == Direction::ToOpenCode) {
            reverse::abort(self.move_opencode()?, intent, ready).await?;
        }
        files.discard(ready.map(|ready| (ready.journal.as_str(), ready.list.as_str())))?;
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                runner_snapshot::abort(tx, &intent.destination)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                crate::agent_data::fences::remove(tx, &cut)?;
                tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [&cut])?;
                Ok(())
            })
            .map_err(unavailable)?;
        self.store.cuts.gate.thaw(&cut, [reference]);
        Ok(())
    }
}

struct ParkedJournal(Arc<Mutex<claude_code::journal::Journal>>);

impl ParkedJournal {
    fn open(session: &SessionRecord) -> Result<Self, Refusal> {
        let Some(super::store::harness_content::ContentLocator::ClaudeCode { file, .. }) =
            &session.content
        else {
            return Err(unavailable(
                "the parked source's Claude Code journal is not recorded",
            ));
        };
        Ok(Self(Arc::new(Mutex::new(
            claude_code::journal::Journal::for_session(
                file,
                session.launch.host_text_rules.unwrap_or_default(),
            ),
        ))))
    }

    async fn rows(&self, mids: Vec<String>) -> Result<HashMap<String, Value>, Refusal> {
        if mids.len() > SOURCE_PAGE {
            return Err(unavailable(
                "the journal read exceeds one source index page",
            ));
        }
        let journal = Arc::clone(&self.0);
        tokio::task::spawn_blocking(move || {
            let mut journal = journal
                .lock()
                .map_err(|_| unavailable("the journal reader stopped"))?;
            journal.refresh().map_err(unavailable)?;
            let mids: Vec<_> = mids.iter().map(String::as_str).collect();
            journal.transcript_rows(true, &mids).map_err(unavailable)
        })
        .await
        .map_err(unavailable)?
    }
}
