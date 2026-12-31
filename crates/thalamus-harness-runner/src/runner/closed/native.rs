use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use serde_json::{json, Map};

use super::{
    before, message_refusal, numbering_checked, read_facts, still_filling, ClosedHistory,
    ClosedMessage, ClosedWork, LaterResult, NeutralMessage, Refusal, ResultForm, ResultPlace,
    Runner, SessionRecord, Value,
};
use crate::neutral::antigravity;
use crate::runner::{
    call_identity::{index_of, CallKeys},
    call_records::unanswered_by_stop,
    harness_move::beside::positions,
    host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI},
    store::{
        entries::Entry as Indexed, harness_content::served_if_unchanged, message_numbers::Numbers,
        moved_messages::MovedMessage,
    },
    thinking,
};
use cortexkit_role_compaction::{
    part::{body_digest, Delivered, Part, PartBody, ToolPart, ToolStatus},
    read::{entry_digest, Entry},
};
use cortexkit_role_llm_runner::{
    live::tool_outcomes::CANCELLED, read::DisplayReasoning, tool_result_limit::ResultCut,
};

mod media;

// Some hosts put tool results in separate messages. A calling message and its
// result can straddle a page boundary. Bound the indexed lookups so a malformed
// group cannot turn into a scan or an invented empty result.
const MAX_TOOL_CONTEXT: u64 = 512;
/// How many messages of a page are read from the harness together. Reading each alone would open
/// Antigravity's database once per message, which costs far more than the read.
const TOGETHER: u64 = 64;

/// What a message in use has beside its [`ClosedMessage`]. [`super::InUse`] explains it.
pub(super) struct Beside {
    pub native: Arc<Value>,
    pub later: Vec<LaterResult>,
    pub cuts: HashMap<String, ResultCut>,
}

/// The harness's own messages, by id.
pub(in crate::runner) type Bodies = HashMap<String, Arc<Value>>;

struct Row {
    raw: Arc<Value>,
    indexed: Option<Indexed>,
    numbers: Numbered,
}

/// What the index says about a message's part numbers.
#[derive(Clone, Copy)]
enum Numbered {
    Known(Numbers),
    /// It lies in a stretch of the chat whose numbers are lost. The stretch can have used every
    /// number up to this one.
    Lost(u64),
}

/// What the messages are read for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Purpose {
    /// To seal them: what is left out here is gone with the harness's copy.
    Sealed,
    /// To carry them to another harness, with everything it needs to go on.
    InUse,
    /// To carry what stands beside them. No bytes of a photo or file are read.
    Facts,
}

/// Why the harness's own messages weren't read.
enum Unread {
    /// The harness couldn't be asked, or didn't answer. That can pass.
    Now(String),
    /// Its files can't be read.
    Broken(String),
}

pub(super) struct Rows<'a> {
    runner: &'a Runner,
    history: &'a ClosedHistory,
    session: &'a SessionRecord,
    cached: HashMap<u64, Arc<Row>>,
    /// Messages read together with an earlier one of the page, until their turn comes.
    ahead: HashMap<String, Value>,
    /// Messages that the caller has read already.
    given: &'a Bodies,
    /// The last message that the page can hold.
    last: u64,
    purpose: Purpose,
    /// Whether the compaction provider reads whom a message speaks for, once it is asked.
    speaks_for: Option<bool>,
    /// The messages that belong to a call or a result of a later message, by its number, until
    /// its turn comes.
    contexts: HashMap<u64, ToolContext>,
    /// What the runner knows of the messages up to the one with this number, and of those that
    /// belong to their calls and results.
    known: Option<(u64, crate::neutral::Known)>,
    pub(super) work: ClosedWork,
}

/// A message with those that hold the calls of its results and the results of its calls: their
/// ids by number, and the messages in that order.
type ToolContext = (BTreeMap<u64, String>, Vec<Value>);

impl<'a> Rows<'a> {
    pub(super) fn new(
        runner: &'a Runner,
        history: &'a ClosedHistory,
        session: &'a SessionRecord,
        last: u64,
        purpose: Purpose,
        given: &'a Bodies,
    ) -> Self {
        Self {
            runner,
            history,
            session,
            cached: HashMap::new(),
            ahead: HashMap::new(),
            given,
            last,
            purpose,
            speaks_for: None,
            contexts: HashMap::new(),
            known: None,
            work: ClosedWork::default(),
        }
    }

    async fn get(&mut self, ordinal: u64, context: bool) -> Result<Arc<Row>, Refusal> {
        if let Some(row) = self.cached.get(&ordinal) {
            return Ok(row.clone());
        }
        let session = self.session;
        let reference = &self.history.reference;
        let harness = session.harness.as_str();
        let left = self.history.line.left_at(ordinal);
        let mut indexed = match self.history.line.indexed(ordinal) {
            Some(at) => self.runner.store.read(reference, |tx| {
                Ok(tx.entry_indexes_at(&session.lineage, &[at])?.pop())
            })?,
            None => None,
        };
        let mid = indexed
            .as_ref()
            .map(|row| row.mid.as_str())
            .or(left)
            .ok_or_else(|| message_refusal(ordinal, "", "the index has no message at this number"))?
            .to_owned();
        self.work.index_rows += usize::from(indexed.is_some());
        if context {
            self.work.tool_context_points += 1;
        } else {
            self.work.native_points += 1;
        }
        let refuse = |why: &str| message_refusal(ordinal, &mid, why);
        let raw = match (self.given.get(&mid), self.ahead.remove(&mid)) {
            (Some(raw), _) => Some(raw.clone()),
            (None, Some(raw)) => Some(Arc::new(raw)),
            (None, None) => self.original(ordinal, &mid).await?.map(Arc::new),
        };
        let mut raw =
            raw.ok_or_else(|| refuse("the harness does not hold the message the index names"))?;
        if raw["id"] != mid {
            return Err(refuse("the native message id differs from the index"));
        }
        let numbers = if let Some(indexed) = &mut indexed {
            let profile = crate::compaction::serializer_profile(harness)
                .ok_or_else(|| refuse("the session has no serializer"))?;
            let body = if harness == CLAUDE_CODE {
                &raw["message"]
            } else {
                &*raw
            };
            let served = served_if_unchanged(
                profile,
                session.replies().at(indexed.ordinal),
                body,
                &indexed.entry_digest,
            )
            .map_err(|why| refuse(&why))?
            .ok_or_else(|| refuse("the native message has changed since it was indexed"))?;
            let mut served = served;
            if harness == ANTIGRAVITY {
                self.runner
                    .store
                    .read(reference, |tx| tx.show_step_pictures([&mut served]))?;
                if served != *raw {
                    raw = Arc::new(served.clone());
                }
            }
            if indexed.raw.is_empty() {
                indexed.raw = served.to_string();
            }
            let at = indexed.ordinal;
            // What stands beside a message doesn't say its parts' numbers.
            let wanted = self.purpose != Purpose::Facts;
            let (checked, lost, row) = self.runner.store.read(reference, |tx| {
                if !wanted {
                    return Ok((true, None, Some((mid.clone(), None))));
                }
                if !numbering_checked(tx, &session.lineage, at)? {
                    return Ok((false, None, None));
                }
                let stretches = tx.numbers_unknown(&session.lineage)?;
                let lost = stretches.into_iter().find(|stretch| stretch.holds(at));
                Ok((true, lost, tx.message_number_row(at)?))
            })?;
            if !checked {
                return Err(still_filling());
            }
            match (lost, row) {
                (Some(stretch), _) => Numbered::Lost(stretch.high),
                (None, Some((number_mid, numbers))) if number_mid == mid => {
                    match self.history.unknown_prefix {
                        Some((cut, checkpoint))
                            if self.purpose == Purpose::Sealed && ordinal <= cut =>
                        {
                            Numbered::Lost(checkpoint)
                        }
                        _ => Numbered::Known(numbers),
                    }
                }
                _ => {
                    return Err(refuse(
                        "the message's indexed tag numbers are not available",
                    ))
                }
            }
        } else {
            Numbered::Known(None)
        };
        let row = Arc::new(Row {
            raw,
            indexed,
            numbers,
        });
        self.cached.insert(ordinal, row.clone());
        Ok(row)
    }

    /// The harness's own message `mid`, and with it those that the page needs next.
    async fn original(&mut self, ordinal: u64, mid: &str) -> Result<Option<Value>, Refusal> {
        let through = self.last.min(ordinal + TOGETHER - 1);
        if let Ok(Some(mids)) = self.history.mids(self.runner, ordinal, through) {
            // Which of them can't be read shows when it is read alone.
            if let Ok(found) = self.originals(mids).await {
                self.ahead.extend(found);
            }
            if let Some(raw) = self.ahead.remove(mid) {
                return Ok(Some(raw));
            }
        }
        let read = self.originals(vec![mid.to_owned()]).await;
        read.map(|mut found| found.remove(mid))
            .map_err(|unread| match unread {
                Unread::Now(why) => {
                    Refusal::transient(&format!("message {ordinal} can't be read now: {why}"))
                }
                Unread::Broken(why) => message_refusal(ordinal, mid, &why),
            })
    }

    /// The harness's own messages `mids`. A step that Antigravity has emptied comes from its
    /// saved copy; the index proves that the copy is the original.
    async fn originals(&self, mids: Vec<String>) -> Result<HashMap<String, Value>, Unread> {
        let (runner, reference, session) = (self.runner, &self.history.reference, self.session);
        if session.harness == ANTIGRAVITY || session.host.is_none() {
            return self.saved(mids).await.map_err(Unread::Broken);
        }
        runner
            .held_host_messages(reference, session, &mids)
            .await
            .map_err(|why| Unread::Now(why.to_owned()))
    }

    /// The messages `mids` as the files say that the harness, or its saved copy, keeps.
    async fn saved(&self, mids: Vec<String>) -> Result<HashMap<String, Value>, String> {
        let (runner, reference, session) = (self.runner, &self.history.reference, self.session);
        if session.harness == CLAUDE_CODE {
            return runner.session_file_rows(reference, mids).await;
        }
        let reader = runner
            .store
            .read(reference, |tx| tx.content_reader())
            .map_err(|error| error.to_string())?;
        if session.harness == ANTIGRAVITY {
            return tokio::task::spawn_blocking(move || {
                let mids: Vec<&str> = mids.iter().map(String::as_str).collect();
                reader.messages(&mids)
            })
            .await
            .map_err(|error| error.to_string())?;
        }
        reader.messages_later(mids).await
    }

    pub(super) async fn message(
        &mut self,
        ordinal: u64,
        tag_base: u64,
    ) -> Result<(ClosedMessage, Option<Beside>), Refusal> {
        let row = self.get(ordinal, false).await?;
        let raw: &Value = &row.raw;
        let mid = raw["id"]
            .as_str()
            .expect("native id checked against the index");
        let reference = &self.history.reference;
        let harness = self.session.harness.as_str();
        let refuse = |why: &str| message_refusal(ordinal, mid, why);
        let (order, ordered) = match self.contexts.remove(&ordinal) {
            Some(context) => context,
            None => self.tool_context(ordinal, mid, raw).await?,
        };
        let results = before::Results::of(harness, &order, &ordered);
        // Only the entry itself needs what the runner knows of its message. Looking up the view
        // under which a reply was written can store that view, and a chat about to move refuses
        // every write.
        if self.purpose != Purpose::Facts {
            self.know(ordinal, &order, &ordered)
                .await
                .map_err(|error| refuse(&error.message))?;
        }
        let unasked = crate::neutral::Known::default();
        let known = self.known.as_ref().map_or(&unasked, |(_, known)| known);
        let entry = before::map_one(harness, raw, ordinal, known, &results)
            .map_err(refuse)?
            .ok_or_else(|| refuse("the index names a message that is not a neutral entry"))?;
        // A sealed message is all that is left once the harness's copy is gone, so it can't lack
        // a block. In a move the destination decides about a block that only a provider reads.
        if harness == CLAUDE_CODE && self.purpose == Purpose::Sealed {
            for part in &entry.parts {
                if let PartBody::Opaque(opaque) = &part.body {
                    return Err(message_refusal(
                        ordinal,
                        mid,
                        &format!(
                            "the native {} block has no complete neutral representation",
                            opaque.provider_kind
                        ),
                    ));
                }
            }
        }
        // A message in use can still get the answer that a closed one never will.
        let entry = if self.purpose == Purpose::Sealed {
            without_filler(harness, entry, &ordered, &results)
        } else {
            entry
        };
        let entry = if self.purpose == Purpose::Facts {
            entry
        } else if row.indexed.is_some() {
            match row.numbers {
                Numbered::Lost(_) => before::marked(entry),
                Numbered::Known(numbers) => {
                    before::numbered_by_row(entry, numbers).ok_or_else(|| {
                        refuse("the indexed tag numbers do not match the neutral parts")
                    })?
                }
            }
        } else {
            before::left_behind_numbered(entry).map_err(refuse)?
        };
        let runner = self.runner;
        let compaction = runner.compaction();
        let mut entry = match compaction.filter(|_| self.purpose != Purpose::Facts) {
            Some(compaction) => {
                let sessions = &compaction.sessions;
                let speaks_for = match self.speaks_for {
                    Some(known) => known,
                    None => *self.speaks_for.insert(
                        sessions
                            .reads_speaks_for(reference)
                            .map_err(|why| refuse(&why))?,
                    ),
                };
                sessions.full_read_entry(reference, &entry, self.history.model.as_ref(), speaks_for)
            }
            None => entry,
        };
        let tag_base = match row.numbers {
            Numbered::Lost(high) => tag_base.max(high),
            Numbered::Known(_) => tag_base,
        };
        let mut facts = match row.indexed.as_ref() {
            Some(indexed) => {
                let native = runner
                    .closed_read_row(
                        reference,
                        self.session,
                        indexed,
                        self.purpose != Purpose::Sealed,
                    )
                    .await
                    .map_err(|error| refuse(&error.message))?;
                let facts = serde_json::from_str(&native)
                    .map_err(|_| refuse("the read facts could not be decoded"))?;
                read_facts(facts)
            }
            None => Default::default(),
        };
        told_by_facts(&mut entry, &mut facts);
        let reasoning = reasoning_beside(harness, raw, &entry, &mut facts)
            .ok_or_else(|| refuse("the reasoning beside the message can't be placed"))?;
        if self.purpose != Purpose::InUse && row.indexed.is_some() {
            // The harness that a call came from may not have reported it either.
            add_unreported_brought_calls(runner, reference, mid, &mut facts)
                .map_err(|error| refuse(&error.message))?;
            if harness == CLAUDE_CODE {
                add_unreported_calls(
                    runner,
                    reference,
                    mid,
                    &mut facts,
                    self.purpose == Purpose::Sealed,
                )
                .map_err(|error| refuse(&error.message))?;
            }
        }
        let places = result_places(harness, ordinal, &entry, &order, &ordered, &results)?;
        if self.purpose == Purpose::Sealed && row.indexed.is_some() {
            leave_to_the_parts(&mut facts);
            name_carriers(&entry, &mut facts);
            let context = SealContext {
                harness,
                order: &order,
                rows: &ordered,
                places: &places,
            };
            seal_call_facts(runner, reference, &context, &mut entry, &mut facts)
                .map_err(|error| refuse(&error.message))?;
        }
        if self.purpose == Purpose::Facts {
            // The entry keeps exactly the parts that the harness has, because the other readers
            // of these facts count them. So the reasoning stays a fact here.
            if !reasoning.is_empty() {
                facts.insert(thinking::FIELD.into(), json!(reasoning));
            }
            let message = NeutralMessage {
                entry,
                left_out: Default::default(),
                tag_base: Some(tag_base),
                facts,
                results: places,
                results_inline: harness == OPENCODE2,
                result_forms: Vec::new(),
                media: Vec::new(),
                signatures: Vec::new(),
                listed: row.indexed.is_some(),
            };
            return Ok((message, None));
        }
        let media = media::collect(runner, reference, self.session, &entry, raw, &results).await?;
        let cuts = result_cuts(runner, reference, self.session, raw, &entry, self.purpose)?;
        let beside = if self.purpose == Purpose::InUse {
            Some(Beside {
                native: row.raw.clone(),
                later: later_results(harness, &entry, &order, &ordered, &results)?,
                cuts: cuts.clone(),
            })
        } else {
            None
        };
        let forms = result_forms(&entry, &cuts);
        let mut message = NeutralMessage {
            entry,
            left_out: Default::default(),
            tag_base: Some(tag_base),
            facts,
            results: places,
            results_inline: harness == OPENCODE2,
            result_forms: forms,
            media,
            signatures: Vec::new(),
            listed: row.indexed.is_some(),
        };
        if self.purpose == Purpose::Sealed {
            super::name_by_position(&mut message);
        }
        stand_in_place(&mut message, reasoning, self.purpose);
        Ok((message, beside))
    }

    /// Look up what the runner knows of message `ordinal`, and with it of those that the page
    /// needs next: the lookups take longer than to use what they find.
    async fn know(
        &mut self,
        ordinal: u64,
        order: &BTreeMap<u64, String>,
        ordered: &[Value],
    ) -> Result<(), Refusal> {
        if self.known.as_ref().is_some_and(|(at, _)| ordinal <= *at) {
            return Ok(());
        }
        let mut through = ordinal;
        for at in ordinal + 1..=self.last.min(ordinal + TOGETHER - 1) {
            // Whatever is wrong with a later message shows when its turn comes.
            let Ok(row) = self.get(at, false).await else {
                break;
            };
            let mid = row.raw["id"].as_str().expect("checked native id");
            let Ok(context) = self.tool_context(at, mid, &row.raw).await else {
                break;
            };
            self.contexts.insert(at, context);
            through = at;
        }
        let (runner, reference) = (self.runner, &self.history.reference);
        let mut rows: BTreeMap<u64, &Value> = order.keys().copied().zip(ordered).collect();
        for (order, ordered) in self.contexts.values() {
            rows.extend(order.keys().copied().zip(ordered));
        }
        let rows: Vec<&Value> = rows.into_values().collect();
        let known = match runner
            .compaction_known(reference, self.session, &rows)
            .await
        {
            Ok(known) => (through, known),
            Err(_) if through > ordinal => {
                let alone = runner.compaction_known(reference, self.session, ordered);
                (ordinal, alone.await?)
            }
            Err(why) => return Err(why),
        };
        self.known = Some(known);
        Ok(())
    }

    async fn tool_context(
        &mut self,
        ordinal: u64,
        mid: &str,
        raw: &Value,
    ) -> Result<ToolContext, Refusal> {
        let harness = self.session.harness.as_str();
        let refuse = |why| message_refusal(ordinal, mid, why);
        assert_unique_calls(harness, ordinal, raw)?;
        let mut order = BTreeMap::from([(ordinal, mid.to_owned())]);
        let mut rows = HashMap::from([(mid.to_owned(), raw.clone())]);
        if !result_blocks(harness, raw).is_empty() {
            // Claude Code results answer the preceding assistant; the other hosts
            // can put sibling result messages between this message and its caller.
            for at in (1..ordinal).rev().take(if harness == CLAUDE_CODE {
                1
            } else {
                MAX_TOOL_CONTEXT as usize
            }) {
                let earlier = self.get(at, true).await?;
                let row: &Value = &earlier.raw;
                let id = row["id"].as_str().expect("checked native id");
                order.insert(at, id.to_owned());
                rows.insert(id.to_owned(), row.clone());
                let barrier = match harness {
                    PI => matches!(
                        row["message"]["role"].as_str(),
                        Some("assistant" | "user" | "custom" | "branchSummary" | "bashExecution")
                    ),
                    ANTIGRAVITY => row["role"] == "model" || row["kind"] == "prompt",
                    _ => true,
                };
                if barrier {
                    break;
                }
            }
        }
        let wanted = before::unanswered(harness, &[(ordinal, mid.to_owned())], &order, &rows);
        for at in wanted
            .into_iter()
            .flatten()
            .take_while(|&at| at <= self.history.last)
        {
            if at - ordinal > MAX_TOOL_CONTEXT {
                return Err(refuse(
                    "the tool group extends beyond the indexed context limit",
                ));
            }
            if order.contains_key(&at) {
                continue;
            }
            let later = self.get(at, true).await?;
            let id = later.raw["id"].as_str().expect("checked native id");
            order.insert(at, id.to_owned());
            rows.insert(id.to_owned(), Value::clone(&later.raw));
        }
        let ordered = order
            .values()
            .map(|mid| rows.remove(mid).expect("every mapped id has its row"))
            .collect();
        Ok((order, ordered))
    }
}

/// Move onto the message what only its facts can say after a change of harness: the names of its
/// files, for which the new harness's file can have no place, and which calls the model provider
/// ran itself. The sealed form keeps both on the parts.
///
/// It keeps one answer to whose words the message has, and to whether a provider may drop it.
/// The facts and the entry can differ on a message of several sends, where each names one of
/// them. The facts name the agent. `keep` stays the entry's, because its digest covers it.
fn told_by_facts(entry: &mut Entry, facts: &mut Map<String, Value>) {
    if entry.speaks_for.is_some() && !facts.is_empty() {
        let named = facts.get("speaks_for").cloned();
        entry.speaks_for = named.and_then(|named| serde_json::from_value(named).ok());
    }
    if let Some(notice) = entry.notice.as_ref().filter(|_| !facts.is_empty()) {
        if notice.keep {
            facts.insert("keep".into(), json!(true));
        } else {
            facts.remove("keep");
        }
    }
    let positions = super::part_positions(entry);
    for named in facts
        .remove("file_names")
        .iter()
        .flat_map(Value::as_array)
        .flatten()
    {
        let mut parts = entry.parts.iter_mut().zip(&positions);
        let part = parts.find(|(_, at)| at.is_some_and(|at| named["part"] == at));
        if let Some((part, _)) = part {
            if let (PartBody::File(file), Some(name)) = (&mut part.body, named["name"].as_str()) {
                file.name.get_or_insert_with(|| name.to_owned());
            }
        }
    }
    let times = facts.get("tool_times").and_then(Value::as_array);
    let mut by_provider: Vec<&Value> = times
        .into_iter()
        .flatten()
        .filter(|time| time["provider_executed"] == true)
        .map(|time| &time["tool_call_id"])
        .collect();
    for part in &mut entry.parts {
        if let PartBody::Tool(tool) = &mut part.body {
            if let Some(at) = by_provider.iter().position(|id| **id == tool.call_id) {
                by_provider.remove(at);
                tool.provider_executed = true;
            }
        }
    }
}

/// Take the reasoning that a read serves beside the message out of its facts. Each block's
/// `before` then counts the parts of `entry`, which has none for some stored blocks, such as an
/// empty text. `None` when the fact isn't such a list.
fn reasoning_beside(
    harness: &str,
    raw: &Value,
    entry: &Entry,
    facts: &mut Map<String, Value>,
) -> Option<Vec<DisplayReasoning>> {
    let Some(fact) = facts.remove(thinking::FIELD) else {
        return Some(Vec::new());
    };
    let mut blocks: Vec<DisplayReasoning> = serde_json::from_value(fact).ok()?;
    let positions = positions(harness, raw);
    for block in &mut blocks {
        let follows = |part: &Part| {
            positions
                .get(&part.id)
                .is_some_and(|at| *at >= block.before)
        };
        let next = entry.parts.iter().position(follows);
        block.before = next.unwrap_or(entry.parts.len()) as u32;
    }
    Some(blocks)
}

/// Put `reasoning` among the parts of `message`, as ordinary reasoning without a signature. The
/// sealed form and the move package both have a place for it, and no request is made from either.
/// The message names these parts as left out of it, so a compaction provider gets the entry
/// that it got while the message was in use.
fn stand_in_place(message: &mut ClosedMessage, reasoning: Vec<DisplayReasoning>, purpose: Purpose) {
    if reasoning.is_empty() {
        return;
    }
    let shown = reasoning.iter().map(|block| block.part.to_string());
    message.left_out.extend(shown);
    let entry = &mut message.entry;
    entry.parts = DisplayReasoning::merge(&entry.parts, &reasoning, |block| {
        let body = PartBody::Reasoning {
            text: Some(block.text.as_str().into()),
            text_bytes: Some(block.text.len() as u64),
        };
        Part::new(block.part.as_str(), body)
    });
    entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
    // The contract lists the announced orders of every part, or none. Nobody announced one for
    // these, and none can be made up.
    message.facts.remove("part_orders");
    // The sealed form names a block by its place, which the new parts change. It renames every
    // fact that gives a part's id. A summary gives a number, so give it the id here.
    if purpose == Purpose::Sealed {
        let summaries = message.facts.get_mut("reasoning_summaries");
        for summary in summaries
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if summary["part"].is_u64() {
                summary["part"] = json!(summary["part"].to_string());
            }
        }
    }
}

struct SealContext<'a> {
    harness: &'a str,
    order: &'a BTreeMap<u64, String>,
    rows: &'a [Value],
    places: &'a [ResultPlace],
}

fn seal_call_facts(
    runner: &Runner,
    reference: &str,
    context: &SealContext<'_>,
    entry: &mut Entry,
    facts: &mut Map<String, Value>,
) -> Result<(), Refusal> {
    let mids: Vec<&str> = context.order.values().map(String::as_str).collect();
    let moved = runner
        .store
        .read(reference, |tx| tx.moved_messages(&mids))?;
    name_carried_notes(context, &moved, entry, facts);
    name_repeated_keys(context, &moved, entry, facts);
    Ok(())
}

/// List the notes on the calls of a message that a change of harness brought here. The change
/// wrote each note into the result's own text, so while the message is in use its entry must not
/// name it: a request adds every note that an entry names, and the model would see it twice. The
/// sealed form always names the notices beside a result on its call, and no request is made from
/// it.
fn name_carried_notes(
    context: &SealContext<'_>,
    moved: &HashMap<String, MovedMessage>,
    entry: &mut Entry,
    facts: &Map<String, Value>,
) {
    let notices: Vec<_> = moved
        .iter()
        .filter_map(|(mid, message)| Some((mid, message.beside.as_ref()?)))
        .flat_map(|(mid, beside)| beside.facts.notices.iter().map(move |notice| (mid, notice)))
        .collect();
    if notices.is_empty() {
        return;
    }
    let calls = facts.get("tool_calls").and_then(Value::as_array);
    let mut calls: Vec<&Value> = calls.into_iter().flatten().collect();
    let owners = calls.clone();
    for part in &mut entry.parts {
        let PartBody::Tool(tool) = &mut part.body else {
            continue;
        };
        let Some(at) = calls
            .iter()
            .position(|call| call["tool_call_id"] == tool.call_id)
        else {
            continue;
        };
        let call = calls.remove(at);
        let repeated = owners
            .iter()
            .filter(|other| {
                other["call_key"] == call["call_key"]
                    && other["call_carrier"] == call["call_carrier"]
            })
            .nth(1)
            .is_some();
        let belongs = |mid: &str, position: usize| {
            if context.harness == OPENCODE2 {
                return mid == entry.mid && part.id.parse::<usize>().ok() == Some(position);
            }
            context
                .rows
                .iter()
                .find(|row| row["id"] == mid)
                .is_some_and(|row| {
                    result_blocks(context.harness, row)
                        .into_iter()
                        .any(|(at, id, _)| at == position && id == tool.call_id)
                })
        };
        let own = notices.iter().filter(|(mid, notice)| {
            call["call_key"] == notice.call_key && (!repeated || belongs(mid, notice.part as usize))
        });
        let own: Vec<_> = own
            .map(|(_, notice)| Delivered::new(&notice.sender, notice.text.as_str()))
            .collect();
        if tool.delivered().is_none() && !own.is_empty() {
            tool.set_delivered(own);
        }
    }
}

/// A key names one call in the archive. OpenCode can give two calls of a reply one id
/// and therefore one key. Number its later uses in reply order so a reread gives the
/// same keys, without changing how the live runner names those calls.
fn archive_keys<'a>(
    calls: impl Iterator<Item = Option<(&'a str, &'a str)>>,
) -> Vec<Option<String>> {
    let mut seen = HashMap::new();
    calls
        .map(|call| {
            let (carrier, key) = call?;
            let count = seen.entry((carrier, key)).or_insert(0);
            *count += 1;
            (*count > 1).then(|| format!("{key}~{count}"))
        })
        .collect()
}

fn call_name(call: &Value) -> Option<(&str, &str)> {
    Some((
        call["call_carrier"]
            .as_str()
            .unwrap_or(thalamus_harness_archive::HARNESSES),
        call["call_key"].as_str()?,
    ))
}

fn name_repeated_keys(
    context: &SealContext<'_>,
    moved: &HashMap<String, MovedMessage>,
    entry: &mut Entry,
    facts: &mut Map<String, Value>,
) {
    let calls = facts
        .get("tool_calls")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let keys = archive_keys(calls.iter().map(call_name));
    let mut inline = HashMap::new();
    if keys.iter().any(Option::is_some) {
        if context.harness == OPENCODE2 {
            let mut names: Vec<_> = calls.iter().zip(&keys).collect();
            for part in &entry.parts {
                let PartBody::Tool(tool) = &part.body else {
                    continue;
                };
                if let Some(place) = names
                    .iter()
                    .position(|(call, _)| call["tool_call_id"] == tool.call_id)
                {
                    let name = names.remove(place);
                    if let Ok(part) = part.id.parse::<usize>() {
                        inline.insert(part, name);
                    }
                }
            }
        }
        let mut names: Vec<_> = calls.iter().zip(&keys).collect();
        for time in facts
            .get_mut("tool_times")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            let at = names.iter().position(|(call, _)| {
                call["tool_call_id"] == time["tool_call_id"] && call_name(call) == call_name(time)
            });
            if let Some(at) = at {
                let (_, key) = names.remove(at);
                if let Some(key) = key {
                    time["call_key"] = json!(key);
                }
            }
        }
        if let Some(facts) = facts.get_mut("tool_calls").and_then(Value::as_array_mut) {
            for (call, key) in facts.iter_mut().zip(&keys) {
                if let Some(key) = key {
                    call["call_key"] = json!(key);
                }
            }
        }
    }

    let result_key = |place: &ResultPlace, fact: &Value| {
        // A separate result can carry a moved call's original key, which the reply's
        // sealed form may have numbered. Find the call by its own id in that reply.
        let caller = context.order.get(&place.call)?;
        let calls = &moved.get(caller)?.beside.as_ref()?.facts.tool_calls;
        let names = calls.iter().map(|call| {
            Some((
                call.call_carrier
                    .as_deref()
                    .unwrap_or(thalamus_harness_archive::HARNESSES),
                call.call_key.as_deref()?,
            ))
        });
        let keys = archive_keys(names.clone());
        calls
            .iter()
            .zip(names)
            .zip(keys)
            .find_map(|((call, name), key)| {
                (call.tool_call_id == place.call_id && name == call_name(fact))
                    .then_some(key)
                    .flatten()
            })
    };
    if let Some(notices) = facts.get_mut("notices").and_then(Value::as_array_mut) {
        for notice in &mut *notices {
            let Some(at) = notice["part"].as_u64() else {
                continue;
            };
            let at = at as usize;
            let inline_key = inline.get(&at).and_then(|(call, key)| {
                (call_name(call) == call_name(notice))
                    .then_some(key.as_deref())
                    .flatten()
            });
            let key = inline_key.map(str::to_owned).or_else(|| {
                let place = context.places.iter().find(|place| place.index == at)?;
                result_key(place, notice)
            });
            if let Some(key) = key {
                notice["call_key"] = json!(key);
            }
        }
        if !inline.is_empty() {
            let named: HashMap<_, _> = notices
                .iter()
                .filter_map(|notice| {
                    Some((
                        notice["send_id"].as_str()?,
                        notice["part"].as_u64()? as usize,
                    ))
                })
                .collect();
            for part in &mut entry.parts {
                let (Ok(at), PartBody::Tool(tool)) = (part.id.parse::<usize>(), &mut part.body)
                else {
                    continue;
                };
                if let Some(delivered) = tool.delivered() {
                    let own: Vec<_> = delivered
                        .iter()
                        .filter(|send| {
                            send.send_id
                                .as_deref()
                                .and_then(|id| named.get(id))
                                .is_none_or(|part| *part == at)
                        })
                        .cloned()
                        .collect();
                    if own.len() != delivered.len() {
                        tool.set_delivered(own);
                    }
                }
            }
        }
    }
    if let ([place], Some(fact)) = (context.places, facts.get_mut("delivered_as")) {
        if let Some(key) = result_key(place, fact) {
            fact["call_key"] = json!(key);
        }
    }
}

/// Add the calls of a Claude Code message whose start Claude Code never reported. `session.read`
/// leaves such a call out of `tool_times`, but its display row shows the definition it ran under,
/// its times and a stop, from the runner's own records. A sealed message is all that is left later,
/// so it has to have them.
fn add_unreported_calls(
    runner: &Runner,
    reference: &str,
    mid: &str,
    facts: &mut Map<String, Value>,
    sealing: bool,
) -> Result<(), Refusal> {
    let run = facts.get("run").and_then(|run| run["run_id"].as_str());
    let run = run.map(str::to_owned);
    let calls = facts.get("tool_calls").and_then(Value::as_array).cloned();
    let times = facts.get("tool_times").and_then(Value::as_array);
    let mut times = times.cloned().unwrap_or_default();
    let reported = times.len();
    let mut seen = HashSet::new();
    for call in calls.into_iter().flatten() {
        let (Some(id), Some(key)) = (call["tool_call_id"].as_str(), call["call_key"].as_str())
        else {
            continue;
        };
        let repeated = sealing
            && !seen.insert(
                call_name(&call).map(|(carrier, key)| (carrier.to_owned(), key.to_owned())),
            );
        if times.iter().any(|time| time["tool_call_id"] == id) {
            continue;
        }
        // A call that came from another session is recorded under this session's own key, too.
        let own = format!("{mid}/{id}");
        let lookup = if repeated { &own } else { key };
        let pin = match runner.claude_call_pin(reference, lookup)? {
            None if lookup != own => runner.claude_call_pin(reference, &own)?,
            pin => pin,
        };
        let (recorded, stopped) = runner.store.read(reference, |tx| {
            let stopped = match run.as_deref() {
                Some(run) => unanswered_by_stop(tx, lookup, Some(run))?,
                None => false,
            };
            Ok((tx.call_times(lookup)?, stopped))
        })?;
        let mut time = Map::new();
        let mut add = |name: &str, value: Option<Value>| {
            if let Some(value) = value {
                time.insert(name.into(), value);
            }
        };
        add("schema_pin", pin.map(Value::from));
        add("started_at", recorded.dispatched_at.map(Value::from));
        add("finished_at", recorded.answered_at.map(Value::from));
        let refused = recorded.refused.as_deref();
        let refused = refused.map(|why| json!(crate::runner::store::pre_tool::unanswered(why)));
        add(
            "unanswered",
            refused.or_else(|| stopped.then(|| json!(CANCELLED))),
        );
        add("reason", recorded.refused.map(Value::from));
        if time.is_empty() {
            continue;
        }
        time.insert("tool_call_id".into(), json!(id));
        time.insert("call_key".into(), json!(key));
        if let Some(carrier) = call.get("call_carrier") {
            time.insert("call_carrier".into(), carrier.clone());
        }
        times.push(Value::Object(time));
    }
    if times.len() > reported {
        facts.insert("tool_times".into(), Value::Array(times));
    }
    Ok(())
}

/// [`add_unreported_calls`] for the calls that a change of harness brought into the session: what
/// the display entry of such a call shows was kept with it.
fn add_unreported_brought_calls(
    runner: &Runner,
    reference: &str,
    mid: &str,
    facts: &mut Map<String, Value>,
) -> Result<(), Refusal> {
    let kept = runner.store.read(reference, |tx| tx.kept_calls(mid))?;
    let unreported = kept
        .into_calls()
        .into_iter()
        .filter(|kept| kept.time.is_none() && kept.shown.is_some() && kept.call.call_key.is_some());
    let mut added = unreported
        .map(|kept| {
            let mut time = json!(kept.shown);
            time["tool_call_id"] = json!(kept.call.tool_call_id);
            time["call_key"] = json!(kept.call.call_key);
            if let Some(carrier) = kept.call.call_carrier {
                time["call_carrier"] = json!(carrier);
            }
            time
        })
        .collect::<Vec<_>>();
    if added.is_empty() {
        return Ok(());
    }
    let times = facts.entry("tool_times").or_insert_with(|| json!([]));
    if let Some(times) = times.as_array_mut() {
        times.append(&mut added);
    }
    Ok(())
}

/// Take off what the sealed form says by the call's part: how the call ended and how large its
/// result is. Model Runner records both beside the call, and a chat that came from it keeps
/// them. They can say more than the part has: the size counts the result's pictures, and a
/// stopped call ended `cancelled`. The sealed form refuses such a difference.
fn leave_to_the_parts(facts: &mut Map<String, Value>) {
    let times = facts.get_mut("tool_times").and_then(Value::as_array_mut);
    for time in times.into_iter().flatten().filter_map(Value::as_object_mut) {
        time.remove("output_bytes");
        time.remove("outcome");
    }
}

/// Name the runner that recorded each call. On this runner's own rows a missing name means this
/// runner. A sealed file is read by others too, and there it would mean them.
fn name_carriers(entry: &Entry, facts: &mut Map<String, Value>) {
    let name = |item: &mut Value| {
        if let Some(item) = item.as_object_mut() {
            item.entry("call_carrier")
                .or_insert_with(|| json!(thalamus_harness_archive::HARNESSES));
        }
    };
    let calls = facts.entry("tool_calls").or_insert_with(|| json!([]));
    if let Some(calls) = calls.as_array_mut() {
        // OpenCode can store one id twice in a message.
        let mut listed: Vec<_> = calls.iter().map(|c| c["tool_call_id"].clone()).collect();
        for part in &entry.parts {
            let PartBody::Tool(tool) = &part.body else {
                continue;
            };
            match listed.iter().position(|id| *id == tool.call_id) {
                Some(at) => drop(listed.remove(at)),
                None => calls.push(json!({"tool_call_id": tool.call_id})),
            }
        }
    }
    for list in ["tool_calls", "tool_times", "notices"] {
        let items = facts.get_mut(list).and_then(Value::as_array_mut);
        items.into_iter().flatten().for_each(name);
    }
    let delivered = facts.get_mut("delivered_as");
    delivered
        .filter(|delivered| delivered.get("call_key").is_some())
        .into_iter()
        .for_each(name);
}

/// Pi tells the model `No result provided` for a call that was never answered. It stores that
/// nowhere, so it is no result to keep: the call stays one without a result.
fn without_filler(
    harness: &str,
    mut entry: Entry,
    rows: &[Value],
    results: &before::Results<'_>,
) -> Entry {
    if harness != PI {
        return entry;
    }
    let mut changed = false;
    for part in &mut entry.parts {
        let PartBody::Tool(tool) = &part.body else {
            continue;
        };
        let answer = results.block(&entry.mid, &tool.call_id);
        let stored = |answer: &Value| {
            let mut blocks = rows.iter().flat_map(|row| result_blocks(harness, row));
            blocks.any(|(_, _, block)| std::ptr::eq(block, answer))
        };
        if answer.is_none_or(stored) {
            continue;
        }
        part.body = PartBody::Tool(ToolPart::new(
            &tool.call_id,
            &tool.name,
            tool.input.clone(),
            ToolStatus::Running,
        ));
        part.digest = body_digest(part.seal.clone(), &part.body);
        changed = true;
    }
    if changed {
        entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
    }
    entry
}

fn calls<'a>(harness: &str, raw: &'a Value) -> impl Iterator<Item = &'a str> {
    let (blocks, kind) = match harness {
        PI => (&raw["message"]["content"], "toolCall"),
        CLAUDE_CODE => (&raw["message"]["content"], "tool_use"),
        _ => (&raw["parts"], ""),
    };
    blocks
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(move |block| {
            if kind.is_empty() {
                block["functionCall"]["id"].as_str()
            } else if block["type"] == kind {
                block["id"].as_str()
            } else {
                None
            }
        })
}

fn assert_unique_calls(harness: &str, ordinal: u64, raw: &Value) -> Result<(), Refusal> {
    if harness != OPENCODE2 {
        let mut seen = HashSet::new();
        for call in calls(harness, raw) {
            if !seen.insert(call) {
                return Err(message_refusal(
                    ordinal,
                    raw["id"].as_str().unwrap_or(""),
                    "the message repeats a call id whose result is stored apart",
                ));
            }
        }
    }
    Ok(())
}

fn result_blocks<'a>(harness: &str, row: &'a Value) -> Vec<(usize, &'a str, &'a Value)> {
    match harness {
        PI => {
            let message = &row["message"];
            (message["role"] == "toolResult")
                .then(|| message["toolCallId"].as_str())
                .flatten()
                .map(|id| vec![(0, id, message)])
                .unwrap_or_default()
        }
        CLAUDE_CODE => row["message"]["content"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, block)| block["type"] == "tool_result")
            .filter_map(|(at, block)| Some((at, block["tool_use_id"].as_str()?, block)))
            .collect(),
        // The step in which Antigravity stored an empty answer holds nothing, not even the answer.
        // It is the answer's place all the same: a call has its result somewhere.
        ANTIGRAVITY => match antigravity::answered_nothing(row) {
            Some(id) => vec![(0, id, &*antigravity::NOTHING)],
            None => row["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
                .filter_map(|(at, block)| {
                    let result = block.get("functionResponse")?;
                    result.get("response")?;
                    Some((at, result["id"].as_str()?, result))
                })
                .collect(),
        },
        _ => Vec::new(),
    }
}

fn result_places(
    harness: &str,
    ordinal: u64,
    entry: &Entry,
    order: &BTreeMap<u64, String>,
    rows: &[Value],
    results: &before::Results<'_>,
) -> Result<Vec<ResultPlace>, Refusal> {
    let mut context = order
        .iter()
        .zip(rows)
        .take_while(|((&at, _), _)| at <= ordinal)
        .collect::<Vec<_>>();
    let (_, row) = context
        .pop()
        .expect("the requested row is among the context");
    result_blocks(harness, row)
        .into_iter()
        .map(|(index, id, block)| {
            let ((&call, _), owner) = context
                .iter()
                .rev()
                .copied()
                .find(|((_, mid), row)| {
                    calls(harness, row).any(|call| call == id)
                        && results
                            .block(mid, id)
                            .is_some_and(|answer| std::ptr::eq(answer, block))
                })
                .ok_or_else(|| {
                    message_refusal(
                        ordinal,
                        &entry.mid,
                        "the result's calling message cannot be resolved",
                    )
                })?;
            assert_unique_calls(harness, call, owner)?;
            Ok(ResultPlace {
                call,
                call_id: id.to_owned(),
                index,
            })
        })
        .collect()
}

/// The results of `entry`'s calls among the later messages read with it, in stored order.
fn later_results(
    harness: &str,
    entry: &Entry,
    order: &BTreeMap<u64, String>,
    rows: &[Value],
    results: &before::Results<'_>,
) -> Result<Vec<LaterResult>, Refusal> {
    let mut later = Vec::new();
    for (&at, row) in order.keys().zip(rows) {
        if at <= entry.ordinal {
            continue;
        }
        let blocks = result_blocks(harness, row);
        if blocks.is_empty() {
            // The step in which Antigravity stored an empty answer holds nothing, not even the
            // answer. It is the answer's place all the same.
            let id = (harness == ANTIGRAVITY)
                .then(|| antigravity::answered_nothing(row))
                .flatten();
            let answered = id.filter(|id| {
                let answer = results.block(&entry.mid, id);
                answer.is_some_and(|answer| std::ptr::eq(answer, &*antigravity::NOTHING))
            });
            if let Some((id, call)) = answered.and_then(|id| Some((id, call_of(entry, id)?))) {
                later.push(LaterResult {
                    part: call.id.clone(),
                    call_id: id.to_owned(),
                    ordinal: at,
                    index: 0,
                    slot: 0,
                });
            }
            continue;
        }
        let mid = row["id"].as_str().unwrap_or_default();
        let carrier = before::map_one(harness, row, at, &Default::default(), results)
            .map_err(|why| message_refusal(at, mid, why))?;
        // The message's own parts, by position. A message with results makes no calls, so
        // each of its part ids is the block's position.
        let own: Vec<usize> = carrier
            .iter()
            .flat_map(|carrier| &carrier.parts)
            .filter_map(|part| part.id.parse().ok())
            .collect();
        for (nth, &(index, id, block)) in blocks.iter().enumerate() {
            let answers = results
                .block(&entry.mid, id)
                .is_some_and(|answer| std::ptr::eq(answer, block));
            let Some(call) = call_of(entry, id).filter(|_| answers) else {
                continue;
            };
            later.push(LaterResult {
                part: call.id.clone(),
                call_id: id.to_owned(),
                ordinal: at,
                index,
                slot: nth + own.iter().filter(|&&part| part < index).count(),
            });
        }
    }
    Ok(later)
}

/// The part of `entry` that made the call `id`.
fn call_of<'a>(entry: &'a Entry, id: &str) -> Option<&'a Part> {
    let made = |part: &&Part| matches!(&part.body, PartBody::Tool(tool) if tool.call_id == id);
    entry.parts.iter().find(made)
}

/// `cuts` as the shared message has them, in the order of the calls. The runner stores a result as
/// one text followed by its files, so no result here needs an order of its own.
fn result_forms(entry: &Entry, cuts: &HashMap<String, ResultCut>) -> Vec<ResultForm> {
    let forms = entry.parts.iter().filter_map(|part| {
        Some(ResultForm {
            part: part.id.clone(),
            cut: Some(*cuts.get(&part.id)?),
            order: Vec::new(),
        })
    });
    forms.collect()
}

/// The recorded counts of lines and bytes the runner omitted from the results of `entry`'s calls.
fn result_cuts(
    runner: &Runner,
    reference: &str,
    session: &SessionRecord,
    raw: &Value,
    entry: &Entry,
    purpose: Purpose,
) -> Result<HashMap<String, ResultCut>, Refusal> {
    let calls: Vec<_> = entry
        .parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some((part.id.as_str(), tool)),
            _ => None,
        })
        .collect();
    if calls.is_empty() {
        return Ok(HashMap::new());
    }
    let keys = CallKeys::of(session);
    Ok(runner.store.read(reference, |tx| {
        let index = index_of(tx);
        let keyed = match session.harness.as_str() {
            CLAUDE_CODE => calls
                .iter()
                .map(|(_, tool)| {
                    keys.claude_code(&index, &entry.mid, &tool.call_id)
                        .map(Some)
                })
                .collect::<rusqlite::Result<Vec<_>>>()?,
            ANTIGRAVITY => calls
                .iter()
                .map(|(_, tool)| keys.step_call(tx, &entry.mid, &tool.call_id).map(Some))
                .collect::<rusqlite::Result<Vec<_>>>()?,
            _ => {
                let served = keys.of_message(&index, raw)?;
                let same = served.len() == calls.len()
                    && served
                        .iter()
                        .zip(&calls)
                        .all(|((id, _), (_, tool))| *id == tool.call_id);
                if !same {
                    return Ok(HashMap::new());
                }
                served.into_iter().map(|(_, keyed)| keyed).collect()
            }
        };
        let uses = super::super::harness_move::result_cuts::key_uses(keyed.iter().flatten())?;
        let mut cuts = HashMap::new();
        let mut shared = HashSet::new();
        for ((part, tool), keyed) in calls.iter().zip(&keyed) {
            let Some(keyed) = keyed else { continue };
            // Only a sealed reply assigns a shared count to the first call under its key.
            let first = if purpose == Purpose::Sealed {
                let mut first = Vec::new();
                keyed.recorded::<()>(|key| {
                    if uses[key] > 1 && shared.insert(key.to_owned()) {
                        first.push(key.to_owned());
                    }
                    Ok(None)
                })?;
                first
            } else {
                Vec::new()
            };
            if tool.provider_executed || tool.status == ToolStatus::Running {
                continue;
            }
            // A shared key doesn't say which result was cut. A count under the call's
            // own key can still name it if two calls arrived with the same original key.
            let mut cut = keyed.recorded(|key| {
                if uses[key] == 1 {
                    tx.result_cut(key)
                } else {
                    Ok(None)
                }
            })?;
            for key in first {
                if cut.is_some() {
                    break;
                }
                cut = tx.result_cut(&key)?;
            }
            if let Some(cut) = cut {
                cuts.insert((*part).to_owned(), cut);
            }
        }
        Ok(cuts)
    })?)
}
