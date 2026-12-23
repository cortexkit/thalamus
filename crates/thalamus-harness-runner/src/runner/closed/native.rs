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
use crate::runner::{
    call_identity::{index_of, CallKeys},
    call_records::unanswered_by_stop,
    host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI},
    store::{
        entries::Entry as Indexed, harness_content::served_if_unchanged, message_numbers::Numbers,
    },
};
use cortexkit_role_compaction::{
    part::{body_digest, PartBody, ToolPart, ToolStatus},
    read::{entry_digest, Entry},
};
use cortexkit_role_llm_runner::{live::tool_outcomes::CANCELLED, tool_result_limit::ResultCut};

mod media;

// Some hosts put tool results in separate messages. A calling message and its
// result can straddle a page boundary. Bound the indexed lookups so a malformed
// group cannot turn into a scan or an invented empty result.
const MAX_TOOL_CONTEXT: u64 = 512;
/// How many messages of a page are read from the harness together. Reading each alone would open
/// Antigravity's database once per message, which costs far more than the read.
const TOGETHER: u64 = 16;

/// What a message in use has beside its [`ClosedMessage`]. [`super::InUse`] explains it.
pub(super) struct Beside {
    pub native: Arc<Value>,
    pub later: Vec<LaterResult>,
    pub cuts: HashMap<String, ResultCut>,
}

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

pub(super) struct Rows<'a> {
    runner: &'a Runner,
    history: &'a ClosedHistory,
    session: &'a SessionRecord,
    cached: HashMap<u64, Arc<Row>>,
    /// Messages read together with an earlier one of the page, until their turn comes.
    ahead: HashMap<String, Value>,
    /// The last message that the page can hold.
    last: u64,
    in_use: bool,
    pub(super) work: ClosedWork,
}

impl<'a> Rows<'a> {
    pub(super) fn new(
        runner: &'a Runner,
        history: &'a ClosedHistory,
        session: &'a SessionRecord,
        last: u64,
        in_use: bool,
    ) -> Self {
        Self {
            runner,
            history,
            session,
            cached: HashMap::new(),
            ahead: HashMap::new(),
            last,
            in_use,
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
        let raw = match self.ahead.remove(&mid) {
            Some(raw) => Some(raw),
            None => self
                .original(ordinal, &mid)
                .await
                .map_err(|why| refuse(&why))?,
        };
        let raw =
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
                &raw
            };
            let served = served_if_unchanged(
                profile,
                session.cleans_replies(),
                body,
                &indexed.entry_digest,
            )
            .map_err(|why| refuse(&why))?
            .ok_or_else(|| refuse("the native message has changed since it was indexed"))?;
            if indexed.raw.is_empty() {
                indexed.raw = served.to_string();
            }
            let at = indexed.ordinal;
            let (checked, lost, row) = self.runner.store.read(reference, |tx| {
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
                    Numbered::Known(numbers)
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
            raw: Arc::new(raw),
            indexed,
            numbers,
        });
        self.cached.insert(ordinal, row.clone());
        Ok(row)
    }

    /// The harness's own message `mid`, and with it those that the page needs next.
    async fn original(&mut self, ordinal: u64, mid: &str) -> Result<Option<Value>, String> {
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
        self.originals(vec![mid.to_owned()])
            .await
            .map(|mut found| found.remove(mid))
    }

    /// The harness's own messages `mids`. A step that Antigravity has emptied comes from its
    /// saved copy; the index proves that the copy is the original.
    async fn originals(&self, mids: Vec<String>) -> Result<HashMap<String, Value>, String> {
        let (runner, reference, session) = (self.runner, &self.history.reference, self.session);
        if session.harness != ANTIGRAVITY && session.host.is_some() {
            return Ok(runner
                .host_messages_if_present(reference, session, &mids)
                .await);
        }
        let reader = runner
            .store
            .read(reference, |tx| tx.content_reader())
            .map_err(|error| error.to_string())?;
        if session.harness == CLAUDE_CODE {
            return tokio::task::spawn_blocking(move || {
                let mids: Vec<&str> = mids.iter().map(String::as_str).collect();
                reader.transcript_rows(&mids, super::super::store::entries::MAX_ENTRY_BYTES)
            })
            .await
            .map_err(|error| error.to_string())?;
        }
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
        let (order, ordered) = self.tool_context(ordinal, mid, raw).await?;
        let results = before::Results::of(harness, &order, &ordered);
        let known = self
            .runner
            .compaction_known(reference, self.session, &ordered)
            .await
            .map_err(|error| refuse(&error.message))?;
        let entry = before::map_one(harness, raw, ordinal, &known, &results)
            .map_err(refuse)?
            .ok_or_else(|| refuse("the index names a message that is not a neutral entry"))?;
        // A sealed message is all that is left once the harness's copy is gone, so it can't lack
        // a block. In a move the destination decides about a block that only a provider reads.
        if harness == CLAUDE_CODE && !self.in_use {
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
        let entry = if self.in_use {
            entry
        } else {
            without_filler(harness, entry, &ordered, &results)
        };
        let entry = if row.indexed.is_some() {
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
        let entry = match runner.compaction() {
            Some(compaction) => compaction
                .sessions
                .full_read_entry(reference, &entry, self.history.model.as_ref())
                .map_err(|why| refuse(&why))?,
            None => entry,
        };
        let tag_base = match row.numbers {
            Numbered::Lost(high) => tag_base.max(high),
            Numbered::Known(_) => tag_base,
        };
        let mut facts = match row.indexed.as_ref() {
            Some(indexed) => {
                let native = runner
                    .closed_read_row(reference, self.session, indexed)
                    .await
                    .map_err(|error| refuse(&error.message))?;
                let facts = serde_json::from_str(&native)
                    .map_err(|_| refuse("the read facts could not be decoded"))?;
                read_facts(facts)
            }
            None => Default::default(),
        };
        if !self.in_use && row.indexed.is_some() {
            if harness == CLAUDE_CODE {
                add_unreported_calls(runner, reference, mid, &mut facts)
                    .map_err(|error| refuse(&error.message))?;
            }
            name_carriers(&entry, &mut facts);
        }
        let media = media::collect(runner, reference, self.session, &entry, raw, &results).await?;
        let places = result_places(harness, ordinal, &entry, &order, &ordered, &results)?;
        let cuts = result_cuts(runner, reference, self.session, raw, &entry)?;
        let beside = if self.in_use {
            Some(Beside {
                native: row.raw.clone(),
                later: later_results(harness, &entry, &order, &ordered, &results)?,
                cuts: cuts.clone(),
            })
        } else {
            None
        };
        let forms = result_forms(&entry, &cuts);
        let message = NeutralMessage {
            entry,
            tag_base: Some(tag_base),
            facts,
            results: places,
            results_inline: harness == OPENCODE2,
            result_forms: forms,
            media,
            signatures: Vec::new(),
            listed: row.indexed.is_some(),
        };
        Ok((message, beside))
    }

    async fn tool_context(
        &mut self,
        ordinal: u64,
        mid: &str,
        raw: &Value,
    ) -> Result<(BTreeMap<u64, String>, Vec<Value>), Refusal> {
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

/// Add the calls of a Claude Code message whose start Claude Code never reported. `session.read`
/// leaves such a call out of `tool_times`, but its display row shows the definition it ran under,
/// its times and a stop, from the runner's own records. A sealed message is all that is left later,
/// so it has to have them.
fn add_unreported_calls(
    runner: &Runner,
    reference: &str,
    mid: &str,
    facts: &mut Map<String, Value>,
) -> Result<(), Refusal> {
    let run = facts.get("run").and_then(|run| run["run_id"].as_str());
    let run = run.map(str::to_owned);
    let calls = facts.get("tool_calls").and_then(Value::as_array).cloned();
    let times = facts.get("tool_times").and_then(Value::as_array);
    let mut times = times.cloned().unwrap_or_default();
    let reported = times.len();
    for call in calls.into_iter().flatten() {
        let (Some(id), Some(key)) = (call["tool_call_id"].as_str(), call["call_key"].as_str())
        else {
            continue;
        };
        if times.iter().any(|time| time["tool_call_id"] == id) {
            continue;
        }
        // A call that came from another session is recorded under this session's own key, too.
        let pin = match runner.claude_call_pin(reference, key)? {
            None => runner.claude_call_pin(reference, &format!("{mid}/{id}"))?,
            pin => pin,
        };
        let (recorded, stopped) = runner.store.read(reference, |tx| {
            let stopped = match run.as_deref() {
                Some(run) => unanswered_by_stop(tx, key, Some(run))?,
                None => false,
            };
            Ok((tx.call_times(key)?, stopped))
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
        add("unanswered", stopped.then(|| json!(CANCELLED)));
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
        ANTIGRAVITY => row["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter_map(|(at, block)| {
                Some((
                    at,
                    block["functionResponse"]["id"].as_str()?,
                    block["functionResponse"].get("response")?,
                ))
            })
            .collect(),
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
            let call = entry
                .parts
                .iter()
                .find(|part| matches!(&part.body, PartBody::Tool(tool) if tool.call_id == id));
            let Some(call) = call.filter(|_| answers) else {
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

/// What the runner recorded that its cut left out of the results of `entry`'s calls. Two
/// calls of one message under one key can't be told apart, so neither gets counts.
fn result_cuts(
    runner: &Runner,
    reference: &str,
    session: &SessionRecord,
    raw: &Value,
    entry: &Entry,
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
        let mut uses = HashMap::new();
        for keyed in keyed.iter().flatten() {
            *uses.entry(keyed.key.as_str()).or_insert(0) += 1;
        }
        let mut cuts = HashMap::new();
        for ((part, tool), keyed) in calls.iter().zip(&keyed) {
            let Some(keyed) = keyed.as_ref().filter(|keyed| {
                uses[keyed.key.as_str()] == 1
                    && !tool.provider_executed
                    && tool.status != ToolStatus::Running
            }) else {
                continue;
            };
            if let Some(cut) = keyed.recorded(|key| tx.result_cut(key))? {
                cuts.insert((*part).to_owned(), cut);
            }
        }
        Ok(cuts)
    })?)
}
