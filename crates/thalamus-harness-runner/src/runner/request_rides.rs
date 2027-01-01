//! The `tool_result` delivery mode (llm-runner `delivery_order`) on a host whose plugin
//! renders each model request itself and asks the module first (OpenCode 2, Pi), or whose
//! requests the module renders itself (Claude Code's gateway).
//!
//! A send whose list puts `tool_result` first waits, queued, for a model request that
//! sends a tool result for the first time. When the plugin asks for a request's surface,
//! the host's newest finished messages are already stored, so the newest assistant
//! message is the one whose results this request carries. If it asked for tool results
//! (`finish: "tool-calls"`) and no earlier request carried sends on them, each waiting
//! send lands on its last completed tool call. The landing is recorded durably before the
//! surface answers, and is the send's whole record: the send has no transcript entry of
//! its own, and readers are served it as a notice on the message holding that result
//! (`notices`). The host's stored tool result is never changed.
//!
//! A render plan lists the sends riding each tool part so the plugin can append the
//! same text whenever it renders that result. OpenCode 2 can also receive rides in
//! the tool call's answer when its next request goes out without asking. A
//! session whose plan names a compaction provider renders from its view's plan, whose
//! tool parts carry their `delivered` lists. Any other session renders no plan, so the
//! module answers a rides-only plan ([`RidePlan`]) for it, planned the same way.
//!
//! Claude Code stores a reply only once the next model request is on its way, so when
//! its gateway asks, the reply whose results the request carries isn't stored yet. The
//! host names the carrying call from the request itself ([`RequestCarrier`]), and renders
//! the landed sends from [`Runner::request_rides`].
use super::tool_result::{delivered_item, entry_mid, landings, ride_forms, Landing, SEPARATOR};
use super::*;
use cortexkit_compaction_view::render::PlanItem;
use cortexkit_role_compaction::part::{Part, PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::{Entry, Role};
use cortexkit_role_llm_runner::{
    delivery_order::{Boundary, EntryDelivery, Mode},
    send::delivered_as,
};

/// The metadata key that marks an entry the runner holds and the host doesn't: the
/// codec reads it back as the entry's `runner` origin.
pub const RUNNER_ENTRY_KEY: &str = "cortexkit_runner_entry";

/// How many passes a request's landing makes while the session changes each time the
/// lock is released for the harness to serve the carrying reply. A pass after the first
/// finds that reply kept, so it releases the lock again only if a newer reply was stored
/// meanwhile, which a host waiting on this very request doesn't do. Past this many, the
/// landing fails as one that can't be recorded does, and the host refuses the request.
const RIDE_PASSES: usize = 3;

/// The tool call a request's fresh tool results can carry a send on: in `message`, a
/// stored assistant row that asked for tool results, its last tool call that has its
/// result. Its message id, its position in the row's content and its call key: on
/// OpenCode 2 `<message id>/<call id>`, its last completed tool item; on Pi the call's
/// own id, its last `toolCall` block (Pi sends a request only once every call of the
/// step has its result entry).
fn carrier(harness: &str, message: &Value) -> Option<(String, u32, String)> {
    let mid = message["id"].as_str()?.to_owned();
    let (index, call_key) = if harness == "pi" {
        let reply = &message["message"];
        if message["type"] != "message"
            || reply["role"] != "assistant"
            || reply["stopReason"] != "toolUse"
        {
            return None;
        }
        let (index, block) = reply["content"]
            .as_array()?
            .iter()
            .enumerate()
            .rev()
            .find(|(_, block)| block["type"] == "toolCall")?;
        (index, block["id"].as_str()?.to_owned())
    } else {
        if message["type"] != "assistant" || message["finish"] != "tool-calls" {
            return None;
        }
        let (index, item) = message["content"]
            .as_array()?
            .iter()
            .enumerate()
            .rev()
            .find(|(_, item)| item["type"] == "tool" && item["state"]["status"] == "completed")?;
        (index, format!("{mid}/{}", item["id"].as_str()?))
    };
    Some((mid, u32::try_from(index).ok()?, call_key))
}

/// The row-shaped copy in a send's landing record, not a separate transcript entry.
/// It holds the text, marked as the runner's and as delivered in `mode` with the tool result
/// `call_key`. On Pi, which has no metadata member, the marks sit on the entry itself.
pub(super) fn entry(
    harness: &str,
    mid: &str,
    call_key: &str,
    text: &str,
    at: u64,
    mode: Mode,
) -> Value {
    let delivered = EntryDelivery::new(mode).with_call_key(call_key);
    if harness == "pi" {
        return json!({
            "type": "message",
            "id": mid,
            "parentId": null,
            "timestamp": crate::runner::store::entry_codec::pi::timestamp(at),
            "message": {"role": "user", "content": [{"type": "text", "text": text}], "timestamp": at},
            crate::runner::store::entry_codec::opencode2::DELIVERY_KEY: delivered,
            RUNNER_ENTRY_KEY: true,
        });
    }
    json!({
        "id": mid,
        "type": "user",
        "time": {"created": at},
        "text": text,
        "metadata": {
            crate::runner::store::entry_codec::opencode2::DELIVERY_KEY: delivered,
            RUNNER_ENTRY_KEY: true,
        },
    })
}

/// The sends riding tool results in a session that renders no compaction plan, as the
/// view library's plan items: one entry per message that carries a ride, holding only
/// its carrying tool parts, each listing its rides (`rides`) as a full render plan
/// would. The plugin reads rides only from plan items, from this or from a full plan.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RidePlan {
    pub items: Vec<PlanItem>,
    /// The parts the session's signed floor leaves out ([`super::signed_floor`]), in the
    /// host plan's `drop` form: by message id, the ids of the parts each message leaves
    /// out. The plugin takes them out of the host's messages. Left out when there are none.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub drop: BTreeMap<String, Vec<String>>,
}

impl RidePlan {
    /// `rides` with the parts the session's signed floor leaves out, `drops`: `None` when
    /// the plan would carry neither.
    pub fn with_drops(
        rides: Option<RidePlan>,
        drops: &BTreeMap<String, Vec<String>>,
    ) -> Option<RidePlan> {
        if drops.is_empty() {
            return rides;
        }
        Some(RidePlan {
            items: rides.map(|rides| rides.items).unwrap_or_default(),
            drop: drops.clone(),
        })
    }
}

/// The tool call whose result a model request sends for the first time, as a host that
/// renders the request in the module names it from the request: the assistant message
/// holding the call, the call's position in that message's content and its key, and
/// where readers are told the result stands, the message holding the result and the
/// result's position in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestCarrier {
    pub mid: String,
    pub part: u32,
    pub call_key: String,
    pub result: (String, u32),
}

/// Where a model request's carrying call is found.
#[derive(Clone, Copy)]
enum Carried<'a> {
    /// In the session's newest stored reply, read from the harness (OpenCode 2, Pi).
    Stored,
    /// As the host named it from the request; `None` when the request sends no tool
    /// result for the first time.
    Named(Option<&'a RequestCarrier>),
    /// The call the host is answering now ([`Runner::land_answered_rides`]): no request
    /// has carried its result yet.
    Answered(&'a RequestCarrier),
}

/// A landed send as a host that renders its requests in the module places it: the
/// assistant message holding the call whose result carried it, that call's key, the
/// send's text, and whether it went out as a turn note (`turn_notes`) rather than
/// appended to the result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LandedRide {
    pub mid: String,
    pub call_key: String,
    pub text: String,
    pub note: bool,
}

/// The contract part id of a landing's carrying tool part, as the session's harness
/// maps it (`crate::neutral::opencode2`, `crate::neutral::pi`): on Pi the call's own id,
/// on OpenCode 2 the tool item's position in its message's content.
fn carrying_part_id(harness: &str, landing: &Landing) -> String {
    if harness == "pi" {
        landing.call_key.clone()
    } else {
        landing.part.to_string()
    }
}

/// The rides-only plan of `landings` (in delivery order), or `None` when there are none.
/// Each carrying message becomes an entry at its ordinal in the runner's index
/// (`ordinal`) holding only its carrying tool parts, in host order, with each part's
/// `delivered` list as the compaction contract gives it. The view library then plans
/// them with no view, so the rides it lists are those a full plan would list.
fn ride_plan(
    harness: &str,
    landings: &[(&SendRecord, &Landing)],
    ordinal: impl Fn(&str) -> Option<u64>,
) -> Result<Option<RidePlan>, Error> {
    // By message, then by carrying part: the sends that rode it, in delivery order.
    let mut carried: BTreeMap<&str, BTreeMap<u32, (String, Vec<_>)>> = BTreeMap::new();
    for (send, landing) in landings {
        let Some(item) = delivered_item(send, landing) else {
            continue;
        };
        carried
            .entry(landing.mid.as_str())
            .or_default()
            .entry(landing.part)
            .or_insert_with(|| (carrying_part_id(harness, landing), Vec::new()))
            .1
            .push((landing.call_key.clone(), item));
    }
    if carried.is_empty() {
        return Ok(None);
    }
    let mut entries: Vec<Entry> = carried
        .into_iter()
        .map(|(mid, parts)| {
            let parts = parts
                .into_values()
                .map(|(id, rides)| {
                    let call_key = rides[0].0.clone();
                    // OpenCode 2's call key names the message too; the call id follows.
                    let call_id = call_key
                        .strip_prefix(&format!("{mid}/"))
                        .unwrap_or(&call_key)
                        .to_owned();
                    let delivered = rides.into_iter().map(|(_, item)| item).collect();
                    let tool = ToolPart::new(call_id, "", Value::Null, ToolStatus::Completed)
                        .with_delivered(delivered);
                    Part::new(id, PartBody::Tool(tool))
                })
                .collect();
            // Only the ordinal and the parts reach the plan; when the message was
            // written doesn't.
            Entry::new(ordinal(mid).unwrap_or(0), mid, Role::Assistant, 0, parts)
        })
        .collect();
    entries.sort_by_key(|entry| entry.ordinal);
    let planned = cortexkit_compaction_view::render::plan(&entries, &[])
        .map_err(|refusal| format!("the rides don't plan: {refusal:?}"))?;
    Ok(Some(RidePlan {
        items: planned.items,
        drop: BTreeMap::new(),
    }))
}

/// The live sends of `session` that a model request sending a tool result for the first
/// time would carry, by their position in `sends`, each with the mode it lands in.
/// `notes_supported` says whether the request's model takes turn notes, which decides the
/// mode of a send that may go as one; `boundary` is the request's boundary.
pub(super) fn waiting_for_a_result(
    lineage: &str,
    sends: &[SendRecord],
    notes_supported: bool,
    describe: &cortexkit_role_llm_runner::describe::RoleDescribe,
    boundary: Boundary,
    now: u64,
    running: Option<super::temperature::Terms>,
) -> Vec<(usize, Mode)> {
    sends
        .iter()
        .enumerate()
        .filter(|(_, send)| {
            send.lineage == lineage
                && send.state == SendState::Accepted
                && send.delivery.is_empty()
                && send.prompt.is_some()
                && running.is_none_or(|run| run.admit(send))
        })
        .filter_map(|(index, send)| {
            let ordered = send.ordered.as_ref()?;
            if ordered.withdraw_requested || ordered.expires_at_ms.is_some_and(|at| now >= at) {
                return None;
            }
            let note = notes_supported
                && send
                    .prompt
                    .as_deref()
                    .is_some_and(|text| super::turn_notes::eligible(ordered, text));
            let boundary = if note {
                super::delivery::turn_note_boundary(boundary)
            } else {
                boundary
            };
            match cortexkit_role_llm_runner::delivery_order::choose(
                &super::delivery::declared_modes(&ordered.modes, describe),
                &boundary,
            ) {
                Some(mode @ (Mode::ToolResult | Mode::TurnSystem | Mode::TurnSystemCleared)) => {
                    Some((index, mode))
                }
                _ => None,
            }
        })
        .collect()
}

/// What rode on the tool results of one message: by call key, each text with the index of the
/// tool part that carried it. Two calls of a reply can have the same key.
pub(super) type ResultRides = BTreeMap<String, Vec<(u32, String)>>;

impl Runner {
    // A waiting send with no explicit choice can join any run, so ordinary requests
    // need no run read just to find out whether such a send is waiting.
    pub(super) fn waiting_join_terms(
        &self,
        reference: &str,
        lineage: &str,
        sends: &[SendRecord],
    ) -> Result<Option<super::temperature::Terms>, Error> {
        if !sends.iter().any(super::temperature::Terms::named_by) {
            return Ok(None);
        }
        let runs: Vec<super::read::RunMeta> = self.store.read(reference, |tx| tx.live_runs())?;
        Ok(Some(
            runs.iter()
                .rev()
                .find(|run| run.lineage == lineage && run.state == "active")
                .or_else(|| {
                    runs.iter()
                        .find(|run| run.lineage == lineage && run.state == "pending")
                })
                .map_or_else(Default::default, super::temperature::Terms::of),
        ))
    }

    /// Whether a send of the session waits to join a running turn as a steer: one the
    /// next run's start can't deliver itself (it lists no `idle_start`, or another send
    /// starts the run), so the run's first model step delivers it, at the boundary
    /// [`super::delivery::choose`] picks a steer for. A run whose first request went out
    /// without asking would leave such a send waiting through the whole run.
    pub(crate) fn steer_waits(&self, session_ref: &str) -> Result<bool, Error> {
        let sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.live_sends())?;
        if sends.is_empty() {
            return Ok(false);
        }
        let Some((lineage, harness)) = self.store.read(session_ref, |tx| {
            tx.session_projection::<(String, String)>(&["$.lineage", "$.harness"])
        })?
        else {
            return Ok(false);
        };
        let describe = self.delivery_describe(&harness);
        let now = self.now();
        let running = self.waiting_join_terms(session_ref, &lineage, &sends)?;
        Ok(sends.iter().any(|send| {
            send.lineage == lineage
                && send.state == SendState::Accepted
                && send.delivery.is_empty()
                && send.prompt.is_some()
                && running.is_none_or(|run| run.admit(send))
                && send.ordered.as_ref().is_some_and(|ordered| {
                    !ordered.withdraw_requested
                        && !ordered.expires_at_ms.is_some_and(|at| now >= at)
                        && super::delivery::choose(ordered, true, false, false, &describe)
                            == Some(Mode::Steer)
                })
        }))
    }

    /// Whether a send of the session waits for a model request that sends a tool result
    /// for the first time, on a model that takes turn notes or not: what
    /// [`Self::land_request_rides`] would find to land at such a request now.
    pub fn send_waits_for_a_result(&self, session_ref: &str) -> Result<bool, Error> {
        // Asked for every settled tool call: the live sends come first, as most calls
        // find none, and then only the two members of the session's record the check
        // reads, not the whole record (a head's holds its plan).
        let sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.live_sends())?;
        if sends.is_empty() {
            return Ok(false);
        }
        let Some((lineage, harness)) = self.store.read(session_ref, |tx| {
            tx.session_projection::<(String, String)>(&["$.lineage", "$.harness"])
        })?
        else {
            return Ok(false);
        };
        let boundary = Boundary::default()
            .with_tool_result()
            .with_run_in_progress();
        let describe = self.delivery_describe(&harness);
        let now = self.now();
        let running = self.waiting_join_terms(session_ref, &lineage, &sends)?;
        Ok([false, true].into_iter().any(|notes| {
            !waiting_for_a_result(&lineage, &sends, notes, &describe, boundary, now, running)
                .is_empty()
        }))
    }

    /// Land the `tool_result` and turn-note sends waiting for this model request (see the
    /// module's doc and `turn_notes`). `model` is the model the request goes to, as
    /// the plugin names it. Called before the request's plan is built, so the plan lists
    /// each send on the tool part it landed on. A landing changes the carrying entry (its
    /// tool part's `delivered` list), so the session's compaction provider hears of it in a
    /// notice.
    pub async fn land_request_rides(
        self: &Arc<Self>,
        session_ref: &str,
        model: Option<&str>,
    ) -> Result<(), Error> {
        self.land_rides(session_ref, model, Carried::Stored)
            .await
            .map(|_| ())
    }

    /// [`Self::land_request_rides`] for a host that renders its requests in the module and
    /// names the carrying call from the request itself: `carrier`, or `None` when the
    /// request sends no tool result for the first time, in which case nothing lands and
    /// only the request's model is kept. Every model request of the session comes here, so
    /// the session always knows the model of its newest one.
    pub async fn land_request_rides_on(
        self: &Arc<Self>,
        session_ref: &str,
        model: Option<&str>,
        carrier: Option<&RequestCarrier>,
    ) -> Result<(), Error> {
        self.land_rides(session_ref, model, Carried::Named(carrier))
            .await
            .map(|_| ())
    }

    /// Land the sends waiting for a tool result on the call the host is about to answer,
    /// `carrier`, and say whether any landed. For a host whose plugin sends a request that
    /// follows a tool result without asking the module first: the call's answer is the
    /// last moment the module is in the path before that request, so the sends land here
    /// and the answer carries them ([`Self::rides_on_call`]).
    ///
    /// Only sends that land as plain rides do. While one of the waiting sends would go
    /// out as a turn note, nothing lands: which notes a request lists follows its plan
    /// (`turn_notes`), so that request asks, and they land there.
    pub(crate) async fn land_answered_rides(
        self: &Arc<Self>,
        session_ref: &str,
        carrier: &RequestCarrier,
    ) -> Result<bool, Error> {
        self.land_rides(session_ref, None, Carried::Answered(carrier))
            .await
    }

    /// What the answer to the settled tool call `call_key` (`<message id>/<call id>`, as
    /// OpenCode 2's plugin names a call) carries for the request that follows: the sends
    /// riding that call's result ([`Self::rides_on_call`]), after the sends waiting for a
    /// tool result have landed on it when the call `completed`
    /// ([`Self::land_answered_rides`]). A send lands only on a completed call, as it does
    /// at a request.
    ///
    /// A landing records the call's place in its message, which is read here from that
    /// one message on the host: a reply's parts up to a call are stored and final once
    /// the call runs, while the runner's own intake of the reply may still be behind.
    /// A send that can't land (the call isn't found there, or the record can't be
    /// written) keeps waiting, so the request that follows asks, and it lands there.
    pub async fn answered_rides(
        self: &Arc<Self>,
        session_ref: &str,
        call_key: &str,
        completed: bool,
    ) -> Result<Vec<Value>, Error> {
        let Some((mid, call_id)) = call_key.split_once('/') else {
            return Ok(Vec::new());
        };
        if completed && self.send_waits_for_a_result(session_ref)? {
            let place = match self.session(session_ref).map_err(|r| r.message)? {
                Some(session) => self
                    .host_message(&session, mid)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|message| {
                        message["content"]
                            .as_array()?
                            .iter()
                            .position(|item| item["type"] == "tool" && item["id"] == call_id)
                    })
                    .and_then(|place| u32::try_from(place).ok()),
                None => None,
            };
            match place {
                Some(part) => {
                    let carrier = RequestCarrier {
                        mid: mid.to_owned(),
                        part,
                        call_key: call_key.to_owned(),
                        result: (mid.to_owned(), part),
                    };
                    if let Err(error) = self.land_answered_rides(session_ref, &carrier).await {
                        tracing::warn!(target: "runner", session = %session_ref, %call_key, %error,
                            "a send waiting for a tool result could not land on the call being answered");
                    }
                }
                None => {
                    tracing::warn!(target: "runner", session = %session_ref, %call_key,
                        "the call being answered was not found in its stored reply; a waiting send lands at the next request");
                }
            }
        }
        self.rides_on_call(session_ref, mid, call_key)
    }

    /// The sends riding the result of the call `call_key` of message `mid`, in delivery
    /// order, as a render plan lists them on that tool part (the view library's rides):
    /// what a tool call's answer carries, so the plugin appends each one's text to that
    /// result as a request rendered from a plan does. Read through the index of the
    /// message's landed sends. A send that went out as a turn note isn't a ride.
    pub(crate) fn rides_on_call(
        &self,
        session_ref: &str,
        mid: &str,
        call_key: &str,
    ) -> Result<Vec<Value>, Error> {
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(Vec::new());
        };
        let sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.tool_result_sends_on(&[mid]))?;
        let on_call: Vec<(&SendRecord, &Landing)> = landings(&sends, &session.lineage)
            .into_iter()
            .filter(|(send, landing)| {
                landing.call_key == call_key && !super::turn_notes::is_note(send)
            })
            .collect();
        let Some(plan) = ride_plan(&session.harness, &on_call, |_| Some(0))? else {
            return Ok(Vec::new());
        };
        let items = serde_json::to_value(&plan.items)?;
        Ok(items[0]["parts"][0]["rides"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// The sends riding the tool results of messages `mids`, by the id of the call whose
    /// result each rides (a call key's call part on OpenCode 2), as [`Self::rides_on_call`]
    /// lists each call's: what a request appending those messages must add to their results.
    /// A call with no ride is absent.
    pub fn rides_by_call(
        &self,
        session_ref: &str,
        mids: &[&str],
    ) -> Result<BTreeMap<String, Vec<Value>>, Error> {
        let mut found = BTreeMap::new();
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(found);
        };
        let sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.tool_result_sends_on(mids))?;
        let all: Vec<(&SendRecord, &Landing)> = landings(&sends, &session.lineage)
            .into_iter()
            .filter(|(send, _)| !super::turn_notes::is_note(send))
            .collect();
        let mut calls: Vec<(&str, &str)> = all
            .iter()
            .map(|(_, landing)| (landing.mid.as_str(), landing.call_key.as_str()))
            .collect();
        calls.sort_unstable();
        calls.dedup();
        for (mid, call_key) in calls {
            let on_call: Vec<(&SendRecord, &Landing)> = all
                .iter()
                .filter(|(_, landing)| landing.mid == mid && landing.call_key == call_key)
                .copied()
                .collect();
            let Some(plan) = ride_plan(&session.harness, &on_call, |_| Some(0))? else {
                continue;
            };
            let items = serde_json::to_value(&plan.items)?;
            let Some(rides) = items[0]["parts"][0]["rides"]
                .as_array()
                .filter(|r| !r.is_empty())
            else {
                continue;
            };
            let call = call_key
                .strip_prefix(&format!("{mid}/"))
                .unwrap_or(call_key);
            found.insert(call.to_owned(), rides.clone());
        }
        Ok(found)
    }

    async fn land_rides(
        self: &Arc<Self>,
        session_ref: &str,
        model: Option<&str>,
        carried: Carried<'_>,
    ) -> Result<bool, Error> {
        let landed = {
            let mut guard = Some(self.lock(session_ref).await);
            let mut passes = 1;
            loop {
                match self
                    .land_request_tool_results(session_ref, model, carried, &mut guard)
                    .await
                {
                    // The session changed while its lock was released for the harness to
                    // serve the carrying reply. Nothing is written before that read, so
                    // the pass landed nothing: it runs again from the start, under the
                    // lock. The reply it read is kept, so the next pass asks the harness
                    // again only if a newer reply was stored meanwhile.
                    Err(error) if super::io_phase::stale(&error) && passes < RIDE_PASSES => {
                        passes += 1;
                    }
                    landed => break landed?,
                }
            }
        };
        if landed {
            self.compaction_wrote(session_ref);
        }
        Ok(landed)
    }

    /// Every send the session's history carries on a tool result, in landing order, for a
    /// host that renders each request from these records ([`LandedRide`]). A turn note
    /// a report ended is no longer rendered, as on the hosts whose auth plugin places
    /// notes (`turn_notes`).
    pub fn request_rides(&self, session_ref: &str) -> Result<Vec<LandedRide>, Error> {
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(Vec::new());
        };
        let sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.tool_result_sends())?;
        Ok(landings(&sends, &session.lineage)
            .into_iter()
            .filter(|(send, _)| {
                send.ordered
                    .as_ref()
                    .is_none_or(|ordered| ordered.turn_note_skipped.is_none())
            })
            .map(|(send, landing)| LandedRide {
                mid: landing.mid.clone(),
                call_key: landing.call_key.clone(),
                text: landing
                    .rendered
                    .strip_prefix(SEPARATOR)
                    .unwrap_or(&landing.rendered)
                    .to_owned(),
                note: super::turn_notes::is_note(send),
            })
            .collect())
    }

    /// The rendered suffixes of the tool results carried by the indexed assistant
    /// messages in this page, by message and call, each with the index of the tool part that
    /// carried it. A turn note was not appended to a tool result.
    pub(super) fn result_ride_suffixes(
        &self,
        session_ref: &str,
        lineage: &str,
        mids: &[&str],
    ) -> Result<BTreeMap<String, ResultRides>, Error> {
        let sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.tool_result_sends_on(mids))?;
        let mut results = BTreeMap::<String, ResultRides>::new();
        for (send, landing) in landings(&sends, lineage) {
            if !super::turn_notes::is_note(send) {
                results
                    .entry(landing.mid.clone())
                    .or_default()
                    .entry(landing.call_key.clone())
                    .or_default()
                    .push((landing.part, landing.rendered.clone()));
            }
        }
        Ok(results)
    }

    /// The rides-only plan of a model request of a session that renders no compaction
    /// plan: every send its history carries on a tool result ([`RidePlan`]). Read
    /// through the index of such sends and the entry index, so a long session costs no
    /// more than the messages that carry rides. `None` when no send has landed.
    pub fn request_ride_plan(&self, session_ref: &str) -> Result<Option<RidePlan>, Error> {
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(None);
        };
        let sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.tool_result_sends())?;
        let landings = landings(&sends, &session.lineage);
        if landings.is_empty() {
            return Ok(None);
        }
        let mids: std::collections::BTreeSet<&str> = landings
            .iter()
            .map(|(_, landing)| landing.mid.as_str())
            .collect();
        let ordinals: BTreeMap<&str, u64> = self.store.read(session_ref, |tx| {
            let mut found = BTreeMap::new();
            for mid in &mids {
                if let Some(ordinal) = tx.entry_ordinal(&session.lineage, mid)? {
                    found.insert(*mid, ordinal);
                }
            }
            Ok(found)
        })?;
        ride_plan(&session.harness, &landings, |mid| {
            ordinals.get(mid).copied()
        })
    }

    /// Lands the waiting `tool_result` and turn-note sends the request's fresh tool
    /// results can carry, and says whether any landed. Callers hold the session's lock in
    /// `guard`, which a read of the carrying reply from the harness releases
    /// ([`Runner::fill_bodies_unlocked`]); the error then names a session that changed
    /// meanwhile ([`super::io_phase::stale`]), and nothing was written.
    ///
    /// The session keeps the model of its newest request (`turn_notes::Support::current`),
    /// written only when it changes: a queued send that could go out as a turn note is
    /// held for the next request only while that model takes notes.
    async fn land_request_tool_results(
        &self,
        session_ref: &str,
        model: Option<&str>,
        carried: Carried<'_>,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<bool, Error> {
        let Some(mut session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(false);
        };
        if session.expired_at.is_some() {
            return Ok(false);
        }
        let model_changed =
            model.is_some_and(|model| session.turn_notes.current.as_deref() != Some(model));
        if model_changed {
            session.turn_notes.current = model.map(str::to_owned);
        }
        let landed = self
            .land_waiting_sends(session_ref, &mut session, model, carried, guard)
            .await?;
        // A landing wrote the session record, the new model with it.
        if model_changed && !landed {
            let now = self.now();
            self.store
                .write(session_ref, |tx| tx.put_session(&session, now))?;
        }
        Ok(landed)
    }

    /// [`Self::land_request_tool_results`] for `session`, as read under the lock.
    ///
    /// The waiting sends are found first, through their own index: a request with none
    /// waiting (nearly every one) reads no reply from the harness and writes nothing. So
    /// such a request doesn't record that it carried its results, and a request sent again
    /// with the same results (a retry) can still carry a send that arrived in between.
    async fn land_waiting_sends(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        model: Option<&str>,
        carried: Carried<'_>,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<bool, Error> {
        let now = self.now();
        // A model request is going out, so a run is in progress: a list naming `steer`
        // before `tool_result` was already steered at an earlier boundary.
        let boundary = Boundary::default()
            .with_tool_result()
            .with_run_in_progress();
        // A call being answered names no model: its result goes to the model of the
        // session's newest request.
        let answered = matches!(carried, Carried::Answered(_));
        let current = session.turn_notes.current.clone();
        let model = if answered { current.as_deref() } else { model };
        // A turn note is possible here only for a send whose own text may take system
        // authority, and only on a model the auth plugin said takes notes.
        let notes_supported = session.turn_notes.supports(model);
        let describe = self.delivery_describe(&session.harness);
        // Only sends still waiting can land.
        let sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.live_sends())?;
        let running = self.waiting_join_terms(session_ref, &session.lineage, &sends)?;
        let waiting = waiting_for_a_result(
            &session.lineage,
            &sends,
            notes_supported,
            &describe,
            boundary,
            now,
            running,
        );
        if waiting.is_empty() {
            return Ok(false);
        }
        // A call's answer carries plain rides only (`land_answered_rides`).
        if answered && waiting.iter().any(|(_, mode)| *mode != Mode::ToolResult) {
            return Ok(false);
        }
        let (mid, part, call_key, message) = match carried {
            Carried::Named(None) => return Ok(false),
            Carried::Named(Some(named)) | Carried::Answered(named) => {
                (named.mid.clone(), named.part, named.call_key.clone(), None)
            }
            Carried::Stored => {
                // The reply whose results this request carries, read from the harness
                // with no store connection held, and with the session's lock released
                // while the harness answers. It is kept for the next read of it.
                let (newest, read) = self.store.snapshot(session_ref, |tx| {
                    let mut newest: Vec<_> = tx
                        .newest_assistant_index(&session.lineage)?
                        .into_iter()
                        .collect();
                    let read = tx.body_read(&mut newest)?;
                    Ok((newest, read))
                })?;
                let newest = self
                    .fill_bodies_unlocked(
                        session_ref,
                        guard,
                        newest,
                        read.map(store::entries::BodyRead::cached),
                    )
                    .await??
                    .pop();
                let Some(message) =
                    newest.and_then(|entry| serde_json::from_str::<Value>(&entry.raw).ok())
                else {
                    return Ok(false);
                };
                let Some((mid, part, call_key)) = carrier(&session.harness, &message) else {
                    return Ok(false);
                };
                (mid, part, call_key, Some(message))
            }
        };
        // The lock is held from here to the write.
        if self.keeps_waiting_sends(session_ref)? {
            return Ok(false);
        }
        // The key, and the carrier when another runner minted it, that the carrying call is
        // served under: the receipt and the notice name the call by it.
        let keys = super::call_identity::CallKeys::of(session);
        let served = self.store.snapshot(session_ref, |tx| {
            super::notices::served_named(
                &keys,
                &super::call_identity::index_of(tx),
                &session.harness,
                &mid,
                &call_key,
            )
        })?;
        // An earlier request already carried these results: a later one sends them
        // again, not for the first time. A call being answered has had its result
        // carried by none.
        if !answered && session.tool_result_step.as_deref() == Some(mid.as_str()) {
            return Ok(false);
        }
        // Only a run in progress carries them, read through its own index.
        let runs: Vec<super::read::RunMeta> = self.store.read(session_ref, |tx| tx.live_runs())?;
        // The run whose request carries the sends: the lineage's newest run in progress.
        let carrying = runs.iter().rev().find(|r| {
            r.lineage == session.lineage && matches!(r.state.as_str(), "active" | "pending")
        });
        let mut changed = Vec::new();
        for (index, mode) in waiting {
            let mut send = sends[index].clone();
            let running = carrying.map_or_else(Default::default, super::temperature::Terms::of);
            if !running.admit(&send) {
                continue;
            }
            let Some(ordered) = send.ordered.as_mut() else {
                continue;
            };
            let Some(text) = send.prompt.take() else {
                continue;
            };
            let entry_mid = entry_mid(&send.send_id);
            // A turn note keeps the same record a ride does, under the mode it went out
            // in (`turn_notes`): the auth plugin places it after this result, and the
            // plugin never appends it to the result.
            let landing = Landing {
                mid: mid.clone(),
                part,
                call_key: call_key.clone(),
                rendered: format!("{SEPARATOR}{text}"),
                entry: entry(&session.harness, &entry_mid, &call_key, &text, now, mode).to_string(),
                entry_mid,
                at: now,
                forms: Some(ride_forms(&ordered.modes)),
            };
            ordered.landed_as = Some(mode);
            ordered.tool_result = Some(landing);
            send.delivery = mode.as_str().into();
            // The receipt names the carrying call by the key the call is served under.
            let mut delivered = Delivered::new(delivered_as::STEP).with_call_key(&served.key);
            if let Some(carrier) = &served.carrier {
                delivered = delivered.with_call_carrier(carrier);
            }
            send.delivered = Some(delivered);
            changed.push(send);
        }
        if changed.is_empty() {
            return Ok(false);
        }
        // A landing on a call being answered leaves the reply open to the request that
        // carries its results: a send that arrives after this answer can still land there.
        if !answered {
            session.tool_result_step = Some(mid.clone());
        }
        session.last_activity = now;
        // Readers hear of each landed send as a notice on the message holding the result
        // it rode (see `notices`): on OpenCode 2 the assistant message whose tool item
        // carried it, on Pi the `toolResult` entry Pi stored for that call, already
        // recorded, since the extension asks only once the session's entries are in, and
        // where a host that named the carrier says the result stands.
        let result_at = match (carried, &message) {
            (Carried::Named(Some(named)) | Carried::Answered(named), _) => {
                Some(named.result.clone())
            }
            (_, Some(message)) if session.harness == "pi" => {
                let calls = super::call_identity::pi_calls(message).count();
                let found =
                    self.pi_result_entry(session_ref, &session.lineage, &mid, &call_key, calls)?;
                if found.is_none() {
                    tracing::warn!(target: "runner", session = %session_ref, %mid,
                        "a tool result carrying a notice is not recorded yet; no live notice event");
                }
                found.map(|result| (result, 0))
            }
            _ => Some((mid.clone(), part)),
        };
        let notices: Vec<Value> = match &result_at {
            Some((at, part)) => changed
                .iter()
                .filter_map(|send| {
                    let landing = send.ordered.as_ref()?.tool_result.as_ref()?;
                    let fact = super::notices::fact(send, landing, *part, &served);
                    Some(super::notices::delivered_event(&fact, at))
                })
                .collect(),
            None => Vec::new(),
        };
        // Recorded before the surface answers: the request that sends it, and every
        // later one, replay it from here. The send's landing is its whole record: its
        // text lives in the tool result it rode, as the model saw it, never in a
        // message of its own, so nothing is added to the transcript.
        self.store.write(session_ref, |tx| {
            tx.put_session(&*session, now)?;
            if let Some((result, _)) = &result_at {
                tx.name_stored_result(&session.lineage, result, &mut changed)?;
            }
            tx.put_ride_sends(carrying.map(|run| run.run_id.as_str()), &mut changed)?;
            for send in &changed {
                tx.event(super::notices::receipt_event(send));
            }
            for notice in notices {
                tx.event(notice);
            }
            Ok(())
        })?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::store::entry_codec::EntryCodec;

    /// A send that rode the result of `call_key`, the tool item at `part` of message
    /// `mid`, delivered at `at`. `forms` says whether it landed since rides record their
    /// forms.
    fn landed(
        send_id: &str,
        (mid, part, call_key): (&str, u32, &str),
        text: &str,
        at: u64,
        forms: bool,
    ) -> SendRecord {
        let mut landing = json!({"mid": mid, "part": part, "call_key": call_key,
            "rendered": format!("{SEPARATOR}{text}"), "entry_mid": entry_mid(send_id), "entry": "{}", "at": at});
        if forms {
            landing["forms"] = json!(["tool_result"]);
        }
        serde_json::from_value(json!({
            "send_id": send_id, "lineage": "main", "fields": {}, "delivery": "tool_result",
            "ordered": {"modes": ["tool_result", "steer"], "sender": "notifier", "dedupe_key": null,
                "expires_at_ms": null, "landed_as": "tool_result", "tool_result": landing},
            "run_id": "", "delivery_id": "", "state": "accepted", "first": false, "accepted_at": 0,
        }))
        .unwrap()
    }

    /// The rides-only plan lists every landed send on its carrying tool part, in
    /// delivery order, as the view library plans a part's `delivered` list: an entry per
    /// carrying message, in transcript order, with only its carrying parts, and a ride
    /// landed since rides record their forms naming its send.
    #[test]
    fn the_rides_only_plan_lists_each_landed_send_on_its_tool_part() {
        let sends = vec![
            landed(
                "late",
                ("msg_b", 1, "msg_b/call_9"),
                "later reminder",
                30,
                true,
            ),
            landed("first", ("msg_a", 2, "msg_a/call_2"), "one", 10, false),
            landed("second", ("msg_a", 2, "msg_a/call_2"), "two", 11, false),
        ];
        let found = landings(&sends, "main");
        let ordinals = BTreeMap::from([("msg_a", 4), ("msg_b", 9)]);
        let plan = ride_plan("opencode2", &found, |mid| ordinals.get(mid).copied())
            .unwrap()
            .expect("sends landed");
        let ride = |index: u64, text: &str| json!({"index": index, "sender": "notifier", "text": text, "text_bytes": text.len()});
        assert_eq!(
            serde_json::to_value(&plan).unwrap(),
            json!({"items": [
                {"item": "entry", "ordinal": 4, "mid": "msg_a", "parts": [
                    {"id": "2", "prefix": false, "rides": [ride(0, "one"), ride(1, "two")]}]},
                {"item": "entry", "ordinal": 9, "mid": "msg_b", "parts": [
                    {"id": "1", "prefix": false, "rides": [{"index": 0, "sender": "notifier",
                        "send_id": "late", "forms": ["tool_result"], "text": "later reminder", "text_bytes": 14}]}]},
            ]})
        );
        // On Pi, a tool part's contract id is its call's own id.
        let pi = vec![landed("p", ("e7", 3, "toolu_1"), "note", 5, true)];
        let plan = ride_plan("pi", &landings(&pi, "main"), |_| Some(7))
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::to_value(&plan).unwrap()["items"][0]["parts"][0]["id"],
            "toolu_1"
        );
        assert_eq!(
            ride_plan("pi", &[], |_| None).unwrap(),
            None,
            "nothing landed"
        );
    }

    /// A send lands with its ride forms, its delivery list restricted to the three forms
    /// a ride can take, in list order.
    #[test]
    fn a_landing_records_the_sends_ride_forms() {
        use cortexkit_role_compaction::part::RideForm;
        assert_eq!(
            ride_forms(&[
                Mode::Steer,
                Mode::TurnSystem,
                Mode::IdleStart,
                Mode::TurnSystemCleared,
                Mode::ToolResult
            ]),
            [
                RideForm::TurnSystem,
                RideForm::TurnSystemCleared,
                RideForm::ToolResult
            ]
        );
    }

    #[test]
    fn the_carrier_is_the_last_completed_call_of_a_reply_that_asked_for_results() {
        let reply = json!({"id": "msg_a", "type": "assistant", "finish": "tool-calls", "content": [
            {"type": "text", "text": "reading"},
            {"type": "tool", "id": "call_1", "state": {"status": "completed"}},
            {"type": "tool", "id": "call_2", "state": {"status": "completed"}},
            {"type": "tool", "id": "call_3", "state": {"status": "error"}},
        ]});
        assert_eq!(
            carrier("opencode2", &reply),
            Some(("msg_a".into(), 2, "msg_a/call_2".into()))
        );
        let mut done = reply.clone();
        done["finish"] = json!("stop");
        assert_eq!(
            carrier("opencode2", &done),
            None,
            "a reply that asked for no results"
        );
        let user = json!({"id": "msg_u", "type": "user", "text": "hi"});
        assert_eq!(carrier("opencode2", &user), None);
    }

    #[test]
    fn a_pi_carrier_is_the_last_call_of_a_reply_that_stopped_for_tools() {
        let reply = json!({"type": "message", "id": "e1", "message": {"role": "assistant",
        "stopReason": "toolUse", "content": [
            {"type": "text", "text": "reading"},
            {"type": "toolCall", "id": "toolu_1", "name": "read", "arguments": {}},
            {"type": "toolCall", "id": "toolu_2", "name": "read", "arguments": {}},
        ]}});
        assert_eq!(
            carrier("pi", &reply),
            Some(("e1".into(), 2, "toolu_2".into()))
        );
        let mut done = reply.clone();
        done["message"]["stopReason"] = json!("stop");
        assert_eq!(
            carrier("pi", &done),
            None,
            "a reply that asked for no results"
        );
    }

    #[test]
    fn a_pi_timestamp_reads_back_as_the_same_time() {
        let at = 1_793_788_541_765;
        let stamp = crate::runner::store::entry_codec::pi::timestamp(at);
        assert_eq!(stamp, "2026-11-04T10:35:41.765Z");
        let parsed = async_nats::datetime::parse_rfc3339(&stamp).unwrap();
        assert_eq!(parsed.unix_timestamp_nanos() / 1_000_000, i128::from(at));
        assert_eq!(
            crate::runner::store::entry_codec::pi::timestamp(951_782_400_000),
            "2000-02-29T00:00:00.000Z"
        );
    }

    #[test]
    fn a_landed_pi_send_is_a_runner_entry_delivered_with_its_call() {
        let entry = entry(
            "pi",
            "thalamus-send-1",
            "toolu_2",
            "reminder",
            1_790_000_000_000,
            Mode::ToolResult,
        );
        let decoded = crate::runner::store::entry_codec::for_profile("pi")
            .unwrap()
            .decode(&entry);
        assert_eq!(decoded.origin, "runner");
        assert_eq!(decoded.role, Some("user"));
        assert_eq!(decoded.mid, Some("thalamus-send-1"));
        assert_eq!(
            decoded.delivered_as.as_deref(),
            Some(r#"{"mode":"tool_result","call_key":"toolu_2"}"#)
        );
    }

    #[test]
    fn a_landed_send_is_a_runner_entry_delivered_with_its_call() {
        let entry = entry(
            "opencode2",
            "thalamus-send-1",
            "msg_a/call_2",
            "reminder",
            7,
            Mode::ToolResult,
        );
        assert_eq!(entry["type"], "user");
        assert_eq!(entry["text"], "reminder");
        assert_eq!(entry["metadata"][RUNNER_ENTRY_KEY], true);
        let decoded = crate::runner::store::entry_codec::opencode2::OpenCode2.decode(&entry);
        assert_eq!(decoded.origin, "runner");
        assert_eq!(
            decoded.delivered_as.as_deref(),
            Some(r#"{"mode":"tool_result","call_key":"msg_a/call_2"}"#)
        );
    }
}
