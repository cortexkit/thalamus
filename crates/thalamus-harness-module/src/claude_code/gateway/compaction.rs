//! Renders main-thread requests from the session's compaction view when the plan names
//! a compaction provider.
//!
//! For each such request the gateway:
//! 1. takes Claude Code's compaction marker out of the request's first message, when it
//!    starts with one, and puts back the messages Claude Code dropped at the marker that
//!    the view still renders ([`taken_marker`], [`super::GatewaySessions::marker_messages`]).
//!    So the messages after a marker are exactly what they would have been without one;
//! 2. finds the entry each message is, by Claude Code's content hash of it, waiting up to
//!    [`super::NEWEST_WAIT`] for the session file to hold the newest ones; a message still
//!    unknown refuses the step, so a request is never sent unrendered;
//! 3. asks the session for the step's render plan, and renders it over the messages
//!    (`anthropic.rs`), with the plan notes and turn notes the request lists;
//! 4. puts its own cache markers on the messages: one at the end of the view's settled
//!    part, one on the newest message. The `system` and `tools` markers stay as Claude Code
//!    wrote them, and so does the billing header, the first `system` block.
//!
//! A step the gateway can't render is refused with [`super::COMPACTION_UNAVAILABLE`], and
//! one the runner refused with the runner's code.

use super::anthropic::{self, Message};
use super::render::Rendering;
use super::request;
use super::scan::{self, Edits, Malformed, Span};
use super::{
    GatewaySessions, HostedSession, KnownMessage, WrittenMarker, COMPACTION_UNAVAILABLE,
    NEWEST_WAIT,
};
use crate::claude_code::journal::message_hash;
use cortexkit_compaction_view::render::PlanItem;
use std::collections::HashSet;
use std::time::{Duration, Instant};

/// The record Claude Code 2.1.318 merges after a compaction marker, first: the caveat
/// Claude Code writes before a command's own records, as stored in its session file.
pub(super) const CAVEAT_RECORD: &str = "<local-command-caveat>The command below was run directly in Claude Code, not sent to you as a request, and its output goes straight to the user. It's recorded here as context for later messages.</local-command-caveat>";

/// The record Claude Code 2.1.318 merges third: the compaction command's output. The space
/// after `Compacted` is Claude Code's own.
pub(super) const COMPACTED_RECORD: &str = "<local-command-stdout>Compacted </local-command-stdout>";

/// How a marker's text starts.
const MARKER_START: &str = "<thalamus-marker ";

/// How often the session's history is asked again for a message it doesn't hold yet.
const POLL: Duration = Duration::from_millis(20);

/// The marker the runner asks for, as its text: `<thalamus-marker id="<id>" checkpoint="<n>"/>`.
pub(super) fn marker_text(marker: &WrittenMarker) -> String {
    format!(
        "<thalamus-marker id=\"{}\" checkpoint=\"{}\"/>",
        marker.id, marker.checkpoint
    )
}

/// The marker `text` is, exactly; `None` for any other text.
fn parse_marker(text: &str) -> Option<WrittenMarker> {
    let rest = text.strip_prefix("<thalamus-marker id=\"")?;
    let (id, rest) = rest.split_once('"')?;
    let digits = rest.strip_prefix(" checkpoint=\"")?.strip_suffix("\"/>")?;
    if id.is_empty() || digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let marker = WrittenMarker {
        id: id.to_owned(),
        checkpoint: digits.parse().ok()?,
    };
    // A checkpoint written with leading zeros is another text than the runner's.
    (marker_text(&marker) == text).then_some(marker)
}

/// The record Claude Code 2.1.318 merges second after `marker`: the compaction command's
/// own line, its arguments being the marker.
pub(super) fn command_record(marker: &str) -> String {
    format!(
        "<command-name>/compact</command-name>\n            <command-message>compact</command-message>\n            <command-args>{marker}</command-args>"
    )
}

/// A compaction step refused: the code its run ends with, and why.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Refused {
    pub code: String,
    pub why: String,
}

/// The messages of a request rendered from the session's compaction view.
#[derive(Debug)]
pub(super) struct Compacted {
    /// The request with its tools and messages as the model sees them, and the
    /// continuations a run's output cap held and Claude Code's image notes out on a session
    /// that takes them out ([`HostedSession::continuations_out`],
    /// [`HostedSession::image_notes`]): what the plan text and output cap are then rendered
    /// into.
    pub body: Vec<u8>,
    /// The `after` of every plan note whose message the request doesn't carry.
    pub missing: Vec<String>,
    /// The call key of every turn note whose call's result the request doesn't carry.
    pub unplaced: Vec<String>,
    /// The compaction view the request was rendered from, `None` before the session's
    /// first view applies.
    pub view_version: Option<u64>,
    /// The entry each of the request's messages renders, in order; `None` for a message
    /// the plan inserts or a note. The media check names a message's media by it
    /// (`media`).
    pub mids: Vec<Option<String>>,
    /// Where each of the request's messages' media come from in the stored message it
    /// renders, in order: the media check names them by it (`media`).
    pub origins: Vec<super::media::MediaOrigin>,
    /// Where the request's history first differs from the previous request's, when a new
    /// view applied at its step ([`super::StepAnswer::history`]).
    pub history: Option<crate::neutral::session::HistoryChange>,
    /// The step rode because the provider's cache is proven expired.
    pub cache_expired: bool,
    /// The id of each request message that is an entry of the session's history, newest
    /// first. A message holding only tool results is none: its results belong to their
    /// calls' entry, the answer before it.
    pub entries_newest_first: Vec<String>,
    /// Where the time went.
    pub spent: ViewSpent,
}

/// Where the time of rendering a request from its view went, each part in microseconds.
/// The parts are in the order they happen.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct ViewSpent {
    /// Finding the request's messages, and putting back the ones before a compaction
    /// marker when the request starts with one.
    pub restore: u64,
    /// Hashing each message as Claude Code hashes it.
    pub hash: u64,
    /// Finding each message's entry in the session's history, with the waits for the
    /// session file to hold the newest ones.
    pub known: u64,
    /// How many times the history was asked before it knew every message: 1 when the
    /// session file already held them all.
    pub asks: u32,
    /// Writing the request as the model sees it and walking its messages.
    pub prepare: u64,
    /// The session's compaction step, which answers the render plan.
    pub step: u64,
    /// Rendering the plan over the messages, placing notes and cache markers.
    pub render: u64,
}

/// The time since `mark` in microseconds; `mark` moves to now.
fn lap(mark: &mut Instant) -> u64 {
    let now = Instant::now();
    let spent = u64::try_from(now.duration_since(*mark).as_micros()).unwrap_or(u64::MAX);
    *mark = now;
    spent
}

/// A marker taken out of a request's first message.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Taken {
    pub marker: WrittenMarker,
    /// The first message without the marker and the records merged after it; `None` when
    /// nothing else was in it.
    pub rest: Option<Vec<u8>>,
}

/// The marker at the head of `first`, a request's first message as Claude Code sent it,
/// taken out with the three records Claude Code merges after it: its caveat, the command's
/// line and its output, each matched exactly. Claude Code merges consecutive user messages
/// by adding a line feed to a text followed by another text, so the marker and the first
/// two records end in one, and the output does when the next prompt starts with text.
/// `Ok(None)` when the message doesn't start with a marker; `Err` when it does but the
/// rest isn't that shape.
pub(super) fn taken_marker(first: &[u8]) -> Result<Option<Taken>, String> {
    let message = Message::parse(first.to_vec())?;
    if message.role != "user" {
        return Ok(None);
    }
    let texts: Vec<Option<String>> = message
        .blocks
        .iter()
        .map(|block| {
            anthropic::without_cache_marker(block)
                .ok()
                .filter(|plain| anthropic::kind(plain).as_deref() == Some("text"))
                .filter(|plain| member_count(plain) == 2)
                .and_then(|plain| anthropic::text(&plain))
        })
        .collect();
    let Some(Some(head)) = texts.first() else {
        return Ok(None);
    };
    if !head.starts_with(MARKER_START) {
        return Ok(None);
    }
    let shape = |why: &str| {
        Err(format!(
            "the request's first message starts with a compaction marker, but {why}"
        ))
    };
    let Some(marker) = head.strip_suffix('\n').and_then(parse_marker) else {
        return shape("its first block isn't a marker the runner writes, followed by a line feed");
    };
    let text = marker_text(&marker);
    let next_is_text = texts.get(4).is_some_and(Option::is_some);
    let records = [
        format!("{CAVEAT_RECORD}\n"),
        format!("{}\n", command_record(&text)),
        format!("{COMPACTED_RECORD}{}", if next_is_text { "\n" } else { "" }),
    ];
    for (at, record) in records.iter().enumerate() {
        if texts.get(at + 1).and_then(Option::as_deref) != Some(record.as_str()) {
            return shape(&format!(
                "its block {} isn't the record Claude Code merges there",
                at + 1
            ));
        }
    }
    let rest = message.blocks[4..].to_vec();
    Ok(Some(Taken {
        marker,
        rest: (!rest.is_empty())
            .then(|| message.with_blocks(&rest))
            .transpose()?,
    }))
}

/// How many members the block has.
fn member_count(block: &[u8]) -> usize {
    scan::root(block)
        .ok()
        .filter(|root| scan::is_object(block, root))
        .and_then(|root| scan::object(block, &root).ok())
        .map_or(0, |members| members.len())
}

pub(super) fn walk(Malformed(at): Malformed) -> String {
    format!("the request body could not be walked at byte {at}")
}

/// Where the body's `messages` array is, and its items' bytes.
pub(super) fn split(body: &[u8]) -> Result<(Span, Vec<Vec<u8>>), String> {
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let messages = scan::member(&top, "messages")
        .filter(|messages| scan::is_array(body, &messages.value))
        .ok_or("the request has no messages")?;
    let items = scan::array(body, &messages.value).map_err(walk)?;
    Ok((
        messages.value.clone(),
        items.into_iter().map(|item| body[item].to_vec()).collect(),
    ))
}

/// The body with `messages` as its `messages` array, at `span`.
pub(super) fn spliced(body: &[u8], span: &Span, messages: &[Vec<u8>]) -> Result<Vec<u8>, String> {
    let mut array = b"[".to_vec();
    array.extend(messages.join(&b","[..]));
    array.push(b']');
    let mut edits = Edits::default();
    edits.replace(span.clone(), array);
    edits.apply(body).map_err(walk)
}

/// Refuse the step for `why`: the run ends with [`COMPACTION_UNAVAILABLE`].
async fn refuse(sessions: &dyn GatewaySessions, session: &str, why: String) -> Refused {
    tracing::warn!(target: "claude_code", session, reason = %why,
        "a model step was refused: it can't be rendered from the session's compaction view");
    sessions
        .compaction_refused(session, COMPACTION_UNAVAILABLE, &why)
        .await;
    Refused {
        code: COMPACTION_UNAVAILABLE.to_owned(),
        why,
    }
}

struct Known {
    messages: Vec<KnownMessage>,
    asks: u32,
    /// The start of the unknown suffix on the first ask, if every unknown message
    /// was at the end. The render comparison uses this to test counting on.
    #[cfg(test)]
    newest_unknown: Option<usize>,
}

/// What the session's history knows of each of `hashes`, asked again until it knows them
/// all or [`NEWEST_WAIT`] has passed. `Err` names why not.
async fn known(
    sessions: &dyn GatewaySessions,
    session: &str,
    hashes: &[String],
) -> Result<Known, String> {
    let started = Instant::now();
    let mut asks = 0u32;
    #[cfg(test)]
    let mut newest_unknown = None;
    loop {
        asks = asks.saturating_add(1);
        let known = sessions.known_messages(session, hashes).await?;
        if known.len() != hashes.len() {
            return Err("the session's history answered for another number of messages".into());
        }
        let unknown = known.iter().position(Option::is_none);
        #[cfg(test)]
        if asks == 1 {
            newest_unknown = unknown.filter(|from| known[*from..].iter().all(Option::is_none));
        }
        let Some(unknown) = unknown else {
            return Ok(Known {
                messages: known.into_iter().flatten().collect(),
                asks,
                #[cfg(test)]
                newest_unknown,
            });
        };
        if started.elapsed() >= NEWEST_WAIT {
            return Err(format!(
                "message {} of the request ({}) isn't in the session file after {} ms",
                unknown + 1,
                hashes[unknown],
                NEWEST_WAIT.as_millis()
            ));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Render the messages of `body`, a main-thread request as Claude Code sent it, from the
/// session's compaction view, with the plan notes and turn notes `rendering` lists. `None`
/// when the session's plan names no compaction provider after all and the request holds
/// no marker: it is then rendered as any other.
pub(super) async fn messages(
    sessions: &dyn GatewaySessions,
    hosted: &HostedSession,
    body: &[u8],
    rendering: &Rendering,
) -> Result<Option<Compacted>, Refused> {
    let session = hosted.session_ref.as_str();
    let account = rendering.account.as_deref();
    let mut restoring = restored(sessions, hosted, body, account).await;
    if let Ok(Some(first)) = &mut restoring {
        // The messages before a marker were put back for the view in force before this step.
        // A view that applied at the step can cut earlier and keep more of them.
        if first.marked && first.lacks_a_kept_entry() {
            let (history, cache_expired) = (first.history.take(), first.cache_expired);
            restoring = restored(sessions, hosted, body, account).await;
            if let Ok(Some(again)) = &mut restoring {
                // Only the step at which the view applied knows these.
                again.history = again.history.take().or(history);
                again.cache_expired |= cache_expired;
            }
        }
    }
    match restoring {
        Ok(Some(ready)) => rendered(sessions, session, ready, rendering).await,
        Ok(None) => Ok(None),
        Err(Unrestored::Refused(refused)) => Err(refused),
        Err(Unrestored::Why(why)) => Err(refuse(sessions, session, why).await),
    }
}

enum Unrestored {
    /// The runner refused the step.
    Refused(Refused),
    /// The gateway can't render the step, for this reason.
    Why(String),
}

impl From<String> for Unrestored {
    fn from(why: String) -> Self {
        Self::Why(why)
    }
}

/// A request ready to render: its body with the marker taken out and the tools and
/// messages as the model sees them, its messages walked, what the history knows of each,
/// and the plan.
struct Ready {
    /// The request started with a compaction marker, and the messages before it that the view
    /// keeps were put back.
    marked: bool,
    body: Vec<u8>,
    span: Span,
    messages: Vec<Message>,
    known: Vec<KnownMessage>,
    plan: crate::neutral::plan::HostPlan,
    render_epoch: u32,
    /// The version of the view the plan applies, `None` before the provider's first: what
    /// a failed render of it is reported under ([`rendered`]).
    view_version: Option<u64>,
    /// The step's history change and cache expiry ([`super::StepAnswer`]).
    history: Option<crate::neutral::session::HistoryChange>,
    cache_expired: bool,
    spent: ViewSpent,
    /// The first of the request's newest messages the session file didn't hold when the
    /// gateway first asked; `None` when it held them all. Only tests use it, to check the
    /// request numbered by counting on ([`compare_counted`]).
    #[cfg(test)]
    newest_unknown: Option<usize>,
}

impl Ready {
    /// Whether the plan keeps a message of the history that the request doesn't hold.
    fn lacks_a_kept_entry(&self) -> bool {
        let known: HashSet<&str> = self.known.iter().map(|known| known.mid.as_str()).collect();
        self.plan.items.iter().any(|item| match item {
            PlanItem::Entry { mid, .. } => !known.contains(mid.as_str()),
            PlanItem::Insert { .. } => false,
        })
    }
}

fn hashes_of(messages: &[Vec<u8>]) -> Result<Vec<String>, String> {
    let hash = |message: &Vec<u8>| {
        serde_json::from_slice(message)
            .map(|message| message_hash(&message))
            .map_err(|_| "a message of the request is not JSON".to_owned())
    };
    messages.iter().map(hash).collect()
}

/// `messages` with each one that holds several of the chat's messages taken apart into them:
/// `pieces` says how many blocks each has ([`GatewaySessions::moved_pieces`]). The view names
/// and numbers each of them. The provider reads user messages in a row as one turn again.
fn apart(messages: Vec<Vec<u8>>, pieces: &[Option<Vec<usize>>]) -> Result<Vec<Vec<u8>>, String> {
    let mut all = Vec::with_capacity(messages.len());
    for (bytes, pieces) in messages.into_iter().zip(pieces) {
        let Some(pieces) = pieces else {
            all.push(bytes);
            continue;
        };
        let message = Message::parse(bytes)?;
        let mut rest = &message.blocks[..];
        for blocks in pieces {
            let (piece, after) = rest
                .split_at_checked(*blocks)
                .ok_or("a moved message has fewer blocks than the session file says")?;
            all.push(message.with_blocks(piece)?);
            rest = after;
        }
    }
    Ok(all)
}

async fn restored(
    sessions: &dyn GatewaySessions,
    hosted: &HostedSession,
    body: &[u8],
    account: Option<&str>,
) -> Result<Option<Ready>, Unrestored> {
    let session = hosted.session_ref.as_str();
    let mut mark = Instant::now();
    let mut spent = ViewSpent::default();
    let (span, mut sent) = split(body)?;
    let taken = match sent.first() {
        Some(first) => match taken_marker(first) {
            Ok(taken) => taken,
            // Text that only looks like a marker is the person's own when Claude Code
            // never wrote a compaction boundary in this session: its own marker always
            // follows one. After a boundary, any other shape refuses.
            Err(_) if !sessions.wrote_boundary(session).await => None,
            Err(why) => return Err(why.into()),
        },
        None => None,
    };
    let marked = taken.is_some();
    if let Some(taken) = taken {
        let mut messages = sessions
            .marker_messages(session, &taken.marker)
            .await
            .map_err(|why| {
                format!(
                    "the messages before marker {} can't be put back: {why}",
                    taken.marker.id
                )
            })?;
        messages.extend(taken.rest);
        messages.extend(sent.drain(1..));
        sent = messages;
    }
    spent.restore = lap(&mut mark);
    // On a session Claude Code resumed after a restart cut its turn, the continuation it
    // merged into a message is taken out first: the session file holds that message
    // without it, under the hash of the message the restart cut, so the merged message's
    // own hash names nothing there.
    if hosted.resume_continuations_out {
        let whole = spliced(body, &span, &sent)?;
        let merged = request::proven_resume_merges(sessions, session, &whole).await?;
        if !merged.is_empty() {
            let unmerged = request::strip_resume_continuations(&whole, &merged)?;
            (_, sent) = split(&unmerged)?;
        }
    }
    // Each message's entry is named by Claude Code's hash of it as Claude Code sends it.
    let mut hashes = hashes_of(&sent)?;
    let pieces = sessions.moved_pieces(session, &hashes).await?;
    if pieces.iter().any(Option::is_some) {
        sent = apart(sent, &pieces)?;
        hashes = hashes_of(&sent)?;
    }
    spent.hash = lap(&mut mark);
    let known = known(sessions, session, &hashes).await?;
    spent.known = lap(&mut mark);
    spent.asks = known.asks;
    // The tools and messages as the model sees them, and on a session whose host-text
    // rules say so, without the continuations a run's output cap held and Claude Code's
    // image notes, as the history reads the messages.
    let body = spliced(body, &span, &sent)?;
    let mut body = request::to_model_names(&body)?.body;
    if hosted.continuations_out {
        body = request::strip_held_continuations(&body)?;
    }
    if let Some(notes) = &hosted.image_notes {
        body = request::strip_image_notes(&body, notes)?;
    }
    let (span, items) = split(&body)?;
    let messages = items
        .into_iter()
        .map(Message::parse)
        .collect::<Result<Vec<_>, _>>()?;
    spent.prepare = lap(&mut mark);
    let thinking = super::render::thinking_mode(&body);
    let step = match sessions
        .compaction_step(session, now_ms(), thinking, account)
        .await
    {
        Ok(Some(step)) => step,
        Ok(None) if !marked => return Ok(None),
        Ok(None) => {
            return Err(Unrestored::Why(
                "the request's first message holds a compaction marker, but the session's plan names no compaction provider"
                    .to_owned(),
            ))
        }
        Err(code) => {
            return Err(Unrestored::Refused(Refused {
                code,
                why: "the session's compaction refused the step".to_owned(),
            }))
        }
    };
    spent.step = lap(&mut mark);
    Ok(Some(Ready {
        marked,
        body,
        span,
        messages,
        known: known.messages,
        plan: step.plan,
        render_epoch: step.render_epoch,
        view_version: step.view_version,
        history: step.history,
        cache_expired: step.cache_expired,
        spent,
        #[cfg(test)]
        newest_unknown: known.newest_unknown,
    }))
}

async fn rendered(
    sessions: &dyn GatewaySessions,
    session: &str,
    mut ready: Ready,
    rendering: &Rendering,
) -> Result<Option<Compacted>, Refused> {
    // A view edit this host can't render is reported to the runner by its message and
    // part. When the runner then serves the view differently, the request is rendered
    // again under the plan it answers now. That happens at most twice: the runner first
    // serves the view without that part's edits, and after a second failure serves no
    // view at all, and it never goes back. Any other failure, or one the runner changed
    // nothing for, refuses the step.
    let mut round = 0;
    loop {
        let failed = match render_once(session, &ready, rendering) {
            Ok(compacted) => return Ok(Some(compacted)),
            Err(failed) => failed,
        };
        let moved = match (&failed.edit, ready.view_version) {
            (Some(edit), Some(version)) if round < 2 => {
                sessions
                    .render_failed(session, version, &edit.mid, &edit.part)
                    .await
            }
            _ => false,
        };
        round += 1;
        if !moved {
            return Err(refuse(sessions, session, failed.why).await);
        }
        match sessions
            .compaction_step(
                session,
                now_ms(),
                super::render::thinking_mode(&ready.body),
                rendering.account.as_deref(),
            )
            .await
        {
            Ok(Some(step)) => {
                ready.plan = step.plan;
                ready.render_epoch = step.render_epoch;
                ready.view_version = step.view_version;
            }
            Ok(None) => {
                return Err(refuse(
                    sessions,
                    session,
                    "the session's plan named no compaction provider once its view was dropped"
                        .to_owned(),
                )
                .await)
            }
            Err(code) => {
                return Err(Refused {
                    code,
                    why: "the session's compaction refused the step".to_owned(),
                })
            }
        }
    }
}

/// The request rendered once from `ready`'s plan.
fn render_once(
    _session: &str,
    ready: &Ready,
    rendering: &Rendering,
) -> Result<Compacted, anthropic::RenderFailed> {
    let mut mark = Instant::now();
    let mut out = anthropic::render_anthropic(
        &ready.messages,
        &ready.known,
        &ready.plan,
        ready.render_epoch,
    )?;
    let (missing, unplaced) = anthropic::place_notes(&mut out, &rendering.notes, &rendering.sends)?;
    // Claude Code's own marker, with whatever lifetime it asks for, else the default.
    let marker = ready
        .messages
        .iter()
        .flat_map(Message::cache_markers)
        .next_back()
        .unwrap_or_else(|| br#"{"type":"ephemeral"}"#.to_vec());
    anthropic::cache_markers(&mut out, anthropic::run_start(&ready.messages), &marker)?;
    let (mids, origins) = out
        .iter()
        .map(|message| (message.mid.clone(), message.media.clone()))
        .unzip();
    let messages: Vec<Vec<u8>> = out.into_iter().map(|message| message.bytes).collect();
    // The comparison renders the whole request a second time, so it runs only in tests.
    #[cfg(test)]
    if let Some(from) = ready.newest_unknown {
        compare_counted(_session, ready, from, rendering, &marker, &messages);
    }
    let body = spliced(&ready.body, &ready.span, &messages)?;
    Ok(Compacted {
        body,
        missing,
        unplaced,
        view_version: ready.view_version,
        mids,
        origins,
        history: ready.history.clone(),
        cache_expired: ready.cache_expired,
        entries_newest_first: ready
            .known
            .iter()
            .rev()
            .filter(|known| known.parts.iter().any(Option::is_some))
            .map(|known| known.mid.clone())
            .collect(),
        spent: ViewSpent {
            render: lap(&mut mark),
            ..ready.spent
        },
    })
}

/// The request rendered again with its newest messages, those the session file didn't
/// hold when the gateway first asked (from `from` on), numbered by counting on instead of
/// by the plan, as a request sent without waiting for the file would carry them.
/// Each of those messages is
/// mapped to its entry as the runner maps a session file's row, from the message as the
/// request carries it, and numbered from one above the number the plan gives the first of
/// them (above the plan's last number when the plan numbers none of them). The plan's
/// items for them are left out, and with them any message the runner delivered with one
/// of their tool results (a ride), which counting can't know of. Nothing it builds is
/// sent: [`compare_counted`] compares it with the request that is.
#[cfg(test)]
fn counted_messages(
    ready: &Ready,
    from: usize,
    rendering: &Rendering,
    marker: &[u8],
) -> Result<Vec<Vec<u8>>, String> {
    use crate::neutral::plan::HostPlan;
    use cortexkit_compaction_view::render::PlanItem;
    let newest: std::collections::HashSet<&str> = ready.known[from..]
        .iter()
        .map(|known| known.mid.as_str())
        .collect();
    let mut rows = Vec::new();
    let mut parts = Vec::new();
    for (at, message) in ready.messages.iter().enumerate().skip(from) {
        let content = message
            .blocks
            .iter()
            .map(|block| serde_json::from_slice::<serde_json::Value>(block))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| "a block of the request is not JSON".to_owned())?;
        let served = serde_json::json!({"role": message.role, "content": content});
        parts.push(crate::neutral::claude_code::part_ids(&served));
        rows.push(serde_json::json!({"type": "message", "role": message.role,
            "id": format!("counted-{at}"), "time": {"created": 0}, "message": served}));
    }
    let ordinal = ready.known[from].ordinal;
    let mut entries =
        crate::neutral::claude_code::entries(&rows, ordinal, &crate::neutral::Known::default())
            .map_err(|unreadable| format!("{}: {}", unreadable.message, unreadable.reason))?;
    let first = ready
        .plan
        .items
        .iter()
        .filter_map(|item| match item {
            PlanItem::Entry { mid, parts, .. } if newest.contains(mid.as_str()) => {
                parts.iter().filter_map(|part| part.tag).min()
            }
            _ => None,
        })
        .min();
    let checkpoint = first.map_or(ready.plan.last_tag, |first| first.saturating_sub(1));
    crate::neutral::number(checkpoint, &mut entries);
    let counted = cortexkit_compaction_view::render::plan(&entries, &[])
        .map_err(|refusal| format!("the counted messages can't be planned: {refusal:?}"))?;
    let mut items: Vec<PlanItem> = ready
        .plan
        .items
        .iter()
        .filter(
            |item| !matches!(item, PlanItem::Entry { mid, .. } if newest.contains(mid.as_str())),
        )
        .cloned()
        .collect();
    items.extend(counted.items);
    let plan = HostPlan {
        items,
        drop: ready
            .plan
            .drop
            .iter()
            .filter(|(mid, _)| !newest.contains(mid.as_str()))
            .map(|(mid, parts)| (mid.clone(), parts.clone()))
            .collect(),
        through: rows
            .last()
            .and_then(|row| row["id"].as_str())
            .map(str::to_owned),
        last_tag: ready.plan.last_tag,
        signs_above: ready.plan.signs_above,
    };
    let mut known = ready.known[..from].to_vec();
    for (at, parts) in parts.into_iter().enumerate() {
        known.push(KnownMessage {
            mid: format!("counted-{}", from + at),
            ordinal: ready.known[from + at].ordinal,
            parts,
        });
    }
    let mut out = anthropic::render_anthropic(&ready.messages, &known, &plan, ready.render_epoch)?;
    anthropic::place_notes(&mut out, &rendering.notes, &rendering.sends)?;
    anthropic::cache_markers(&mut out, anthropic::run_start(&ready.messages), marker)?;
    Ok(out.into_iter().map(|message| message.bytes).collect())
}

/// Whether the plan changes any of the request's messages from `from` on: leaves one out,
/// drops one of its parts, or rewrites one of its fields.
#[cfg(test)]
fn view_edits(ready: &Ready, from: usize) -> bool {
    use cortexkit_compaction_view::render::PlanItem;
    let through = ready.plan.through.as_deref().and_then(|through| {
        ready
            .known
            .iter()
            .find(|known| known.mid == through)
            .map(|known| known.ordinal)
    });
    ready.known[from..].iter().any(|known| {
        if ready.plan.drop.contains_key(&known.mid) {
            return true;
        }
        let parts = ready.plan.items.iter().find_map(|item| match item {
            PlanItem::Entry { mid, parts, .. } if *mid == known.mid => Some(parts),
            _ => None,
        });
        match parts {
            // A message the plan covers but names nowhere is left out, unless it has no
            // part of its own (a tool result belongs to its call's part).
            None => {
                known.parts.iter().flatten().next().is_some()
                    && through.is_some_and(|through| known.ordinal <= through)
            }
            Some(parts) => {
                parts.iter().any(|part| !part.replace.is_empty())
                    || known
                        .parts
                        .iter()
                        .flatten()
                        .any(|id| !parts.iter().any(|part| part.id == *id))
            }
        }
    })
}

/// Compare `sent`, the messages of the request the gateway sends, with the same request
/// with its newest messages numbered by counting on ([`counted_messages`]), and log the
/// outcome (`step counted`): the same bytes, or the first message that differs, with
/// whether the plan's items for the newest messages carried a send and whether the
/// request carries plan notes or sends, which counting doesn't place from the plan. Only
/// logged; what is sent doesn't change.
#[cfg(test)]
fn compare_counted(
    session: &str,
    ready: &Ready,
    from: usize,
    rendering: &Rendering,
    marker: &[u8],
    sent: &[Vec<u8>],
) {
    use cortexkit_compaction_view::render::PlanItem;
    let newest = ready.messages.len() - from;
    let rides = ready.plan.items.iter().any(|item| {
        matches!(item, PlanItem::Entry { mid, parts, .. }
            if ready.known[from..].iter().any(|known| known.mid == *mid)
                && parts.iter().any(|part| !part.rides.is_empty()))
    });
    // With no message known at the first ask (the first request after the session file
    // was read afresh, as after a module restart), counting would number the whole
    // window and leave out the view's edits to it; a request sent without waiting would
    // be rendered in full there instead, so there is nothing to compare. The same holds
    // when the view edits any of the newest messages: counting appends new messages as
    // they are, so such a request is a rebuild, not a numbering to check.
    let outcome = if from == 0 {
        "not counted: no message known at the first ask".to_owned()
    } else if view_edits(ready, from) {
        "not counted: the view edits a newest message".to_owned()
    } else {
        match counted_messages(ready, from, rendering, marker) {
            Err(why) => format!("failed: {why}"),
            Ok(counted) if counted == sent => "same".to_owned(),
            Ok(counted) => {
                let at = counted
                    .iter()
                    .zip(sent)
                    .position(|(counted, sent)| counted != sent)
                    .unwrap_or_else(|| counted.len().min(sent.len()));
                format!("differs at message {} of {}", at + 1, sent.len())
            }
        }
    };
    tracing::info!(target: "claude_code", session, newest, rides,
        plan_notes = !rendering.notes.is_empty(), sends = !rendering.sends.is_empty(),
        waited_us = ready.spent.known, asks = ready.spent.asks, outcome = %outcome,
        "step counted");
    #[cfg(test)]
    crate::opencode2::retry_observation::record(session, || {
        serde_json::json!({"kind": "step_counted", "newest": newest, "rides": rides,
            "outcome": outcome})
    });
    // Every test that runs the gateway, real Claude Code ones included, also checks the
    // request built with its newest messages numbered by counting on: it must be the
    // bytes sent, rendered from the runner's own part numbers. The one allowed
    // difference is a runner message delivered on a newest message's tool result (a
    // ride: a plan part with `rides`), which counting can't know of.
    #[cfg(test)]
    assert!(
        rides || !(outcome.starts_with("differs") || outcome.starts_with("failed")),
        "counting on gave other bytes than the plan's numbers in session {session}: {outcome}"
    );
}

/// This machine's clock, in milliseconds since the epoch.
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

#[cfg(test)]
mod tests;
