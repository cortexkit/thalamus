//! The pictures of a model request.
//!
//! The agent sends every picture of the conversation again with each request: a person's after
//! the text of its message, a tool's in `functionResponse.parts`. Three things have to change
//! on the way. A tool's result names the agent's copies of its pictures by lines with paths of
//! this computer, which are left out. A large picture of a tool has only such a line, so it is
//! read from the agent's file and put where a small one stands. And a picture can have to stay
//! out, because the session's view, a limit of the model or its type says so.
//!
//! [`name`] writes beside each picture which one it is, under a member of our own. The view's
//! rendering carries that member along, and [`finish`] decides by it and takes it off. What a
//! step looks like depends only on what the runner stored for it and on the pictures of the
//! request in order, so a later request repeats it byte for byte, also after a restart.

use super::{parts, tail, Known, Step};
use crate::antigravity::gateway::services::Compaction;
use crate::antigravity::gateway::{Refusal, Session};
use crate::antigravity::history::pictures::{without_lines, Mark};
use crate::antigravity::host::PICTURE_TYPES;
use crate::claude_code::gateway::media::{image_edge, raw_bytes, Limits, Totals};
use crate::runner::step_pictures::{inline, StepPicture, StepPictures};
use cortexkit_role_compaction::media::{render_media_note, MediaNoteReason};
use serde_json::{json, Value};
use std::collections::HashMap;

/// The member that says which picture a part holds, while a request is rendered.
const NAME: &str = "thalamusPicture";
/// The most picture bytes of a request whose model has no known limit. Google takes 20 MB per
/// request, and base64 makes a third more of the bytes.
const REQUEST_LIMIT: u64 = 14_000_000;
pub(crate) const MEDIA_TOO_LARGE: &str = "MEDIA_TOO_LARGE";

/// Whether `items` hold a picture, or a line that may name one.
pub(super) fn any(items: &[Value]) -> bool {
    items.iter().flat_map(parts).any(|part| {
        let result = &part["functionResponse"];
        part.get("inlineData").is_some()
            || result.get("parts").is_some()
            || result["response"]["output"]
                .as_str()
                .is_some_and(|text| text.contains("[Resource offloaded to "))
    })
}

/// Name each picture of `items`, whose steps are `known`. A tool's result gets its large
/// pictures too, still without their bytes, and loses the agent's lines. A step for
/// which the runner has no record of pictures stays as the agent wrote it.
pub(super) async fn name(
    compaction: &dyn Compaction,
    session: &Session,
    items: &mut [Value],
    known: &[Known],
) -> Result<(), String> {
    for (at, step) in known.iter().enumerate() {
        match step {
            Known::Entry {
                idx,
                mid,
                parts,
                pictures,
            } => name_uploads(&mut items[at], *idx, mid, parts, pictures),
            Known::Results {
                results, pictures, ..
            } => {
                let owner = match at.checked_sub(1).map(|owner| &known[owner]) {
                    Some(Known::Entry { mid, .. }) => mid,
                    _ => continue,
                };
                for (part, ((_, call), (idx, marks))) in results.iter().zip(pictures).enumerate() {
                    if marks.is_empty() {
                        continue;
                    }
                    if let Some(found) = compaction.pictures_of(session, *idx).await? {
                        let result = &mut items[at]["parts"][part]["functionResponse"];
                        name_results(result, *idx, owner, call, marks, &found);
                    }
                }
            }
            Known::Notice | Known::Padding => {}
        }
    }
    Ok(())
}

fn name_uploads(item: &mut Value, idx: i64, mid: &str, ids: &[Option<String>], marks: &[Mark]) {
    let mut place = 0;
    for (part, id) in item["parts"]
        .as_array_mut()
        .into_iter()
        .flatten()
        .zip(ids)
        .filter(|(part, _)| part.get("inlineData").is_some())
    {
        part[NAME] = json!({
            "mid": mid,
            "part": format!("media:{place}"),
            "id": id,
            "step": idx,
            "place": place,
            "file": marks.get(place).and_then(|mark| mark.file.as_deref()),
        });
        place += 1;
    }
}

fn name_results(
    result: &mut Value,
    idx: i64,
    owner: &str,
    call: &str,
    marks: &[Mark],
    found: &StepPictures,
) {
    let mut sent = match result.get_mut("parts").map(Value::take) {
        Some(Value::Array(sent)) => sent.into_iter(),
        _ => Vec::new().into_iter(),
    };
    let mut kept = found.pictures.iter().enumerate().peekable();
    let mut shown = Vec::new();
    let mut lines = Vec::new();
    for mark in marks {
        let part = if mark.sent {
            sent.next()
        } else {
            Some(json!({}))
        };
        // A line without a record had no file when the step came in. It is left as the tool's
        // own words.
        let Some((place, picture)) = kept.next_if(|(_, picture)| picture.line == mark.line) else {
            shown.extend(part.filter(|_| mark.sent));
            continue;
        };
        lines.push(mark.clone());
        // The agent can leave out one that it stored. Then it stays out.
        let Some(mut part) = part else { continue };
        part[NAME] = json!({
            "mid": owner,
            "part": format!("call:{call}/{place}"),
            "id": place.to_string(),
            "step": idx,
            "place": place,
            "mime": picture.mime,
            "size": picture.size,
            "sha256": picture.sha256,
        });
        shown.push(part);
    }
    shown.extend(sent);
    set_pictures(result, shown);
    let response = &mut result["response"];
    if let Some(text) = response["output"].as_str() {
        response["output"] = json!(without_lines(text, &lines));
    }
}

/// Make `pictures` the ones of a tool's result. It has no member for none.
fn set_pictures(result: &mut Value, pictures: Vec<Value>) {
    if let Some(result) = result.as_object_mut() {
        if pictures.is_empty() {
            result.remove("parts");
        } else {
            result.insert("parts".into(), Value::Array(pictures));
        }
    }
}

/// Leave the pictures out of `result` that `kept`, the view's list of a result's attachments,
/// doesn't name.
pub(super) fn keep(result: &mut Value, kept: &Value) -> Result<(), String> {
    let kept = kept
        .as_array()
        .ok_or("the plan's kept attachments are not a list")?;
    if let Some(Value::Array(mut pictures)) = result.get_mut("parts").map(Value::take) {
        // One without a name has no attachment that the view could name.
        pictures.retain(|part| part.get(NAME).is_none_or(|name| kept.contains(&name["id"])));
        set_pictures(result, pictures);
    }
    Ok(())
}

/// The agent's name of the file that `part`, a person's picture, came from.
pub(super) fn upload(part: &Value) -> Option<String> {
    Some(part.get(NAME)?["file"].as_str()?.to_owned())
}

/// Take the line with which the agent names an upload out of the words it adds to a message.
/// `file` is a picture that the message no longer shows.
pub(super) fn leave_out_upload(message: &mut Value, file: &str) {
    for part in message["parts"].as_array_mut().into_iter().flatten() {
        let Some(text) = part["text"].as_str() else {
            continue;
        };
        let mut lines: Vec<&str> = text.split('\n').collect();
        let Some(at) = lines
            .iter()
            .rposition(|line| line.strip_prefix("- ") == Some(file))
        else {
            continue;
        };
        lines.remove(at);
        let head = lines[..at]
            .iter()
            .rposition(|line| !line.starts_with("- "))
            .filter(|head| {
                lines[*head].starts_with("The user has uploaded ")
                    && lines[*head].ends_with(" image(s):")
            });
        let count;
        if let Some(head) = head {
            let left = lines[head + 1..]
                .iter()
                .take_while(|line| line.starts_with("- "))
                .count();
            if left == 0 {
                // With no upload left, the words around the list go too, and the empty line
                // before them.
                if lines
                    .get(head + 1)
                    .is_some_and(|line| line.starts_with("You can embed "))
                {
                    lines.remove(head + 1);
                }
                lines.remove(head);
                if head > 0 && lines[head - 1].is_empty() {
                    lines.remove(head - 1);
                }
            } else {
                count = format!("The user has uploaded {left} image(s):");
                lines[head] = &count;
            }
        }
        part["text"] = json!(lines.join("\n"));
        return;
    }
}

/// A picture of a rendered request: its item, its part and, in a tool's result, its place among
/// the result's pictures.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct At(usize, usize, Option<usize>);

struct Found {
    at: At,
    mime: String,
    size: u64,
    /// Its name in the runner's asks: the message and the part.
    named: Option<(String, String)>,
    step: Option<(i64, usize)>,
    /// Its bytes are still in the agent's file.
    apart: bool,
}

fn element(items: &[Value], at: At) -> &Value {
    let part = &items[at.0]["parts"][at.1];
    match at.2 {
        Some(place) => &part["functionResponse"]["parts"][place],
        None => part,
    }
}

fn found(items: &[Value]) -> Vec<Found> {
    let mut found = Vec::new();
    let mut add = |part: &Value, at: At| {
        let name = &part[NAME];
        let data = part.get("inlineData");
        let (mime, size) = match data {
            Some(data) => (
                data["mimeType"].as_str().unwrap_or_default(),
                raw_bytes(data["data"].as_str().unwrap_or_default().as_bytes()),
            ),
            None => (
                name["mime"].as_str().unwrap_or_default(),
                name["size"].as_u64().unwrap_or_default(),
            ),
        };
        found.push(Found {
            at,
            mime: mime.to_owned(),
            size,
            named: name["mid"]
                .as_str()
                .zip(name["part"].as_str())
                .map(|(mid, part)| (mid.to_owned(), part.to_owned())),
            step: name["step"].as_i64().zip(
                name["place"]
                    .as_u64()
                    .and_then(|place| usize::try_from(place).ok()),
            ),
            apart: data.is_none(),
        });
    };
    for (item, value) in items.iter().enumerate() {
        for (at, part) in parts(value).iter().enumerate() {
            if part.get("inlineData").is_some() {
                add(part, At(item, at, None));
            }
            let nested = part["functionResponse"]["parts"].as_array();
            for (place, part) in nested.into_iter().flatten().enumerate() {
                add(part, At(item, at, Some(place)));
            }
        }
    }
    found
}

/// How many of the oldest pictures of a request stay out, given the sizes of all in order. A
/// picture that would pass the limit takes older ones out down to half of it. One at a time
/// would change an old message, and so the provider's cache, with every picture that follows.
fn over_the_limit(sizes: &[u64], limit: u64) -> usize {
    let (mut first, mut total) = (0, 0u64);
    for (at, size) in sizes.iter().enumerate() {
        total = total.saturating_add(*size);
        if total <= limit {
            continue;
        }
        while first < at && total > limit / 2 {
            total -= sizes[first];
            first += 1;
        }
        if total > limit {
            (first, total) = (at + 1, 0);
        }
    }
    first
}

fn unname(part: &mut Value) {
    if let Some(part) = part.as_object_mut() {
        part.remove(NAME);
    }
}

/// What becomes of a request whose pictures were looked at.
pub(super) enum Checked {
    Send,
    /// The runner has a new view that leaves some of them out.
    Rerender,
}

/// Decide which pictures of `body` go out, put in the bytes that are still in the agent's files
/// and take the names off. `rode` says whether the session's compaction provider was asked for
/// a view with fewer of them already.
pub(super) async fn finish(
    compaction: &dyn Compaction,
    session: &Session,
    body: &mut Value,
    rode: &mut bool,
) -> Result<Checked, Refusal> {
    let mut items = match body["contents"].take() {
        Value::Array(items) => items,
        other => {
            body["contents"] = other;
            return Ok(Checked::Send);
        }
    };
    let checked = check(compaction, session, body, &mut items, rode).await;
    for item in &mut items {
        for part in item["parts"].as_array_mut().into_iter().flatten() {
            let nested = part
                .get_mut("functionResponse")
                .and_then(|result| result.get_mut("parts"))
                .and_then(Value::as_array_mut);
            nested.into_iter().flatten().for_each(unname);
            unname(part);
        }
    }
    body["contents"] = Value::Array(items);
    checked
}

async fn check(
    compaction: &dyn Compaction,
    session: &Session,
    body: &Value,
    items: &mut [Value],
    rode: &mut bool,
) -> Result<Checked, Refusal> {
    let mut pictures = found(items);
    if pictures.is_empty() {
        return Ok(Checked::Send);
    }
    let limits = compaction
        .media_limits(session)
        .await
        .as_ref()
        .and_then(Limits::from_value);
    let mut notes = HashMap::new();
    for picture in &pictures {
        let image = picture.mime.starts_with("image/");
        if !PICTURE_TYPES.contains(&picture.mime.as_str()) && (image || picture.apart) {
            notes.insert(picture.at, note(items, picture, MediaNoteReason::Mime));
        }
    }
    if limits.is_some() {
        // What an earlier request left out for a limit stays out, with the same note.
        for kept in compaction.media_notes(session).await {
            let picture = pictures.iter().find(|picture| {
                picture.named.as_ref().is_some_and(|(mid, part)| {
                    kept["mid"] == mid.as_str() && kept["part"] == part.as_str()
                })
            });
            if let (Some(picture), Some(note)) = (picture, kept["note"].as_str()) {
                notes
                    .entry(picture.at)
                    .or_insert_with(|| Some(note.to_owned()));
            }
        }
    }
    if limits
        .as_ref()
        .is_none_or(|limits| limits.request_bytes.is_none())
    {
        let shown: Vec<&Found> = pictures
            .iter()
            .filter(|picture| !notes.contains_key(&picture.at))
            .collect();
        let sizes: Vec<u64> = shown.iter().map(|picture| picture.size).collect();
        for picture in &shown[..over_the_limit(&sizes, REQUEST_LIMIT)] {
            notes.insert(
                picture.at,
                note(items, picture, MediaNoteReason::RequestCap),
            );
        }
    }
    for picture in &mut pictures {
        let (Some((idx, place)), None) = (picture.step, notes.get(&picture.at)) else {
            continue;
        };
        if picture.size > 0 && !picture.apart {
            continue;
        }
        // The agent's file is the only copy of a tool's large picture. A person's has no bytes
        // here only when the file was gone as an old request was put together again.
        match compaction.picture(session, idx, place).await {
            Some((mime, bytes)) => {
                let part = &mut items[picture.at.0]["parts"][picture.at.1];
                let part = match picture.at.2 {
                    Some(place) => &mut part["functionResponse"]["parts"][place],
                    None => part,
                };
                part["inlineData"] = inline(&mime, &bytes)["inlineData"].take();
                picture.apart = false;
            }
            None => {
                let kept = match picture.apart {
                    true => note(items, picture, MediaNoteReason::StoreFailed),
                    false => compaction
                        .pictures_of(session, idx)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|found| {
                            Some(kept_note(
                                found.pictures.get(place)?,
                                MediaNoteReason::StoreFailed,
                            ))
                        }),
                };
                notes.insert(picture.at, kept);
            }
        }
    }
    put_notes(items, &notes);
    let Some(limits) = limits else {
        return Ok(Checked::Send);
    };
    under_limits(compaction, session, body, items, &limits, rode).await
}

/// Check the request as it goes out against the limits the catalog names for its model, the way
/// the other harnesses do: ask for a view with fewer pictures once, then for the ones to replace
/// by a note, and refuse the request when neither helps.
async fn under_limits(
    compaction: &dyn Compaction,
    session: &Session,
    body: &Value,
    items: &mut [Value],
    limits: &Limits,
    rode: &mut bool,
) -> Result<Checked, Refusal> {
    let measure = |items: &[Value]| {
        let mut totals = Totals::default();
        let mut alone = false;
        let pictures = found(items);
        for picture in &pictures {
            if !picture.mime.starts_with("image/") {
                totals.documents += 1;
                continue;
            }
            totals.images += 1;
            let data = element(items, picture.at)["inlineData"]["data"].as_str();
            let edge = data
                .filter(|_| limits.needs_edges())
                .and_then(|data| image_edge(data.as_bytes()));
            totals.edge = totals.edge.max(edge.unwrap_or(0));
            alone |= limits.image_over(&picture.mime, picture.size, edge);
        }
        // `body` has its contents taken out, which leaves `null` in their place.
        let bytes = encoded(body) + encoded(&items);
        (pictures, totals.over(limits, bytes), alone, bytes)
    };
    let (pictures, over, alone, bytes) = measure(items);
    if over.is_empty() && !alone {
        return Ok(Checked::Send);
    }
    let limit = over
        .first()
        .and_then(|over| over["limit"].as_str())
        .map(str::to_owned);
    let inventory: Vec<Value> = pictures
        .iter()
        .filter_map(|picture| {
            let (mid, part) = picture.named.as_ref()?;
            let data = element(items, picture.at)["inlineData"]["data"].as_str()?;
            let mut entry = json!({"mid": mid, "part": part, "wire_bytes": data.len()});
            if let Some(bytes) = crate::neutral::media::decode(data) {
                entry["digest"] = json!(cortexkit_role_llm_runner::content_digest::sha256_hex(
                    &bytes
                ));
            }
            Some(entry)
        })
        .collect();
    let mut ask = json!({
        "ask": "media_over_limit",
        "media_over": over,
        "inventory": inventory,
        "request_bytes": bytes,
        "at_ms": crate::now().0,
    });
    if !over.is_empty() && !*rode {
        *rode = true;
        let answer = compaction.media_step_ask(session, &ask).await;
        match answer["media_outcome"].as_str() {
            Some("view") => return Ok(Checked::Rerender),
            Some("nothing") => {}
            _ => return Err(refused(compaction, session, limit.as_deref()).await),
        }
    }
    if *rode {
        ask["phase"] = json!("fallback");
    }
    let answer = compaction.media_step_ask(session, &ask).await;
    let rows = answer["media_replacements"]
        .as_array()
        .filter(|_| answer["media_outcome"] == "replace");
    let Some(rows) = rows else {
        return Err(refused(compaction, session, limit.as_deref()).await);
    };
    let notes = pictures
        .iter()
        .filter_map(|picture| {
            let (mid, part) = picture.named.as_ref()?;
            let row = rows
                .iter()
                .find(|row| row["mid"] == mid.as_str() && row["part"] == part.as_str())?;
            Some((picture.at, Some(row["note"].as_str()?.to_owned())))
        })
        .collect();
    put_notes(items, &notes);
    let (_, still, alone, _) = measure(items);
    if still.is_empty() && !alone {
        return Ok(Checked::Send);
    }
    let still = still.first().and_then(|over| over["limit"].as_str());
    Err(refused(compaction, session, still).await)
}

/// How many bytes `value` takes as JSON.
fn encoded(value: &impl serde::Serialize) -> u64 {
    struct Count(u64);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len() as u64;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).expect("JSON values serialize");
    count.0
}

/// Refuse the request unsent, because its pictures break `limit`, and end its run.
async fn refused(compaction: &dyn Compaction, session: &Session, limit: Option<&str>) -> Refusal {
    tracing::warn!(target: "antigravity", session = %session.session_ref, ?limit,
        "a model step was refused: its media can't be brought under the model's limits");
    compaction.media_refused(session, limit).await;
    Refusal::new(
        hyper::StatusCode::BAD_REQUEST,
        MEDIA_TOO_LARGE,
        "the request breaks a media limit of the model",
    )
    .ending_run(cortexkit_role_llm_runner::run::RunError::new(
        "permanent",
        "the model request exceeds a media limit",
        cortexkit_role_llm_runner::errors::provider_codes::MEDIA_LIMIT_EXCEEDED,
    ))
}

/// The text that stands for `picture` when it stays out, `None` when nothing tells what it was.
fn note(items: &[Value], picture: &Found, reason: MediaNoteReason) -> Option<String> {
    let part = element(items, picture.at);
    if let Some(data) = part["inlineData"]["data"].as_str() {
        let bytes = crate::neutral::media::decode(data)?;
        let digest = <sha2::Sha256 as sha2::Digest>::digest(&bytes).into();
        return Some(render_media_note(
            &picture.mime,
            bytes.len() as u64,
            &digest,
            reason,
        ));
    }
    note_of(
        &picture.mime,
        picture.size,
        part[NAME]["sha256"].as_str()?,
        reason,
    )
}

fn kept_note(picture: &StepPicture, reason: MediaNoteReason) -> String {
    note_of(&picture.mime, picture.size, &picture.sha256, reason).unwrap_or_default()
}

fn note_of(mime: &str, size: u64, sha256: &str, reason: MediaNoteReason) -> Option<String> {
    let mut digest = [0; 32];
    for (at, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(sha256.get(2 * at..2 * at + 2)?, 16).ok()?;
    }
    Some(render_media_note(mime, size, &digest, reason))
}

/// Replace each picture of `notes` by its note: a person's in its place, a tool's at the end of
/// the result's text, where the agent's line stood.
fn put_notes(items: &mut [Value], notes: &HashMap<At, Option<String>>) {
    let mut places: Vec<_> = notes.iter().collect();
    places.sort_by_key(|(at, _)| (at.0, at.1, at.2));
    let mut removed: HashMap<(usize, usize), Vec<usize>> = HashMap::new();
    for (at, note) in places {
        let item = &mut items[at.0];
        let Some(place) = at.2 else {
            let file = upload(&item["parts"][at.1]);
            item["parts"][at.1] = json!({"text": note.as_deref().unwrap_or_default()});
            if let Some(file) = file {
                leave_out_upload(item, &file);
            }
            continue;
        };
        removed.entry((at.0, at.1)).or_default().push(place);
        let response = &mut item["parts"][at.1]["functionResponse"]["response"];
        let field = if response.get("error").is_some() {
            "error"
        } else {
            "output"
        };
        if let Some(note) = note {
            let text = response[field].as_str().unwrap_or_default();
            response[field] = json!(if text.is_empty() {
                note.clone()
            } else {
                format!("{text}\n{note}")
            });
        }
    }
    for ((item, part), places) in removed {
        let result = &mut items[item]["parts"][part]["functionResponse"];
        if let Some(Value::Array(pictures)) = result.get_mut("parts").map(Value::take) {
            let left = pictures
                .into_iter()
                .enumerate()
                .filter(|(at, _)| !places.contains(at))
                .map(|(_, picture)| picture)
                .collect();
            set_pictures(result, left);
        }
    }
}

/// What the items of a request are when no view is rendered over them. The agent may have put
/// its own summary in place of the older ones, which is no step.
pub(super) fn unplanned(items: &[Value], steps: &[Step]) -> Result<Option<Vec<Known>>, String> {
    let summary = usize::from(super::summarized(items));
    let Some(found) = tail::align_newest(&items[summary..], steps)? else {
        return Ok(None);
    };
    Ok(Some(
        std::iter::repeat_n(Known::Padding, summary)
            .chain(found)
            .collect(),
    ))
}

#[cfg(test)]
mod tests;
