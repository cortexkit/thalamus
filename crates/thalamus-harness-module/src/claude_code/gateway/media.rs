//! The serving model's media limits on a Claude Code request.
//!
//! The runner states the limits it knows for the session's model on each request's
//! rendering ([`super::render::Rendering`]'s `media_limits`). A request under every
//! limit goes out as it is and asks nothing. A request over a limit lists its media for
//! the runner (`GatewaySessions::media_step_ask`), which either applies a new compaction
//! view, and the request is rendered again under it, or names the items that go out as a
//! short note instead, oldest first. It never names media in a person's message the model
//! hasn't answered yet, unless that item can't be sent at all.
//!
//! The gateway measures the request exactly as it goes out: its size is the body's, and
//! its media are the image and document blocks of its messages and of their tool results.
//! A limit that can't be shown this way (an image whose header can't be read) is caught
//! by the provider's own refusal, which the runner rides on and, at a second refusal, ends
//! the run with. The OpenCode 2 plugin and the Pi extension keep the same rules for their
//! own message shapes.
//!
//! An item is named by what the gateway sees: `media:<k>`, the k-th media block of its
//! message's own content, or `call:<id>/<k>`, the k-th item of that call's result. A
//! result's item belongs to the message holding the call. The runner finds the item in
//! that entry's stored message.

use super::scan::{self, Edits, Malformed, Member, Span};
use serde::Deserialize;
use serde_json::{json, Value};

fn walk(Malformed(at): Malformed) -> String {
    format!("the request body could not be walked at byte {at}")
}

/// The serving model's limits, each `None` when unknown. `count` limits the media items
/// of its kinds (images and documents both when it names none) in one request;
/// `long_edge_above` lowers the longest image side allowed once a request holds more
/// than `above` items of any kind; `request_bytes` limits the whole request; the rest
/// limit each image on its own.
#[derive(Debug, Default, Deserialize)]
pub(super) struct Limits {
    #[serde(default)]
    count: Option<Count>,
    #[serde(default)]
    long_edge_above: Vec<EdgeRule>,
    #[serde(default)]
    request_bytes: Option<u64>,
    #[serde(default)]
    image_bytes: Option<u64>,
    #[serde(default)]
    image_long_edge_px: Option<u64>,
    #[serde(default)]
    image_formats: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct Count {
    max: u64,
    #[serde(default)]
    kinds: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct EdgeRule {
    above: u64,
    px: u64,
}

impl Limits {
    /// The limits the runner stated, or `None` when it stated none it knows.
    pub(super) fn from_value(value: &Value) -> Option<Self> {
        serde_json::from_value(value.clone()).ok()
    }

    fn needs_edges(&self) -> bool {
        self.image_long_edge_px.is_some() || !self.long_edge_above.is_empty()
    }
}

/// One media item of the request: the bytes of its block in the body, the message it
/// is in, the message holding its call when it is in a tool result, and its name in
/// that message.
struct Item {
    span: Span,
    message: usize,
    holder: Option<usize>,
    part: String,
    wire: u64,
}

/// What a request carries: its media items in request order, how many of each kind,
/// the longest image side whose header could be read (measured only when a limit needs
/// it), and whether some image breaks a limit of its own.
pub(super) struct Found {
    items: Vec<Item>,
    images: u64,
    documents: u64,
    edge: u64,
    item_over: bool,
}

/// A media block's type and base64 payload, when it carries one.
fn payload(body: &[u8], members: &[Member]) -> Option<(bool, String, Span)> {
    let kind = scan::member(members, "type").and_then(|kind| scan::string(body, &kind.value))?;
    let image = match kind.as_str() {
        "image" => true,
        "document" => false,
        _ => return None,
    };
    let source = scan::member(members, "source")?;
    let source = scan::object(body, &source.value).ok()?;
    if scan::member(&source, "type")
        .and_then(|kind| scan::string(body, &kind.value))
        .as_deref()
        != Some("base64")
    {
        return None;
    }
    let mime =
        scan::member(&source, "media_type").and_then(|mime| scan::string(body, &mime.value))?;
    let data = scan::member(&source, "data")?.value.clone();
    // The data's literal, without its quotes: base64 holds nothing JSON escapes.
    (data.len() >= 2).then(|| (image, mime, data.start + 1..data.end - 1))
}

/// The bytes a base64 text decodes to.
fn raw_bytes(data: &[u8]) -> u64 {
    let padding = data.iter().rev().take_while(|&&byte| byte == b'=').count() as u64;
    (data.len() as u64 * 3 / 4).saturating_sub(padding)
}

/// How much of an image is decoded to find its size: a JPEG's frame header follows any
/// metadata blocks, which a photo's camera data can make large.
const HEAD_CHARS: usize = 349_528; // 256 KiB decoded

/// The longest side of an image in pixels, read from its header, or `None` when it can't
/// be read from what is decoded.
fn image_edge(data: &[u8]) -> Option<u64> {
    let head = &data[..data.len().min(HEAD_CHARS)];
    let head = &head[..head.len() / 4 * 4];
    let bytes = crate::neutral::media::decode(std::str::from_utf8(head).ok()?)?;
    crate::neutral::media::dimensions(&bytes).map(|(width, height)| width.max(height))
}

fn normalized(mime: &str) -> String {
    let name = mime.to_ascii_lowercase();
    let name = name.strip_prefix("image/").unwrap_or(&name);
    if name == "jpg" {
        "jpeg".to_owned()
    } else {
        name.to_owned()
    }
}

/// Every media item of `body`'s messages and of their tool results, in request order.
pub(super) fn find(body: &[u8], limits: &Limits) -> Result<Found, String> {
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let messages = scan::member(&top, "messages")
        .filter(|messages| scan::is_array(body, &messages.value))
        .ok_or("the request has no messages")?;
    let mut found = Found {
        items: Vec::new(),
        images: 0,
        documents: 0,
        edge: 0,
        item_over: false,
    };
    // The message holding each call, by the call's id.
    let mut holders = std::collections::HashMap::<String, usize>::new();
    let edges = limits.needs_edges();
    let add = |found: &mut Found, image: bool, mime: &str, data: Span, item: Item| {
        let payload = &body[data];
        if image {
            found.images += 1;
            let edge = if edges { image_edge(payload) } else { None };
            found.edge = found.edge.max(edge.unwrap_or(0));
            let format = limits.image_formats.as_ref().is_some_and(|formats| {
                !formats
                    .iter()
                    .any(|format| normalized(format) == normalized(mime))
            });
            let bytes = limits
                .image_bytes
                .is_some_and(|max| raw_bytes(payload) > max);
            let side = edge
                .zip(limits.image_long_edge_px)
                .is_some_and(|(edge, max)| edge > max);
            found.item_over |= format || bytes || side;
        } else {
            found.documents += 1;
        }
        found.items.push(item);
    };
    for (index, message) in scan::array(body, &messages.value)
        .map_err(walk)?
        .into_iter()
        .enumerate()
    {
        let members = scan::object(body, &message).map_err(walk)?;
        let Some(content) =
            scan::member(&members, "content").filter(|c| scan::is_array(body, &c.value))
        else {
            continue;
        };
        let mut own = 0;
        for block in scan::array(body, &content.value).map_err(walk)? {
            if !scan::is_object(body, &block) {
                continue;
            }
            let fields = scan::object(body, &block).map_err(walk)?;
            let kind =
                scan::member(&fields, "type").and_then(|kind| scan::string(body, &kind.value));
            if kind.as_deref() == Some("tool_use") {
                if let Some(id) =
                    scan::member(&fields, "id").and_then(|id| scan::string(body, &id.value))
                {
                    holders.insert(id, index);
                }
                continue;
            }
            if kind.as_deref() == Some("tool_result") {
                let call = scan::member(&fields, "tool_use_id")
                    .and_then(|id| scan::string(body, &id.value));
                let Some(inner) =
                    scan::member(&fields, "content").filter(|c| scan::is_array(body, &c.value))
                else {
                    continue;
                };
                for (at, item) in scan::array(body, &inner.value)
                    .map_err(walk)?
                    .into_iter()
                    .enumerate()
                {
                    if !scan::is_object(body, &item) {
                        continue;
                    }
                    let item_fields = scan::object(body, &item).map_err(walk)?;
                    let Some((image, mime, data)) = payload(body, &item_fields) else {
                        continue;
                    };
                    let Some(call) = call.as_ref() else { continue };
                    let entry = Item {
                        wire: data.len() as u64,
                        span: item,
                        message: index,
                        holder: holders.get(call).copied(),
                        part: format!("call:{call}/{at}"),
                    };
                    add(&mut found, image, &mime, data, entry);
                }
                continue;
            }
            let Some((image, mime, data)) = payload(body, &fields) else {
                continue;
            };
            let entry = Item {
                wire: data.len() as u64,
                span: block,
                message: index,
                holder: None,
                part: format!("media:{own}"),
            };
            own += 1;
            add(&mut found, image, &mime, data, entry);
        }
    }
    Ok(found)
}

impl Found {
    /// The limits a request of `request_bytes` bytes holding these items breaks, as the
    /// runner's ask lists them.
    pub(super) fn over(&self, limits: &Limits, request_bytes: u64) -> Vec<Value> {
        let mut over = Vec::new();
        if let Some(count) = &limits.count {
            let counts = |kind: &str| {
                count
                    .kinds
                    .as_ref()
                    .is_none_or(|kinds| kinds.iter().any(|k| k == kind))
            };
            let counted = if counts("image") { self.images } else { 0 }
                + if counts("document") {
                    self.documents
                } else {
                    0
                };
            if counted > count.max {
                over.push(json!({"limit": "count", "value": count.max, "actual": counted}));
            }
        }
        // The thresholds count every media item, whatever kinds the count limit counts.
        let items = self.images + self.documents;
        if let Some(px) = limits
            .long_edge_above
            .iter()
            .filter(|rule| items > rule.above)
            .map(|rule| rule.px)
            .min()
        {
            if self.edge > px {
                over.push(json!({"limit": "long_edge_above", "value": px, "actual": self.edge}));
            }
        }
        if let Some(max) = limits.request_bytes.filter(|&max| request_bytes > max) {
            over.push(json!({"limit": "request_bytes", "value": max, "actual": request_bytes}));
        }
        over
    }

    pub(super) fn item_over(&self) -> bool {
        self.item_over
    }

    /// The items for the runner's ask, each named by the entry it belongs to: its own
    /// message's, or for a result's item the message holding the call. `mids` names the
    /// entry of each of the request's messages, `None` where the gateway can't tell; an
    /// item whose entry can't be told is left out, since the runner couldn't find it
    /// either.
    pub(super) fn inventory(&self, mids: &[Option<String>]) -> Vec<Value> {
        self.items
            .iter()
            .filter_map(|item| {
                let mid = mids.get(item.holder.unwrap_or(item.message))?.as_ref()?;
                Some(json!({"mid": mid, "part": item.part, "wire_bytes": item.wire}))
            })
            .collect()
    }

    /// `body` with each item the runner named in `rows` (`{mid, part, note}`) sent as its
    /// note instead, every other byte as it was. `Err` when a named item isn't in the
    /// request, which a runner answering for another request would cause.
    pub(super) fn with_notes(
        &self,
        body: &[u8],
        mids: &[Option<String>],
        rows: &[Value],
    ) -> Result<Vec<u8>, String> {
        let mut edits = Edits::default();
        let mut placed = 0;
        for row in rows {
            let (Some(mid), Some(part), Some(note)) = (
                row["mid"].as_str(),
                row["part"].as_str(),
                row["note"].as_str(),
            ) else {
                return Err(
                    "the runner named a media item without its entry, part or note".to_owned(),
                );
            };
            let item = self.items.iter().find(|item| {
                item.part == part
                    && mids
                        .get(item.holder.unwrap_or(item.message))
                        .and_then(Option::as_deref)
                        == Some(mid)
            });
            let Some(item) = item else {
                return Err(format!("the runner named media item {part} of entry {mid}, which this request doesn't hold"));
            };
            let mut text = br#"{"type":"text","text":"#.to_vec();
            text.extend(serde_json::to_vec(note).map_err(|error| error.to_string())?);
            text.push(b'}');
            edits.replace(item.span.clone(), text);
            placed += 1;
        }
        if placed == 0 {
            return Ok(body.to_vec());
        }
        edits.apply(body).map_err(walk)
    }
}

#[cfg(test)]
mod tests;
