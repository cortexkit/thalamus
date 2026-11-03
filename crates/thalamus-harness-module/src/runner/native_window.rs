//! OpenCode's own message list, read back from the host for a revert's resync: the same
//! retained window OpenCode gives its transform hook.
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

/// A host message's place in OpenCode's order (creation time, then id), and the page
/// cursor the host reader takes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    time: u64,
    id: String,
}
impl Position {
    fn of(value: &Value) -> Result<Self, Refusal> {
        Ok(Self {
            time: value["info"]["time"]["created"]
                .as_u64()
                .ok_or_else(|| Refusal::transient("host message has no creation time"))?,
            id: value["info"]["id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Refusal::transient("host message has no id"))?
                .into(),
        })
    }
    fn host_cursor(&self) -> String {
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(self).expect("position is JSON"))
    }
}

fn value(raw: &serde_json::value::RawValue) -> Result<Value, Refusal> {
    serde_json::from_str(raw.get()).map_err(|_| Refusal::transient("host history is not JSON"))
}

impl Runner {
    /// Read the same retained window OpenCode gives its transform hook. Page
    /// backward only to the newest completed compaction and its retained tail.
    pub(super) async fn native_window(
        &self,
        session: &SessionRecord,
    ) -> Result<Vec<Value>, Refusal> {
        let mut reverse = Vec::new();
        let mut completed = std::collections::BTreeSet::new();
        let mut retain: Option<String> = None;
        let mut before: Option<Position> = None;
        'pages: loop {
            let host = session
                .host
                .as_ref()
                .ok_or_else(|| Refusal::transient("native host unavailable"))?;
            let cursor = before.as_ref().map(Position::host_cursor);
            let (raw, more) = self
                .host_for(session)?
                .history_page(&session.key, &host.id, cursor.as_deref(), 200)
                .await
                .map_err(|_| Refusal::transient("native window page unavailable"))?;
            let page = raw
                .iter()
                .map(|row| value(row))
                .collect::<Result<Vec<_>, _>>()?;
            if page.len() > 200
                || page
                    .windows(2)
                    .any(|rows| Position::of(&rows[0]).ok() >= Position::of(&rows[1]).ok())
            {
                return Err(Refusal::transient("native window page invalid"));
            }
            let oldest = page.first().map(Position::of).transpose()?;
            if before
                .as_ref()
                .zip(oldest.as_ref())
                .is_some_and(|(before, oldest)| oldest >= before)
            {
                return Err(Refusal::transient("native window page did not advance"));
            }
            for row in page.into_iter().rev() {
                let id = Position::of(&row)?.id;
                reverse.push(row.clone());
                if let Some(retain) = &retain {
                    if *retain == id {
                        break 'pages;
                    }
                    continue;
                }
                if row["info"]["role"] == "user" && completed.contains(&id) {
                    if let Some(part) = row["parts"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|part| part["type"] == "compaction")
                    {
                        let Some(tail) =
                            part["tail_start_id"].as_str().filter(|mid| !mid.is_empty())
                        else {
                            break 'pages;
                        };
                        // A deleted tail_start_id must not make this read scan history
                        // before the cut marker. Refuse the incomplete snapshot instead.
                        self.host_for(session)?
                            .history_message(&session.key, &host.id, tail)
                            .await
                            .map_err(|_| Refusal::transient("native tail unavailable"))?
                            .ok_or_else(|| Refusal::transient("native tail removed"))?;
                        retain = Some(tail.into());
                        if id == tail {
                            break 'pages;
                        }
                    }
                }
                if row["info"]["role"] == "assistant"
                    && row["info"]["summary"] == true
                    && row["info"]["finish"]
                        .as_str()
                        .is_some_and(|finish| !finish.is_empty())
                    && row["info"]["error"].is_null()
                {
                    if let Some(parent) = row["info"]["parentID"].as_str() {
                        completed.insert(parent.to_owned());
                    }
                }
            }
            if !more {
                break;
            }
            before =
                Some(oldest.ok_or_else(|| {
                    Refusal::transient("empty native window page has more history")
                })?);
        }
        reverse.reverse();
        if let Some(compaction) =
            reverse.iter().rposition(|row| {
                row["info"]["role"] == "user"
                    && row["parts"].as_array().into_iter().flatten().any(|part| {
                        part["type"] == "compaction" && !part["tail_start_id"].is_null()
                    })
            })
        {
            let marker = &reverse[compaction];
            let tail = marker["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|part| part["type"] == "compaction" && !part["tail_start_id"].is_null())
                .and_then(|part| part["tail_start_id"].as_str());
            let summary = reverse
                .iter()
                .enumerate()
                .find(|(at, row)| {
                    *at > compaction
                        && row["info"]["role"] == "assistant"
                        && row["info"]["summary"] == true
                        && row["info"]["parentID"] == marker["info"]["id"]
                })
                .map(|(at, _)| at);
            let tail = tail.and_then(|mid| reverse.iter().position(|row| row["info"]["id"] == mid));
            if let (Some(tail), Some(summary)) = (tail, summary) {
                if tail < compaction {
                    return Ok(reverse[compaction..=summary]
                        .iter()
                        .chain(&reverse[tail..compaction])
                        .chain(&reverse[summary + 1..])
                        .cloned()
                        .collect());
                }
            }
        }
        Ok(reverse)
    }
}
