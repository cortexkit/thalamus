//! Recover rows named by events that list behind the first already-indexed row.

use super::*;

pub(super) fn named_row(event: &Value) -> Option<&str> {
    let kind = event["type"].as_str()?;
    let data = &event["data"];
    match kind {
        "session.message.content.updated" => rewritten_message(data),
        "session.step.ended"
        | "session.step.failed"
        | "session.tool.success"
        | "session.tool.failed" => data["assistantMessageID"].as_str(),
        "session.inbox.delivered" | "session.synthetic" => data["messageID"]
            .as_str()
            .or_else(|| data["userMessageID"].as_str())
            .or_else(|| data["id"].as_str()),
        _ => None,
    }
}

impl Driver {
    /// Remember row identities until a successful pass accounts for the event.
    pub(super) fn note_row(&self, native: &str, event: &Value) {
        if let Some(mid) = named_row(event) {
            self.named_rows
                .lock()
                .unwrap()
                .entry(native.to_owned())
                .or_default()
                .insert(mid.to_owned());
        }
    }

    pub(super) fn finish_named_rows(&self, native: &str, read: &std::collections::HashSet<String>) {
        let mut named = self.named_rows.lock().unwrap();
        if let Some(pending) = named.get_mut(native) {
            pending.retain(|mid| !read.contains(mid));
            if pending.is_empty() {
                named.remove(native);
            }
        }
    }

    /// Check exact IDs not accounted for by the ordinary scan. When one exists, read
    /// from the first already-indexed row through it, taking every unindexed row in that
    /// range. Already published runner entries keep their numbers.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn late_rows(
        &self,
        runner: &Runner,
        client: &Client,
        native: &str,
        reference: &str,
        mentions: &std::collections::HashSet<String>,
        fresh: &[Value],
        mut older: Vec<Value>,
        mut next: Option<String>,
    ) -> Result<Vec<Value>, Failure> {
        let read =
            |error: thalamus_harness_opencode::http::ClientError| Failure::Read(error.to_string());
        let stored = |mid: &str| {
            runner
                .message_stored(reference, mid)
                .map_err(|error| Failure::Ingest {
                    detail: error.to_string(),
                    at: Some(mid.to_owned()),
                })
        };
        let mut seek = std::collections::HashSet::new();
        for mid in mentions {
            if fresh.iter().any(|row| row["id"].as_str() == Some(mid)) || stored(mid)? {
                continue;
            }
            if client
                .message(native, mid)
                .await
                .map_err(read)?
                .is_some_and(|row| model_role(&row).is_some() && !super::super::writing(&row, None))
            {
                seek.insert(mid.as_str());
            }
        }
        let mut late = Vec::new();
        while !seek.is_empty() {
            for row in older {
                if let Some(mid) = row["id"].as_str() {
                    seek.remove(mid);
                    if model_role(&row).is_some()
                        && !super::super::writing(&row, None)
                        && !stored(mid)?
                    {
                        late.push(row);
                    }
                }
                if seek.is_empty() {
                    break;
                }
            }
            if seek.is_empty() {
                break;
            }
            let Some(cursor) = next else {
                return Err(Failure::Busy(
                    "a named row moved while its range was being read".into(),
                ));
            };
            let (rows, cursors) = client
                .messages(native, "desc", Some(&cursor), PAGE)
                .await
                .map_err(read)?;
            older = rows;
            next = cursors["next"].as_str().map(str::to_owned);
        }
        late.reverse();
        Ok(late)
    }
}
