//! Write a bounded stream of Claude Code entries as an OpenCode 2 session import.

use super::{
    mapping::{Role, Source},
    move_hosts::MoveHosts,
    move_in::Model,
    result_cuts::SourceCuts,
    transcript::{Finished, MoveList, Position},
    Direction, Numbers, SessionRecord,
};
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io, io::Write};
use uuid::Uuid;

pub struct Transcript<'a, W> {
    out: W,
    hosts: &'a dyn MoveHosts,
    source_ref: &'a str,
    native: String,
    folder: &'a str,
    model: Value,
    source_model: Value,
    cut: Option<Position>,
    list: MoveList,
    pending: Option<Pending>,
    wrote_row: bool,
    broca: bool,
}

struct Pending {
    source: Source,
    role: Role,
    has_tools: bool,
    row: Value,
    bytes: usize,
    /// The calls of this assistant row whose completed results carry recorded cut counts.
    cuts: Vec<(String, ResultCut)>,
}

impl<'a, W: Write> Transcript<'a, W> {
    pub fn new(
        mut out: W,
        source_ref: &'a str,
        id: Uuid,
        source: &'a SessionRecord,
        target: &Model,
        list: MoveList,
        hosts: &'a dyn MoveHosts,
    ) -> io::Result<Self> {
        let native = Direction::ToOpenCode.native(id);
        let folder = &source.project_root;
        let model = json!({"providerID":target.provider,"id":target.model});
        let source_model = source.launch.model.as_ref().map_or_else(
            || json!({"providerID":"anthropic","id":"claude-code"}),
            |model| json!({"providerID":model.provider,"id":model.id}),
        );
        let at = source.last_activity;
        let info = json!({"id":native,"projectID":"global","location":{"directory":folder},
            "agent":hosts.opencode_default_agent(),"model":model,"time":{"created":at,"updated":at},
            "tokens":zero_tokens(),"cost":0});
        out.write_all(b"{\"info\":")?;
        serde_json::to_writer(&mut out, &info)?;
        out.write_all(b",\"messages\":[")?;
        Ok(Self {
            out,
            hosts,
            source_ref,
            native,
            folder,
            model,
            source_model,
            cut: None,
            list,
            pending: None,
            wrote_row: false,
            broca: false,
        })
    }

    pub fn for_broca(mut self) -> Self {
        self.broca = true;
        self
    }

    /// Whether this export carries recorded tool-result cut counts. A Model Runner export
    /// carries none: only an OpenCode 2 import's destination reads them.
    pub fn carries_cuts(&self) -> bool {
        !self.broca
    }

    pub fn push(&mut self, source: Source, row: Option<&Value>) -> io::Result<()> {
        self.push_counted(source, row, &SourceCuts::new())
    }

    /// [`Self::push`] for a source row whose result parts a Claude Code intake bound to
    /// recorded cut counts, by display part key ([`super::result_cuts::claude_cuts`]).
    /// Each count goes to the one OpenCode 2 tool part this mapper completes with that
    /// part's result. A bound part this row doesn't hold as a result, or a result whose
    /// tool part can't be told apart, refuses the move.
    pub fn push_counted(
        &mut self,
        source: Source,
        row: Option<&Value>,
        cuts: &SourceCuts,
    ) -> io::Result<()> {
        // Model Runner's map only names compaction entries; a runner-only row needs
        // neither a map row nor an exported placeholder for it to point to.
        if self.broca && source.ordinal.is_none() {
            return Ok(());
        }
        let Some(row) = row.filter(|row| row["type"] == "message") else {
            if !cuts.is_empty() {
                return Err(unmatched_cut(&source.mid));
            }
            self.missing(source, false)?;
            return Ok(());
        };
        let at = row["time"]["created"].as_u64().unwrap_or_default();
        let message = &row["message"];
        let content = &message["content"];
        // The codec names a result part exactly as the source's intake named it when it
        // bound the counts.
        let parts: BTreeMap<String, &str> = if cuts.is_empty() {
            BTreeMap::new()
        } else {
            crate::runner::store::entry_codec::for_harness(crate::runner::host::CLAUDE_CODE)
                .map_err(io::Error::other)?
                .result_parts(message)
                .into_iter()
                .map(|part| (part.part, part.tool_call_id))
                .collect()
        };
        for (part, bound) in cuts {
            let answers = parts.get(part).is_some_and(|call| {
                message["role"] == "user"
                    && bound
                        .call_key
                        .split_once('/')
                        .is_some_and(|(answer, id)| !answer.is_empty() && id == *call)
            });
            if !answers {
                return Err(unmatched_cut(&source.mid));
            }
        }
        match message["role"].as_str() {
            Some("assistant") => {
                let parts = assistant_parts(content, at, self.hosts)?;
                if parts.is_empty() {
                    self.missing(source, false)?;
                    return Ok(());
                }
                let has_tools = parts.iter().any(|part| part["type"] == "tool");
                let finish = if has_tools { "tool-calls" } else { "stop" };
                let model = row["model"]
                    .as_str()
                    .filter(|model| !model.is_empty())
                    .map_or_else(
                        || self.source_model.clone(),
                        |model| json!({"providerID":"anthropic","id":model}),
                    );
                let row = json!({"type":"assistant","model":model,
                    "agent":self.hosts.opencode_default_agent(),
                    "finish":finish,"tokens":zero_tokens(),"cost":0,"content":parts});
                self.entry(source, Role::Assistant, has_tools, row, at)
            }
            Some("user") => {
                let mut had_results = false;
                for (index, block) in blocks(content).iter().enumerate() {
                    if block["type"] == "tool_result" {
                        let cut = cuts.get(&index.to_string()).map(|bound| bound.cut);
                        self.tool_result(block, at, cut)?;
                        had_results = true;
                    }
                }
                let (text, files) = user_content(content);
                if text.is_empty() && files.is_empty() {
                    self.missing(source, had_results)?;
                    return Ok(());
                }
                // OpenCode lands mid-turn user input as its own user row after
                // the assistant whose parts hold the completed calls.
                let mut row = json!({"type":"user","text":text});
                if !files.is_empty() {
                    row["files"] = json!(files);
                }
                self.entry(source, Role::User, false, row, at)
            }
            _ => {
                self.missing(source, false)?;
                Ok(())
            }
        }
    }

    fn tool_result(&mut self, result: &Value, at: u64, cut: Option<ResultCut>) -> io::Result<()> {
        let call_id = required(&result["tool_use_id"], "tool result has no call id")?;
        if let Some(pending) = &mut self.pending {
            let remaining = super::SOURCE_PAGE_BYTES - pending.bytes;
            pending.bytes += super::transcript::bounded_json(io::sink(), result, remaining)?;
            if let Some(cut) = cut {
                // Only counted results require proof that the destination
                // call key identifies exactly one tool part.
                let same_id = pending.row["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|part| part["type"] == "tool" && part["id"] == call_id)
                    .count();
                if same_id != 1 {
                    return Err(io::Error::other(format!(
                        "the result of call {call_id} can't be told apart to carry its cut counts"
                    )));
                }
                pending.cuts.push((call_id.to_owned(), cut));
            }
        } else if cut.is_some() {
            return Err(unmatched_cut(call_id));
        }
        let part = self
            .pending
            .as_mut()
            .and_then(|pending| pending.row["content"].as_array_mut())
            .and_then(|parts| {
                parts.iter_mut().find(|part| {
                    part["type"] == "tool"
                        && part["id"] == call_id
                        && part["state"]["status"] == "streaming"
                })
            })
            .ok_or_else(|| io::Error::other(format!("tool result {call_id} has no open call")))?;
        let content = &result["content"];
        part["time"]["ran"] = json!(at);
        part["time"]["completed"] = json!(at);
        part["state"]["input"] = serde_json::from_str(
            part["state"]["input"]
                .as_str()
                .expect("only a streaming call accepts a result"),
        )?;
        let is_error = result["is_error"] == true;
        if is_error {
            part["state"]["status"] = json!("error");
            let detail = content.as_str().map_or_else(
                || {
                    blocks(content)
                        .iter()
                        .filter(|block| block["type"] == "text")
                        .filter_map(|block| block["text"].as_str().filter(|text| !text.is_empty()))
                        .collect::<Vec<_>>()
                        .join("\n\n")
                },
                str::to_owned,
            );
            part["state"]["error"] = json!({"type":"tool.error","message":detail});
        } else {
            part["state"]["status"] = json!("completed");
        }
        // OpenCode refuses an empty list on errors and renders any text in
        // it in addition to the error message. Keep only actual attachments.
        // Model Runner consumes the original export shape, including [].
        let parts = result_parts(content, !is_error);
        if self.broca || !is_error || !parts.is_empty() {
            part["state"]["content"] = json!(parts);
        }
        Ok(())
    }

    fn missing(&mut self, source: Source, merged: bool) -> io::Result<()> {
        if self.pending.is_some() {
            self.list.messages.defer(source, merged)?;
        } else {
            if self.broca {
                write_dropped_row(&mut self.out, &mut self.wrote_row, &source.mid)?;
            }
            self.list.missing(source, None)?;
        }
        Ok(())
    }

    fn entry(
        &mut self,
        source: Source,
        role: Role,
        has_tools: bool,
        row: Value,
        at: u64,
    ) -> io::Result<()> {
        if let Some(previous) = self.number_pending()? {
            self.write_pending(previous.row)?;
        }
        let mut row = row;
        row["time"] = match role {
            Role::User => json!({"created":at}),
            Role::Assistant => json!({"created":at,"completed":at}),
        };
        let bytes = super::transcript::bounded_json(io::sink(), &row, super::SOURCE_PAGE_BYTES)?;
        self.pending = Some(Pending {
            source,
            role,
            has_tools,
            row,
            bytes,
            cuts: Vec::new(),
        });
        Ok(())
    }

    fn number_pending(&mut self) -> io::Result<Option<Pending>> {
        let Some(mut pending) = self.pending.take() else {
            return Ok(None);
        };
        // Message ids are unique across the server's sessions. Namespace a
        // content id by its source, not the new native id, so a dry run gives the
        // same ids as the real move.
        let mut hash = Sha256::new();
        hash.update(self.source_ref);
        hash.update(b"\0");
        let mut content = pending.row.as_object().expect("mapped row").clone();
        content.remove("time");
        if let Some(parts) = content.get_mut("content").and_then(Value::as_array_mut) {
            for part in parts {
                part.as_object_mut().expect("mapped part").remove("time");
            }
        }
        serde_json::to_writer(&mut hash, &content)?;
        let id = self
            .list
            .messages
            .identify(&format!("msg_{:x}", hash.finalize()))?;
        pending.row["id"] = json!(id);
        pending.row["sessionID"] = json!(self.native);
        // OpenCode 2 keys a call by its message id and call id, and shows its counts by
        // that key alone.
        for (call, cut) in &pending.cuts {
            self.list
                .messages
                .record_cut(&format!("{id}/{call}"), None, *cut)?;
        }
        self.cut = self.list.entry(Some(&pending.source), id)?;
        Ok(Some(pending))
    }

    fn write_pending(&mut self, row: Value) -> io::Result<()> {
        write_row(&mut self.out, &mut self.wrote_row, row)?;
        if self.broca {
            self.list
                .messages
                .deferred_drops(|mid| write_dropped_row(&mut self.out, &mut self.wrote_row, mid))?;
        }
        let ordinal = self.list.newest.as_ref().expect("just numbered").ordinal;
        self.list.messages.flush_deferred(Some(ordinal))
    }

    pub fn finish(mut self, numbers: Numbers) -> io::Result<Finished> {
        let checkpoint = self.list.checkpoint(numbers);
        let mut tail_source = None;
        let mut tail_role = None;
        let mut tail_has_tools = false;
        if let Some(pending) = self.number_pending()? {
            let newest = self.list.newest.as_mut().expect("just numbered");
            let entry = crate::neutral::opencode2::entry(
                0,
                &pending.row,
                newest.ordinal,
                &Default::default(),
            )
            .map_err(|why| io::Error::other(why.reason))?
            .ok_or_else(|| io::Error::other("the OpenCode 2 mapper left out the newest entry"))?;
            let mut mapped = [entry];
            crate::neutral::number(checkpoint, &mut mapped);
            newest.digest = Some(mapped[0].digest.clone());
            if let Some(cut) = self.cut.as_ref().filter(|_| !self.broca) {
                let id = marker_id(&self.native);
                let marker = json!({"id":id,"sessionID":self.native,"type":"compaction",
                "time":{"created":pending.row["time"]["created"]},"status":"completed",
                "reason":"manual","model":self.model,
                "summary":self.hosts.claude_marker_text(&id, checkpoint),
                "metadata":{"cortexkit_checkpoint":{
                    "checkpoint":checkpoint,"session":self.native,"through":cut.mid
                }}});
                write_row(&mut self.out, &mut self.wrote_row, marker)?;
            }
            tail_source = Some(pending.source);
            if !self.broca
                || pending.role != Role::Assistant
                || super::broca::has_text(blocks(&pending.row["content"]))
            {
                tail_role = Some(pending.role);
            }
            tail_has_tools = pending.has_tools;
            self.write_pending(pending.row)?;
        }
        // OpenCode 2's import takes the folder at the top level. Model Runner reads the file as
        // OpenCode 2's own export answer, which holds exactly `info` and `messages`.
        if self.broca {
            self.out.write_all(b"]}")?;
        } else {
            self.out.write_all(b"],\"location\":")?;
            serde_json::to_writer(&mut self.out, &json!({"directory":self.folder}))?;
            self.out.write_all(b"}")?;
        }
        self.out.flush()?;
        self.list
            .messages
            .finish(self.list.tag_floor, &self.list.newest)?;
        Ok(Finished {
            list: self.list,
            cut: self.cut,
            tail_source,
            tail_role,
            tail_has_tools,
        })
    }
}

fn unmatched_cut(at: &str) -> io::Error {
    io::Error::other(format!(
        "the source's recorded cut counts at {at} don't match a tool result the move carries"
    ))
}

fn write_row(out: &mut impl Write, wrote_row: &mut bool, row: Value) -> io::Result<()> {
    if std::mem::replace(wrote_row, true) {
        out.write_all(b",")?;
    }
    super::transcript::bounded_json(
        out,
        &crate::agent_streams::records::portable_value(row),
        super::SOURCE_PAGE_BYTES,
    )?;
    Ok(())
}

fn write_dropped_row(out: &mut impl Write, wrote_row: &mut bool, mid: &str) -> io::Result<()> {
    write_row(
        out,
        wrote_row,
        json!({"type":"idle","id":super::broca::dropped_id(mid)}),
    )
}

#[test]
fn harness_move_writes_account_neutral_assistant_and_compaction_rows() {
    let mut out = Vec::new();
    let mut wrote = false;
    for kind in ["assistant", "compaction", "user"] {
        write_row(
            &mut out,
            &mut wrote,
            json!({"type":kind,"credentialID":"cred_source",
            "native":{"credentialID":"provider-private-state"}}),
        )
        .unwrap();
    }
    let rows: Vec<Value> =
        serde_json::from_str(&format!("[{}]", String::from_utf8(out).unwrap())).unwrap();
    assert!(rows[..2]
        .iter()
        .all(|row| row.get("credentialID").is_none()));
    assert!(rows
        .iter()
        .all(|row| row["native"]["credentialID"] == "provider-private-state"));
    assert_eq!(rows[2]["credentialID"], "cred_source");
}

pub(super) fn marker_id(native: &str) -> String {
    format!("msg_move_{native}")
}

fn zero_tokens() -> Value {
    json!({"input":0,"output":0,"reasoning":0,"cache":{"read":0,"write":0}})
}

fn blocks(content: &Value) -> &[Value] {
    content.as_array().map_or(&[], Vec::as_slice)
}

fn required<'a>(value: &'a Value, message: &'static str) -> io::Result<&'a str> {
    value
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(|| io::Error::other(message))
}

fn assistant_parts(content: &Value, at: u64, hosts: &dyn MoveHosts) -> io::Result<Vec<Value>> {
    let mut parts = Vec::new();
    for block in blocks(content) {
        match block["type"].as_str() {
            Some("text") => parts.extend(text_part(&block["text"])),
            Some("thinking") => {
                if let (Some(text), Some(signature)) = (
                    block["thinking"].as_str(),
                    block["signature"].as_str().filter(|signature| {
                        !signature.trim().is_empty() && !signature.starts_with("cortexkit-")
                    }),
                ) {
                    parts.push(
                        json!({"type":"reasoning","text":text,"native":{"signature":signature},
                        "time":{"created":at,"completed":at}}),
                    );
                }
            }
            Some("redacted_thinking") => {
                if let Some(data) = block["data"].as_str().filter(|data| !data.is_empty()) {
                    parts.push(
                        json!({"type":"reasoning","text":"","native":{"redactedData":data},
                        "time":{"created":at,"completed":at}}),
                    );
                }
            }
            Some("tool_use") => {
                let id = required(&block["id"], "tool call has no id")?;
                let name = required(&block["name"], "tool call has no name")?;
                let name = hosts.claude_model_tool_name(name).unwrap_or(name);
                parts.push(
                    json!({"type":"tool","id":id,"name":name,"executed":false,"time":{"created":at},
                    "state":{"status":"streaming","input":block["input"].to_string()}}),
                );
            }
            _ => {}
        }
    }
    if let Some(text) = content.as_str().filter(|text| !text.is_empty()) {
        parts.push(json!({"type":"text","text":text}));
    }
    Ok(parts)
}

fn text_part(text: &Value) -> Option<Value> {
    text.as_str()
        .filter(|text| !text.is_empty())
        .map(|text| json!({"type":"text","text":text}))
}

fn file(block: &Value, tool: bool) -> Option<Value> {
    let source = &block["source"];
    let (mime, data) = match (block["type"].as_str()?, source["type"].as_str()?) {
        ("image" | "document", "base64") => {
            let mime = source["media_type"].as_str()?;
            match mime {
                "image/png" | "image/jpeg" | "image/webp" | "image/gif" | "application/pdf" => (),
                _ => return None,
            }
            (mime, source["data"].as_str()?.to_owned())
        }
        ("document", "text") => {
            use base64::Engine;
            let data = base64::engine::general_purpose::STANDARD.encode(source["data"].as_str()?);
            ("text/plain", data)
        }
        _ => return None,
    };
    let mut file = if tool {
        json!({"type":"file","mime":mime,"uri":format!("data:{mime};base64,{data}")})
    } else {
        json!({"mime":mime,"data":data,"source":{"type":"inline"}})
    };
    if let Some(title) = block["title"].as_str().filter(|title| !title.is_empty()) {
        file["name"] = json!(title);
    }
    Some(file)
}

fn user_content(content: &Value) -> (String, Vec<Value>) {
    if let Some(text) = content.as_str() {
        return (text.into(), Vec::new());
    }
    let mut text = Vec::new();
    let mut files = Vec::new();
    for block in blocks(content) {
        if block["type"] == "text" {
            text.extend(block["text"].as_str().filter(|text| !text.is_empty()));
        } else {
            files.extend(file(block, false));
        }
    }
    (text.join("\n\n"), files)
}

fn result_parts(content: &Value, include_text: bool) -> Vec<Value> {
    if content.is_string() {
        return include_text
            .then(|| text_part(content))
            .flatten()
            .into_iter()
            .collect();
    }
    blocks(content)
        .iter()
        .filter_map(|block| {
            if block["type"] == "text" {
                include_text.then(|| text_part(&block["text"])).flatten()
            } else {
                file(block, true)
            }
        })
        .collect()
}
