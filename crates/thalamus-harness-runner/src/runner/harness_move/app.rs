use super::{
    invalid, source_ref, state, unavailable, Body, Files, Intent, Phase, Ready, Refusal, Runner,
    SessionRecord, Value, ABORT, CLAUDE_CODE, FREEZE, INSTALL_VIEW, LIST_PAGE, OPENCODE2,
    RESET_DESTINATION, TRANSLATE,
};
use crate::{moved_view, runner::Binding};
use base64::{engine::general_purpose::STANDARD, Engine};
use rusqlite::OptionalExtension;
use serde::Deserialize;
use serde_json::json;
use std::io::{Read, Seek, SeekFrom};
use subc_protocol::Principal;
use uuid::Uuid;

const MAGIC_CONTEXT: &str = "magic-context";
const PAGE_BYTES: u64 = 1024 * 1024;

#[derive(Debug)]
pub enum Route {
    Operator,
    Session(String),
    Import,
}

pub fn admit(
    method: &str,
    principal: Option<&Principal>,
    scoped: bool,
    binding: Option<&Binding>,
) -> Result<Route, Refusal> {
    let allowed_module = if method == LIST_PAGE {
        matches!(principal, Some(Principal::Reserved { module_id }) if module_id == MAGIC_CONTEXT)
    } else {
        principal.is_some_and(crate::module_identity::is_prefrontal)
    };
    if allowed_module {
        return match binding.filter(|binding| !binding.identity.session.is_empty()) {
            Some(binding) => binding.session_ref().map(Route::Session),
            None if method == LIST_PAGE => Ok(Route::Import),
            None => Err(open_move_route()),
        };
    }
    // `list_page` is a compaction-runner route op: a caller other than the session's
    // provider gets that route's refusal (`cortexkit-role-compaction` contract, W2.5).
    if method == LIST_PAGE {
        return Err(crate::runner::compaction::not_permitted(
            "provider_mismatch",
        ));
    }
    if matches!(method, TRANSLATE | ABORT | RESET_DESTINATION) {
        return crate::agent_streams::admit_operator(method, principal, scoped)
            .map(|()| Route::Operator)
            .map_err(|(code, message)| Refusal::new(code, &message, None));
    }
    Err(forbidden())
}

fn forbidden() -> Refusal {
    Refusal::new(
        "caller_forbidden",
        "this caller may not use this harness move operation",
        None,
    )
}

fn open_move_route() -> Refusal {
    Refusal::transient("open the old chat's session route and retry")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListPage {
    list_id: String,
    offset: u64,
    limit: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InstallView {
    session_id_new: String,
    view: Value,
    tag_checkpoint: u64,
}

pub async fn serve_route(runner: &Runner, route: Route, bytes: &[u8]) -> Result<Value, Refusal> {
    let reference = match route {
        Route::Operator => return super::serve_operator(runner, bytes).await,
        Route::Session(reference) => reference,
        Route::Import => {
            let Body { method, params } = serde_json::from_slice(bytes).map_err(invalid)?;
            if method != LIST_PAGE
                || !params["list_id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("imp_"))
            {
                return Err(open_move_route());
            }
            let ListPage {
                list_id,
                offset,
                limit,
            } = serde_json::from_value(params).map_err(|_| Refusal::invalid("list_page"))?;
            return runner.import_list_page(list_id, offset, limit).await;
        }
    };
    let Body { method, mut params } = serde_json::from_slice(bytes).map_err(invalid)?;
    match method.as_str() {
        FREEZE | ABORT => {
            let _: Empty = serde_json::from_value(params).map_err(invalid)?;
            if method == FREEZE {
                runner.freeze_harness_source(&reference).await
            } else {
                runner
                    .abort_translation(super::Abort {
                        session_ref: reference,
                    })
                    .await
            }
        }
        TRANSLATE => {
            let params = params
                .as_object_mut()
                .ok_or_else(|| Refusal::invalid("params"))?;
            if params.contains_key("session_ref") || params.contains_key("dry_run") {
                return Err(invalid(
                    "session_ref and dry_run are not accepted on the old chat's route",
                ));
            }
            params.insert("session_ref".into(), json!(reference));
            runner
                .translate_for(
                    serde_json::from_value(Value::Object(std::mem::take(params)))
                        .map_err(invalid)?,
                    true,
                )
                .await
        }
        LIST_PAGE => {
            runner
                .harness_move_list_page(
                    &reference,
                    serde_json::from_value(params).map_err(|_| Refusal::invalid("list_page"))?,
                )
                .await
        }
        INSTALL_VIEW => {
            runner
                .install_harness_move_view(
                    &reference,
                    serde_json::from_value(params).map_err(defect)?,
                )
                .await
        }
        _ => Err(invalid("unknown harness_move method")),
    }
}

impl Runner {
    async fn freeze_harness_source(&self, reference: &str) -> Result<Value, Refusal> {
        source_ref(reference)?;
        self.move_root()?;
        let _source = self.send_gate(reference).await;
        let cuts = &self.store.cuts;
        let (blocker, reservation) = cuts
            .db
            .with_conn_fenced(|tx| {
                let existing = state::hold_at_source(tx, reference)?;
                if existing.is_some() {
                    let blocker = self.freeze_blocker(tx, reference, existing.as_deref())?;
                    return Ok(Ok((blocker, None)));
                }
                let session = self
                    .store
                    .reading(tx, reference)
                    .session::<SessionRecord>()?;
                let Some(session) = session.filter(crate::agent_streams::is_agent_head) else {
                    return Ok(Err(Refusal::new(
                        "session_not_found",
                        "the runner does not hold this agent head",
                        None,
                    )));
                };
                if !matches!(session.harness.as_str(), CLAUDE_CODE | OPENCODE2) {
                    return Ok(Err(super::unsupported(
                        "only OpenCode 2 and Claude Code heads can be moved",
                    )));
                }
                let cut = Uuid::new_v4().simple().to_string();
                let reservation = match cuts.gate.hold(&cut, reference) {
                    Ok(reservation) => reservation,
                    Err(refusal) => return Ok(Err(refusal.into())),
                };
                let blocker = self.freeze_blocker(tx, reference, Some(&cut))?;
                state::hold(
                    tx,
                    &cut,
                    &super::source_refs(reference, &session.harness)?,
                    reference,
                )?;
                Ok(Ok((blocker, Some(reservation))))
            })
            .map_err(unavailable)??;
        if let Some(reservation) = reservation {
            reservation.committed();
        }
        // A busy answer names what it waits on (`blocker`), for the coordinator to show.
        let mut answer = json!({"frozen": true, "busy": blocker.is_some()});
        if let Some(blocker) = blocker {
            answer["blocker"] = blocker;
        }
        Ok(answer)
    }

    async fn harness_move_list_page(
        &self,
        reference: &str,
        page: ListPage,
    ) -> Result<Value, Refusal> {
        if page.list_id.starts_with("imp_") {
            return Err(Refusal::new(
                "list_gone",
                "import lists are served on the management surface",
                None,
            ));
        }
        let _source = self.send_gate(reference).await;
        let session = self.session(reference)?;
        let not_permitted = crate::runner::compaction::not_permitted;
        match session.as_ref().map(|session| session.compaction.as_ref()) {
            None => return Err(not_permitted("session_not_held")),
            Some(None) => return Err(not_permitted("no_compaction_item")),
            Some(Some(item)) if item.provider != MAGIC_CONTEXT => {
                return Err(not_permitted("provider_mismatch"))
            }
            Some(Some(_)) => {}
        }
        if page.limit == 0 {
            return Err(Refusal::invalid("limit"));
        }
        let record = self.store.read(reference, |tx| {
            if super::broca::at_source(tx.tx, reference)?.is_some() {
                return Ok(Err(super::broca::served_by_destination()));
            }
            state::at_source(tx.tx, reference).map(Ok)
        })??;
        let Some((intent, Phase::Pending, Some(ready))) = record else {
            return Err(list_gone());
        };
        if intent.cut_id() != page.list_id {
            return Err(list_gone());
        }
        let total = ready.list_info.as_ref().ok_or_else(list_gone)?.bytes;
        if page.offset > total {
            return Err(Refusal::invalid("offset"));
        }
        let files = Files::new(self.move_root()?, &intent, self.move_hosts.as_ref());
        tokio::task::spawn_blocking(move || read_page(ready.list.open(&files.list)?, page, total))
            .await
            .map_err(unavailable)?
    }

    pub(in crate::runner) async fn import_list_page(
        &self,
        list_id: String,
        offset: u64,
        limit: u64,
    ) -> Result<Value, Refusal> {
        if !list_id.starts_with("imp_") {
            return Err(open_move_route());
        }
        if limit == 0 {
            return Err(Refusal::invalid("limit"));
        }
        let Some((path, total)) = self.store.read("", |tx| {
            tx.tx
                .query_row(
                    "SELECT list_path, bytes FROM thalamus_import_installed WHERE list_id=?1",
                    [&list_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            crate::sqlite_integer::read_u64(row, 1)?,
                        ))
                    },
                )
                .optional()
        })?
        else {
            return Err(open_move_route());
        };
        tokio::task::spawn_blocking(move || {
            let page = ListPage {
                list_id,
                offset,
                limit,
            };
            let file = std::fs::File::open(path).map_err(unavailable)?;
            read_page(file, page, total)
        })
        .await
        .map_err(unavailable)?
    }

    async fn install_harness_move_view(
        &self,
        reference: &str,
        request: InstallView,
    ) -> Result<Value, Refusal> {
        let _source = self.send_gate(reference).await;
        if self
            .store
            .read(reference, |tx| super::broca::at_source(tx.tx, reference))?
            .is_some()
        {
            return Err(super::broca::served_by_destination());
        }
        let receipt = json!({"view": request.view, "tag_checkpoint": request.tag_checkpoint});
        let waiting = moved_view::check_value(receipt.clone()).map_err(defect)?;
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                let Some((intent, phase, ready)) = state::at_source(tx, reference)? else {
                    return Ok(Err(defect("no translation is recorded on the old chat")));
                };
                if intent.route_name() != request.session_id_new {
                    return Ok(Err(defect(
                        "session_id_new does not name this translation's destination",
                    )));
                }
                if let Some(installed) = state::installed_view(tx, &intent.cut_id())? {
                    return Ok(if installed == receipt {
                        Ok(json!({"installed": true}))
                    } else {
                        Err(defect("a different moved view is already installed"))
                    });
                }
                let Some(ready) = ready.filter(|_| matches!(phase, Phase::Pending)) else {
                    return Ok(Err(defect("the translation is not pending")));
                };
                let cut = crate::neutral::views::cut_through(&waiting.view)
                    .expect("moved view has a cut");
                if waiting.tag_checkpoint < ready.tag_floor
                    || (cut != &ready.cut && cut != &ready.tail.mid)
                {
                    return Ok(Err(defect(
                        "the moved view must cover the recorded cut and checkpoint",
                    )));
                }
                match crate::runner_snapshot::stage_moved_view(tx, &intent.destination, waiting) {
                    Ok(()) => (),
                    Err(crate::runner_snapshot::Error::Sql(error)) => return Err(error),
                    Err(error) => return Ok(Err(defect(error))),
                }
                state::install_view(tx, &intent.cut_id(), &receipt)?;
                Ok(Ok(json!({"installed": true})))
            })
            .map_err(|error| Refusal::transient(&error.to_string()))?
    }
}

fn read_page(mut file: impl Read + Seek, page: ListPage, total: u64) -> Result<Value, Refusal> {
    let remaining = total
        .checked_sub(page.offset)
        .ok_or_else(|| Refusal::invalid("offset"))?;
    file.seek(SeekFrom::Start(page.offset))
        .map_err(unavailable)?;
    let mut data = vec![0; remaining.min(page.limit).min(PAGE_BYTES) as usize];
    file.read_exact(&mut data).map_err(unavailable)?;
    let end = page.offset + data.len() as u64;
    Ok(json!({
        "list_id": page.list_id,
        "offset": page.offset,
        "data_base64": STANDARD.encode(data),
        "next_offset": (end < total).then_some(end),
    }))
}

#[test]
fn app_harness_move_page_caps_bytes_even_inside_a_codepoint() {
    let data = "é".repeat(PAGE_BYTES as usize).into_bytes();
    let result = read_page(
        std::io::Cursor::new(&data),
        ListPage {
            list_id: "move".into(),
            offset: 1,
            limit: u64::MAX,
        },
        data.len() as u64,
    )
    .unwrap();
    assert_eq!(
        STANDARD
            .decode(result["data_base64"].as_str().unwrap())
            .unwrap(),
        data[1..=PAGE_BYTES as usize]
    );
    assert_eq!(result["next_offset"], PAGE_BYTES + 1);
}

fn list_gone() -> Refusal {
    Refusal::new(
        "harness_move_list_gone",
        "this move list no longer waits for import",
        None,
    )
}

fn defect(why: impl std::fmt::Display) -> Refusal {
    Refusal::new("harness_move_install_view_defect", &why.to_string(), None)
}

pub(super) fn translation_answer(intent: &Intent, ready: Option<&Ready>) -> Result<Value, Refusal> {
    let (ready, info) = ready
        .and_then(|ready| Some((ready, ready.list_info.as_ref()?)))
        .ok_or_else(|| unavailable("the translation has no recorded move list"))?;
    Ok(json!({
        "session_id_new": intent.route_name(),
        "session_ref_new": intent.destination,
        "list": {"id": intent.cut_id(), "messages": info.messages, "bytes": info.bytes, "sha256": ready.list.sha256()},
    }))
}

#[cfg(any(test, feature = "test-seams"))]
pub fn test_moved_view_receipt(destination: &str, cut: &str, floor: u64) -> Value {
    use cortexkit_role_compaction::view::{EditOp, View};
    let recorded: moved_view::Waiting = serde_json::from_slice(include_bytes!(
        "../../../../thalamus-harness-module/test-vectors/mc-move-in-reply-v1/retry-reply.json"
    ))
    .unwrap();
    assert!(recorded.view.verify());
    let mut edits = recorded.view.edits;
    for edit in &mut edits {
        if let EditOp::Cut { through } = &mut edit.op {
            *through = cut.into();
        }
    }
    json!({
        "session_id_new": destination,
        "view": View::seal(recorded.view.version, edits),
        "tag_checkpoint": recorded.tag_checkpoint.max(floor),
    })
}
