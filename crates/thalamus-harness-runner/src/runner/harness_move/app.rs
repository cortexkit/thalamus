use super::{
    invalid, source_ref, state, unavailable, waiting::Waiting, Body, Files, Intent, Phase, Ready,
    Refusal, Runner, SessionRecord, Value, ABORT, CLAUDE_CODE, FREEZE, INSTALL_VIEW, LIST_PAGE,
    OPENCODE2, RESET_DESTINATION, TRANSLATE,
};
use crate::{
    moved_view,
    runner::{store::Tx, Binding, SendRecord, SendState},
};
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
    Session(Box<Binding>),
    Import,
}

pub fn admit(
    method: &str,
    principal: Option<&Principal>,
    scoped: bool,
    binding: Option<&Binding>,
) -> Result<Route, Refusal> {
    let allowed_module = if method == LIST_PAGE {
        // On a session's route the list itself says whose it is.
        matches!(principal, Some(Principal::Reserved { module_id })
            if module_id == MAGIC_CONTEXT
                || binding.is_some_and(|binding| !binding.identity.session.is_empty()))
    } else {
        principal.is_some_and(crate::module_identity::is_prefrontal)
    };
    if allowed_module {
        return match binding.filter(|binding| !binding.identity.session.is_empty()) {
            Some(binding) => Ok(Route::Session(Box::new(binding.clone()))),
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

/// The binding of a call that acts on one session.
pub(super) fn admit_session_route(binding: Option<&Binding>) -> Result<&Binding, Refusal> {
    binding
        .filter(|binding| !binding.identity.session.is_empty())
        .ok_or_else(open_move_route)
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
    let binding = match route {
        Route::Operator => return super::serve_operator(runner, bytes).await,
        Route::Session(binding) => binding,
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
    let reference = binding.session_ref()?;
    let Body { method, mut params } = serde_json::from_slice(bytes).map_err(invalid)?;
    runner.check_held_elsewhere(&reference, &method)?;
    if let Some(answer) = super::calls::with_move_id(runner, &binding, &method, &params).await {
        return answer;
    }
    // Agent Coordination also carries routes for flows and for other Fonsos' runs, and those act
    // on no chat but their own. The list is Magic Context's, on the route of the chat it reads.
    if method != LIST_PAGE {
        let session = runner.session(&reference)?;
        if session.is_some_and(|session| !session.owner.admits(&binding)) {
            return Err(super::calls::not_permitted());
        }
    }
    runner.check_left(&reference, &method)?;
    match method.as_str() {
        FREEZE | ABORT => {
            let _: Empty = serde_json::from_value(params).map_err(invalid)?;
            if method == FREEZE {
                runner.freeze_harness_source(&reference, &binding).await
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
                    binding.attested(),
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

fn freeze_reply(blocker: Option<Value>) -> Value {
    let mut answer = json!({"frozen": true, "busy": blocker.is_some()});
    if let Some(blocker) = blocker {
        answer["blocker"] = blocker;
    }
    answer
}

/// A status notice can ride only a future tool result. Once intake closes on
/// an idle head there is no such result, so the move would otherwise wait forever.
fn unused_status(send: &SendRecord, agent: &str) -> bool {
    use cortexkit_role_llm_runner::delivery_order::Mode;
    let Some(order) = &send.ordered else {
        return false;
    };
    let Ok([sender, id]) = serde_json::from_str::<[String; 2]>(&send.send_id) else {
        return false;
    };
    let Some(ms) = id
        .strip_prefix("runner_head_status:")
        .and_then(|id| id.strip_prefix(agent))
        .and_then(|id| id.strip_prefix(':'))
    else {
        return false;
    };
    ms.parse::<u64>().is_ok_and(|at| at.to_string() == ms)
        && send.sender.as_ref() == Some(&sender)
        && order.sender == sender
        && send.agent_id.as_deref() == Some(agent)
        && send.marks.notice
        && !send.marks.keep
        && send.marks.speaks_for.is_none()
        && send.client_message_id.is_none()
        && order.dedupe_key.as_deref() == Some("status")
        && order.modes == [Mode::ToolResult]
        && !order.offered
        && !order.staged
        && !order.tool_result_passed
        && !order.withdraw_requested
        && !order.promoted
        && order.requeued == 0
        && order.landed_as.is_none()
        && order.tool_result.is_none()
        && order.proof_error.is_none()
        && send.state == SendState::Accepted
        && !send.first
        && send.delivery.is_empty()
        && send.prompt.is_some()
        && send.delivered.is_none()
        && send.not_delivered.is_none()
        && send.reconcile_deadline_ms.is_none()
        && !send.redelivered
        && !send.interrupt_started
        && send.interrupt_target.is_none()
}

fn withdraw_unused_status(
    tx: &mut Tx<'_>,
    binding: &Binding,
    session: &SessionRecord,
) -> rusqlite::Result<()> {
    let Some(agent) = session.launch.agent.as_deref() else {
        return Ok(());
    };
    if !session.owner.admits(binding)
        || !binding
            .attested()
            .is_some_and(crate::module_identity::is_prefrontal)
        || !crate::agent_streams::is_agent_head(session)
        || !session.head_scope
        || session.harness != binding.identity.harness
        || session.session != binding.identity.session
        || binding
            .stamp
            .as_ref()
            .is_some_and(|s| s.attributes.agent_id.as_deref() != Some(agent))
    {
        return Ok(());
    }
    let mut query = tx.tx.prepare_cached(
        "SELECT send_id FROM harness_runner_send INDEXED BY harness_runner_live_send
         WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2
           AND json_extract(record,'$.state')='accepted'
           AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending'
                OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL)
           AND json_extract(record,'$.ordered.dedupe_key')='status'",
    )?;
    let ids = query
        .query_map([tx.session_ref, &session.lineage], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ids {
        let Some(mut send) = tx.send::<SendRecord>(&id)? else {
            continue;
        };
        // The owner check accepts a module rename. Withdrawing a notice also
        // requires the exact principal that submitted this particular send.
        if send.send_id != id
            || !super::super::send::is_retract_sender(binding, &session.lineage, &send)
            || !unused_status(&send, agent)
        {
            continue;
        }
        // A pending ordered send already has proposed ids. Only the absence of
        // both durable records proves that the runner never began handing it off.
        let Some(stem) = send.delivery_id.strip_suffix(":start") else {
            continue;
        };
        if tx.run_summary::<Value>(&send.run_id)?.is_some()
            || !tx.deliveries_under(stem)?.is_empty()
        {
            continue;
        }
        send.state = SendState::Retracted;
        send.prompt = None;
        tx.put_send(&send.send_id, &send)?;
        tx.event(json!({"event": "retracted", "submission_id": send.send_id}));
    }
    Ok(())
}

impl Runner {
    async fn freeze_harness_source(
        &self,
        reference: &str,
        binding: &Binding,
    ) -> Result<Value, Refusal> {
        self.hold_harness_source(reference, binding, Waiting::Holds, false, |_, _, _| Ok(()))
            .await
            .map(freeze_reply)
    }

    /// Close the source to new messages, and answer what still keeps it from being idle.
    /// `packaged` says that the move can carry the messages in a package, so that a chat on any
    /// harness can go; without one, only two harnesses' own messages can be read.
    /// `record` runs in the write that takes the hold or finds it, with the hold's cut and
    /// whether it is new.
    pub(super) async fn hold_harness_source(
        &self,
        reference: &str,
        binding: &Binding,
        waiting: Waiting,
        packaged: bool,
        record: impl FnOnce(&rusqlite::Connection, &str, bool) -> rusqlite::Result<()>,
    ) -> Result<Option<Value>, Refusal> {
        source_ref(reference)?;
        self.move_root()?;
        let _source = self.send_gate(reference).await;
        // Before the hold, which refuses the writes this makes.
        self.recover_restored(reference).await?;
        let _guard = self.lock(reference).await;
        let cuts = &self.store.cuts;
        // Once translation took the write fence, a repeated freeze is a read.
        if let Err(frozen) = cuts.gate.check(reference) {
            let blocker = self
                .store
                .read(reference, |tx| {
                    let Some(cut) = state::hold_at_source(tx.tx, reference)? else {
                        return Ok(None);
                    };
                    self.freeze_blocker(tx.tx, reference, Some(&cut), waiting)
                        .map(Some)
                })?
                .ok_or_else(|| Refusal::from(frozen))?;
            return Ok(blocker);
        }
        let (blocker, reservation) = self
            .store
            .write(reference, |tx| {
                let existing = state::hold_at_source(tx.tx, reference)?;
                let session = tx.session::<SessionRecord>()?;
                let Some(session) = session.filter(crate::agent_streams::is_agent_head) else {
                    return Ok(Err(Refusal::new(
                        "session_not_found",
                        "the runner does not hold this agent head",
                        None,
                    )));
                };
                if !packaged && !matches!(session.harness.as_str(), CLAUDE_CODE | OPENCODE2) {
                    return Ok(Err(super::unsupported(
                        "only OpenCode 2 and Claude Code heads can be moved",
                    )));
                }
                let (cut, reservation) = if let Some(cut) = existing {
                    (cut, None)
                } else {
                    let cut = Uuid::new_v4().simple().to_string();
                    let reservation = match cuts.gate.hold(&cut, reference) {
                        Ok(reservation) => reservation,
                        Err(refusal) => return Ok(Err(refusal.into())),
                    };
                    state::hold(
                        tx.tx,
                        &cut,
                        &super::source_refs(reference, &session.harness)?,
                        reference,
                    )?;
                    (cut, Some(reservation))
                };
                record(tx.tx, &cut, reservation.is_some())?;
                if cuts.gate.blocked(reference, Some(&cut)).is_none() {
                    withdraw_unused_status(tx, binding, &session)?;
                }
                let blocker = self.freeze_blocker(tx.tx, reference, Some(&cut), waiting)?;
                Ok(Ok((blocker, reservation)))
            })
            .map_err(unavailable)??;
        if let Some(reservation) = reservation {
            reservation.committed();
        }
        self.cancel_history_intake(reference);
        Ok(blocker)
    }

    async fn harness_move_list_page(
        &self,
        reference: &str,
        caller: Option<&Principal>,
        page: ListPage,
    ) -> Result<Value, Refusal> {
        let not_permitted = crate::runner::compaction::not_permitted;
        let is = |module: &str| matches!(caller, Some(Principal::Reserved { module_id }) if module_id == module);
        // The provider may ask on the route of either session: the chat's old one, or the new
        // one that waits for its first view. The old one holds the list and names the provider,
        // unless the chat came from another module: then the move itself says it.
        let staged = || {
            if self.session(reference)?.is_some() {
                return Ok::<_, Refusal>(None);
            }
            let staged = self
                .store
                .read(reference, |tx| state::at_destination(tx.tx, reference));
            Ok(staged?)
        };
        let source = staged()?.map_or_else(|| reference.to_owned(), |staged| staged.source);
        let _source = self.send_gate(&source).await;
        if let Some(staged) = staged()? {
            if let Some(from) = &staged.intent.elsewhere {
                match from.provider.as_deref() {
                    None => return Err(not_permitted("no_compaction_item")),
                    Some(provider) if !is(provider) => {
                        return Err(not_permitted("provider_mismatch"))
                    }
                    Some(_) => {}
                }
                let recorded = Some((staged.intent, staged.phase, staged.ready));
                return self.list_page_of(recorded, page).await;
            }
        }
        let reference = source.as_str();
        if !is(MAGIC_CONTEXT) {
            return Err(not_permitted("provider_mismatch"));
        }
        if page.list_id.starts_with("imp_") {
            return Err(Refusal::new(
                "list_gone",
                "import lists are served on the management surface",
                None,
            ));
        }
        let session = self.session(reference)?;
        match session.as_ref().map(|session| session.compaction.as_ref()) {
            None => return Err(not_permitted("session_not_held")),
            Some(None) => return Err(not_permitted("no_compaction_item")),
            Some(Some(item)) if item.provider != MAGIC_CONTEXT => {
                return Err(not_permitted("provider_mismatch"))
            }
            Some(Some(_)) => {}
        }
        let record = self.store.read(reference, |tx| {
            if super::broca::at_source(tx.tx, reference)?.is_some() {
                return Ok(Err(super::broca::served_by_destination()));
            }
            state::at_source(tx.tx, reference).map(Ok)
        })??;
        self.list_page_of(record, page).await
    }

    /// A page of the list of the move `record`, while its destination waits for the start.
    async fn list_page_of(
        &self,
        record: Option<(Intent, Phase, Option<Ready>)>,
        page: ListPage,
    ) -> Result<Value, Refusal> {
        if page.limit == 0 {
            return Err(Refusal::invalid("limit"));
        }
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
                if intent.border.is_some() {
                    return Ok(Err(defect(
                        "the new session takes its first view on its own route",
                    )));
                }
                let placed = place_view(tx, &intent, phase, ready, waiting, &receipt)?;
                Ok(placed.map(|()| json!({"installed": true})).map_err(defect))
            })
            .map_err(|error| Refusal::transient(&error.to_string()))?
    }
}

/// Put a move's first view on its staged destination, once. The same view again changes
/// nothing. The caller has checked the view of a move with sealed history; any other has to cut
/// where the translation did or at its last message. The error says what is wrong.
pub(super) fn place_view(
    tx: &rusqlite::Transaction<'_>,
    intent: &Intent,
    phase: Phase,
    ready: Option<Ready>,
    waiting: moved_view::Waiting,
    receipt: &Value,
) -> rusqlite::Result<Result<(), String>> {
    if let Some(installed) = state::installed_view(tx, &intent.cut_id())? {
        return Ok(if installed == *receipt {
            Ok(())
        } else {
            Err("a different moved view is already installed".into())
        });
    }
    let Some(ready) = ready.filter(|_| matches!(phase, Phase::Pending)) else {
        return Ok(Err("the translation is not pending".into()));
    };
    let cut = crate::neutral::views::cut_through(&waiting.view).map(String::as_str);
    let covers = |mid: &str| cut == Some(mid);
    if intent.border.is_none()
        && (waiting.tag_checkpoint < ready.tag_floor
            || !(covers(&ready.cut) || covers(&ready.tail.mid)))
    {
        return Ok(Err(
            "the moved view must cover the recorded cut and checkpoint".into(),
        ));
    }
    match crate::runner_snapshot::stage_moved_view(tx, &intent.destination, waiting) {
        Ok(()) => (),
        Err(crate::runner_snapshot::Error::Sql(error)) => return Err(error),
        Err(error) => return Ok(Err(error.to_string())),
    }
    state::install_view(tx, &intent.cut_id(), receipt)?;
    Ok(Ok(()))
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

pub fn personal_list_page(
    file: std::fs::File,
    list_id: String,
    offset: u64,
    limit: u64,
    total: u64,
) -> Result<Value, Refusal> {
    if limit == 0 {
        return Err(Refusal::invalid("limit"));
    }
    read_page(
        file,
        ListPage {
            list_id,
            offset,
            limit,
        },
        total,
    )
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
    let mut answer = json!({
        "session_id_new": intent.route_name(),
        "session_ref_new": intent.destination,
        "list": {"id": intent.cut_id(), "messages": info.messages, "bytes": info.bytes, "sha256": ready.list.sha256()},
    });
    // Without a compaction provider nobody reads the list.
    if intent.setup.preset.is_none() {
        answer.as_object_mut().expect("an object").remove("list");
    }
    Ok(answer)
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
