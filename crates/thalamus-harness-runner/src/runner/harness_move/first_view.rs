//! `session.install_view`: the compaction provider's first view for a session that an import
//! staged, given on the new session's own route.
//!
//! It puts the same view in the same place as `harness_move.install_view`, which goes to the
//! old chat's route and stays for the moves that begin with `harness_move.translate`.

use super::{app::place_view, border, files::Files, state, unavailable, Phase, Refusal, Runner};
use crate::{module_identity::same_principal, moved_view, neutral::views::Views, runner::Binding};
use cortexkit_compaction_view::rules::Floor;
use cortexkit_role_compaction::{move_list::MoveList, read::Entry, view::View};
use cortexkit_role_llm_runner::errors;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;

pub(super) const METHOD: &str = "session.install_view";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    view: Value,
    #[serde(default)]
    tag_checkpoint: Option<u64>,
}

fn refused(why: &str) -> Refusal {
    Refusal::new("install_view_refused", why, None)
}

fn owner_required() -> Refusal {
    Refusal::new(
        "owner_required",
        "only the session's owner may install its first view",
        None,
    )
}

impl Runner {
    pub(super) async fn install_first_view(
        &self,
        caller: Option<&Principal>,
        binding: Option<&Binding>,
        params: Value,
    ) -> Result<Value, Refusal> {
        let request: Request = super::calls::strict(params)?;
        let view: View =
            serde_json::from_value(request.view).map_err(|_| Refusal::invalid("view"))?;
        if view.version != 1 {
            return Err(Refusal::invalid("view.version"));
        }
        if !caller.is_some_and(crate::module_identity::is_prefrontal) {
            return Err(owner_required());
        }
        let binding = super::app::admit_session_route(binding)?;
        let reference = binding.session_ref()?;
        self.check_held_elsewhere(&reference, METHOD)?;
        let staged = |tx: &rusqlite::Connection| state::at_destination(tx, &reference);
        let not_staged = || refused("no staged session waits for a first view here");
        let found = self
            .store
            .read(&reference, |tx| staged(tx.tx))?
            .ok_or_else(not_staged)?;
        // The source's gate comes first, as in every other step of a move. A chat from another
        // module has no source here.
        let _source = match &found.intent.elsewhere {
            Some(from) => {
                if !caller.is_some_and(|caller| same_principal(caller, &from.owner)) {
                    return Err(owner_required());
                }
                None
            }
            None => Some(self.send_gate(&found.source).await),
        };
        let _destination = self.send_gate(&reference).await;
        if found.intent.elsewhere.is_none() {
            self.movable(binding, &found.source).map_err(|refusal| {
                match refusal.code.as_ref() {
                    errors::HARNESS_MOVE_NOT_PERMITTED => owner_required(),
                    _ => refusal,
                }
            })?;
        }
        if found.intent.setup.preset.is_none() {
            return Err(refused("the chat has no compaction provider"));
        }
        self.check_first_view(&reference, &view).await?;
        self.store
            .cuts
            .db
            .with_conn_fenced(|tx| {
                let Some(state::Staged {
                    intent,
                    phase,
                    ready,
                    ..
                }) = staged(tx)?
                else {
                    return Ok(Err(not_staged()));
                };
                // An aborted move leaves nothing staged, and one being staged isn't yet.
                let Some(expected) = ready
                    .as_ref()
                    .filter(|_| matches!(phase, Phase::Pending | Phase::Committed))
                    .map(|ready| match &ready.after_border {
                        Some(after) => after.resumes_above,
                        None => ready.tag_floor,
                    })
                else {
                    return Ok(Err(not_staged()));
                };
                if let Some(sent) = request.tag_checkpoint.filter(|sent| *sent != expected) {
                    return Ok(Err(Refusal::new(
                        "tag_checkpoint_mismatch",
                        "tag_checkpoint isn't the highest number the chat has given",
                        Some(json!({"expected": expected, "sent": sent})),
                    )));
                }
                let applied = json!(view.applied());
                let receipt = json!({"view": view, "tag_checkpoint": expected});
                let waiting = match moved_view::check_first(receipt.clone()) {
                    Ok(waiting) => waiting,
                    Err(why) => return Ok(Err(refused(&why))),
                };
                let placed = place_view(tx, &intent, phase, ready, waiting, &receipt)?;
                Ok(placed.map(|()| applied).map_err(|why| refused(&why)))
            })
            .map_err(unavailable)?
    }

    /// Refuse a view that the staged session's first step would refuse, while the old chat can
    /// still go on: after the start there is no way back to it. The caller holds both gates.
    async fn check_first_view(&self, reference: &str, view: &View) -> Result<(), Refusal> {
        let staged = self
            .store
            .read(reference, |tx| state::at_destination(tx.tx, reference))?;
        let Some(state::Staged {
            intent,
            phase: Phase::Pending,
            ready: Some(ready),
            ..
        }) = staged
        else {
            return Ok(());
        };
        let Some(after) = ready.after_border else {
            return Ok(());
        };
        let path = Files::new(self.move_root()?, &intent, self.move_hosts.as_ref()).list;
        let (list, view) = (ready.list, view.clone());
        tokio::task::spawn_blocking(move || {
            let file = std::io::BufReader::new(list.open(&path)?);
            let list: MoveList = serde_json::from_reader(file).map_err(unavailable)?;
            let entries: Vec<Entry> = list.messages.into_iter().map(|row| row.entry).collect();
            let mut views = Views {
                border: Some(after.border).filter(|border| !border::is_start(border)),
                ..Views::default()
            };
            views
                .install_after_border(view, &entries, &list.rules, Floor::none())
                .map_err(|why| refused(&format!("the view doesn't fit the new session: {why:?}")))
        })
        .await
        .map_err(unavailable)?
    }
}
