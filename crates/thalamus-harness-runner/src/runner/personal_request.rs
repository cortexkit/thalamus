//! What a model request of a chat in a person's own app needs beside the compaction step
//! that every host's requests go through.
use super::{head_selection::Choice, Refusal, Runner, RunnerMode};
use crate::{management::OpenModel, neutral::views::cut_through};
use cortexkit_compaction_view::render::PlanItem;
use cortexkit_role_compaction::view::EditOp;
use serde_json::{json, Value};

mod fork;

impl Runner {
    /// The app's next request goes to `model` with effort `variant`. The person changes both in
    /// the app, so each request says them anew.
    pub async fn personal_model(
        &self,
        reference: &str,
        model: OpenModel,
        variant: Option<String>,
    ) -> Result<(), Refusal> {
        if self.mode != RunnerMode::Personal {
            return Err(Refusal::invalid("session"));
        }
        let _guard = self.lock(reference).await;
        let mut record = self
            .session(reference)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        let current = record.head_selection.current.as_ref();
        let same_model = current
            .is_some_and(|choice| choice.provider == model.provider && choice.model == model.id);
        if same_model && current.is_some_and(|choice| choice.variant == variant) {
            return Ok(());
        }
        let now = self.now();
        record.head_selection.current = Some(Choice {
            provider: model.provider.clone(),
            model: model.id.clone(),
            variant,
            service_tier: Default::default(),
            at_ms: now,
        });
        if !same_model {
            record.head_selection.model_switched_at_ms = Some(now);
        }
        record.host_model = Some(model);
        self.store.write(reference, |tx| {
            tx.put_session(&record, now)?;
            Ok(())
        })?;
        Ok(())
    }

    /// Whether a compaction view stands for the chat's older messages, now or from its next
    /// request on. Without one the app's own history is whole.
    pub fn personal_view(&self, reference: &str) -> Result<bool, Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(false);
        };
        let views = compaction
            .sessions
            .views(reference)
            .map_err(|error| Refusal::transient(&error))?;
        Ok(views.applied.is_some() || views.pending.is_some())
    }

    /// The app compacted the chat by itself: its message `marker` stands in its requests in
    /// place of every message up to `through`. `None` when its newest compaction is ours, or
    /// when there is none.
    pub async fn personal_compaction(
        &self,
        reference: &str,
        now: Option<(String, String)>,
    ) -> Result<(), Refusal> {
        self.host_compacted(reference, now).await
    }

    /// What goes in front of the app's own messages when the next request goes out as the app
    /// builds it: because the person left compaction to the app, or because no view reaches
    /// behind the app's own compaction yet. `None` when the request has to be planned.
    pub async fn personal_front(&self, reference: &str) -> Result<Option<Vec<Value>>, Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        let views = compaction
            .sessions
            .hosts_own_request(reference)
            .await
            .map_err(|error| Refusal::transient(&error))?;
        let Some(views) = views else {
            return Ok(None);
        };
        let front = views.applied.iter().flat_map(|view| &view.edits);
        let front: Vec<Value> = front
            .filter_map(|edit| match &edit.op {
                EditOp::Insert { message, .. } => Some(json!({
                    "item": "insert",
                    "id": message.id,
                    "role": message.role,
                    "texts": message.texts,
                })),
                _ => None,
            })
            .collect();
        Ok(Some(front))
    }

    /// What the app writes in place of a summary of its own when it compacts the chat: the
    /// whole summary of the view in use, the first message after its cut, and where the numbers
    /// stand there. The app builds complete requests from it by itself, for the time when the
    /// view can't be used.
    ///
    /// `asked` says that the runner wanted this marker ([`super::host::Host::place_marker`]).
    /// The cut in use now counts then, because the app may write it long after it was asked.
    /// Otherwise the app compacts because the chat got long or the person said so, and a second
    /// marker at the same cut would make it no shorter. `None` in that case, and without a cut.
    pub async fn personal_marker(
        &self,
        reference: &str,
        asked: bool,
    ) -> Result<Option<Value>, Refusal> {
        let (Some(session), Some(compaction)) = (self.session(reference)?, self.compaction())
        else {
            return Ok(None);
        };
        let unread = |error: String| Refusal::transient(&error);
        let views = compaction.sessions.views(reference).map_err(unread)?;
        let Some(through) = views.rendered().and_then(cut_through).cloned() else {
            return Ok(None);
        };
        let stands = views
            .marker
            .as_ref()
            .is_some_and(|marker| marker.written && marker.through == through);
        if stands && !asked {
            return Ok(None);
        }
        let (entries, window) = self.compaction_entries(reference, &session).await?;
        let (Some(checkpoint), Some((plan, ..))) = (
            views.checkpoint_through(&entries, &through, window.as_ref()),
            self.plan_in_force(reference).await?,
        ) else {
            return Ok(None);
        };
        let mut summary: Vec<&str> = Vec::new();
        let mut keep = None;
        for item in &plan.items {
            match item {
                PlanItem::Insert { texts, .. } => summary.extend(texts.iter().map(String::as_str)),
                PlanItem::Entry { mid, .. } => {
                    keep = Some(mid);
                    break;
                }
            }
        }
        if summary.iter().all(|text| text.trim().is_empty()) {
            return Ok(None);
        }
        Ok(Some(json!({
            "summary": summary.join("\n\n"),
            "keep": keep,
            "checkpoint": {
                "checkpoint": checkpoint,
                "through": through,
            },
        })))
    }
}
