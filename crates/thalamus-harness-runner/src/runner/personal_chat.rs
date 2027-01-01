//! Admission for a chat whose app owns the process and every model request.
use super::{
    host, new_incarnation, plan, route_session_ref, Owner, Refusal, Runner, RunnerMode,
    SessionRecord, Shared,
};
use crate::{
    management::{Bootstrap, SessionScope},
    native_tools::SessionBind,
    MODULE_ID,
};
use serde_json::{json, Map, Value};
use subc_protocol::{BindIdentity, Principal};
use thalamus_harness::contract::{
    HarnessIdentity, HostHandle, HostId, NativeSessionId, SessionHandle, SessionId,
};

const SNAPSHOT: &str = "personal_catalogs";
const PROVIDER_BINDS: &str = "provider_binds";
/// Names what the person typed in the list of messages that still have to reach a turn. One
/// entry is enough for a chat, because its next request takes along all of them.
const TYPED: &str = "typed";

mod listing;
pub use listing::PersonalListing;

#[derive(Default)]
pub struct PersonalCatalog {
    pub tools: Vec<(String, Vec<Value>)>,
    pub missing: Vec<String>,
}

pub struct PersonalChat<'a> {
    pub harness: &'a str,
    pub id: &'a str,
    pub session: &'a str,
    pub folder: &'a str,
    /// Where the app keeps the chat's messages, `None` for a chat it keeps nowhere.
    pub content: Option<super::store::harness_content::ContentLocator>,
    pub head: bool,
    pub scope: SessionScope,
    pub plan: Value,
    pub provider_order: &'a [String],
    /// Whether the app was started since it had the chat open. Then it takes up the tools anew,
    /// so what a part changed since can take effect here, too.
    pub renew: bool,
}

pub struct PersonalAdmission {
    pub answer: Value,
    record: SessionRecord,
}

impl PersonalAdmission {
    pub fn is_current(&self, runner: &Runner) -> Result<bool, Refusal> {
        Ok(runner
            .session(&self.record.launch.session_ref)?
            .is_some_and(|record| same_admission(&self.record, &record)))
    }
}

fn same_admission(a: &SessionRecord, b: &SessionRecord) -> bool {
    a.incarnation == b.incarnation
        && a.launch.scope == b.launch.scope
        && a.content == b.content
        && a.plan_identity == b.plan_identity
        && a.baseline.applied_generation == b.baseline.applied_generation
        && a.baseline.accepted_generation == b.baseline.accepted_generation
        && a.frozen.get(SNAPSHOT) == b.frozen.get(SNAPSHOT)
}

impl Runner {
    pub(crate) fn is_personal(&self) -> bool {
        self.mode == RunnerMode::Personal
    }

    pub async fn personal_catalog_tools(
        &self,
        mut plan: Value,
        providers: &[String],
        harness: &str,
        scope: &SessionScope,
    ) -> PersonalCatalog {
        let Some(provider) = self.plans.as_ref().filter(|_| self.is_personal()) else {
            return PersonalCatalog {
                missing: providers.to_vec(),
                ..Default::default()
            };
        };
        let mut catalogs = plan::personal::Snapshot::default();
        // A folder's tool list has no model or history and doesn't need system text.
        plan["system_text_items"] = json!([]);
        let bind = personal_bind(harness, &scope.scope_ref, &scope.scope_ref);
        catalogs
            .fill(&plan, providers, provider, &bind, scope, true)
            .await;
        let missing = catalogs.left_out().into_iter().map(str::to_owned).collect();
        let frozen = catalogs.freeze(&mut plan, providers);
        let mut definitions = frozen.definitions.into_iter();
        let tools = frozen
            .tools
            .into_iter()
            .map(|(provider, tools)| (provider, definitions.by_ref().take(tools.len()).collect()))
            .collect();
        PersonalCatalog { tools, missing }
    }

    /// A callback must name a provider the chat admitted and carry its current scope stamp.
    pub fn personal_callback(
        &self,
        binding: &super::Binding,
    ) -> Result<Option<BindIdentity>, Refusal> {
        let Some(stamp) = &binding.stamp else {
            return Ok(None);
        };
        if self.mode != RunnerMode::Personal
            || (!stamp.scope_ref.starts_with("own-")
                && !binding.identity.session.starts_with("own-"))
        {
            return Ok(None);
        }
        let denied = || {
            Refusal::new(
                "caller_forbidden",
                "This connection cannot use that chat.",
                None,
            )
        };
        if stamp.owner
            != (Principal::Reserved {
                module_id: MODULE_ID.into(),
            })
        {
            return Err(denied());
        }
        let Some(Principal::Reserved { module_id }) = &binding.principal else {
            return Err(denied());
        };
        let harness = if binding.identity.harness == "opencode" {
            "opencode2"
        } else {
            binding.identity.harness.as_str()
        };
        let reference = route_session_ref(harness, &stamp.scope_ref);
        let record = self.session(&reference)?.ok_or_else(denied)?;
        if !record.launch.scope.as_ref().is_some_and(|scope| {
            scope.scope_ref == stamp.scope_ref && scope.epoch == stamp.scope_epoch
        }) {
            return Err(denied());
        }
        if !record
            .frozen
            .get(SNAPSHOT)
            .cloned()
            .and_then(|value| serde_json::from_value::<plan::personal::Snapshot>(value).ok())
            .is_some_and(|plan| plan.answered(module_id))
        {
            return Err(denied());
        }
        let bind = record.session_bind();
        let expected = bind.for_provider(module_id);
        if binding.identity.harness != expected.harness
            || binding.identity.session != expected.session
        {
            return Err(denied());
        }
        Ok(Some(bind.identity))
    }

    pub fn personal_plan_needs_catalog(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<bool, Refusal> {
        let reference = route_session_ref(harness, session);
        let record = self.session(&reference)?;
        Ok(record
            .as_ref()
            .and_then(|record| record.frozen.get(SNAPSHOT))
            .cloned()
            .and_then(|value| serde_json::from_value::<plan::personal::Snapshot>(value).ok())
            .is_none_or(|snapshot| !snapshot.complete()))
    }

    pub async fn admit_personal_chat(&self, chat: PersonalChat<'_>) -> Result<Value, Refusal> {
        Ok(self.admit_personal_chat_while(chat, || true).await?.answer)
    }

    pub async fn admit_personal_chat_while(
        &self,
        mut chat: PersonalChat<'_>,
        may_commit: impl FnOnce() -> bool + Send,
    ) -> Result<PersonalAdmission, Refusal> {
        if self.mode != RunnerMode::Personal || !chat.session.starts_with("own-") {
            return Err(Refusal::invalid("session"));
        }
        let reference = route_session_ref(chat.harness, chat.session);
        let bind = personal_bind(chat.harness, chat.session, chat.id);
        let existing = self.session(&reference)?;
        let first = existing
            .as_ref()
            .is_none_or(|record| record.launch.scope.is_none());
        let mut catalogs = existing
            .as_ref()
            .and_then(|session| session.frozen.get(SNAPSHOT))
            .cloned()
            .map(serde_json::from_value::<plan::personal::Snapshot>)
            .transpose()
            .map_err(|_| Refusal::invalid("plan"))?
            .unwrap_or_default();
        let mut plan = std::mem::take(&mut chat.plan);
        let fetched = if let Some(provider) = self
            .plans
            .as_ref()
            .filter(|_| first || chat.renew || !catalogs.complete())
        {
            let known = !chat.renew;
            catalogs
                .fill(
                    &plan,
                    chat.provider_order,
                    provider,
                    &bind,
                    &chat.scope,
                    known,
                )
                .await
        } else {
            false
        };
        let listing = self.lock_personal_listing(&reference).await;
        let guard = self.lock(&reference).await;
        let current = self.session(&reference)?;
        let unchanged = match (&existing, &current) {
            (None, None) => true,
            (Some(before), Some(now)) => same_admission(before, now),
            _ => false,
        };
        // Preserve unrelated changes to the record that arrived while its providers answered.
        if !unchanged || !may_commit() {
            return Err(Refusal::transient("The chat changed while it was opening."));
        }
        let mut record = current.unwrap_or_else(|| {
            self.new_personal_record(
                &reference,
                chat.harness,
                chat.session,
                chat.folder,
                chat.content.clone(),
                &bind,
            )
        });
        let scope_changed = record.launch.scope.as_ref() != Some(&chat.scope);
        if first {
            record.owner.scope_owner = Some(chat.scope.owner.clone());
        }
        record.launch.scope = Some(chat.scope);
        record.head_scope = chat.head;
        if first {
            record.project_root = chat.folder.into();
            record.launch.project_root = chat.folder.into();
            record.hosted_since = Some(self.now());
        }
        // The app keeps the chat in another place since the person moved its data.
        let moved = record.content != chat.content;
        if moved {
            record.content = chat.content;
            self.store.content.forget(&reference);
        }
        if first || fetched {
            catalogs.keep_admitted(&mut plan, record.frozen.get("plan"));
            let frozen = catalogs.freeze(&mut plan, chat.provider_order);
            let mut baseline = frozen.baseline;
            if !first {
                baseline.applied_generation = record.baseline.applied_generation.saturating_add(1);
                baseline.accepted_generation = baseline.applied_generation;
            }
            record.registrations =
                super::send::in_place_registrations(&frozen.tools, &frozen.selections);
            record.registrations_generation = Some(baseline.applied_generation);
            record.plan_identity = Some(super::plan::identity(
                plan.as_object().expect("a personal plan is an object"),
            )?);
            record.baseline = baseline;
            record.compaction = super::plan::compaction_item(
                plan.as_object().expect("a personal plan is an object"),
                plan["composition"]
                    .as_object()
                    .expect("the frozen plan has a composition"),
            )?;
            record.step_items = super::step_transform::decode(
                plan.as_object().expect("a personal plan is an object"),
            )?;
            record.launch.selections = frozen.selections.into();
            record.launch.bootstrap = Shared::new(Bootstrap {
                system: frozen.guidance,
                ..Default::default()
            });
            record.senders = if catalogs.answered("aft") {
                serde_json::from_value(json!([{"module":"aft", "idle_start":true}]))
                    .expect("static personal sender")
            } else {
                Vec::new()
            }
            .into();
            record.change.tools_digest = Some(
                cortexkit_role_tool_provider::catalog::composition_digest(&json!(
                    frozen.definitions
                ))
                .map_err(|_| Refusal::invalid("plan"))?,
            );
            let fields: &mut Map<String, Value> = record.frozen.make_mut();
            fields.insert("plan".into(), plan);
            fields.insert(
                super::session_change::HOST_TOOLS.into(),
                json!(frozen.definitions),
            );
        }
        let state = json!(catalogs);
        if first || fetched || scope_changed || moved || record.frozen.get(SNAPSHOT) != Some(&state)
        {
            record.frozen.make_mut().insert(SNAPSHOT.into(), state);
            self.store.write(&reference, |tx| {
                if first {
                    tx.activate_setup_lifetime(&record.lineage)?;
                }
                tx.put_session(&record, self.now())?;
                Ok(())
            })?;
        }
        drop(guard);
        drop(listing);
        if let Some(compaction) = self.compaction().filter(|_| scope_changed && !first) {
            // Magic Context calls back under the scope that its newest Setup named, and the
            // daemon refuses one that has ended.
            compaction
                .sessions
                .setup_again(&reference)
                .await
                .map_err(|why| Refusal::transient(&why))?;
        }
        Ok(PersonalAdmission {
            answer: json!({"guidance":record.launch.bootstrap.system, "left_out":catalogs.left_out()}),
            record,
        })
    }

    /// The person wrote into a turn that their app is running. The calls that the turn waits
    /// for give way (`native_tools/call_yield.rs`), because the message can only go in after
    /// them. So does a call that the reply being written starts now, until
    /// [`Self::person_message_taken`].
    pub fn person_wrote(&self, session: &str) {
        if let Some(provider) = self.plan_provider() {
            crate::native_tools::hand_back_for_person(
                &provider,
                session,
                TYPED,
                String::new(),
                || true,
            );
        }
    }

    /// The app is about to send a request, which takes along what the person wrote, or its
    /// turn is over. From here on the chat's calls may wait again.
    pub fn person_message_taken(&self, session: &str) {
        if let Some(provider) = self.plan_provider() {
            crate::native_tools::settle_person_steer(&provider, session, TYPED);
        }
    }

    pub fn personal_chat_busy(&self, harness: &str, session: &str) -> Result<bool, Refusal> {
        let reference = route_session_ref(harness, session);
        Ok(self.store.snapshot(&reference, |tx| {
            let runs: Vec<super::read::RunMeta> = tx.run_summaries()?;
            for run in runs {
                if matches!(run.state.as_str(), "active" | "pending" | "paused")
                    || tx.has_open_calls(&run.run_id)?
                {
                    return Ok(true);
                }
            }
            Ok(!tx.open_tool_call_records()?.is_empty() || tx.has_unsettled_sends()?)
        })?)
    }

    pub async fn erase_personal_chat(&self, harness: &str, session: &str) -> Result<(), Refusal> {
        if self.mode != RunnerMode::Personal || !session.starts_with("own-") {
            return Err(Refusal::invalid("session"));
        }
        let reference = route_session_ref(harness, session);
        let _guard = self.lock(&reference).await;
        let listed = self.personal_chat_listed_unopened(&reference)?;
        self.store.write(&reference, |tx| {
            if listed {
                listing::remove_index(tx, session)
            } else {
                tx.remove_empty_move_destination(session)
            }
        })?;
        crate::native_tools::retire_late_session(&self.ledger, &reference);
        self.forget_chat(&reference, false);
        Ok(())
    }

    fn new_personal_record(
        &self,
        reference: &str,
        harness: &str,
        session: &str,
        folder: &str,
        content: Option<super::store::harness_content::ContentLocator>,
        bind: &SessionBind,
    ) -> SessionRecord {
        let lineage_no = self.store.lineage_floor().saturating_add(1);
        let identity = if harness == "pi" {
            HarnessIdentity::Pi
        } else {
            HarnessIdentity::Opencode2
        };
        let native_id = NativeSessionId(session.into());
        SessionRecord {
            harness: harness.into(),
            project_root: folder.into(),
            live_folder: None,
            session: session.into(),
            lineage: format!("lin_{}", uuid::Uuid::new_v4().simple()),
            lineage_no,
            history_version: self.history_floor(reference),
            owner: Owner {
                principal: Principal::Reserved {
                    module_id: MODULE_ID.into(),
                },
                scope_owner: None,
            },
            head_scope: false,
            key: format!("runner:{reference}:{lineage_no}"),
            launch: host::Launch {
                session_ref: reference.into(),
                project_root: folder.into(),
                model: None,
                variant: None,
                bootstrap: Shared::new(Bootstrap::default()),
                selections: Default::default(),
                scope: None,
                native_id: Some(native_id.clone()),
                open_id: uuid::Uuid::new_v4(),
                no_tools: false,
                submit: None,
                agent: None,
                host_text_rules: None,
                private_host_paths: None,
                open_surface: None,
                server: None,
                owner_session: None,
                owner_principal: None,
            },
            launch_commit: Default::default(),
            host: Some(SessionHandle {
                id: SessionId(session.into()),
                native_id,
                host: HostHandle {
                    id: HostId("personal-app".into()),
                    harness: identity,
                },
            }),
            content,
            parked: false,
            parked_recovery: false,
            restore_recovery: false,
            registrations: Vec::new(),
            registrations_generation: None,
            plan_identity: None,
            senders: Vec::new().into(),
            readers: Some(Vec::new()),
            turn_end_word: None,
            reply_method: None,
            answer_check: Default::default(),
            baseline: cortexkit_role_llm_runner::baseline::Baseline::new(
                Vec::new(),
                "",
                Vec::new(),
            ),
            admission_send_id: String::new(),
            frozen: Map::from_iter([(PROVIDER_BINDS.into(), json!(bind.providers))]).into(),
            retention: None,
            retention_policy: None,
            released: None,
            release_kept_history: false,
            hold: None,
            last_activity: self.now(),
            launches: 0,
            expired_at: None,
            compaction: None,
            serving_facts: None,
            lineage_generation: self.store.lineage_floor(),
            host_model: None,
            render_tags: false,
            head_selection: Default::default(),
            awaiting_adopt: false,
            history_intake_open: false,
            incarnation: new_incarnation(),
            ended_reason: None,
            relaunch_failure: None,
            tool_result_step: None,
            turn_notes: Default::default(),
            head: true,
            hosted_since: None,
            change: Default::default(),
            step_items: Vec::new(),
            user_grants: Vec::new(),
            imported_calls: Vec::new(),
            excluded_message_ids: Default::default(),
            stopped_message_ids: Default::default(),
            serves_server_fallback: false,
            changed_messages: false,
            signs_after: Some(0),
            own_signs: false,
            billing_owner: None,
            billing_owner_changed: false,
        }
    }
}

fn personal_bind(harness: &str, session: &str, native: &str) -> SessionBind {
    let mut bind = SessionBind::new(harness, session);
    let aft_harness = if harness == "opencode2" {
        "opencode"
    } else {
        harness
    };
    bind.providers
        .insert("aft".into(), BindIdentity::new(aft_harness, native));
    bind
}
