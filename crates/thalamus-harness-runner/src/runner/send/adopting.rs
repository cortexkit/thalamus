//! How a chat that its host already holds gets its owner: `harness.host_start` attaches the
//! host's session, and `session.adopt` takes it over with a plan.

use super::*;

impl Runner {
    /// `harness.host_start {send_id, plan, model}`: start the head instance for
    /// the native OpenCode session the route is bound to, from the database seeded into
    /// its head folder, and apply `plan` there exactly as first-send admission applies
    /// one. It records the caller as owner, writes no message and starts no run;
    /// `session.adopt` then confirms the same plan. An exact repeat replays the first
    /// reply; the same `send_id` with another request is refused `send_id_reuse`; a new
    /// `send_id` after the head started answers `plan_drift` unless its plan is the one
    /// already applied, or a change to it that was accepted and still waits. While the head's
    /// program is at rest, another plan becomes such a change.
    pub(in crate::runner) async fn host_start(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let object = params
            .as_object()
            .ok_or_else(|| Refusal::invalid("params"))?
            .clone();
        if let Some(name) = object
            .keys()
            .find(|k| !matches!(k.as_str(), "send_id" | "plan" | "model"))
        {
            return Err(Refusal::invalid(name.clone()));
        }
        let send_id = object
            .get("send_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Refusal::invalid("send_id"))?
            .to_owned();
        let plan = object
            .get("plan")
            .and_then(Value::as_object)
            .cloned()
            .ok_or_else(|| Refusal::invalid("plan"))?;
        if !object.get("model").is_some_and(Value::is_object) {
            return Err(Refusal::invalid("model"));
        }
        let sent = plan::identity(&plan)?;
        let request = digest("params", &Value::Object(object.clone()))?;
        let session_ref = binding.session_ref()?;
        // Starts and sends of one session are taken one at a time, across the waits on the
        // plan's providers and the host as well: a second start under the same `send_id`
        // then finds the first one's head and replays its reply, instead of launching a
        // second host session beside it.
        let mut send_gate = Some(self.send_gate(&session_ref).await);
        self.check_move_intake(&session_ref)?;
        let mut guard = Some(self.lock(&session_ref).await);
        // An abort can have dropped the staged chat while this start waited for the session.
        // Without its journal the start would open an empty Pi under the moved chat's name.
        if !self.serves_route_method(
            binding.harness(),
            &binding.identity.session,
            HOST_START_EXTENSION,
        ) {
            return Err(self.unserved_method(binding, HOST_START_EXTENSION)?);
        }
        self.check_import_start(binding, &session_ref, &plan)?;
        if binding.attested().is_none() || binding.stamp.is_none() {
            return Err(Refusal::not_owner(None));
        }
        if let Some((intent, _)) = self.store.read(&session_ref, |tx| {
            super::harness_move::admission(
                tx.tx,
                binding.harness(),
                &binding.identity.session,
                &session_ref,
            )
        })? {
            if !binding
                .attested()
                .is_some_and(crate::module_identity::is_prefrontal)
            {
                return Err(Refusal::not_owner(None));
            }
            let (model, _) = parse_model(object.get("model"))?;
            intent.check_setup(&plan, model.as_ref())?;
        }
        let key = format!("host_start:{send_id}");
        #[derive(Serialize, Deserialize)]
        struct Started {
            request: String,
            reply: Value,
        }
        if let Some(record) = self.session(&session_ref)? {
            if !record.owner.admits(binding) {
                return Err(Refusal::not_owner(Some(&record.owner)));
            }
            let in_force = record.check_plan(&sent, "the head already started with another plan");
            // A chat whose program is at rest, as after an archive, can come back with another
            // plan: the owner composes it from the tools that this computer has now.
            let at_rest = record.parked
                || record.host.is_none()
                || self.store.read(&session_ref, |tx| {
                    crate::agent_data::receive::reopen_adoption(tx.tx, &session_ref, binding)
                })?;
            let earlier: Option<Started> = self.store.read(&session_ref, |tx| tx.adopt(&key))?;
            match earlier {
                Some(earlier) if earlier.request != request => {
                    return Err(Refusal::new(
                        errors::SEND_ID_REUSE,
                        "send_id was used to start this head with another request",
                        Some(json!({"field": "plan"})),
                    ));
                }
                // The plan of an earlier start can have been replaced since.
                Some(earlier) if in_force.is_ok() || !at_rest => return Ok(earlier.reply),
                _ => {}
            }
            let reply = json!({"started": true, "applied_plan_digest": sent});
            if in_force.is_err() && at_rest {
                let generation = record.baseline.accepted_generation.saturating_add(1);
                drop(guard);
                let change = json!({"plan": plan, "generation": generation,
                    "policy": cortexkit_role_llm_runner::rungs::IMMEDIATELY});
                Box::pin(self.refresh(binding, &change)).await?;
                let started = Started {
                    request,
                    reply: reply.clone(),
                };
                self.store
                    .write(&session_ref, |tx| tx.put_adopt(&key, &started))?;
                return Ok(reply);
            }
            in_force?;
            return Ok(reply);
        }
        self.check_program(&session_ref, &mut guard, binding.harness(), None)
            .await?;
        let native = NativeSessionId(binding.identity.session.clone());
        let _move_activity =
            self.move_activity(&session_ref, crate::agent_data::freeze::Work::Write)?;
        Box::pin(self.put_import_in_place(binding, &session_ref, &mut guard)).await?;
        self.admit(
            binding,
            &session_ref,
            object,
            Prompt::default(),
            send_id.clone(),
            String::new(),
            None,
            BTreeMap::new(),
            None,
            Some(native),
            &Looks::default(),
            &mut guard,
            &mut send_gate,
        )
        .await?;
        let reply = json!({"started": true, "applied_plan_digest": sent});
        let started = Started {
            request,
            reply: reply.clone(),
        };
        self.store
            .write(&session_ref, |tx| tx.put_adopt(&key, &started))?;
        Ok(reply)
    }

    pub(in crate::runner) async fn adopt(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        if let Some(object) = params.as_object() {
            super::retention::decode_policy(binding, object)?;
        }
        let request: AdoptRequest =
            decode_strict(params, &["send_id", "plan", "retention_policy"])?;
        let session_ref = binding.session_ref()?;
        // A person-started Pi head applies its plan while holding this gate, across the
        // owner's reply and the write. The owner adopts right after replying, so the adopt
        // waits here until the plan is applied instead of finding none.
        let _gate = self.send_gate(&session_ref).await;
        let mut _guard = Some(self.lock(&session_ref).await);
        let record = self.session(&session_ref)?;
        if let Some(imported) = self.unadopted_import(&session_ref)? {
            imported.check_owner_and_view(binding)?;
        }
        if binding.attested().is_none() {
            return Err(Refusal::not_owner(record.as_ref().map(|r| &r.owner)));
        }
        if let Some(record) = &record {
            if !record.awaiting_adopt && !record.owner.admits(binding) {
                return Err(Refusal::not_owner(Some(&record.owner)));
            }
        }
        // A retired session holds nothing to adopt. A host that starts it anew by itself is
        // told that its owner wants it, and the owner's next try finds the new session.
        if let Some(retired) = record.as_ref().filter(|record| record.expired_at.is_some()) {
            if self.host_for(retired)?.adopts_retired(&session_ref) {
                return Err(Refusal::transient(
                    "the session was released; it is starting again to be adopted",
                ));
            }
        }
        if let Some((intent, _)) = self.store.read(&session_ref, |tx| {
            super::harness_move::admission(
                tx.tx,
                binding.harness(),
                &binding.identity.session,
                &session_ref,
            )
        })? {
            if !binding
                .attested()
                .is_some_and(crate::module_identity::is_prefrontal)
            {
                return Err(Refusal::not_owner(
                    record.as_ref().map(|record| &record.owner),
                ));
            }
            // Host start already checked the launch model. An adoption can replay
            // after a later model switch; check what this plan actually names.
            intent.check_setup(&request.plan, None)?;
        }
        #[derive(Serialize, Deserialize)]
        struct Adoption {
            request: AdoptRequest,
            reply: AdoptReply,
        }
        let earlier: Option<Adoption> = self
            .store
            .read(&session_ref, |tx| tx.adopt(&request.send_id))?;
        let sent = plan::identity(&request.plan)?;
        // Versions up to 0.1.6 confirmed a reopened chat's applied plan to an owner that had named
        // another one. The owner takes that for a failure and repeats the same request, so such
        // an answer is not given again.
        let earlier = earlier.filter(|earlier| {
            request.reused_field(&earlier.request).is_some()
                || earlier.reply.applied_plan_digest == sent
        });
        if let Some(earlier) = earlier {
            return match request.reused_field(&earlier.request) {
                None => Ok(serde_json::to_value(earlier.reply).expect("adopt reply is JSON")),
                Some(field) => Err(Refusal::new(
                    errors::SEND_ID_REUSE,
                    "send_id was used to adopt another plan",
                    Some(json!({ "field": field })),
                )),
            };
        }
        let applied = record.as_ref().and_then(|r| r.plan_identity.clone());
        let reopened = applied.is_some()
            && self.store.read(&session_ref, |tx| {
                crate::agent_data::receive::reopen_adoption(tx.tx, &session_ref, binding)
            })?;
        // A change can still wait for its point when a chat is archived, and the owner brings
        // the chat back with the plan that it was last told was accepted.
        const DRIFT: &str = "the plan is neither the applied one nor the latest accepted one";
        match &record {
            Some(record) => record.check_plan(&sent, DRIFT)?,
            None => check_plan(None, None, &sent, DRIFT)?,
        }
        let mut record = record.expect("a plan was applied, so the session exists");
        record.check_released()?;
        let before = billing::declared_part(&record);
        let mut reply = AdoptReply::new(&sent);
        let catalog = self
            .store
            .read(&session_ref, |tx| tx.entry_catalog(&record.lineage))?;
        if catalog.end > catalog.first_ordinal {
            reply = reply.with_last_ordinal(catalog.end - 1);
        }
        let adoption = Adoption { request, reply };
        // The first adoption of a host-started head records its caller as the owner,
        // in the same transaction as the adoption.
        let bound = record.awaiting_adopt;
        let opens_intake = bound
            && !record.history_intake_open
            && self.needs_first_history_read(&session_ref, &record)?;
        if bound {
            record.awaiting_adopt = false;
            record.owner = Owner {
                principal: binding
                    .attested()
                    .cloned()
                    .expect("adopt refuses a caller without an attested principal"),
                scope_owner: binding.stamp.as_ref().map(|s| s.owner.clone()),
            };
        }
        if opens_intake {
            record.history_intake_open = true;
        }
        super::retention::admit_policy(
            adoption.request.retention_policy.as_ref(),
            Some(&record),
            binding.attested(),
            &record.harness,
            crate::agent_streams::is_agent_head(&record),
        )?;
        if let Some(policy) = adoption.request.retention_policy.clone() {
            record.retention_policy = Some(super::retention::FrozenPolicy::starter(policy));
        }
        let now = self.now();
        let records_activity = super::declares_group(binding.harness(), groups::SESSION_RETENTION)
            && (record.retention_policy.is_some() || record.retention.is_none());
        if records_activity {
            record.last_activity = now;
        }
        self.store.write(&session_ref, |tx| {
            if bound || records_activity {
                tx.put_session(&record, now)?;
            }
            tx.put_adopt(&adoption.request.send_id, &adoption)?;
            if reopened {
                tx.tx.execute(
                    "UPDATE runner_move_receive SET started=1 WHERE session_ref=?1",
                    [&session_ref],
                )?;
            }
            tx.event(json!({"event": "adopted", "send_id": adoption.request.send_id}));
            Ok(())
        })?;
        if opens_intake {
            self.queue_history_intake(&session_ref);
        }
        if bound {
            self.publish_billing_change(Some(before), &record).await?;
        }
        Ok(serde_json::to_value(adoption.reply).expect("adopt reply is JSON"))
    }
}
