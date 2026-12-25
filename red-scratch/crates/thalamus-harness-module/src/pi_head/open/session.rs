use super::*;
use crate::pi_hosted::on_demand::{Generation, OpenMetadata};
use crate::runner::host::OpenSurface;

impl Endpoint {
    pub(super) async fn open_session(
        &self,
        generation: &Generation,
        value: &Value,
    ) -> Result<Value, &'static str> {
        generation.check_open(value)?;
        known_limits(&value["model"])?;
        let request: OpenRequest =
            serde_json::from_value(value.clone()).map_err(|_| "invalid_request")?;
        if crate::harness_versions::pi_refusal(&request.pi_version).is_some()
            || request.model.model.provider.is_empty()
            || request.model.model.id.is_empty()
        {
            return Err("invalid_request");
        }
        let rebind = generation.check_native_id(&self.runner, &request.session_id)?;
        let _reopen = match &generation.reopen {
            Some(reopen) => Some(reopen.lock().await),
            None => None,
        };
        let launch = &generation.request.launch;
        if self
            .runner
            .live_native_session(HARNESS, &request.session_id)
            .map_err(|_| RECOVERING)?
            .is_some_and(|reference| reference != launch.session_ref)
        {
            return Err("pi_session_mismatch");
        }
        let active = generation.is_active();
        let adopted = generation.reopen.is_some();
        let (surface, mut reply) = if active || adopted {
            let record = self
                .runner
                .session(&launch.session_ref)
                .map_err(|_| RECOVERING)?
                .filter(|record| {
                    record
                        .host
                        .as_ref()
                        .is_some_and(|host| host.host.id.0 == generation.id())
                })
                .ok_or(RECOVERING)?;
            if record.ended_reason.is_some() || record.expired_at.is_some() {
                return Err("session_gone");
            }
            let surface: OpenSurface = serde_json::from_value(
                self.runner
                    .surface_in_effect(&launch.session_ref)
                    .await
                    .map_err(|_| RECOVERING)?,
            )
            .map_err(|_| "invalid_surface")?;
            (surface, self.runner.pi_open_window(&launch.session_ref)?)
        } else {
            // The extension needs a nonempty lineage and ordinal to open. Until the
            // runner record exists no history can enter this window; the first watch
            // after commit replaces this provisional state with the stored window.
            (
                generation.request.surface.clone(),
                json!({
                    "lineage": launch.open_id.to_string(), "first_ordinal": 1, "seq": 0,
                    "acked": null, "cut": null, "marker": null, "refusal": null,
                }),
            )
        };
        let credential = generation.opening_credential.get_or_init(secret);
        generation.open_metadata.get_or_init(|| OpenMetadata {
            model: request.model.clone(),
            outbox: value["outbox"] == 1,
            forks: value["forks"] == 1,
            move_version: Some(request.pi_version.clone()),
        });
        generation.opened(
            Path::new(&request.cwd),
            Path::new(&request.session_file),
            &request.session_id,
            credential,
            &surface,
            || {
                let supervisor = self.host.session_supervisor().ok_or(RECOVERING)?;
                supervisor
                    .bind_billing(generation, &request.session_id, rebind)
                    .map_err(|error| {
                        tracing::warn!(target: "pi_head", session = %launch.session_ref, %error,
                        "Pi's native id could not be bound to its billing declaration");
                        RECOVERING
                    })?;
                if rebind && launch.native_id.is_some() && !adopted && !active {
                    self.runner
                        .rebind_pi_payer(
                            &launch.session_ref,
                            &generation.request.key,
                            &request.session_id,
                        )
                        .map_err(|_| RECOVERING)?;
                }
                Ok(())
            },
        )?;
        if adopted && !active {
            let key = &generation.request.key;
            let session = SessionId(request.session_id.clone());
            self.host
                .attach(key, &launch.session_ref, session.clone(), request.model)
                .map_err(|_| "pi_session_mismatch")?;
            self.host
                .bind_launch_hash(generation.id(), key, &session, &request.cwd)
                .map_err(|_| RECOVERING)?;
            self.host.set_answers_forks(key, value["forks"] == 1);
            self.runner
                .recover_pi_handoffs(&self.host, &launch.session_ref)
                .await
                .map_err(|error| {
                    tracing::warn!(target: "pi_head", session = %launch.session_ref, %error,
                    "the adopted Pi session's handoffs could not be reconciled at reopen");
                    RECOVERING
                })?;
            self.runner
                .declare_outbox(&launch.session_ref, value["outbox"] == 1);
            self.intake.forget(&launch.session_ref);
            if generation.finish_reopen()? {
                self.session_activated(generation);
            }
        }
        shim_v4::open_bounds(&mut reply);
        reply["run_control"] = json!(RUN_CONTROL);
        reply["session_token"] = json!(credential);
        reply["watch_session_token"] = json!(true);
        reply["store_epoch"] = json!(self.runner.store_epoch_token());
        let mut served = json!(surface);
        crate::runner::pre_tool::serve_waits(&mut served);
        reply["system_text"] = served["system_text"].take();
        reply["tools"] = served["tools"].take();
        reply["surface_generation"] = json!(surface.generation);
        super::declare_block_order(&self.runner, &mut reply);
        Ok(reply)
    }

    pub(super) fn before_session_commit(
        &self,
        generation: &Generation,
        path: &str,
        value: &Value,
    ) -> (StatusCode, Value) {
        if path == shim_v4::PI_OUTBOX && value["entries"].as_array().is_some_and(Vec::is_empty) {
            generation
                .empty_outbox_drained
                .store(true, std::sync::atomic::Ordering::Release);
            if generation.is_active() {
                self.runner
                    .note_outbox_drained(&generation.request.launch.session_ref);
            }
            return (
                StatusCode::OK,
                json!({"protocol_version": PROTOCOL_VERSION,
                "request_id":value["request_id"], "acks":[], "entries":[],
                "store_epoch":self.runner.store_epoch_token()}),
            );
        }
        if path == shim_v4::WATCH && value["after_seq"].is_u64() {
            if let Some(credential) = value["session_token"].as_str() {
                generation.report_order(credential, &value["tool_order"]);
            }
        }
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": RECOVERING}),
        )
    }

    pub(crate) async fn flush_session_open(&self, generation: &Generation, order: &Value) {
        let reference = &generation.request.launch.session_ref;
        if let Err(error) = self
            .runner
            .report_pi_tool_order_bound(reference, order, generation.id())
            .await
        {
            tracing::warn!(target: "pi_head", session = %reference, reason = %error.code, "Pi's installed tool order could not be recorded");
        }
        if let Some(metadata) = generation.open_metadata.get() {
            self.runner.declare_outbox(reference, metadata.outbox);
        }
        if generation
            .empty_outbox_drained
            .load(std::sync::atomic::Ordering::Acquire)
        {
            self.runner.note_outbox_drained(reference);
        }
        self.intake.forget(reference);
    }

    pub(crate) fn session_activated(&self, generation: &Generation) {
        if let Some(session) = generation.native_id() {
            if let Some(version) = generation
                .open_metadata
                .get()
                .and_then(|open| open.move_version.as_deref())
            {
                self.runner.note_pi_move_version(
                    &generation.request.launch.session_ref,
                    &session,
                    version,
                );
            }
            if generation
                .empty_outbox_drained
                .load(std::sync::atomic::Ordering::Acquire)
            {
                self.runner
                    .note_outbox_drained(&generation.request.launch.session_ref);
            }
            self.liveness.attached(&session);
            self.take_in_later(&generation.request.launch.session_ref);
            self.host
                .state_changed(&generation.request.launch.session_ref);
        }
    }

    pub(super) async fn committed_session_watch(
        &self,
        reference: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let after = value["after_seq"].as_u64().ok_or("invalid_request")?;
        let watch = self.runner.window_update(reference, after, true).await?;
        serde_json::to_value(watch.expect("forced watch answers")).map_err(|_| "shim_unavailable")
    }
}
