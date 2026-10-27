//! Each head owns its entire discovery-to-admission pass. Native observations
//! made for one head cannot clear another head's prepared dirty rows.
use super::*;

impl Backup {
    pub(crate) fn tick(&self, door: &dyn Door, now: u64) -> Result<()> {
        // Every head waits while the scan cache's one-time move runs: the pass
        // below reads the scan tables before it looks at any one head.
        if let Some(p) = &self.opencode {
            match p.engine.scan_phase() {
                crate::opencode_rows::scan_file::Phase::Ready => {}
                crate::opencode_rows::scan_file::Phase::Moving => return Ok(()),
                crate::opencode_rows::scan_file::Phase::Failed(_) => p.engine.require_scan()?,
            }
        }
        let source = {
            let mut runtime = self
                .runtime
                .lock()
                .map_err(|_| "head_backup_mutex_poisoned")?;
            if runtime
                .last_check
                .is_some_and(|last| now.saturating_sub(last) < CHECK_SECONDS)
            {
                return Ok(());
            }
            runtime.last_check = Some(now);
            runtime.source.clone()
        };
        let listing = source.listing()?;
        self.retain_heads(&listing, now)?;
        self.record_unlisted(&listing)?;
        let heads = listing.heads;
        let native: Vec<_> = heads
            .iter()
            .filter(|h| h.harness == "opencode")
            .map(|h| (h.reference(), h.native_id.clone()))
            .collect();
        let target = self
            .opencode
            .as_ref()
            .map(|p| p.engine.reconciliation_target(&native))
            .transpose()?
            .flatten();
        let mut first_error = None;
        for head in &heads {
            if !matches!(head.harness.as_str(), "opencode" | "pi") {
                continue;
            }
            let reference = head.reference();
            let lock = self.head_lock(&reference);
            let _head = match lock.lock() {
                Ok(guard) => guard,
                Err(_) => {
                    self.notice(head, "head_backup_head_poisoned");
                    first_error.get_or_insert_with(|| "head_backup_head_poisoned".into());
                    continue;
                }
            };
            if let Err(error) =
                self.tick_head(head, door, now, target.as_deref() == Some(&reference))
            {
                if matches!(
                    error.to_string().as_str(),
                    "unknown_ref"
                        | "head_session_missing"
                        | "pi_session_ambiguous"
                        | "opencode_wal_pair_incomplete"
                        | "opencode_read_busy"
                ) {
                    let reason = error.to_string();
                    self.notice(
                        head,
                        if reason == "unknown_ref" {
                            "head_session_missing"
                        } else {
                            &reason
                        },
                    );
                    continue;
                }
                if let Some(code) = Self::stop_code(&error.to_string())
                    .or_else(|| recovery::stop_code(&error.to_string()))
                {
                    if let Err(error) = self.pause(&reference, code, &error.to_string(), now) {
                        first_error.get_or_insert(error);
                    }
                    self.notice(head, code);
                } else {
                    let reason = error.to_string();
                    self.retry_later(&reference, &reason, now)?;
                    self.notice(
                        head,
                        if reason == "unknown_ref" {
                            "head_session_missing"
                        } else {
                            &reason
                        },
                    );
                }
                first_error.get_or_insert(error);
            } else if self.retry_due(&reference, now)? {
                self.clear_retry(&reference)?;
            }
        }
        // After the heads, so a head backed up for the first time in this
        // pass can already serve as the probe's session.
        self.probe_trimming(door, &heads, now);
        first_error.map_or(Ok(()), Err)
    }

    pub(super) fn tick_head(
        &self,
        head: &Head,
        door: &dyn Door,
        now: u64,
        reconcile: bool,
    ) -> Result<()> {
        let reference = head.reference();
        self.recover_incoming_for(false, Some(&reference))?;
        if self.fenced(&reference)? {
            self.clear_prepared(head)?;
            return Ok(());
        }
        if !self.retry_due(&reference, now)? {
            return Ok(());
        }
        if self.old_lease_pause(&reference)? {
            return self.resume_old_lease(head, door);
        }
        if self.paused(&reference)?.is_some() {
            return Ok(());
        }
        self.bind(head)?;
        // A recovery in progress holds the head until Engram's copy is
        // verified and adopted; nothing else is sent for it meanwhile.
        if let Some(progress) = self.recovery(&reference)? {
            return self.recover(head, door, progress, now);
        }
        match self.back_up(head, door, now, reconcile) {
            // These stops also describe a store that lost its state or was
            // restored from an older copy while Engram kept the whole stream.
            // When that is what happened, verify and adopt Engram's copy
            // instead of stopping the head for good.
            Err(error)
                if matches!(
                    Self::stop_code(&error.to_string()),
                    Some("backup_baseline_missing" | "head_backup_stream_diverged")
                ) =>
            {
                if self.begin_recovery(head, door, now)? {
                    Ok(())
                } else {
                    Err(error)
                }
            }
            result => result,
        }
    }

    /// One ordinary backup pass for a head that is neither paused nor in
    /// recovery: observe changes, hand pending bytes to Engram, and write the
    /// next batch once Engram's cloud holds the last one.
    fn back_up(&self, head: &Head, door: &dyn Door, now: u64, reconcile: bool) -> Result<()> {
        let reference = head.reference();
        if head.harness == "opencode" {
            // Without hashes that describe the stream's last cut, a pass could
            // neither skip rows the stream holds nor find deleted ones.
            self.opencode
                .as_ref()
                .ok_or("head_backup_opencode_unconfigured")?
                .engine
                .require_baseline(&reference)?;
        }
        let mut state = self.state(&reference)?;
        if state.is_none() && head.harness == "opencode" {
            if let Some(stream) = self
                .opencode
                .as_ref()
                .ok_or("head_backup_opencode_unconfigured")?
                .baseline(&head.role_ref())
                .map_err(|e| format!("{e:?}"))?
            {
                state = Some(State {
                    uploaded: stream.length,
                    stream,
                    pending_since: now,
                    native_offset: 0,
                    native_digest: String::new(),
                    native_checkpoint: None,
                    native_identity: None,
                    native_file: None,
                    native_guards: None,
                    native_stamp: String::new(),
                    prepared: None,
                });
            }
        }
        if let Some(s) = state.as_mut().filter(|s| s.prepared.is_some()) {
            if self.prepared_valid(head, s)? {
                self.cloud_end(&reference, s, door)?;
                // A crash can commit the native-row cursor before oc_agent_stream
                // records the new stream. Finish the validated saved frame first;
                // adopting the older recorded stream would discard committed bytes.
                self.finish_rows(head, s)?;
            } else {
                self.discard_prepared(head, s)?;
            }
        }
        if head.harness == "opencode" {
            state = self.repair_rows(head, state, door, now)?;
        }
        if head.harness == "opencode" {
            if let Some(p) = &self.opencode {
                let heads = [(reference.clone(), head.native_id.clone())];
                let closed = p.engine.closed_observation_complete(&heads)?;
                if !closed {
                    p.engine.lookup(&reference)?;
                    p.engine
                        .observe_fast(&heads, i64::try_from(now.saturating_mul(1000))?)?;
                    if reconcile && p.engine.reconciliation_needed(&reference)? {
                        p.engine.reconcile_budget(
                            &heads,
                            i64::try_from(now.saturating_mul(1000))?,
                            crate::opencode_rows::incremental::RECONCILE_ROWS,
                        )?;
                    }
                }
            }
        }
        if let Some(s) = &mut state {
            let mut cloud = self.cloud_end(&reference, s, door)?;
            let pending = s.stream.length.saturating_sub(s.uploaded);
            if pending > 0 {
                if pending < NEAR_CAP
                    && now.saturating_sub(s.pending_since) < BACKSTOP_SECONDS
                    && !self.remaining(head, s)?
                    && !self.checkpoint_flush(&reference, s)?
                {
                    return Ok(());
                }
                self.append(&reference, s, door)?;
                // Engram's writer may already have uploaded the batch; reading
                // again costs one quick call and can save a whole pass.
                cloud = self.cloud_end(&reference, s, door)?;
            }
            self.retention_pass(head, s, cloud, door, now)?;
            // Produce the next batch only once Engram's cloud holds the end of
            // the last one handed over. Until then this head simply waits for
            // a later pass: a slow upload is neither an error nor backpressure.
            if cloud < s.uploaded {
                return Ok(());
            }
        }
        if state.is_none() && self.current_pi_len(&reference, door)? > 0 {
            return Err("backup_baseline_missing".into());
        }
        self.disk_room()?;
        if head.harness == "opencode" {
            state = self.append_rows(head, state, door, now)?;
        } else {
            // The checkpoint decision runs for Pi heads too, so that the one
            // place Pi is excluded is `may_write_checkpoints`: a Pi stream
            // carries Pi's exact file bytes and never starts a checkpoint.
            if self.next_frame(head, state.as_ref())? == checkpoints::Frame::CheckpointStart {
                return Err("head_backup_pi_checkpoint_refused".into());
            }
            state =
                Some(self.append_pi_bounded(head, state, Vec::new(), now, self.batch_room()?)?);
            if let Some(state) = &state {
                self.after_frame(head, state, None)?;
            }
        }
        if let Some(mut state) = state {
            let pending = state.stream.length.saturating_sub(state.uploaded);
            if pending >= NEAR_CAP
                || self.remaining(head, &state)?
                || (pending > 0 && now.saturating_sub(state.pending_since) >= BACKSTOP_SECONDS)
                || (pending > 0 && self.checkpoint_flush(&reference, &state)?)
            {
                // Hand the batch over without waiting for its upload. One quick
                // position read frees its spool bytes at once if Engram's writer
                // has already uploaded them; otherwise a later pass does.
                self.append(&reference, &mut state, door)?;
                self.cloud_end(&reference, &state, door)?;
            }
        }
        Ok(())
    }
}
