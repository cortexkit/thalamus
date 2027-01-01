//! Stored reads remain available while a host cannot be reached. The request-local
//! body policy forbids fetching message bodies over HTTP while the host is Unknown,
//! without changing the background recovery task's ability to contact that host.

use super::program_refusal::Wanted;
use super::*;

tokio::task_local! { pub static LOCAL_BODIES: (); }

pub(super) fn local_only() -> bool {
    LOCAL_BODIES.try_with(|()| ()).is_ok()
}

pub(super) fn recovering() -> Refusal {
    Refusal::new(
        errors::TRANSIENT,
        "the held host is recovering",
        Some(json!({"reason":"recovering"})),
    )
}

pub(super) fn is_recovering(refusal: &Refusal) -> bool {
    refusal.code == errors::TRANSIENT
        && refusal
            .detail
            .as_ref()
            .is_some_and(|detail| detail["reason"] == "recovering")
}

pub(super) fn stored_read(method: &str) -> bool {
    matches!(
        method,
        ops::SESSION_HEAD
            | ops::SESSION_READ
            | ops::SESSION_HISTORY
            | ops::SESSION_OUTLINE
            | ops::RUN_STATUS
            | ops::RUN_RESULT
            | ops::SESSION_SEND_STATUS
            | ops::SEND_STATUS
    )
}

pub(super) fn command_replay(method: &str) -> bool {
    matches!(
        method,
        ops::SESSION_USER_COMMAND | ops::SESSION_USER_COMMAND_STATUS
    )
}

impl Runner {
    /// Whether `method` needs a host that runs under a holder process, which keeps it across a
    /// restart of the module, and that the module isn't attached to yet.
    pub(super) fn held_recovering(
        &self,
        binding: &Binding,
        method: &str,
        provider_notice: bool,
    ) -> Result<bool, Refusal> {
        if method == ops::ROLE_DESCRIBE {
            return Ok(false);
        }
        let reference = binding.session_ref()?;
        let session = self.session(&reference)?.map(Box::new);
        let key = session
            .as_ref()
            .map(|session| session.key.as_str())
            .unwrap_or(&reference);
        // A session whose host isn't registered (switched off in settings) isn't
        // held by anything; the method itself answers for the missing host.
        let host = match session.as_deref() {
            Some(session) => self.host_for(session).ok(),
            None => self.hosts.get(binding.harness()),
        };
        let sends = method == ops::SESSION_SEND && !provider_notice;
        Ok(host.is_some_and(|host| {
            host.held_classification(key) != host::HeldClassification::Attached
                && host.holder_managed(
                    session
                        .as_ref()
                        .and_then(|session| session.content.as_ref()),
                )
                // Nothing of such a host is on its way back: the send is what starts it.
                && !(sends && host.program_waits())
        }))
    }

    /// Wait for the host of this chat if the module is still starting it, as it does after the
    /// computer was restarted. Answers whether such a start is over before `deadline`.
    pub(super) async fn host_start_over(
        &self,
        binding: &Binding,
        deadline: tokio::time::Instant,
    ) -> Result<bool, Refusal> {
        let session = self.session(&binding.session_ref()?)?.map(Box::new);
        let starts = || {
            let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            state.starts_host_of(binding.harness(), session.as_deref())
        };
        let mut waited = false;
        loop {
            let changed = self.recovery_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !starts() {
                return Ok(waited);
            }
            waited = true;
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return Ok(false);
            }
        }
    }

    pub async fn stored_during_recovery(
        &self,
        binding: &Binding,
        method: &str,
        params: &Value,
        deadline: tokio::time::Instant,
    ) -> Result<String, Refusal> {
        LOCAL_BODIES
            .scope((), async {
                let text = |mut value: Value| {
                    self.filter_route_reply(binding, [&mut value])?;
                    Ok(value.to_string())
                };
                let result = match method {
                    // Every arm is boxed so no op's future, the send's above all, is
                    // inlined into this one and into every dispatch that awaits it.
                    // Recovery reads are rare, so the allocation costs nothing that
                    // matters.
                    ops::SESSION_SEND => text(Box::pin(self.send(binding, params.clone())).await?),
                    ops::SESSION_HEAD => text(Box::pin(self.head(binding, params)).await?),
                    ops::SESSION_READ => Box::pin(self.read(binding, params)).await,
                    ops::SESSION_HISTORY => Box::pin(self.history(binding, params)).await,
                    ops::SESSION_OUTLINE => Box::pin(self.outline(binding, params)).await,
                    ops::RUN_STATUS => text(Box::pin(self.run_status(binding, params)).await?),
                    ops::RUN_RESULT => text(Box::pin(self.run_result(binding, params)).await?),
                    ops::SESSION_SEND_STATUS | ops::SEND_STATUS => {
                        text(Box::pin(self.send_status(binding, params)).await?)
                    }
                    ops::SESSION_USER_COMMAND => {
                        text(Box::pin(self.user_command(binding, params, deadline)).await?)
                    }
                    ops::SESSION_USER_COMMAND_STATUS => {
                        text(Box::pin(self.user_command_status(binding, params, deadline)).await?)
                    }
                    // Of a harness that is switched off, every read is answered so.
                    _ if Wanted::of(method) == Wanted::Read => {
                        self.dispatch_method_boxed(binding, method, params.clone(), deadline, false)
                            .await
                    }
                    _ => return Err(Refusal::invalid("method")),
                };
                result
            })
            .await
            .map_err(|refusal| {
                if refusal.code == errors::TRANSIENT {
                    recovering()
                } else {
                    refusal
                }
            })
    }
}
