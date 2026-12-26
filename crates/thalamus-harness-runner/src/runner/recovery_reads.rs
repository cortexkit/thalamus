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

pub(super) fn stored_read(method: &str) -> bool {
    matches!(
        method,
        ops::SESSION_HEAD
            | ops::SESSION_READ
            | ops::SESSION_HISTORY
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
                    self.hide_awaited_account(binding, [&mut value])?;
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
