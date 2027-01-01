//! A personal route never enters the managed dispatch tree, even when it cannot be served.
use super::*;
use cortexkit_role_llm_runner::ops;

const COMPACTION: &[&str] = &[
    "session.entries",
    "session.apply_view",
    "session.applied_view",
];

/// Only chat-local operations are shared. New management, move, list and export operations
/// cannot become available to personal callers merely by being added to the managed surface.
const CHAT_OPS: &[&str] = &[
    ops::ROLE_DESCRIBE,
    ops::SESSION_BASELINE,
    ops::SESSION_HEAD,
    ops::SESSION_READ,
    ops::SESSION_HISTORY,
    ops::SESSION_OUTLINE,
    ops::SESSION_PLAN_VIEW,
    ops::SESSION_SUBSCRIBE,
    ops::SESSION_SEND,
    ops::SESSION_SEND_STATUS,
    ops::SEND_STATUS,
    ops::SESSION_RETRACT,
    ops::RUN_STATUS,
    ops::RUN_RESULT,
    ops::RUN_TOOL_CALLS,
];

#[allow(clippy::too_many_arguments)]
pub(super) async fn enqueue(
    frame: Frame,
    binding: Option<RouteBinding>,
    reader: &reader::Reader,
    personal: &crate::personal::Access,
    serving: &tokio::sync::watch::Receiver<Serving>,
    tx: &mpsc::Sender<Frame>,
    jobs: &mut tokio::task::JoinSet<()>,
    subscriptions: &mut std::collections::HashMap<(u16, u32, u64), tokio::task::AbortHandle>,
) -> Result<(), Error> {
    while jobs.try_join_next().is_some() {}
    subscriptions.retain(|_, handle| !handle.is_finished());
    let operation = runner_operation(&frame);
    let streaming = matches!(&operation, Some(Ok((method, _))) if method == ops::SESSION_SUBSCRIBE);
    let full = if streaming {
        subscriptions.len() >= SUBSCRIPTION_CAPACITY
    } else {
        jobs.len().saturating_sub(subscriptions.len()) >= QUEUE_CAPACITY
    };
    if full {
        return send(tx, error(&frame, "transient", "bounded runner queue full")?).await;
    }
    let key = (frame.header.channel, frame.header.epoch, frame.header.corr);
    let (egress, personal, mut serving) = (tx.clone(), personal.clone(), serving.clone());
    let role_versions = reader.role_versions.clone();
    let neutral_roles = reader.neutral_roles;
    let work = async move {
        let apps = match personal.apps().await {
            Ok(apps) => apps,
            Err(refusal) => return send(&egress, refusal_frame(&frame, &refusal)?).await,
        };
        let runner = apps.runner.clone();
        // On a replacement control connection no route can use a runner until the
        // daemon's settings have been checked against this process's launch settings.
        if serving
            .wait_for(|state| !matches!(state, Serving::Starting))
            .await
            .is_err()
        {
            return send(
                &egress,
                error(&frame, "transient", "the module is stopping")?,
            )
            .await;
        }
        let (method, params) = match operation {
            Some(Ok(operation)) => operation,
            Some(Err(refusal)) => return send(&egress, refusal_frame(&frame, &refusal)?).await,
            None => {
                return send(
                    &egress,
                    error(&frame, "invalid_request", unknown_method(&frame))?,
                )
                .await
            }
        };
        let Some((principal, _, stamp, Some(identity))) = binding else {
            return send(
                &egress,
                error(&frame, "invalid_params", "the route has no bind identity")?,
            )
            .await;
        };
        let mut binding = crate::runner::Binding {
            principal,
            stamp,
            identity,
            role_versions,
            neutral_roles,
            spend_keys_exhausted: false,
            person_app: false,
        };
        let chat_callback = match runner.personal_callback(&binding) {
            Ok(Some(identity))
                if binding
                    .stamp
                    .as_ref()
                    .is_some_and(|stamp| apps.serves_scope(stamp)) =>
            {
                binding.identity = identity;
                true
            }
            Ok(Some(_)) => {
                return send(
                    &egress,
                    error(
                        &frame,
                        "caller_forbidden",
                        "This connection cannot use that chat.",
                    )?,
                )
                .await
            }
            Ok(None) => false,
            Err(refusal) => return send(&egress, refusal_frame(&frame, &refusal)?).await,
        };
        let bare = binding.serves_compaction_provider();
        if matches!(
            method.as_str(),
            ops::SESSION_ADOPT | crate::runner::HOST_START_EXTENSION
        ) || (method == ops::SESSION_SEND && (bare || !chat_callback))
        {
            return send(
                &egress,
                error(&frame, crate::personal::AWAY, crate::personal::AWAY_MESSAGE)?,
            )
            .await;
        }
        if !bare {
            use crate::personal::notices;
            let reply = match method.as_str() {
                ops::ROLE_DESCRIBE => Ok(Some(
                    serde_json::to_value(notices::describe_chat(CHAT_OPS))
                        .expect("a role description is JSON"),
                )),
                ops::SESSION_SEND => notices::send(&apps, &binding, params.clone()).map(Some),
                ops::SESSION_SEND_STATUS | ops::SEND_STATUS if chat_callback => {
                    notices::status(&apps, &binding, params.clone())
                }
                ops::SESSION_RETRACT if chat_callback => {
                    notices::retract(&apps, &binding, params.clone())
                }
                _ => Ok(None),
            };
            match reply {
                Ok(Some(reply)) => {
                    return send(&egress, runner_reply(&frame, &reply.to_string())?).await
                }
                Ok(None) => {}
                Err(refusal) => return send(&egress, refusal_frame(&frame, &refusal)?).await,
            }
        }
        if !(if bare { COMPACTION } else { CHAT_OPS }).contains(&method.as_str())
            || !runner.serves_route_method(
                &binding.identity.harness,
                &binding.identity.session,
                &method,
            )
        {
            return send(&egress, unserved_runner_method(&frame, &method)?).await;
        }
        if streaming {
            subscribe_stream(runner, binding, params, frame, egress).await;
            return Ok(());
        }
        let response = match runner.dispatch(&binding, &frame.body).await {
            Ok(text) if bare => bare_reply(&frame, &text),
            Ok(text) => runner_reply(&frame, &text),
            Err(refusal) => refusal_frame(&frame, &refusal),
        }?;
        send(&egress, response).await
    };
    let job = jobs.spawn(async {
        let _ = work.await;
    });
    if streaming {
        subscriptions.insert(key, job);
    }
    Ok(())
}
