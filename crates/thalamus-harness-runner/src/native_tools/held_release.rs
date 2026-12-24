//! Letting a held call go when the person writes, or a marked sender sends an urgent
//! message (llm-runner `held_release`, tool-provider `held-release/v1`).
//!
//! A held call already got its first answer: its provider will send the result later, for
//! example once a person approved it. Until then its run waits, and so does a message to the
//! run. When one arrives, the provider is asked to let the call go (`tool.yield`, as for a
//! running call in [`super::call_yield`]). A provider that accepts puts the call's result on
//! its late-results feed within five seconds, for example that the work goes on in the
//! background. The call takes that result as it would any late one, and the run goes on
//! with the message.
use super::call_yield::{registry, SessionKey};
use super::*;
use cortexkit_role_tool_provider::{
    call_yield::{YieldAnswer, YieldArguments},
    ops::TOOL_YIELD,
    CALL_YIELD_DEADLINE_MS, CALL_YIELD_V1, HELD_RELEASE_V1,
};

/// How often a request that the provider never got is sent again for one message, and the
/// pause before each.
const RETRIES: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(3)];

/// A held call, with all it takes to ask its provider on a route of its own: the route that
/// carried the call may be long gone.
pub(crate) struct HeldCall {
    pub provider: Arc<dyn Provider>,
    pub ledger: SharedLedger,
    pub module_id: String,
    /// The key the provider holds the call under.
    pub call_key: String,
    pub bind: subc_protocol::BindIdentity,
    pub scope: crate::management::SessionScope,
    pub carrier: String,
}

impl HeldCall {
    fn has_result(&self) -> bool {
        stored_late_result(
            &self.ledger,
            &self.module_id,
            &self.call_key,
            &self.scope,
            &self.carrier,
        )
        .is_some()
    }
}

/// A held call's place in the session's list, for as long as its run waits for it.
/// Dropping it takes the call off the list: it is answered, or is being withdrawn.
pub(crate) struct HeldPlace {
    key: SessionKey,
    call: Arc<HeldCall>,
}

impl Drop for HeldPlace {
    fn drop(&mut self) {
        let mut registry = registry();
        if let Some(calls) = registry.held.get_mut(&self.key) {
            if calls
                .get(&self.call.call_key)
                .is_some_and(|held| Arc::ptr_eq(held, &self.call))
            {
                calls.remove(&self.call.call_key);
            }
            if calls.is_empty() {
                registry.held.remove(&self.key);
            }
        }
    }
}

/// List `call` of the host's session `session` as held until the answer is dropped. A
/// person's message that still waits to reach the run asks for the call at once.
pub(crate) fn list_held(session: &str, call: HeldCall) -> HeldPlace {
    let key = (call_yield::provider_key(&call.provider), session.to_owned());
    let call = Arc::new(call);
    let ask = {
        let mut registry = registry();
        registry
            .held
            .entry(key.clone())
            .or_default()
            .insert(call.call_key.clone(), call.clone());
        registry.person_waits(&key) && registry.claim_release(&key, &call.call_key)
    };
    if ask {
        tokio::spawn(release(
            key.clone(),
            call.clone(),
            call_yield::PERSON_MESSAGE,
        ));
    }
    HeldPlace { key, call }
}

/// The session's held calls that no message has asked for yet, now claimed for one.
pub(super) fn claim_held(
    registry: &mut call_yield::Registry,
    key: &SessionKey,
) -> Vec<Arc<HeldCall>> {
    let held: Vec<_> = registry
        .held
        .get(key)
        .into_iter()
        .flat_map(|calls| calls.values().cloned())
        .collect();
    held.into_iter()
        .filter(|call| registry.claim_release(key, &call.call_key))
        .collect()
}

/// Ask the provider of `call`, claimed for this message, to let it go for `reason`. A
/// request that the provider provably never got is sent again, and leaves the call free
/// for the next message. Any other request is the only one for the call until the module
/// starts again, whatever its answer: a refused call goes on waiting.
pub(super) async fn release(key: SessionKey, call: Arc<HeldCall>, reason: &'static str) {
    let waits = || {
        registry()
            .held
            .get(&key)
            .and_then(|calls| calls.get(&call.call_key))
            .is_some_and(|held| Arc::ptr_eq(held, &call))
            && !call.has_result()
    };
    for pause in std::iter::once(None).chain(RETRIES.map(Some)) {
        if let Some(pause) = pause {
            tokio::time::sleep(pause).await;
        }
        if !waits() {
            break;
        }
        match ask(&call, reason, &waits).await {
            Ask::Answered(answer) => {
                tracing::info!(target: "native_tools", session = %key.1, module_id = %call.module_id,
                    call_key = %call.call_key, reason, ?answer, "a held call was asked to be let go");
                return;
            }
            Ask::Unsupported => break,
            Ask::NotSent(why) => {
                tracing::info!(target: "native_tools", session = %key.1, module_id = %call.module_id,
                    call_key = %call.call_key, reason, why = %logged_outcome(&why),
                    "a held call's provider could not be asked to let it go");
            }
        }
    }
    registry().unclaim_release(&key, &call.call_key);
}

enum Ask {
    /// The provider may have got the request; what it said, when that can be read.
    Answered(Option<YieldAnswer>),
    /// The provider doesn't let held calls go.
    Unsupported,
    /// The provider never got the request.
    NotSent(Outcome),
}

async fn ask(call: &HeldCall, reason: &'static str, waits: &impl Fn() -> bool) -> Ask {
    for capability in [CALL_YIELD_V1, HELD_RELEASE_V1] {
        match call.provider.modules_providing(capability).await {
            Ok(serving) if serving.contains(&call.module_id) => {}
            Ok(_) => return Ask::Unsupported,
            Err(outcome) => return Ask::NotSent(outcome),
        }
    }
    let opened = call
        .provider
        .open_release(&call.module_id, Some(&call.bind), Some(&call.scope))
        .await;
    let route = match opened {
        Ok(opened) => opened.route,
        Err(error) => return Ask::NotSent(error.outcome),
    };
    // Opening takes a while. The call may have its result by now, or be withdrawn.
    if !waits() {
        route.close().await;
        return Ask::NotSent(Outcome::Cancelled);
    }
    let budget = Duration::from_millis(CALL_YIELD_DEADLINE_MS);
    let body =
        json!({"name": TOOL_YIELD, "arguments": YieldArguments::new(&call.call_key, reason)});
    let reply = tokio::time::timeout(budget, route.request_model_tool(body, budget)).await;
    route.close().await;
    match reply {
        Ok(Ok(answer)) => Ask::Answered(call_yield::read_answer(answer)),
        Ok(Err(failure)) if failure.unsent => Ask::NotSent(failure.outcome),
        Ok(Err(ToolFailure {
            outcome: outcome @ Outcome::ProviderError { .. },
            provider_refusal: false,
            ..
        })) => Ask::NotSent(outcome),
        _ => Ask::Answered(None),
    }
}
