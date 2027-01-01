//! Who stopped a call, and telling its provider so. A provider that knows that a person
//! stopped the run closes the question to the person that the call waits for (tool-provider
//! §5). A plain cancel says nothing of that, so the provider hears it before the request is cut.
use super::{withdraw_body, withdraw_once, OpenedRoute, Outcome, Route};
use cortexkit_role_tool_provider::withdraw::{
    refuses_the_reason, withdraw_reasons::PERSON_STOPPED, WithdrawArguments,
};
use serde_json::Value;
use std::{sync::Arc, time::Duration};

/// How long a stopped call's request stays open for its provider to hear of the person's stop.
const TELL: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Stop {
    /// A person stopped the run, or the agent it works for.
    Person,
    /// A program ended the run or the call by its own rules.
    #[default]
    Other,
}

impl Stop {
    pub fn by_person(person: bool) -> Self {
        if person {
            Self::Person
        } else {
            Self::Other
        }
    }

    /// `arguments` with the reason of this stop.
    pub(crate) fn explain(self, arguments: WithdrawArguments) -> WithdrawArguments {
        match self {
            Self::Person => arguments.with_reason(PERSON_STOPPED),
            Self::Other => arguments,
        }
    }
}

/// Tell the provider that a person stopped the call `key`, whose request is still open. The
/// answer changes nothing: the request is cut afterwards either way.
pub(super) async fn tell(route: &Arc<dyn Route>, key: &str) {
    let body = withdraw_body(Stop::Person.explain(WithdrawArguments::new(key)));
    let closed = async { Err::<OpenedRoute, _>(Outcome::Cancelled) };
    let told = tokio::time::timeout(TELL, withdraw_once(Some(route), closed, body)).await;
    tracing::debug!(target: "native_tools", call_key = key, in_time = told.is_ok(),
        "told a provider that a person stopped its call");
}

/// Send the withdrawal `body`. A provider that is older than the reason may refuse it for that
/// member and then withdraws nothing, so it is asked once more without it.
pub(super) async fn ask(
    route: &Arc<dyn Route>,
    mut body: Value,
    budget: Duration,
) -> Result<Value, Outcome> {
    let reply = route.request(body.clone(), budget).await;
    let Err(Outcome::ProviderError {
        code,
        message,
        detail,
    }) = &reply
    else {
        return reply;
    };
    let error = subc_protocol::ErrorBody::new(code, message).with_detail(detail.clone());
    let explained = body["arguments"]
        .as_object_mut()
        .is_some_and(|arguments| arguments.remove("reason").is_some());
    if !explained || !refuses_the_reason(&error) {
        return reply;
    }
    route.request(body, budget).await
}
