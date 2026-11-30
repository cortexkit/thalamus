use super::{refusal_frame, reply, served_once_started, Frame, FrameType, RouteBinding, Serving};
use crate::{agent_data as data, Error, MODULE_ID};
use cortexkit_role_agent_data::{self as role, errors::ErrorBody, request::Request};
use subc_protocol::{
    manifest::{InternalTransport, ProviderRole},
    RouteTarget,
};

#[cfg(test)]
mod tests;

pub(super) fn capability() -> Option<String> {
    data::DECLARED.then(|| role::PROVIDES.into())
}

pub(super) fn role() -> Option<ProviderRole> {
    data::DECLARED.then(|| ProviderRole::InternalService {
        service_id: role::SERVICE_ID.into(),
        transport: InternalTransport::Bulk,
        agent_facing: false,
        operations: role::REQUIRED_OPS.iter().map(|op| (*op).into()).collect(),
    })
}

pub(super) fn is_route(binding: Option<&RouteBinding>) -> bool {
    data::DECLARED
        && matches!(binding, Some((_, RouteTarget::InternalService { module_id, service_id }, ..))
        if module_id == MODULE_ID && service_id == role::SERVICE_ID)
}

pub(super) fn refusal(frame: &Frame, refusal: ErrorBody) -> Result<Frame, Error> {
    refusal_frame(
        frame,
        &crate::runner::Refusal::new(refusal.code.as_str(), &refusal.message, refusal.detail),
    )
}

pub(super) async fn answer(
    serving: tokio::sync::watch::Receiver<Serving>,
    frame: &Frame,
    request: Request,
) -> Result<Frame, Error> {
    let answer = match served_once_started(serving).await {
        Ok((runner, ..)) => runner.agent_data(request).await,
        Err(message) => Err(data::unavailable(message)),
    };
    match answer {
        Ok(result) => reply(
            frame,
            FrameType::Response,
            serde_json::json!({"result": result}),
        ),
        Err(body) => refusal(frame, body),
    }
}
