//! Version-declared role routes stay distinct from the legacy management dialect.

use super::*;
use std::collections::BTreeMap;
use subc_protocol::{Flags, Frame, FrameType, Priority, RouteTarget};

#[derive(Default)]
pub(crate) struct Bindings(BTreeMap<(u16, u32), Binding>);

impl Bindings {
    pub(crate) fn get(&self, channel: u16, epoch: u32) -> Option<Binding> {
        self.0.get(&(channel, epoch)).cloned()
    }
}

pub(crate) fn unbind(bindings: &mut Bindings, channel: u16) {
    bindings.0.retain(|(bound, _), _| *bound != channel);
}

pub(crate) fn bind(
    bindings: &mut Bindings,
    request: &subc_protocol::session::ModuleControlRequest,
) {
    if let subc_protocol::session::ModuleControlRequest::RouteBind {
        route_channel,
        epoch,
        target,
        identity,
        principal,
        role_versions,
        ..
    } = request
    {
        unbind(bindings, *route_channel);
        // Role versions select a wire dialect, never privilege. Both surfaces
        // use management transport, but session.resolve has different schemas.
        if matches!(target, RouteTarget::ManagementSurface { module_id } if module_id == "thalamus")
            && role_versions
                .as_ref()
                .and_then(|roles| roles.get("llm-runner"))
                .is_some_and(|v| v == "v1")
        {
            bindings.0.insert(
                (*route_channel, *epoch),
                Binding {
                    identity: identity.clone(),
                    principal: principal.clone(),
                },
            );
        }
    }
}

/// The RESPONSE body of an llm-runner role reply: exactly `{"result": <answer>}`,
/// the answer's encoded bytes kept as they are inside the one envelope. Refusals are
/// ERROR frames carrying the refusal object and never pass through here. When
/// llm-runner 0.4.1 publishes, this becomes `cortexkit_role_llm_runner::wire::reply_body`.
pub(crate) fn reply_body(answer: Vec<u8>) -> Vec<u8> {
    let mut body = Vec::with_capacity(answer.len() + 11);
    body.extend_from_slice(br#"{"result":"#);
    body.extend_from_slice(&answer);
    body.push(b'}');
    body
}

pub(crate) fn handle(
    binding: &Binding,
    runner: Option<&RunnerRead>,
    frame: &Frame,
) -> Result<Frame, crate::ModuleError> {
    let result = binding.authorize().and_then(|()| {
        runner
            .ok_or_else(|| Refusal::new(errors::TRANSIENT))?
            .dispatch(binding, &frame.body)
    });
    let (ty, body) = match result {
        Ok(answer) => (FrameType::Response, reply_body(answer)),
        Err(error) => (
            FrameType::Error,
            serde_json::to_vec(&error).map_err(crate::ModuleError::Json)?,
        ),
    };
    Frame::build_with_version(
        frame.header.ver,
        ty,
        Flags::new(false, Priority::Passive, false),
        frame.header.channel,
        frame.header.epoch,
        frame.header.corr,
        body,
    )
    .map_err(|e| crate::ModuleError::Message(e.to_string()))
}
