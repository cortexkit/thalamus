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

/// The RESPONSE body of a role reply whose answer the runner encoded as `answer`: the
/// contract's `{"result": <answer>}`, the answer taken as JSON rather than wrapped as a
/// string. Encoding it again can change its length, so a page that must fit one
/// transport frame is measured with this function, the same bytes the frame carries.
pub(super) fn reply_bytes(answer: &[u8]) -> serde_json::Result<Vec<u8>> {
    let answer: &RawValue = serde_json::from_slice(answer)?;
    cortexkit_role_llm_runner::wire::reply_body(answer)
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
    // Refusals are ERROR frames carrying the refusal object, never inside the reply
    // envelope.
    let (ty, body) = match result {
        Ok(answer) => (
            FrameType::Response,
            reply_bytes(&answer).map_err(crate::ModuleError::Json)?,
        ),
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
