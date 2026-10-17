use crate::{agent_data_files::NativeFiles, management::SharedLedger};
use cortexkit_role_agent_data::{self as role, errors::*, request::Request};
use serde::Deserialize;
use serde_json::Value;
use subc_protocol::Principal;
use thalamus_harness::agent_data::{Door, UnwiredDoor};
mod container;
mod opencode;
pub(crate) use opencode::Participant;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    method: String,
    params: Value,
}

pub fn dispatch(
    ledger: Option<&SharedLedger>,
    principal: Option<&Principal>,
    bytes: &[u8],
) -> Result<Value, ErrorBody> {
    dispatch_with_door(ledger, principal, bytes, &UnwiredDoor)
}

pub fn dispatch_with_door(
    ledger: Option<&SharedLedger>,
    principal: Option<&Principal>,
    bytes: &[u8],
    door: &dyn Door,
) -> Result<Value, ErrorBody> {
    dispatch_with_participant(ledger, principal, bytes, door, None)
}

pub(crate) fn dispatch_with_participant(
    ledger: Option<&SharedLedger>,
    principal: Option<&Principal>,
    bytes: &[u8],
    door: &dyn Door,
    participant: Option<&Participant>,
) -> Result<Value, ErrorBody> {
    if !admitted(principal) {
        return Err(ErrorBody::new(
            RefusalCode::CallerForbidden,
            "only entorhinal may move agent data",
        ));
    }
    if bytes.len() > 3 * 1024 * 1024 {
        return Err(ErrorBody::new(
            RefusalCode::InvalidRequest,
            "agent-data request exceeds working frame",
        ));
    }
    let envelope: Envelope = serde_json::from_slice(bytes)
        .map_err(|e| ErrorBody::new(RefusalCode::InvalidRequest, e.to_string()))?;
    let request = Request::decode(&envelope.method, &envelope.params)?;
    let ledger =
        ledger.ok_or_else(|| ErrorBody::new(RefusalCode::Unavailable, "ledger unavailable"))?;
    if let Some(error) = participant.and_then(|p| p.activation_status(&request)) {
        return Err(error);
    }
    let mut ledger = if participant.is_some() && request.op() == role::Op::Status {
        // Even a status racing the start of activation must not wait for the
        // long native transaction. If other work holds the ledger, ask the
        // status caller to retry; non-status operations still wait normally.
        ledger.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => participant
                .and_then(|p| p.activation_status(&request))
                .unwrap_or_else(|| {
                    ErrorBody::new(
                        RefusalCode::Unavailable,
                        "ledger operation in progress; retry status",
                    )
                }),
            std::sync::TryLockError::Poisoned(_) => {
                ErrorBody::new(RefusalCode::Unavailable, "ledger mutex poisoned")
            }
        })?
    } else {
        ledger
            .lock()
            .map_err(|_| ErrorBody::new(RefusalCode::Unavailable, "ledger mutex poisoned"))?
    };
    match participant {
        Some(participant) => participant.dispatch(&mut ledger, &request, door),
        None => ledger.agent_data(&request, &NativeFiles::from_home(), door),
    }
}
pub fn admitted(principal: Option<&Principal>) -> bool {
    matches!(principal, Some(Principal::Reserved { module_id }) if role::caller_admitted(&format!("reserved:{module_id}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn admission_precedes_decoding_and_storage() {
        for principal in [
            None,
            Some(Principal::Reserved {
                module_id: "broca".into(),
            }),
        ] {
            assert_eq!(
                dispatch(None, principal.as_ref(), b"not JSON")
                    .unwrap_err()
                    .code,
                RefusalCode::CallerForbidden
            );
        }
        let caller = Principal::Reserved {
            module_id: "entorhinal".into(),
        };
        assert_eq!(
            dispatch(None, Some(&caller), b"not JSON").unwrap_err().code,
            RefusalCode::InvalidRequest
        );
        assert_eq!(
            dispatch(
                None,
                Some(&caller),
                br#"{"method":"agent_data.status","params":{"refs":[],"cutId":"bad"}}"#
            )
            .unwrap_err()
            .code,
            RefusalCode::InvalidRequest
        );
    }
}
