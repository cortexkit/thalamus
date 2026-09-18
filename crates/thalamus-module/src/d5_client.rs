//! Authenticated transport for the existing preservation protocol.
//!
//! A failed route is never evidence about custody. Each invocation sends at most one
//! application request; recovery belongs to the core's ticket and upload state machines.

use std::{io, io::Write, sync::Arc, time::Duration};

use async_trait::async_trait;
use subc_client_rs::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget, MAX_FRAME_BODY_LEN};
use thalamus_core::d5_protocol::*;

pub struct D5Client {
    consumer: Arc<SubcConsumer>,
    target: RouteTarget,
    identity: BindIdentity,
}

impl D5Client {
    pub fn new(consumer: Arc<SubcConsumer>, peer: String, identity: BindIdentity) -> Self {
        Self {
            consumer,
            target: RouteTarget::InternalService {
                module_id: peer,
                service_id: "mc.lineage".to_owned(),
            },
            identity,
        }
    }

    async fn exchange(&self, request: LineageRequest) -> Result<LineageResponse, D5ClientError> {
        let body = encode(&request)?;
        let options = CallOptions {
            // D5Runtime's preparation deadline cancels the entire exchange,
            // including route opening. SDK route-open retries precede application
            // dispatch; request() never resends a lineage operation after error.
            timeout: Duration::from_secs(120),
            ..CallOptions::default()
        };
        let route = self
            .consumer
            .open_route(self.target.clone(), self.identity.clone(), options.clone())
            .await
            .map_err(client_error)?;
        // request(), unlike call(), moves the encoded buffer and does not resend
        // application errors (including a peer-authored unknown_channel error).
        let reply = self
            .consumer
            .request(&route, body, options)
            .await
            .map_err(client_error)?;
        decode(&reply)
    }
}

fn client_error(error: CallError) -> D5ClientError {
    // Preserve the SDK diagnostic, but do not use it as proof of non-dispatch:
    // closing a consumer can report NotSent even after the peer received a call.
    // Recovery must retain the original ticket and upload identity in either case.
    D5ClientError::Transport(format!(
        "no authenticated lineage result; outcome may be unknown: {error}"
    ))
}

struct BoundedBuffer(Vec<u8>);

impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_FRAME_BODY_LEN as usize - self.0.len() {
            return Err(io::Error::other(
                "mc.lineage request exceeds frame body limit",
            ));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode(request: &LineageRequest) -> Result<Vec<u8>, D5ClientError> {
    let mut buffer = BoundedBuffer(Vec::new());
    // The shared serializer streams base64 into the actual wire allocation. No
    // payload-sized intermediate String, body clone, or sizing serialization.
    serde_json::to_writer(&mut buffer, request)
        .map_err(|error| D5ClientError::Protocol(error.to_string()))?;
    Ok(buffer.0)
}

fn decode(reply: &[u8]) -> Result<LineageResponse, D5ClientError> {
    // The pinned transport also checks the frame length before allocating it.
    if reply.len() > MAX_FRAME_BODY_LEN as usize {
        return Err(D5ClientError::Protocol(
            "mc.lineage response exceeds frame body limit".into(),
        ));
    }
    serde_json::from_slice(reply).map_err(|error| D5ClientError::Protocol(error.to_string()))
}

macro_rules! operations {
    ($($method:ident($request:ty) -> $result:ty, $variant:ident, $convert:expr;)+) => {
        #[async_trait]
        impl D5LineageClient for D5Client {
            $(async fn $method(&self, request: $request) -> Result<$result, D5ClientError> {
                match self.exchange(LineageRequest::$variant { request: ($convert)(request) }).await? {
                    LineageResponse::$variant { result } => Ok(result),
                    _ => Err(D5ClientError::Protocol(concat!("wrong mc.lineage response for ", stringify!($method)).into())),
                }
            })+
        }
    };
}

operations! {
    capacity_begin(CapacityBeginRequest) -> BeginResult, CapacityBegin, std::convert::identity;
    capacity_put(PutRequest) -> PutResult, CapacityPut, std::convert::identity;
    capacity_finish(FinishRequest) -> FinishResult, CapacityFinish, std::convert::identity;
    capacity_check(CapacityCheckRequest) -> CapacityResult, CapacityCheck, std::convert::identity;
    scope_open(ScopeRequest) -> ScopeResult, ScopeOpen, std::convert::identity;
    ticket(TicketRequest) -> TicketResult, Ticket, std::convert::identity;
    prepare(PrepareRequest) -> PrepareResult, Prepare, Box::new;
    resolve(ResolveRequest) -> ResolveResult, Resolve, std::convert::identity;
    redeem(RedeemRequest) -> RedeemResult, Redeem, std::convert::identity;
    release(ReleaseRequest) -> ReleaseResult, Release, std::convert::identity;
    cancel(CancelRequest) -> CancelResult, Cancel, std::convert::identity;
    begin(BeginRequest) -> BeginResult, Begin, std::convert::identity;
    put(PutRequest) -> PutResult, Put, std::convert::identity;
    finish(FinishRequest) -> FinishResult, Finish, std::convert::identity;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_writer_accepts_exact_cap_and_rejects_one_more_byte() {
        let mut buffer = BoundedBuffer(Vec::new());
        buffer
            .write_all(&vec![b' '; MAX_FRAME_BODY_LEN as usize])
            .unwrap();
        assert_eq!(buffer.0.len(), MAX_FRAME_BODY_LEN as usize);
        assert!(buffer.write_all(b"x").is_err());
        assert_eq!(buffer.0.len(), MAX_FRAME_BODY_LEN as usize);
    }

    #[test]
    fn inline_wire_materialization_scales_without_a_sizing_pass() {
        for raw_len in [1024usize, 1024 * 1024] {
            let body = vec![0u8; raw_len].into();
            let request = LineageRequest::CapacityCheck { request: CapacityCheckRequest {
                predecessor_key: SessionKey::new("p").unwrap(), agent: AgentId::new("a").unwrap(), incarnation: 1,
                body: CapacityBody::Inline { bytes: body }, model: ModelId::new("m").unwrap(),
                geometry: serde_json::from_str(r#"{"usable_soft":10,"usable_hard":20,"absolute_wall":null,"derivation":"fixture","reserve_accounting":"once_carved"}"#).unwrap(),
            }};
            let wire = encode(&request).unwrap();
            let base64_len = raw_len.div_ceil(3) * 4;
            assert!(wire.len() >= base64_len && wire.len() < base64_len + 512);
            eprintln!("materialized wire: raw={raw_len}, len={}, capacity={}; separate from synchronous allocation gate", wire.len(), wire.capacity());
        }
    }
}
