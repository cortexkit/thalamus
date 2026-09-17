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
            // The core owns the operation deadline and cancels this future when it
            // expires. Do not introduce a shorter transport budget or restart it.
            timeout: Duration::from_secs(120),
            route_retry_deadline: Duration::ZERO,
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
    // Retain the SDK's not-sent/outcome-unknown classification in the diagnostic;
    // neither one is a signed refusal or authorization to renew an attempt.
    D5ClientError::Transport(error.to_string())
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
