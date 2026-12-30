use super::*;
use subc_protocol::session::{ModuleControlRequest, ModuleControlResponse};

/// The daemon's questions whose answer can take a while, and so never on the control loop.
pub(super) enum BlockingControl {
    Health,
    Review,
}

pub(super) fn blocking_control(frame: &Frame) -> Option<BlockingControl> {
    #[derive(serde::Deserialize)]
    struct Op<'a> {
        op: &'a str,
    }
    match serde_json::from_slice::<Op<'_>>(&frame.body).ok()?.op {
        subc_protocol::config::CONFIG_REVIEW_OP => Some(BlockingControl::Review),
        "health.check" => Some(BlockingControl::Health),
        _ => None,
    }
}

pub(super) async fn control(frame: &Frame, health: &Arc<Health>) -> Result<Frame, Error> {
    let mut body: serde_json::Value = serde_json::from_slice(&frame.body)?;
    match body["op"].as_str() {
        Some(config_gate::SCHEMA_OP) => {
            return reply(frame, FrameType::Response, config_gate::schema_reply()?);
        }
        Some(subc_protocol::config::CONFIG_REVIEW_OP) => {
            let request =
                serde_json::from_value::<subc_protocol::config::ConfigReviewRequest>(body)
                    .map_err(|_| "invalid config.review snapshots")?;
            let response =
                tokio::task::spawn_blocking(move || crate::settings::review::review(request))
                    .await?;
            return reply(frame, FrameType::Response, serde_json::to_value(response)?);
        }
        Some("route.bind") => {
            if let Some(bind) = body.as_object_mut() {
                // These daemon facts belong to the route, not to the published bind DTO.
                // A scope that can't be read refuses the bind: dropping it would grant rights.
                reader::scope(bind.remove("scope").unwrap_or_default()).1?;
                reader::confined(bind.remove("confined").unwrap_or_default())?;
            }
        }
        _ => {}
    }
    let request: ModuleControlRequest = serde_json::from_value(body)?;
    let response = match request {
        ModuleControlRequest::RouteBind { .. } => ModuleControlResponse::RouteBindAck {},
        ModuleControlRequest::HealthCheck {} => {
            return reply(
                frame,
                FrameType::Response,
                health_check::body(health.clone()).await?,
            );
        }
    };
    reply(frame, FrameType::Response, serde_json::to_value(response)?)
}
