use crate::{
    causes::{self, HarnessCause},
    health::Health,
    Error,
};
use serde_json::Value;
use std::sync::Arc;
use subc_protocol::session::{HealthReport, HealthStatus, ModuleControlResponse};

pub(super) async fn current_health(health: Arc<Health>) -> Result<HealthReport, Error> {
    Ok(current_health_with_cause(health).await?.0)
}

async fn current_health_with_cause(
    health: Arc<Health>,
) -> Result<(HealthReport, Option<HarnessCause>), Error> {
    health.check_lease().await;
    Ok(tokio::task::spawn_blocking(move || health.report_with_cause()).await?)
}

pub(super) async fn body(health: Arc<Health>) -> Result<Value, Error> {
    let (
        HealthReport {
            status,
            detail,
            metrics,
            summary,
        },
        cause,
    ) = current_health_with_cause(health).await?;
    debug_assert!(status != HealthStatus::Failing);
    let mut response = serde_json::to_value(ModuleControlResponse::HealthCheck {
        status,
        detail,
        metrics,
        summary,
    })?;
    // Remove this insertion once subc_protocol carries causes in its health report.
    if causes::health_enabled() {
        if let Some(causes) = cause.and_then(HarnessCause::list) {
            response["causes"] = causes;
        }
    }
    Ok(response)
}

#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
pub(crate) fn settings_health_for_test(health: &Health) {
    let serving = tokio::sync::watch::Sender::new(super::Serving::Starting);
    let drain = crate::drain::Drain::default();
    let error = crate::settings::FileProblem::new(
        std::path::Path::new("/fixture/thalamus-harness.jsonc"),
        crate::settings::Problem::new("/pi/enabeld", "unknown field"),
    );
    super::start_hold::Hold::new(health, &serving, &drain).settings(&error.into());
}

#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
pub(crate) async fn health_answer_for_test(health: &Arc<Health>) -> Value {
    let request = super::Frame::build(
        super::FrameType::Request,
        super::flags(),
        0,
        0,
        1,
        br#"{"op":"health.check"}"#.to_vec(),
    )
    .unwrap();
    let answer = super::control(&request, health).await.unwrap();
    serde_json::from_slice(&answer.body).unwrap()
}
