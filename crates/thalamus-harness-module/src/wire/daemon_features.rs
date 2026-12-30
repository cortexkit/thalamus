use super::{config_gate, upgrade, Health};
use subc_protocol::{
    config::CONFIG_GATE_CAPABILITY, session::LIVE_UPGRADE_CAPABILITY, ModuleHelloAckBody,
};

// Outbound routes, the catalog used to find providers, and supervised consumer claims
// lack substitutes. The config gate declares its three RPCs together as a capability.
pub(super) const REQUIRED_OPS: &[&str] = &[
    "route.open",
    "catalog.list",
    "catalog.watch",
    "claim.mint",
    "claim.present",
];

fn declares_op(ack: &ModuleHelloAckBody, op: &str) -> bool {
    ack.subc_ops.iter().any(|name| name == op)
}

pub(super) fn record(ack: &ModuleHelloAckBody, health: &Health) {
    health.daemon_features(
        REQUIRED_OPS
            .iter()
            .copied()
            .filter(|op| !declares_op(ack, op))
            .collect(),
    );
}

pub(super) fn log_fallbacks(ack: &ModuleHelloAckBody) {
    if !config_gate::enabled(ack) {
        tracing::info!(target: "control", feature = CONFIG_GATE_CAPABILITY, "daemon does not declare the config gate; reading settings directly");
    }
    if upgrade::LIVE_UPGRADE && ack.resume_token.is_none() {
        tracing::info!(target: "lifecycle", feature = LIVE_UPGRADE_CAPABILITY, "the daemon did not issue a control resume token");
    }
    if !declares_op(ack, "server.describe") {
        tracing::info!(target: "control", feature = "server.describe", "daemon does not declare server description; the route client can open routes without it");
    }
    if !declares_op(ack, "route.closed") {
        tracing::info!(target: "control", feature = "route.closed", "daemon does not declare route-close pushes; the module still handles Goodbye and connection close");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use subc_protocol::session::HealthStatus;

    fn report_with_features(
        ops: &[&str],
        capabilities: &[&str],
    ) -> (HealthStatus, Option<String>, serde_json::Value) {
        let ack = serde_json::from_value(json!({
            "negotiated_ver": subc_protocol::PROTOCOL_VERSION,
            "subc_ops": ops,
            "subc_capabilities": capabilities,
        }))
        .unwrap();
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        record(&ack, &health);
        health.report()
    }

    #[test]
    fn daemon_hello_ack_missing_a_required_op_degrades_health_and_names_it() {
        let (status, detail, metrics) = report_with_features(
            &[
                "catalog.list",
                "catalog.watch",
                "claim.mint",
                "claim.present",
            ],
            &["config.gate"],
        );
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(detail.as_deref(), Some("missing daemon ops: route.open"));
        assert_eq!(
            metrics["components"]["daemon_features"]["missing_ops"],
            json!(["route.open"])
        );
    }

    #[test]
    fn daemon_hello_ack_with_all_required_ops_leaves_health_ok() {
        let (status, detail, metrics) = report_with_features(
            &[
                "route.open",
                "catalog.list",
                "catalog.watch",
                "claim.mint",
                "claim.present",
                "server.describe",
                "route.closed",
            ],
            &["config.gate"],
        );
        assert_eq!((status, detail), (HealthStatus::Ok, None));
        assert_eq!(
            metrics["components"]["daemon_features"]["missing_ops"],
            json!([])
        );
    }

    #[test]
    fn daemon_hello_ack_missing_only_optional_features_leaves_health_ok() {
        let (status, detail, _) = report_with_features(
            &[
                "route.open",
                "catalog.list",
                "catalog.watch",
                "claim.mint",
                "claim.present",
            ],
            &[],
        );
        assert_eq!((status, detail), (HealthStatus::Ok, None));
    }
}
