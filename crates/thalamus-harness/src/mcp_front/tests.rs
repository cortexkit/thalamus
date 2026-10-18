use super::*;
use test_support::{ControlledCarrier, Reply};

struct Owners;
impl CallOwners for Owners {
    fn owner(&self, _: &str) -> Option<AgentRef> {
        Some(AgentRef("registered".into()))
    }
}

#[tokio::test(start_paused = true)]
async fn declared_budgets_are_exact_and_undeclared_falls_back_to_120_seconds() {
    for (declared, expected) in [
        (None, Duration::from_secs(120)),
        (Some(Duration::from_millis(5)), Duration::from_millis(5)),
        (Some(Duration::from_secs(300)), Duration::from_secs(300)),
    ] {
        let carrier = ControlledCarrier::new(declared, Reply::Pending);
        let front = Front {
            config: Config {
                authorization: "Bearer test".into(),
                session_id: "test".into(),
                metadata_key: "owner",
                call_id: CallId::Attribution,
                call_deadline: DEFAULT_CALL_DEADLINE,
                attribution_wait: Duration::ZERO,
                valid_tool_name: |_| true,
                server_name: "thalamus",
                server_version: "0.1.0",
            },
            catalog: Bytes::new(),
            names: HashSet::from(["echo".into()]),
            owners: Arc::new(Owners),
            carrier,
            calls: AtomicU64::new(0),
            counts: Arc::default(),
        };
        let start = Instant::now();
        let reply = tokio::time::timeout(
            expected + Duration::from_secs(1),
            front.call(json!(7), &json!({"name":"echo","_meta":{"owner":"known"}})),
        )
        .await
        .expect("missing execution deadline");
        assert_eq!(start.elapsed(), expected);
        let body = reply.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["result"]["content"][0]["text"],
            "tool_deadline_exceeded: echo"
        );
    }
}
