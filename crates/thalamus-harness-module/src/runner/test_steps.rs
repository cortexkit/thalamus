//! A test-only step hook wired like the module's own (`wire::start_compaction`), shared by
//! the step-cost tests, which run everywhere, and the Linux-only scaling benchmark.
use super::*;
use std::time::Duration;

/// The step path as the module wires it (`wire::start_compaction`): a compaction service on
/// the runner and the runner's own step hook on the bridge, so each model step runs the
/// runner's real step (`Runner::compaction_step`). Sessions here name no compaction
/// provider, so the service never calls one; its routes and bus are inert stand-ins.
pub(super) fn production_steps(
    runner: &Arc<Runner>,
    store: &Arc<cortexkit_store::SqliteStore>,
) -> Arc<dyn crate::bridge::shim::StepHook> {
    use crate::compaction::client::{Client, Error as ClientError, Transport};
    struct NoProvider;
    #[async_trait::async_trait]
    impl Transport for NoProvider {
        async fn request(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, ClientError> {
            Err(ClientError::Unavailable)
        }
    }
    struct NoRoutes;
    impl crate::compaction::service::Routes for NoRoutes {
        fn client(&self, _: &str, _: crate::compaction::service::Project<'_>) -> Client {
            Client::new(Arc::new(NoProvider))
        }
    }
    struct NoBus;
    #[async_trait::async_trait]
    impl crate::compaction::publisher::Bus for NoBus {
        async fn publish_advance(
            &self,
            _: &crate::compaction::contract::notice::AdvanceNotice,
        ) -> Result<(), &'static str> {
            Ok(())
        }
    }
    let compaction = crate::compaction::service::Compaction::open(
        store.clone(),
        crate::high_water::test_handle(store),
        Arc::new(NoRoutes),
        Arc::new(NoBus),
        Arc::new(|| crate::now().0),
    )
    .expect("the compaction service opens on the test store");
    runner.set_compaction(compaction);
    Arc::new(crate::runner::compaction::Steps(Arc::downgrade(runner)))
}
