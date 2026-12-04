use crate::{
    management::SharedLedger,
    pi_head::{PiHeadHost, HARNESS},
    runner::host::Host,
};
use std::{collections::BTreeMap, sync::Arc};

impl crate::runner::Runner {
    /// A runner hosting Pi heads alone, on a new Pi host.
    pub fn pi_heads(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: SharedLedger,
    ) -> Result<Arc<Self>, crate::Error> {
        let host = Arc::new(PiHeadHost::new(ledger.clone())?);
        Self::pi_heads_with(store, high_water, ledger, host, None)
    }

    /// A runner hosting Pi heads alone, on `host`.
    pub fn pi_heads_with(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: SharedLedger,
        host: Arc<PiHeadHost>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
    ) -> Result<Arc<Self>, crate::Error> {
        Self::with_hosts(
            store,
            high_water,
            ledger,
            BTreeMap::from([(HARNESS.into(), host as Arc<dyn Host>)]),
            plans,
        )
    }
}
