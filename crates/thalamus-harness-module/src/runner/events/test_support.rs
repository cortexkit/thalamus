use crate::runner::{Runner, SessionRecord};

impl Runner {
    pub(crate) async fn take_session_lock_for_test(&self, reference: &str) {
        let _guard = self.lock(reference).await;
    }

    pub(crate) async fn rewrite_history_for_test(&self, reference: &str) -> u64 {
        let _guard = self.lock(reference).await;
        self.store
            .write(reference, |tx| {
                let mut session = tx.session::<SessionRecord>()?.unwrap();
                session.lineage.push_str("-rewritten");
                tx.put_session(&session, self.now())?;
                Ok(tx.session::<SessionRecord>()?.unwrap().history_version)
            })
            .unwrap()
    }
}
