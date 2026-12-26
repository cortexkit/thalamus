//! Named places in a move of sealed parts where a test stops the module, as a crash would: the
//! call that gets there never goes on, and the test drops it.

use std::sync::Mutex;

#[derive(Default)]
pub struct Stops {
    at: Mutex<Option<String>>,
    reached: tokio::sync::Notify,
}

impl Stops {
    /// Stop at the next place whose name ends with `at`.
    pub fn arm(&self, at: &str) {
        *self.at.lock().unwrap() = Some(at.to_owned());
    }

    /// Wait until a call has stopped.
    pub async fn reached(&self) {
        self.reached.notified().await;
    }

    fn hits(&self, place: &str) -> bool {
        let mut at = self.at.lock().unwrap();
        let hit = at.as_ref().is_some_and(|at| place.ends_with(at.as_str()));
        if hit {
            *at = None;
        }
        hit
    }

    pub(crate) async fn pass(&self, place: &str) {
        if self.hits(place) {
            self.reached.notify_one();
            std::future::pending::<()>().await;
        }
    }

    /// The same between two files, where the work can't wait.
    pub(crate) fn pass_file(&self, name: &str) -> std::io::Result<()> {
        if self.hits(name) {
            return Err(std::io::Error::other("stopped by the test"));
        }
        Ok(())
    }
}

impl crate::runner::Runner {
    /// The parts that the chat of `reference` can't do without.
    pub fn test_closed_parts(&self, reference: &str) -> Vec<thalamus_harness_archive::SealedPart> {
        use crate::runner::store::closed_parts::carried::Behind;
        match self
            .store
            .snapshot(reference, |tx| tx.parts_behind())
            .unwrap()
        {
            Behind::Parts(parts) => parts,
            other => panic!("the chat names no parts: {other:?}"),
        }
    }

    /// The part that the chat of `reference` goes on writing, as it is recorded now.
    pub fn test_own_closed_part(
        &self,
        reference: &str,
    ) -> Option<thalamus_harness_archive::SealedPart> {
        let closed = self.store.snapshot(reference, |tx| tx.closed_session());
        closed.unwrap()?.part.reference
    }

    pub fn queue_sealing_for_test(&self, reference: &str) {
        self.queue_sealing(reference, true);
    }

    /// Forget the place in its part of the closed copy `reference`, as deleting the copy does.
    pub fn forget_closed_place_for_test(&self, reference: &str) {
        let db = &self.store.cuts.db;
        db.with_conn_fenced(|tx| {
            crate::agent_data::cuts::past_closed_fence(tx, reference, || {
                let gone = tx.execute(
                    "DELETE FROM harness_runner_closed_session WHERE session_ref=?1",
                    [reference],
                )?;
                assert_eq!(gone, 1);
                Ok(())
            })
        })
        .unwrap();
    }

    /// Hold the part at `locator` as a cut named `cut` does, until [`Self::end_hold_for_test`].
    pub fn hold_part_for_test(&self, cut: &str, locator: &str) {
        self.store.cuts.parts.hold(cut, [locator]).keep();
    }

    pub fn end_hold_for_test(&self, cut: &str) {
        self.store.cuts.parts.end(cut);
    }
}
