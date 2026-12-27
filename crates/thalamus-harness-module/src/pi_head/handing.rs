//! One message at a time goes to a Pi, in the order the runner hands them. Whoever settles what
//! Pi still holds takes the same turn for a moment. A message that comes meanwhile isn't given
//! and stays accepted; it is offered again when the turn ends. Without that it would wait for
//! the runner's next pass over its sessions, up to a second later.
use super::StateListener;
use std::sync::{
    atomic::{AtomicBool, Ordering::SeqCst},
    Arc,
};
use tokio::sync::{Mutex, OwnedMutexGuard};

#[derive(Default)]
pub(super) struct Handing {
    turn: Arc<Mutex<()>>,
    /// A message met a taken turn and wasn't given.
    missed: AtomicBool,
}

/// The turn of one Pi. Its end tells the session `reference` when a message has missed it.
pub(super) struct Turn {
    turn: Option<OwnedMutexGuard<()>>,
    handing: Arc<Handing>,
    listener: Option<StateListener>,
    reference: String,
}

impl Handing {
    /// The turn for a message, or `None` when it is taken; the message is offered again then.
    pub(super) fn for_a_message(
        self: &Arc<Self>,
        listener: Option<StateListener>,
        reference: &str,
    ) -> Option<Turn> {
        // Noted before the turn is tried: it can end in between.
        self.missed.store(true, SeqCst);
        let turn = self.try_turn(listener, reference)?;
        self.missed.store(false, SeqCst);
        Some(turn)
    }

    /// The turn for a look at what Pi holds, or `None` when it is taken.
    pub(super) fn try_turn(
        self: &Arc<Self>,
        listener: Option<StateListener>,
        reference: &str,
    ) -> Option<Turn> {
        let turn = self.turn.clone().try_lock_owned().ok()?;
        Some(self.taken(turn, listener, reference))
    }

    pub(super) async fn turn(
        self: &Arc<Self>,
        listener: Option<StateListener>,
        reference: &str,
    ) -> Turn {
        let turn = self.turn.clone().lock_owned().await;
        self.taken(turn, listener, reference)
    }

    fn taken(
        self: &Arc<Self>,
        turn: OwnedMutexGuard<()>,
        listener: Option<StateListener>,
        reference: &str,
    ) -> Turn {
        Turn {
            turn: Some(turn),
            handing: self.clone(),
            listener,
            reference: reference.to_owned(),
        }
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        drop(self.turn.take());
        // A task dropped as the process ends has nobody left to tell.
        if self.handing.missed.swap(false, SeqCst) && tokio::runtime::Handle::try_current().is_ok()
        {
            if let Some(listener) = &self.listener {
                listener(&self.reference);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as Told;

    fn told() -> (Arc<Told<Vec<String>>>, Option<StateListener>) {
        let told = Arc::<Told<Vec<String>>>::default();
        let kept = told.clone();
        let listener: StateListener =
            Arc::new(move |reference: &str| kept.lock().unwrap().push(reference.to_owned()));
        (told, Some(listener))
    }

    #[tokio::test]
    async fn a_message_that_met_a_look_is_offered_again_once_when_the_look_ends() {
        let (told, listener) = told();
        let handing = Arc::new(Handing::default());
        let look = handing.try_turn(listener.clone(), "s").unwrap();
        assert!(handing.for_a_message(listener.clone(), "s").is_none());
        assert!(told.lock().unwrap().is_empty());
        drop(look);
        assert_eq!(*told.lock().unwrap(), ["s"]);
        // Now it gets the turn. A Pi that isn't ready yet ends it at once, and that tells
        // nobody: the message would be offered again without end.
        drop(handing.for_a_message(listener.clone(), "s").unwrap());
        drop(handing.turn(listener, "s").await);
        assert_eq!(*told.lock().unwrap(), ["s"]);
    }
}
