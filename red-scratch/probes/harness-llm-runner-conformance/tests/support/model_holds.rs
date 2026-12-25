use std::collections::{BTreeMap, VecDeque};

/// A request may wake after the next hold has already received a request. The
/// ticket lets it observe the release of its own hold rather than the next one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ticket(u64);

struct Hold {
    ticket: Ticket,
    received: bool,
}

#[derive(Default)]
pub struct ModelHolds {
    queues: BTreeMap<String, VecDeque<Hold>>,
    next_ticket: u64,
}

impl ModelHolds {
    pub fn arm(&mut self, model: String) {
        let ticket = Ticket(self.next_ticket);
        self.next_ticket += 1;
        self.queues.entry(model).or_default().push_back(Hold {
            ticket,
            received: false,
        });
    }

    /// `None` means no hold is waiting to receive a request or be released.
    pub fn received(&self, model: &str) -> Option<bool> {
        Some(self.queues.get(model)?.front()?.received)
    }

    pub fn receive(&mut self, model: &str, hold_retry: bool) -> Option<Ticket> {
        let front = self.queues.get_mut(model)?.front_mut()?;
        if front.received && !hold_retry {
            return None;
        }
        front.received = true;
        Some(front.ticket)
    }

    pub fn is_held(&self, model: &str, ticket: Ticket) -> bool {
        self.queues
            .get(model)
            .and_then(VecDeque::front)
            .is_some_and(|front| front.received && front.ticket == ticket)
    }

    pub fn release(&mut self, model: &str) {
        if let Some(queue) = self.queues.get_mut(model) {
            queue.pop_front();
            if queue.is_empty() {
                self.queues.remove(model);
            }
        }
    }

    pub fn expire(&mut self, model: &str, ticket: Ticket) -> bool {
        let expired = self.is_held(model, ticket);
        if expired {
            self.release(model);
        }
        expired
    }

    pub fn clear(&mut self, model: &str) {
        self.queues.remove(model);
    }
}

#[cfg(test)]
mod tests {
    use super::ModelHolds;

    #[test]
    fn a_second_model_hold_waits_behind_the_received_hold() {
        let mut holds = ModelHolds::default();
        let model = "scripted-model";
        assert_eq!(holds.received(model), None);

        holds.arm(model.to_owned());
        let first = holds.receive(model, false).unwrap();
        holds.arm(model.to_owned());
        assert!(holds.is_held(model, first));
        assert_eq!(holds.receive(model, false), None);
        assert_eq!(holds.receive(model, true), Some(first));

        holds.release(model);
        assert!(!holds.is_held(model, first));
        assert_eq!(holds.received(model), Some(false));
        let second = holds.receive(model, false).unwrap();
        assert_ne!(first, second);
        assert!(!holds.expire(model, first));
        assert!(holds.is_held(model, second));
        assert_eq!(holds.received(model), Some(true));

        holds.release(model);
        assert_eq!(holds.received(model), None);
    }
}
