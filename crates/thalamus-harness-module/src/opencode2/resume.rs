//! The prompt that starts a turn again which a restart cut.
//!
//! OpenCode keeps a posted prompt in the session's inbox until a turn takes it. Only the
//! post that puts it there wakes the session. When that turn fails before it takes the
//! prompt (the project folder can't be opened at that moment, say), the prompt stays in the
//! inbox and nothing wakes the session again: a second post under the same id is answered as
//! accepted and wakes nothing either. So a prompt that waits there while the session is idle
//! is withdrawn and posted anew.

use super::*;
use crate::runner::held_ends::PromptDisposition;
use std::time::{Duration, Instant};

/// The first wait before a post that led to nothing is repeated. It doubles with each post.
const FIRST_WAIT: Duration = Duration::from_secs(1);
/// The longest such wait. A cause that goes away by itself, such as a folder that a person
/// still has to allow, keeps the chat waiting at most this much longer.
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// The posts of each session's resume prompt, by OpenCode's session id.
#[derive(Default)]
pub(super) struct Tries(Mutex<BTreeMap<String, Tried>>);

struct Tried {
    trigger: String,
    posts: u32,
    next: Instant,
}

impl Tries {
    /// Whether `trigger` may be posted now.
    fn due(&self, session: &str, trigger: &str, now: Instant) -> bool {
        self.0
            .lock()
            .unwrap()
            .get(session)
            .is_none_or(|tried| tried.trigger != trigger || tried.next <= now)
    }

    /// Count a post of `trigger`, and answer how many there were.
    fn posted(&self, session: &str, trigger: &str, now: Instant) -> u32 {
        let mut tries = self.0.lock().unwrap();
        let posts = tries
            .get(session)
            .filter(|tried| tried.trigger == trigger)
            .map_or(1, |tried| tried.posts + 1);
        let wait = FIRST_WAIT
            .saturating_mul(1 << (posts - 1).min(16))
            .min(LONGEST_WAIT);
        tries.insert(
            session.to_owned(),
            Tried {
                trigger: trigger.to_owned(),
                posts,
                next: now + wait,
            },
        );
        posts
    }

    fn forget(&self, session: &str) {
        self.0.lock().unwrap().remove(session);
    }

    /// Whether `message` is the resume prompt that was posted to `session` last.
    fn posted_last(&self, session: &str, message: &str) -> bool {
        let tries = self.0.lock().unwrap();
        tries
            .get(session)
            .is_some_and(|tried| tried.trigger == message)
    }
}

impl Opencode2Host {
    /// For an input whose answer got lost: the runner and its session, when `message` is the
    /// resume prompt of a run that doesn't wait for it any more. A person's stop can have come
    /// while the server still held the request, and found nothing to take back or to end then.
    pub(super) fn stopped_resume(
        &self,
        session: &str,
        message: &str,
    ) -> Option<(std::sync::Arc<crate::runner::Runner>, String)> {
        if !self.resume_tries.posted_last(session, message) {
            return None;
        }
        let runner = self.runner.get().and_then(std::sync::Weak::upgrade)?;
        let (_, reference) = self.hosted(session)?;
        let pending = runner.restart_trigger_pending(&reference, message);
        matches!(pending, Ok(false)).then_some((runner, reference))
    }

    /// Post the prompt `trigger` that resumes the turn a restart cut, unless OpenCode has
    /// taken it already or the turn had finished after all. `false` when it wasn't posted
    /// or OpenCode refused it; the runner then calls again.
    pub(super) async fn resume_cut_turn(&self, session: &SessionId, trigger: &str) -> bool {
        let Ok(client) = self.client().await else {
            return false;
        };
        match client.message(&session.0, trigger).await {
            Ok(Some(_)) => {
                self.resume_tries.forget(&session.0);
                return true;
            }
            Ok(None) => {}
            Err(_) => return false,
        }
        if !self.resume_tries.due(&session.0, trigger, Instant::now()) {
            return false;
        }
        match ended_runs::waits_parked(&client, &session.0, trigger).await {
            Ok(false) => {}
            Ok(true) => match client.active(&session.0).await {
                // Its turn is starting, or another one runs before it.
                Ok(true) => return true,
                Ok(false) => {
                    match ended_runs::withdraw_unstored(&client, &session.0, trigger).await {
                        Ok(PromptDisposition::Withdrawn) => {}
                        Ok(PromptDisposition::Stored) => return true,
                        Ok(PromptDisposition::Unknown) | Err(_) => return false,
                    }
                }
                Err(_) => return false,
            },
            Err(_) => return false,
        }
        if let Some(driver) = self.driver.get().and_then(std::sync::Weak::upgrade) {
            if driver.bring_in(&session.0).await.is_err() {
                return false;
            }
            // The server may have finished the cut turn on its own before the restart, and
            // the runner may have looked before this server could be read: with the
            // history just brought in, a turn it proves finished ends from that history,
            // and the trigger, not stored above, is never posted.
            let runner = self.runner.get().and_then(std::sync::Weak::upgrade);
            if let (Some(runner), Some((_, reference))) = (runner, self.hosted(&session.0)) {
                match runner.end_finished_cut_turn(&reference, trigger).await {
                    Ok(true) => return false,
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(target: "opencode2", session = %session.0, %error,
                            "couldn't check whether the cut turn had finished; it resumes");
                    }
                }
            }
        }
        let place = client.place().await;
        // A person's stop can have ended the run while this waited, or the chat can be gone. The
        // stop found no prompt to take back, so none may come after it.
        let runner = self.runner.get().and_then(std::sync::Weak::upgrade);
        if let Some(runner) = runner {
            let Some((_, reference)) = self.hosted(&session.0) else {
                return false;
            };
            if !runner
                .restart_trigger_pending(&reference, trigger)
                .unwrap_or(false)
            {
                return false;
            }
        }
        let posts = self
            .resume_tries
            .posted(&session.0, trigger, Instant::now());
        #[allow(unused_mut)]
        let mut body = json!({"id": trigger, "text": RESTART_PROMPT, "delivery": "queue"});
        #[cfg(test)]
        if UNWOKEN
            .lock()
            .unwrap()
            .get(&session.0)
            .is_some_and(|unwoken| posts <= *unwoken)
        {
            body["resume"] = json!(false);
        }
        let posted = self
            .checked_prompt(&client, place, &session.0, trigger, body)
            .await;
        match &posted {
            Ok(_) if posts == 1 => {}
            Ok(_) => tracing::info!(target: "opencode2", session = %session.0, posts,
                "the prompt that resumes a cut turn was posted again: OpenCode had kept it without running it"),
            Err(error) => {
                // The holder refuses every later input of the session, this prompt's next
                // post included, until this one's outcome is read from the server.
                self.input_failed(&session.0, trigger, error);
                tracing::warn!(target: "opencode2", session = %session.0, posts, %error,
                    "OpenCode didn't take the prompt that resumes a cut turn; it is posted again");
            }
        }
        posted.is_ok()
    }
}

/// By session (OpenCode's id), how many posts of its resume prompt go into the inbox without
/// waking the session, as when the turn that a post starts fails before it takes the prompt.
#[cfg(test)]
pub(crate) static UNWOKEN: Mutex<BTreeMap<String, u32>> = Mutex::new(BTreeMap::new());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_resume_prompt_is_repeated_after_ever_longer_waits() {
        let (tries, start) = (Tries::default(), Instant::now());
        assert!(tries.due("ses", "msg_a", start));
        let mut waits = Vec::new();
        let mut now = start;
        for posts in 1..=7 {
            assert_eq!(tries.posted("ses", "msg_a", now), posts);
            let mut wait = Duration::ZERO;
            while !tries.due("ses", "msg_a", now + wait) {
                wait += Duration::from_secs(1);
            }
            waits.push(wait.as_secs());
            now += wait;
        }
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);
        // Another cut's prompt, and another session's, start from the beginning.
        assert!(tries.due("ses", "msg_b", now));
        assert!(tries.due("other", "msg_a", now));
        tries.forget("ses");
        assert_eq!(tries.posted("ses", "msg_a", now), 1);
    }
}
