//! Commands of Agent Foundational Toolkit that run on in the background when the person has
//! closed the app. They belong to the chat's scope, and its end stops them. So the scope waits
//! until the last one has ended and its notice lies here for the chat's next opening.
use super::{
    scopes::Scope,
    window::{self, Fault},
};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::Duration,
};
use tokio::time::Instant;

/// Agent Foundational Toolkit takes no route for a person's own chat without it. This question asks nobody.
const ASKS_PERSON: &str = "asks_person/v1";
const ANSWER: Duration = Duration::from_secs(2);
const AGAIN: Duration = Duration::from_secs(60);
/// How long a scope waits for Agent Foundational Toolkit to say anything. It can be away for good.
const UNANSWERED: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Commands {
    Running,
    None,
    /// Agent Foundational Toolkit is away or can't tell.
    Unknown,
}

pub(super) async fn of(connection_file: &Path, harness: &str, scope: &Scope) -> Commands {
    let id = scope.route_scope();
    let request = json!({"method": "scope.background_tasks",
        "params": {"scope": {"owner": id.owner, "ref": id.scope_ref, "epoch": id.epoch}}});
    let to = ("aft", &[ASKS_PERSON][..]);
    let answer = window::ask(connection_file, harness, scope, to, request, ANSWER).await;
    match answer {
        Ok(answer)
            if answer["running"]
                .as_array()
                .is_some_and(|it| !it.is_empty()) =>
        {
            Commands::Running
        }
        Ok(answer) if answer["complete"] == true => Commands::None,
        Ok(_) | Err(Fault::Away | Fault::Lost) => Commands::Unknown,
        // It doesn't know the question, or no longer knows the scope.
        Err(Fault::Refused(_)) => Commands::None,
    }
}

/// The scopes that wait, by session.
#[derive(Default)]
pub(super) struct Waiting(BTreeMap<String, Wait>);

struct Wait {
    ask_at: Instant,
    ran: bool,
    unanswered_since: Option<Instant>,
}

impl Waiting {
    /// Forget every scope that isn't `due` to end any more.
    pub(super) fn only(&mut self, due: &BTreeSet<&str>) {
        self.0.retain(|session, _| due.contains(session.as_str()));
    }

    pub(super) fn asks(&self, session: &str, now: Instant) -> bool {
        self.0.get(session).is_none_or(|wait| wait.ask_at <= now)
    }

    /// Whether the scope of `session` waits on after this answer.
    pub(super) fn heard(&mut self, session: &str, commands: Commands, now: Instant) -> bool {
        let wait = self.0.entry(session.to_owned()).or_insert(Wait {
            ask_at: now,
            ran: false,
            unanswered_since: None,
        });
        wait.ask_at = now + AGAIN;
        let waits = match commands {
            Commands::Running => {
                (wait.ran, wait.unanswered_since) = (true, None);
                true
            }
            // Once more after a command: its notice comes a moment after its end.
            Commands::None => std::mem::take(&mut wait.ran),
            Commands::Unknown => {
                let since = *wait.unanswered_since.get_or_insert(now);
                now.duration_since(since) < UNANSWERED
            }
        };
        if !waits {
            self.0.remove(session);
        }
        waits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_closed_chat_waits_for_its_commands_and_once_more_for_their_notice() {
        let mut waiting = Waiting::default();
        let mut hear = async |commands| {
            assert!(waiting.asks("chat", Instant::now()));
            let waits = waiting.heard("chat", commands, Instant::now());
            assert_ne!(waiting.asks("chat", Instant::now()), waits);
            tokio::time::advance(AGAIN).await;
            waits
        };
        assert!(!hear(Commands::None).await, "nothing ever ran");
        assert!(hear(Commands::Running).await);
        assert!(hear(Commands::Running).await);
        assert!(hear(Commands::None).await, "the notice can still come");
        assert!(!hear(Commands::None).await);
        // Without an answer it waits two minutes, also after a running command.
        assert!(hear(Commands::Running).await);
        assert!(hear(Commands::Unknown).await);
        assert!(hear(Commands::Unknown).await);
        assert!(!hear(Commands::Unknown).await);
    }

    #[test]
    fn a_chat_that_is_open_again_starts_over() {
        let mut waiting = Waiting::default();
        let now = Instant::now();
        assert!(waiting.heard("chat", Commands::Running, now));
        waiting.only(&BTreeSet::from(["another"]));
        assert!(waiting.asks("chat", now));
        assert!(!waiting.heard("chat", Commands::None, now));
    }
}
