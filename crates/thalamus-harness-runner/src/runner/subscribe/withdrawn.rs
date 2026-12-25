//! Taking back the live words of a reply that is never stored, before its run's end goes out
//! (llm-runner §6, "Live message ids", and §6.2).
//!
//! A run can end while a reader still shows words of a reply: a person stopped it, or the
//! harness threw it away. No stored message replaces those words, so the reader is told to drop
//! them (`display_reset`) before it hears of the end. Runs end on many paths, and a reader can
//! have more or fewer of the words than another. So this goes by what each subscription was
//! really sent, just before a page goes out to it.
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// The replies a subscription was sent live words or blocks of, and no end.
#[derive(Debug, Default)]
pub(super) struct Shown {
    /// The run that started last, while it goes on.
    run: Option<String>,
    /// By the id the words went out under (`mid`, or `live_id` until the reply has one), the
    /// run that was going on then. `None` for a reader that attached during the run, and when
    /// that run has ended.
    replies: BTreeMap<String, Option<String>>,
}

impl Shown {
    /// `page` with a reset before the end of each run that leaves words shown. `stored` tells
    /// whether the session holds a reply by now; it is asked only at such an end.
    pub(super) fn withdraw_before_ends<E>(
        &mut self,
        page: Vec<Value>,
        stored: impl Fn(&str) -> Result<bool, E>,
    ) -> Result<Vec<Value>, E> {
        let mut out = Vec::with_capacity(page.len());
        for frame in page {
            let event = &frame["event"];
            let live_id = event["live_id"].as_str();
            let id = event["mid"].as_str().or(live_id);
            match event["type"].as_str() {
                Some("run_started") => self.run = event["run_id"].as_str().map(str::to_owned),
                Some("text_delta" | "reasoning_delta" | "tool_input_delta" | "block_started") => {
                    if let Some(id) = id {
                        let run = || self.run.clone();
                        self.replies.entry(id.to_owned()).or_insert_with(run);
                    }
                }
                Some("display_reset") => self.replies.clear(),
                // The reader gives the words it has under `live_id` to this message.
                Some("message_started") => {
                    if let Some(run) = live_id.and_then(|id| self.replies.remove(id)) {
                        self.replies.extend(id.map(|id| (id.to_owned(), run)));
                    }
                }
                Some("message_finished") => {
                    for id in id.into_iter().chain(live_id) {
                        self.replies.remove(id);
                    }
                }
                Some("run_finished") => {
                    let run = event["run_id"].as_str();
                    if self.ends_with_words(run, &stored)? {
                        out.push(json!({"kind": "display", "event": {"type": "display_reset"}}));
                        self.replies.clear();
                    }
                    self.forget_run(run);
                }
                _ => {}
            }
            out.push(frame);
        }
        Ok(out)
    }

    /// Whether `run` ends with words shown that no message replaces. A reset drops everything
    /// that is shown live, so it isn't sent while a reply of a later run is streaming.
    fn ends_with_words<E>(
        &mut self,
        run: Option<&str>,
        stored: impl Fn(&str) -> Result<bool, E>,
    ) -> Result<bool, E> {
        let mut ids = self.replies.keys().cloned().collect::<Vec<_>>();
        while let Some(id) = ids.pop() {
            if stored(&id)? {
                self.replies.remove(&id);
            }
        }
        let of_run = |started: &Option<String>| started.is_none() || started.as_deref() == run;
        Ok(!self.replies.is_empty() && self.replies.values().all(of_run))
    }

    /// `run` has ended. Words of it that are still shown, because a later run's reply is
    /// streaming, go with the next end of a run.
    fn forget_run(&mut self, run: Option<&str>) {
        for started in self.replies.values_mut().chain([&mut self.run]) {
            started.take_if(|started| Some(started.as_str()) == run);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(event: Value) -> Value {
        json!({"kind": "display", "event": event})
    }

    fn words(mid: &str) -> Value {
        frame(json!({"type": "text_delta", "mid": mid, "part": "0", "delta": "Half"}))
    }

    fn run(kind: &str, id: &str) -> Value {
        frame(json!({"type": kind, "run_id": id}))
    }

    /// The kinds of the frames that go out, with `held` as the messages the session holds.
    fn sent(shown: &mut Shown, page: Vec<Value>, held: &[&str]) -> Vec<String> {
        let stored = |mid: &str| Ok::<_, ()>(held.contains(&mid));
        let page = shown.withdraw_before_ends(page, stored).unwrap();
        let kinds = page.iter().map(|frame| frame["event"]["type"].as_str());
        kinds.map(|kind| kind.unwrap().to_owned()).collect()
    }

    #[test]
    fn words_that_nothing_replaces_are_taken_back_right_before_the_end() {
        // Also when the words went out in an earlier page.
        for split in [false, true] {
            let mut shown = Shown::default();
            let mut page = vec![run("run_started", "a"), words("cut")];
            if split {
                sent(&mut shown, std::mem::take(&mut page), &[]);
            }
            page.push(run("run_finished", "a"));
            let kinds = sent(&mut shown, page, &[]);
            assert_eq!(kinds[kinds.len() - 2..], ["display_reset", "run_finished"]);
            // Once is enough.
            let next = vec![run("run_started", "b"), run("run_finished", "b")];
            assert_eq!(sent(&mut shown, next, &[]), ["run_started", "run_finished"]);
        }
    }

    #[test]
    fn a_reply_that_the_session_holds_stays() {
        let end = || run("run_finished", "a");
        let finished = |event: Value| vec![words("whole"), frame(event), end()];
        for (page, held) in [
            (
                finished(json!({"type": "message_finished", "mid": "whole"})),
                vec![],
            ),
            (finished(json!({"type": "display_reset"})), vec![]),
            (vec![words("whole"), end()], vec!["whole"]),
        ] {
            let count = page.len();
            let kinds = sent(&mut Shown::default(), page, &held);
            assert_eq!(kinds.len(), count, "{kinds:?}");
        }
    }

    #[test]
    fn words_under_a_live_id_go_with_the_message_that_names_it() {
        let live = || frame(json!({"type": "text_delta", "live_id": "live", "delta": "Half"}));
        let named = |kind: &str| frame(json!({"type": kind, "mid": "stored", "live_id": "live"}));
        let end = || run("run_finished", "a");
        let whole = vec![
            live(),
            named("message_started"),
            named("message_finished"),
            end(),
        ];
        assert_eq!(sent(&mut Shown::default(), whole, &[]).len(), 4);
        for cut in [
            vec![live(), end()],
            vec![live(), named("message_started"), end()],
        ] {
            let kinds = sent(&mut Shown::default(), cut, &[]);
            assert_eq!(kinds[kinds.len() - 2..], ["display_reset", "run_finished"]);
        }
    }

    #[test]
    fn a_later_runs_words_are_not_taken_back() {
        let page = vec![
            run("run_started", "a"),
            words("cut"),
            run("run_started", "b"),
            words("next"),
            run("run_finished", "a"),
        ];
        let mut shown = Shown::default();
        let kinds = sent(&mut shown, page, &[]);
        assert!(!kinds.contains(&"display_reset".to_owned()), "{kinds:?}");
        // Both go with that run's end.
        let kinds = sent(&mut shown, vec![run("run_finished", "b")], &[]);
        assert_eq!(kinds, ["display_reset", "run_finished"]);
    }
}
