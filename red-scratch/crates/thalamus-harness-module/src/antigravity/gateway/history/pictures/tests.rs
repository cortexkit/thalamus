use super::*;
use crate::antigravity::history::pictures::Mark;
use crate::runner::step_pictures::{Held, Owner};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

const FOLDER: &str = "file:///home/agent/.gemini/antigravity-cli/brain/c/.system_generated/steps/2";

fn mark(place: usize, line: usize, sent: bool) -> Mark {
    Mark {
        line: Some(line),
        file: Some(format!("{FOLDER}/media_{place}.png")),
        sent,
    }
}

fn line(place: usize) -> String {
    format!("[Resource offloaded to {FOLDER}/media_{place}.png]")
}

fn png(size: usize) -> Vec<u8> {
    let mut bytes = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x03\0\0\0\x02".to_vec();
    bytes.resize(size.max(bytes.len()), 7);
    bytes
}

/// A chat whose tool steps hold the given pictures.
#[derive(Default)]
struct Chat {
    pictures: BTreeMap<i64, StepPictures>,
    files: BTreeMap<(i64, usize), Vec<u8>>,
    limits: Option<Value>,
    answers: std::sync::Mutex<Vec<Value>>,
    asked: std::sync::Mutex<Vec<Value>>,
    reads: AtomicUsize,
}

#[async_trait::async_trait]
impl Compaction for Chat {
    async fn manages(&self, _: &Session) -> Result<bool, String> {
        Ok(false)
    }
    async fn keep_steps(&self, _: &Session, _: i64) -> Result<(), String> {
        Ok(())
    }
    async fn step(
        &self,
        _: &Session,
        _: crate::runner::ThinkingMode,
    ) -> Result<Option<super::super::super::StepPlan>, String> {
        Ok(None)
    }
    async fn steps_after(&self, _: &Session, _: i64) -> Result<Vec<Step>, String> {
        Ok(Vec::new())
    }
    async fn render_failed(&self, _: &Session, _: u64, _: &str, _: &str) -> bool {
        false
    }
    async fn tail_steps(&self, _: &Session, _: usize) -> Result<Vec<Step>, String> {
        Ok(Vec::new())
    }
    async fn restore_checkpoint(
        &self,
        _: &Session,
        _: &mut Vec<Value>,
        _: Option<i64>,
    ) -> Result<(), String> {
        Ok(())
    }
    async fn refused(&self, _: &Session, _: &str) {}
    async fn pictures_of(&self, _: &Session, idx: i64) -> Result<Option<StepPictures>, String> {
        Ok(self.pictures.get(&idx).cloned())
    }
    async fn picture(&self, _: &Session, idx: i64, place: usize) -> Option<(String, Vec<u8>)> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let bytes = self.files.get(&(idx, place))?.clone();
        Some((self.pictures[&idx].pictures[place].mime.clone(), bytes))
    }
    async fn media_limits(&self, _: &Session) -> Option<Value> {
        self.limits.clone()
    }
    async fn media_step_ask(&self, _: &Session, ask: &Value) -> Value {
        self.asked.lock().unwrap().push(ask.clone());
        self.answers.lock().unwrap().remove(0)
    }
}

fn session() -> Session {
    Session {
        session_ref: "s".into(),
        run: crate::antigravity::gateway::RunBinding {
            run_id: "r".into(),
            turn_id: "t".into(),
            model: "google/m".into(),
            route_id: "m".into(),
            input_token_limit: 1,
            output_token_limit: 1,
            spend_admission_id: None,
        },
    }
}

fn known_results(steps: &[(i64, Vec<Mark>)]) -> Known {
    Known::Results {
        last: steps.last().unwrap().0,
        results: steps
            .iter()
            .map(|(idx, _)| (format!("step-{idx}"), format!("c{idx}")))
            .collect(),
        pictures: steps.to_vec(),
    }
}

fn reply(idx: i64) -> Known {
    Known::Entry {
        idx,
        mid: format!("step-{idx}"),
        parts: vec![Some("c".into())],
        pictures: Vec::new(),
    }
}

fn result(text: &str, sent: &[Vec<u8>]) -> Value {
    let mut result = json!({"name":"look","response":{"output":text}});
    if !sent.is_empty() {
        result["parts"] = sent
            .iter()
            .map(|bytes| inline("image/png", bytes))
            .collect();
    }
    json!({"functionResponse": result})
}

impl Chat {
    /// Keep `held`, each with its line, as the pictures of tool step `idx`.
    fn hold(&mut self, idx: i64, text: &str, held: &[(&str, Vec<u8>, usize)]) {
        let body = json!({"parts":[{"functionResponse":{"response":{"output":text}}}]});
        let kept: Vec<Held> = held
            .iter()
            .map(|(mime, bytes, line)| Held {
                mime: (*mime).into(),
                bytes: bytes.clone(),
                line: Some(*line),
            })
            .collect();
        for (place, picture) in kept.iter().enumerate() {
            self.files.insert((idx, place), picture.bytes.clone());
        }
        let found = StepPictures::of(&body, Owner::Tool, &kept).unwrap();
        self.pictures.insert(idx, found);
    }

    async fn sent(&self, items: &[Value], known: &[Known]) -> Value {
        let mut items = items.to_vec();
        name(self, &session(), &mut items, known).await.unwrap();
        let mut body = json!({"contents": items});
        assert!(matches!(
            finish(self, &session(), &mut body, &mut true).await,
            Ok(Checked::Send)
        ));
        body["contents"].take()
    }
}

/// A large picture stands where a small one does, and no line with a path goes out for either.
/// The same step gives the same bytes in every request.
#[tokio::test]
async fn a_tools_large_picture_reaches_the_model_without_the_agents_line() {
    let (small, large) = (png(100), png(2_000_000));
    let text = format!("mine\n{}\n{}", line(0), line(1));
    let mut chat = Chat::default();
    chat.hold(
        2,
        &text,
        &[
            ("image/png", small.clone(), 1),
            ("image/png", large.clone(), 2),
        ],
    );
    let items = [
        json!({"role":"model","parts":[{"functionCall":{"name":"look"}}]}),
        json!({"role":"user","parts":[result(&text, std::slice::from_ref(&small))]}),
    ];
    let marks = vec![mark(0, 1, true), mark(1, 2, false)];
    let known = [reply(1), known_results(&[(2, marks)])];
    let sent = chat.sent(&items, &known).await;
    assert_eq!(sent[1]["parts"][0], result("mine", &[small, large]));
    assert_eq!(sent[0], items[0]);
    assert_eq!(chat.sent(&items, &known).await, sent);

    // The runner took this step in before it kept rows of pictures.
    chat.pictures.clear();
    assert_eq!(chat.sent(&items, &known).await, json!(items));
}

/// What can't be shown is named by the note that the other harnesses use.
#[tokio::test]
async fn a_picture_that_cannot_go_out_leaves_a_note_and_no_path() {
    let text = format!("{}\n{}", line(0), line(1));
    let mut chat = Chat::default();
    chat.hold(
        2,
        &text,
        &[("image/bmp", png(900), 0), ("image/png", png(2_000_000), 1)],
    );
    chat.files.remove(&(2, 1));
    let items = [
        json!({"role":"model","parts":[{"functionCall":{"name":"look"}}]}),
        json!({"role":"user","parts":[result(&text, &[])]}),
    ];
    let known = [
        reply(1),
        known_results(&[(2, vec![mark(0, 0, false), mark(1, 1, false)])]),
    ];
    let sent = chat.sent(&items, &known).await;
    let result = &sent[1]["parts"][0]["functionResponse"];
    assert!(result.get("parts").is_none());
    let output = result["response"]["output"].as_str().unwrap();
    let notes: Vec<&str> = output.split('\n').collect();
    assert_eq!(notes.len(), 2);
    assert!(notes[0].contains("mime=image/bmp bytes=900") && notes[0].ends_with("reason=mime]"));
    assert!(notes[1].contains("bytes=2000000") && notes[1].ends_with("reason=store_failed]"));
}

/// A picture that would pass the limit takes the older ones out down to half of it, so the
/// next ones change nothing before them.
#[test]
fn pictures_over_the_limit_go_from_the_oldest_down_to_half_of_it() {
    let sizes = [3; 12];
    let left_out: Vec<usize> = (0..=sizes.len())
        .map(|count| over_the_limit(&sizes[..count], 14))
        .collect();
    assert_eq!(left_out, [0, 0, 0, 0, 0, 3, 3, 3, 6, 6, 6, 9, 9]);
    assert_eq!(over_the_limit(&[15], 14), 1);
    assert_eq!(over_the_limit(&[1, 15, 2], 14), 2);
    assert_eq!(over_the_limit(&[8, 8], 14), 1);
}

/// A person's picture that stays out loses its part and the line that names its file, and a
/// request within the limit reads no file.
#[tokio::test]
async fn old_uploads_stay_out_with_the_line_naming_them() {
    let photo = png(5_000_000);
    let prompt = |at: i64| {
        let file = format!("/brain/c/.user_uploaded/{at}.png");
        let item = json!({"role":"user","parts":[
            {"text":format!("<USER_REQUEST>\n- {file}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe time.\n\nThe user has uploaded 1 image(s):\n- {file}\nYou can embed this image in an artifact.\n</ADDITIONAL_METADATA>")},
            inline("image/png", &photo)]});
        let known = Known::Entry {
            idx: at,
            mid: format!("step-{at}"),
            parts: vec![Some("0".into()), Some("1".into())],
            pictures: vec![Mark {
                line: None,
                file: Some(file),
                sent: true,
            }],
        };
        (item, known)
    };
    let chat = Chat::default();
    let (items, known): (Vec<_>, Vec<_>) = (0..3).map(prompt).unzip();
    assert_eq!(chat.sent(&items[..2], &known[..2]).await, json!(items[..2]));
    let sent = chat.sent(&items, &known).await;
    for old in 0..2 {
        assert_eq!(
            sent[old]["parts"][0]["text"],
            format!("<USER_REQUEST>\n- /brain/c/.user_uploaded/{old}.png\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe time.\n</ADDITIONAL_METADATA>")
        );
        let note = sent[old]["parts"][1]["text"].as_str().unwrap();
        assert!(note.ends_with("reason=request_cap]"), "{note}");
    }
    assert_eq!(sent[2], items[2]);
    assert_eq!(chat.reads.load(Ordering::Relaxed), 0);
}

#[test]
fn an_upload_among_several_keeps_the_others_listed() {
    let mut message = json!({"parts":[{"text":
        "x\n\nThe user has uploaded 2 image(s):\n- /a\n- /b\nYou can embed these images."}]});
    leave_out_upload(&mut message, "/a");
    assert_eq!(
        message["parts"][0]["text"],
        "x\n\nThe user has uploaded 1 image(s):\n- /b\nYou can embed these images."
    );
}

/// The catalog's limits decide where they are known, by the same asks as on Claude Code.
#[tokio::test]
async fn a_known_limit_asks_the_runner_which_pictures_to_replace() {
    let mut chat = Chat {
        limits: Some(json!({"count":{"max":1}})),
        ..Default::default()
    };
    let text = format!("{}\n{}", line(0), line(1));
    chat.hold(
        2,
        &text,
        &[("image/png", png(50), 0), ("image/png", png(60), 1)],
    );
    chat.answers = vec![json!({"media_outcome":"replace","media_replacements":[
        {"mid":"step-1","part":"call:c2/0","note":"[left out]"}]})]
    .into();
    let items = [
        json!({"role":"model","parts":[{"functionCall":{"name":"look"}}]}),
        json!({"role":"user","parts":[result(&text, &[png(50), png(60)])]}),
    ];
    let known = [
        reply(1),
        known_results(&[(2, vec![mark(0, 0, true), mark(1, 1, true)])]),
    ];
    let sent = chat.sent(&items, &known).await;
    assert_eq!(sent[1]["parts"][0], result("[left out]", &[png(60)]));
    let asked = chat.asked.lock().unwrap();
    assert_eq!(asked[0]["media_over"][0]["limit"], "count");
    assert_eq!(asked[0]["inventory"][1]["part"], "call:c2/1");
}

/// A view that keeps some of a result's attachments leaves the others out.
#[tokio::test]
async fn a_view_leaves_out_the_attachments_it_does_not_keep() {
    let text = format!("{}\n{}", line(0), line(1));
    let mut chat = Chat::default();
    chat.hold(
        2,
        &text,
        &[("image/png", png(50), 0), ("image/png", png(60), 1)],
    );
    let mut items = vec![
        json!({"role":"model","parts":[{"functionCall":{"name":"look"}}]}),
        json!({"role":"user","parts":[result(&text, &[png(50), png(60)])]}),
    ];
    let known = [
        reply(1),
        known_results(&[(2, vec![mark(0, 0, true), mark(1, 1, true)])]),
    ];
    name(&chat, &session(), &mut items, &known).await.unwrap();
    let result = &mut items[1]["parts"][0]["functionResponse"];
    keep(result, &json!(["1"])).unwrap();
    assert_eq!(result["parts"].as_array().unwrap().len(), 1);
    assert_eq!(result["parts"][0][NAME]["id"], "1");
    keep(result, &json!([])).unwrap();
    assert!(result.get("parts").is_none());
}
