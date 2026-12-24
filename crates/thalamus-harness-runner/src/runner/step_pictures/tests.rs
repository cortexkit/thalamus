use super::*;

const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x03\0\0\0\x02rest";
const LINE: &str = "[Resource offloaded to file:///chat/steps/3/media_0.png]";

fn tool(text: &str) -> Value {
    json!({"id":"step-3","kind":"tool","role":"user","stepDigest":"d","parts":[
        {"functionResponse":{"id":"c","name":"mcp_thalamus_look","response":{"output":text}}}]})
}

fn held(line: Option<usize>) -> Held {
    Held {
        mime: "image/png".into(),
        bytes: PNG.to_vec(),
        line,
    }
}

/// A tool's pictures stand in the one part of the result, in stored order, and the agent's
/// lines are gone, while a line of the tool's that looks the same stays.
#[test]
fn a_tool_step_shows_its_pictures_in_the_result_and_no_line_of_the_agent() {
    let step = tool(&format!("{LINE}\nseen\n{LINE}"));
    let found = StepPictures::of(&step, Owner::Tool, &[held(Some(2))]).unwrap();
    let mut shown = step.clone();
    found.show(&mut shown);
    let result = &shown["parts"][0]["functionResponse"];
    assert_eq!(shown["parts"].as_array().unwrap().len(), 1);
    assert_eq!(result["response"]["output"], format!("{LINE}\nseen"));
    assert_eq!(
        result["parts"],
        json!([{"inlineData":{"type":"media_ref","kind":"image","mime":"image/png",
            "byte_size":PNG.len(),"sha256":sha256_hex(PNG),"width":3,"height":2}}])
    );

    // The digests served are those of the body with the bytes, whichever form is read.
    let full = with_bytes(&shown, |_, _| Some(PNG.to_vec()));
    assert_eq!(found.body_digest, content_digest(&full));
    let (described, parts) = found.describe(&shown).unwrap();
    assert_eq!(described.digest, content_digest(&full));
    assert_eq!(parts[0].digest, content_digest(&full["parts"][0]));
    assert_eq!(parts.len(), 1);
}

#[test]
fn a_persons_picture_follows_the_text_and_an_inline_read_says_what_it_leaves_out() {
    let step = json!({"id":"step-0","kind":"prompt","role":"user","stepDigest":"d",
        "parts":[{"text":"look"}]});
    let found = StepPictures::of(&step, Owner::Person, &[held(None)]).unwrap();
    let mut shown = step.clone();
    found.show(&mut shown);
    assert_eq!(shown["parts"][0], step["parts"][0]);
    assert_eq!(shown["parts"][1]["inlineData"]["type"], "media_ref");
    let plain = without_pictures(&shown).unwrap();
    let marker = plain["parts"][1]["text"].as_str().unwrap();
    assert!(marker.starts_with("[media not shown: kind=image mime=image/png"));
    assert!(marker.ends_with("reason=not_requested]"));
    assert!(without_pictures(&step).is_none());
    // A step from before the rows holds the bytes itself, and every plain read showed them.
    let old = with_bytes(&shown, |_, _| Some(PNG.to_vec()));
    assert!(without_pictures(&old).is_none());
}

/// An inline read has no place for a tool's picture but the text, so `parts` is left out.
#[test]
fn an_inline_read_of_a_tool_step_ends_its_text_with_the_markers() {
    let step = tool(&format!("seen\n{LINE}"));
    let found = StepPictures::of(&step, Owner::Tool, &[held(Some(1))]).unwrap();
    let mut shown = step;
    found.show(&mut shown);
    let plain = without_pictures(&shown).unwrap();
    let result = &plain["parts"][0]["functionResponse"];
    assert!(result.get("parts").is_none());
    let text = result["response"]["output"].as_str().unwrap();
    let (own, marker) = text.split_once('\n').unwrap();
    assert_eq!(own, "seen");
    assert!(marker.starts_with("[media not shown: ") && !text.contains("file://"));
}

/// The chat stays readable when a picture's bytes are gone: its reference stays.
#[test]
fn a_picture_whose_bytes_are_gone_stays_a_reference() {
    let step = tool("");
    let found = StepPictures::of(&step, Owner::Tool, &[held(None)]).unwrap();
    let mut shown = step;
    found.show(&mut shown);
    assert_eq!(with_bytes(&shown, |_, _| None), shown);
}
