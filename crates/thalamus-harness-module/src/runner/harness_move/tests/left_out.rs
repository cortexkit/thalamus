//! Reasoning that a change of harness leaves out of a message, because the new model can't check
//! its signature. The apps still get its words: at the new harness, after a further change, back
//! at the first one and once the message is sealed. The words are never sent to a model, and never
//! leave as anything but reasoning: a provider can suspend an account that sends a model's
//! thinking back as plain text.
use super::super::border::entries;
use super::packaged::{journal, leaving, list_of, steps, CLAUDES, GOOGLES};
use super::*;
use crate::runner::harness_move::agy;

/// What Antigravity's agent stored beside the parts of a closed reply, and of one in use.
const AGENTS: [&str; 2] = ["AGENTS-CLOSED-THOUGHT", "AGENTS-THOUGHT"];

/// The chats of the package tests. All but the first three messages are in use.
async fn chat_of(harness: &'static str) -> (World, Rig) {
    let rows = if harness == PI {
        journal()
    } else {
        thinking_steps()
    };
    leaving(harness, rows, 13).await
}

fn thinking_steps() -> Vec<Value> {
    let mut rows = steps();
    rows[1]["thinking"] = json!(AGENTS[0]);
    rows[5]["thinking"] = json!(AGENTS[1]);
    rows
}

/// The started chat on `to`, whichever of the four it is.
fn started(world: &mut World, source: &Rig, to: &'static str, moved: &Moved) -> Rig {
    let shape = match to {
        OPENCODE2 => Shape::Opencode2,
        CLAUDE_CODE => Shape::ClaudeCode,
        PI => Shape::Pi,
        _ => {
            let steps = world.moves.antigravity.lock().unwrap()[&moved.intent.id].clone();
            let rows = steps.iter().enumerate().map(|(at, step)| {
                let step = serde_json::from_value(step.clone()).unwrap();
                let mut row = agy::body(&format!("step-{at}"), &step);
                // The agent's journal has these on every step.
                row["stepDigest"] = json!(format!("moved-{at}"));
                row["status"] = json!(3);
                row
            });
            let rows = rows.collect();
            let own = world.harnesses[ANTIGRAVITY].rows.clone();
            world.antigravity = Some((moved.intent.destination.clone(), own));
            let as_pi = (Shape::Pi, ANTIGRAVITY);
            return chat_on(world, source, as_pi, rows, &moved.intent, &moved.view);
        }
    };
    chat_at(world, source, shape, &moved.intent, &moved.view)
}

async fn page(rig: &Rig, method: &str, params: Value) -> Vec<Value> {
    let page = dispatch(&rig.runner, &owner_of(rig), method, params)
        .await
        .unwrap();
    page["messages"].as_array().unwrap().clone()
}

/// The messages from number `from` on as an app reads them with the facts beside them, and as it
/// shows them.
async fn seen(rig: &Rig, from: u64) -> (Vec<Value>, Vec<Value>) {
    let range = json!({"from_ordinal":from,"limit":100,"include_sealed":true});
    let mut facts = range.clone();
    facts["include_display_facts"] = json!(true);
    let mut display = range;
    display["form"] = json!("display");
    (
        page(rig, "session.read", facts).await,
        page(rig, "session.history", display).await,
    )
}

/// The reasoning beside each message that has any, and in its display row the parts up to the
/// first that isn't reasoning. Both name the same blocks.
fn beside(case: &str, (read, shown): &(Vec<Value>, Vec<Value>)) -> Vec<Value> {
    assert_eq!(read.len(), shown.len(), "{case}");
    let mut all = Vec::new();
    for (row, shown) in read.iter().zip(shown) {
        let blocks = &row["display_reasoning"];
        if blocks.is_null() {
            continue;
        }
        let entry: cortexkit_role_llm_runner::read::ReadMessage =
            serde_json::from_value(row.clone()).unwrap();
        let checked = entry.check_display_reasoning();
        assert_eq!(checked, Ok(()), "{case}: {row}");
        for block in blocks.as_array().unwrap() {
            let part = json!({"type":"reasoning","part":block["part"],"text":block["text"]});
            let parts = shown["row"]["parts"].as_array().unwrap();
            assert_eq!(
                parts.iter().filter(|own| **own == part).count(),
                1,
                "{case}: {shown}"
            );
        }
        all.push(blocks.clone());
    }
    all
}

/// Everything that a request to the model, the compaction provider's answers and the tag numbers
/// are made from, at one chat. None of it has any of `words`.
async fn assert_only_for_apps(case: &str, rig: &mut Rig, from: u64, words: &[&str]) {
    let (system, tools) = surface();
    let plan = rig.step(&system, &tools).await;
    rig.runner.fill_numbers_now(&rig.key).await;
    let after = json!({"by":"after","after_ordinal":from - 1});
    let range = json!({"from_ordinal":from,"limit":100});
    // Apart from the list, whose reads need the rows' lock themselves.
    let own = json!(*rig.host.rows.lock().unwrap()).to_string();
    let mut places = vec![
        ("the request's plan", format!("{plan:?}")),
        ("the harness's own messages", own),
        (
            "session.entries",
            entries(rig, after).await.unwrap().to_string(),
        ),
        (
            "session.read",
            json!(page(rig, "session.read", range.clone()).await).to_string(),
        ),
        (
            "session.history",
            json!(page(rig, "session.history", range.clone()).await).to_string(),
        ),
        ("the part numbers", format!("{:?}", rig.numbers())),
    ];
    for media in ["descriptors", "blocks"] {
        let mut range = range.clone();
        range["media"] = json!(media);
        // Antigravity serves no attachments, so it refuses the second.
        if let Ok(answer) = dispatch(&rig.runner, &owner_of(rig), "session.read", range).await {
            places.push((media, answer.to_string()));
        }
    }
    for (place, text) in places {
        for word in words.iter().chain(&["left_out"]) {
            assert!(!text.contains(word), "{case}: {place} has {word}: {text}");
        }
    }
}

fn block(at: usize, before: u32, text: &str) -> Value {
    json!({"part":format!("left_out:{at}"),"before":before,"text":text})
}

/// A chat goes to each of the four harnesses, and on from there. Its apps see the reasoning that
/// was left out in its place after both changes, and no request has it. The chats from Pi go back
/// to it. A chat can't go back to Antigravity while closed messages have its steps' ids, which
/// every session there counts from 0, so those go on to a third harness.
#[tokio::test]
async fn reasoning_left_out_by_a_switch_is_only_for_apps_on_every_harness() {
    for (from, to, on) in [
        (ANTIGRAVITY, OPENCODE2, CLAUDE_CODE),
        (ANTIGRAVITY, CLAUDE_CODE, PI),
        (ANTIGRAVITY, PI, OPENCODE2),
        (PI, ANTIGRAVITY, PI),
        (PI, OPENCODE2, PI),
        (PI, CLAUDE_CODE, PI),
    ] {
        let case = format!("{from} to {to}");
        let (mut world, mut first) = chat_of(from).await;
        let moved = move_chat(&mut world, &mut first, "one", to).await;
        let used = border_of(&moved.frozen) + 1;
        let list = json!(list_of(&world, &moved.intent)).to_string();
        let mut second = started(&mut world, &first, to, &moved);

        let google = json!([block(0, 0, GOOGLES[0])]);
        let (expected, words): (Vec<Value>, Vec<&str>) = match (from, to) {
            (ANTIGRAVITY, _) => (
                vec![json!([block(0, 0, AGENTS[1]), block(1, 0, GOOGLES[0])])],
                vec![AGENTS[1], GOOGLES[0]],
            ),
            // Google's model can't check what Claude signed either.
            (_, ANTIGRAVITY) => (
                vec![json!([block(0, 0, CLAUDES[0])]), google],
                vec![CLAUDES[0], GOOGLES[0]],
            ),
            _ => (vec![google], vec![GOOGLES[0]]),
        };
        for word in words.iter().chain(&["left_out"]) {
            assert!(!list.contains(word), "{case}: the move list has {word}");
        }
        assert_only_for_apps(&case, &mut second, used, &words).await;
        let there = seen(&second, used).await;
        assert_eq!(beside(&case, &there), expected, "{case}");

        // The next change carries the words, too, and still nothing signs them.
        let case = format!("{case} and on to {on}");
        let further = move_chat(&mut world, &mut second, "two", on).await;
        assert_eq!(border_of(&further.frozen) + 1, used, "{case}");
        let mut third = started(&mut world, &second, on, &further);
        assert_only_for_apps(&case, &mut third, used, &words).await;
        let again = seen(&third, used).await;
        assert_eq!(beside(&case, &again), expected, "{case}");
    }
}

/// The words of the reasoning blocks of closed row `row`, in order, and its other blocks' count
/// before each.
fn closed_reasoning(row: &Value) -> Vec<(usize, String)> {
    let blocks = row["message"]["content"].as_array().into_iter().flatten();
    let text = |block: &Value| {
        ["text", "thinking"]
            .iter()
            .find_map(|name| block[*name].as_str())
            .unwrap_or_default()
            .to_owned()
    };
    let mut others = 0;
    let mut found = Vec::new();
    for block in blocks {
        if matches!(block["type"].as_str(), Some("reasoning" | "thinking")) {
            found.push((others, text(block)));
        } else {
            others += 1;
        }
    }
    found
}

/// A sealed message has the same reasoning as ordinary blocks in the same places, both what the
/// agent had beside its reply and what a switch left out. It has no such fact any more, and its
/// display row shows the words once.
#[tokio::test]
async fn a_sealed_reply_has_the_reasoning_from_beside_it_in_its_places() {
    let (system, tools) = surface();
    let mut rows = thinking_steps();
    // No view closes a message whose call has no result yet, so this chat has no such call.
    rows[12]["parts"] = json!([{"text":"Let me think."}]);
    let (mut world, mut first) = leaving(ANTIGRAVITY, rows, 13).await;
    let moved = move_chat(&mut world, &mut first, "one", OPENCODE2).await;
    let used = border_of(&moved.frozen) + 1;
    let mut second = started(&mut world, &first, OPENCODE2, &moved);
    second.step(&system, &tools).await;
    let rows = seen(&second, 1).await.0;
    let agents = rows
        .iter()
        .find(|row| row["ordinal"] == 2)
        .expect("the closed reply");
    assert_eq!(closed_reasoning(agents), [(0, AGENTS[0].to_owned())]);

    take_turns(&mut second, 4).await;
    second.hand_over(4).await;
    second.step(&system, &tools).await;
    let on = move_chat(&mut world, &mut second, "two", CLAUDE_CODE).await;
    assert!(border_of(&on.frozen) > used + 3);
    let mut third = started(&mut world, &second, CLAUDE_CODE, &on);
    let plan = third.step(&system, &tools).await;
    let (read, shown) = seen(&third, 1).await;
    let with: Vec<_> = read
        .iter()
        .filter(|row| json!(row).to_string().contains(GOOGLES[0]))
        .collect();
    let [row] = with.as_slice() else {
        panic!("one closed row has the words: {with:#?}");
    };
    assert!(row.get("display_reasoning").is_none(), "{row}");
    let expected = [AGENTS[1], GOOGLES[0]].map(|text| (0, text.to_owned()));
    assert_eq!(closed_reasoning(row), expected, "{row}");
    let row = shown.iter().find(|own| own["mid"] == row["mid"]).unwrap();
    let parts = row["row"]["parts"].as_array().unwrap();
    let reasoning = |part: &&Value| part["type"] == "reasoning";
    let words: Vec<_> = parts.iter().filter(reasoning).map(|p| &p["text"]).collect();
    assert_eq!(words, [AGENTS[1], GOOGLES[0]], "{row}");
    let plan = format!("{plan:?}");
    let own = json!(*third.host.rows.lock().unwrap()).to_string();
    for word in [AGENTS[0], AGENTS[1], GOOGLES[0]] {
        assert!(!plan.contains(word) && !own.contains(word), "{word}");
    }
}

const README: &str = include_str!("../../../../test-vectors/sealed-reasoning-entries-v1/README.md");

/// The entry with a text part `text`, as the compaction provider reads it: the request for it
/// alone and the answer, in full and in compact form.
async fn provider_reads(rig: &Rig, text: &str) -> [(Value, Value); 2] {
    rig.runner.fill_numbers_now(&rig.key).await;
    let ask = async |select: Value, detail: &str| {
        let params = json!({"select":select,"detail":detail});
        let answer = dispatch(
            &rig.runner,
            &rig.provider,
            "session.entries",
            params.clone(),
        )
        .await
        .unwrap();
        (json!({"method":"session.entries","params":params}), answer)
    };
    let mut after = 0;
    let ordinal = loop {
        let (_, page) = ask(json!({"by":"after","after_ordinal":after}), "full").await;
        let entries = page["entries"].as_array().unwrap();
        assert!(!entries.is_empty(), "no message says {text}");
        let says = |entry: &&Value| {
            let parts = entry["parts"].as_array().unwrap();
            parts
                .iter()
                .any(|p| p["kind"] == "text" && p["text"] == text)
        };
        if let Some(entry) = entries.iter().find(says) {
            break entry["ordinal"].as_u64().unwrap();
        }
        after = entries.last().unwrap()["ordinal"].as_u64().unwrap();
    };
    let alone = json!({"by":"after","after_ordinal":ordinal - 1,"limit":1});
    [
        ask(alone.clone(), "full").await,
        ask(alone, "compact").await,
    ]
}

fn entry_of((_, page): &(Value, Value)) -> &Value {
    let [entry] = page["entries"].as_array().unwrap().as_slice() else {
        panic!("one entry was asked for: {page}");
    };
    entry
}

/// The tag number, digest and kind of each part of `entry` that isn't reasoning.
fn other_parts(entry: &Value) -> Vec<[Value; 3]> {
    let parts = entry["parts"].as_array().unwrap().iter();
    let others = parts.filter(|part| part["kind"] != "reasoning");
    others
        .map(|part| ["tag", "digest", "kind"].map(|name| part[name].clone()))
        .collect()
}

/// `sealed` is `in_use` once it is sealed: with `words` as reasoning, and otherwise the same
/// parts.
fn assert_only_reasoning_joined(
    case: &str,
    in_use: &[(Value, Value); 2],
    sealed: &[(Value, Value); 2],
    words: &[&str],
) {
    let (before, after) = (entry_of(&in_use[0]), entry_of(&sealed[0]));
    let shown = json!(in_use.each_ref().map(entry_of)).to_string();
    for word in words {
        assert!(!shown.contains(word), "{case}: {shown}");
    }
    assert_eq!(other_parts(after), other_parts(before), "{case}: {after}");
    // A part's id is its block's position in the sealed message. A call's result is a block that is
    // no part, so a number can be missing between two ids.
    let ids = after["parts"].as_array().unwrap().iter();
    let ids: Vec<usize> = ids
        .map(|part| part["id"].as_str().unwrap().parse().unwrap())
        .collect();
    assert!(
        ids.windows(2).all(|pair| pair[0] < pair[1]),
        "{case}: {after}"
    );
    let first: Vec<usize> = (0..=words.len()).collect();
    assert_eq!(ids[..=words.len()], first, "{case}: {after}");
    let reasoning = |entry: &Value| -> Vec<Value> {
        let parts = entry["parts"].as_array().unwrap().iter();
        parts
            .filter(|part| part["kind"] == "reasoning")
            .cloned()
            .collect()
    };
    let full = reasoning(after);
    let texts: Vec<_> = full.iter().map(|part| part["text"].clone()).collect();
    assert_eq!(texts, words, "{case}: {after}");
    let compact = entry_of(&sealed[1]);
    for (part, short) in full.iter().zip(reasoning(compact)) {
        // Absent means the seal `none`.
        assert!(part.get("seal").is_none(), "{case}: {part}");
        assert!(part.get("tag").is_none(), "{case}: {part}");
        assert!(short.get("text").is_none(), "{case}: {short}");
        assert_eq!(short["digest"], part["digest"], "{case}");
        assert_eq!(short["text_bytes"], part["text_bytes"], "{case}");
    }
    assert_eq!(reasoning(compact).len(), words.len(), "{case}");
    for word in words {
        assert!(!compact.to_string().contains(word), "{case}: {compact}");
    }
    // The entry's digest covers its parts and their ids.
    assert_ne!(after["digest"], before["digest"], "{case}");
}

/// Write each page with its request, the README and their checksums into the new folder `dir`.
fn record(dir: &Path, samples: &[(&str, &[(Value, Value); 2])]) {
    std::fs::create_dir(dir).unwrap();
    let mut sums = String::new();
    let mut write = |name: String, text: &str| {
        assert!(crate::runner::tests::private(text).is_none(), "{name}");
        std::fs::write(dir.join(&name), text).unwrap();
        let sum = cortexkit_role_llm_runner::content_digest::sha256_hex(text.as_bytes());
        sums.push_str(&format!("{sum}  {name}\n"));
    };
    for (stem, pages) in samples {
        for (detail, (request, reply)) in ["full", "compact"].iter().zip(pages.iter()) {
            for (kind, body) in [("request", request), ("reply", reply)] {
                let text = serde_json::to_string_pretty(body).unwrap() + "\n";
                write(format!("{stem}.{detail}.{kind}.json"), &text);
            }
        }
    }
    write("README.md".into(), README);
    std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

/// Once a reply is sealed, the compaction provider reads the thinking from beside it like any
/// other reasoning: never as text, without a tag number, and left out in compact form. It is so
/// for what Antigravity's agent stores and for what a change of harness left out. A message
/// without any reads the same as before.
#[tokio::test]
async fn a_provider_reads_a_sealed_replys_thinking_only_as_reasoning() {
    let (system, tools) = surface();
    let mut rows = thinking_steps();
    // No view closes a message whose call has no result yet, so this chat has no such call.
    rows[12]["parts"] = json!([{"text":"Let me think."}]);
    let (mut world, mut first) = leaving(ANTIGRAVITY, rows, 13).await;
    let agents = provider_reads(&first, "closed 1").await;
    let plain = provider_reads(&first, "closed 0").await;
    let moved = move_chat(&mut world, &mut first, "one", OPENCODE2).await;
    let mut second = started(&mut world, &first, OPENCODE2, &moved);
    second.step(&system, &tools).await;
    let agents_sealed = provider_reads(&second, "closed 1").await;
    assert_only_reasoning_joined("Antigravity", &agents, &agents_sealed, &AGENTS[..1]);
    let plain_sealed = provider_reads(&second, "closed 0").await;
    assert_eq!(
        entry_of(&plain_sealed[0])["digest"],
        entry_of(&plain[0])["digest"]
    );

    let left_out = provider_reads(&second, "I'll look.").await;
    let plain = provider_reads(&second, "It is a dot.").await;
    take_turns(&mut second, 4).await;
    second.hand_over(4).await;
    second.step(&system, &tools).await;
    let on = move_chat(&mut world, &mut second, "two", CLAUDE_CODE).await;
    let mut third = started(&mut world, &second, CLAUDE_CODE, &on);
    third.step(&system, &tools).await;
    let left_out_sealed = provider_reads(&third, "I'll look.").await;
    let words = [AGENTS[1], GOOGLES[0]];
    assert_only_reasoning_joined("after a switch", &left_out, &left_out_sealed, &words);
    let plain_sealed = provider_reads(&third, "It is a dot.").await;
    assert_eq!(
        entry_of(&plain_sealed[0])["digest"],
        entry_of(&plain[0])["digest"]
    );

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_SEALED_ENTRIES") {
        record(
            Path::new(&dir),
            &[
                ("antigravity-in-use", &agents),
                ("antigravity-sealed", &agents_sealed),
                ("switched-in-use", &left_out),
                ("switched-sealed", &left_out_sealed),
            ],
        );
    }
}
