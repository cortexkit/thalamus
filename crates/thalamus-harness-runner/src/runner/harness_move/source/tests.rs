use super::*;
use crate::runner::harness_move::mapping;
use cortexkit_role_llm_runner::{
    content_digest::sha256_hex,
    harness_move::{Encoder, MediaTotals, Source as PackageSource, Through},
    sealed::SealedParts,
};

const PHOTO: &[u8] = b"not really a photo";

fn entry(value: Value) -> Entry {
    serde_json::from_value(value).unwrap()
}

fn text(at: u64, role: &str, words: &str) -> Entry {
    entry(
        json!({"source_entry":at,"source_mid":format!("m{at}"),"role":role,"at_ms":at * 10,
        "parts":[{"id":"0","kind":"text","text":words}]}),
    )
}

/// A finished call whose result message `stored` has at the place beside it.
fn called(id: &str, call: &str, output: &str, stored: Option<(u64, u64)>) -> Value {
    let mut part = json!({"id":id,"kind":"tool","call_id":call,"name":"read","input":{"path":id},
        "status":"completed","output_format":"text","output":output});
    if let Some((at, place)) = stored {
        part["result_entry"] = json!(at);
        part["result_index"] = json!(place);
    }
    part
}

fn reply(at: u64, parts: Value) -> Entry {
    entry(
        json!({"source_entry":at,"source_mid":format!("m{at}"),"role":"assistant",
        "at_ms":at * 10,"parts":parts}),
    )
}

fn results(at: u64) -> Entry {
    entry(
        json!({"source_entry":at,"source_mid":format!("m{at}"),"role":"user","at_ms":at * 10,
        "parts":[]}),
    )
}

fn parts() -> Vec<SealedPart> {
    serde_json::from_value(json!([{
        "store":"thalamus-harness","locator":"part","incarnation":"one","position":"7",
        "first":1,"tag_before":0,"through":{"ordinal":1,"mid":"m1","tag_checkpoint":3},
    }]))
    .unwrap()
}

/// The size of each medium in `value`, by its reference.
fn named(value: &Value, found: &mut std::collections::BTreeMap<String, u64>) {
    match value {
        Value::Object(members) => {
            if let Some(reference) = value["media_ref"].as_str() {
                found.insert(reference.to_owned(), value["bytes"].as_u64().unwrap());
            }
            members.values().for_each(|value| named(value, found));
        }
        Value::Array(items) => items.iter().for_each(|value| named(value, found)),
        _ => {}
    }
}

/// `entries` as a package after message 1, and what an import knows about it.
fn write(entries: &[Entry]) -> (tempfile::TempDir, Package) {
    let last = entries.last().unwrap();
    let mut shown = std::collections::BTreeMap::new();
    for entry in entries {
        named(&serde_json::to_value(entry).unwrap(), &mut shown);
    }
    let header = Header::new(
        "pkg_sample".into(),
        PackageSource::new(
            "any-runner".into(),
            "any-harness".into(),
            "chat".into(),
            Model::new("google".into(), "gemini".into()),
        ),
        Through::new(last.source_mid.clone(), last.source_entry),
        entries.len() as u64,
        MediaTotals::new(shown.len() as u64, shown.values().sum()),
        5,
    )
    .with_sealed(SealedParts::new(parts()));
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for entry in entries {
        encoder.write_entry(entry).unwrap();
    }
    let bytes = encoder.finish().unwrap();
    let root = crate::tests::module_data_dir();
    let folder = root.path().join("package");
    crate::private_fs::create_dir(&folder).unwrap();
    let store = |path: PathBuf, bytes: &[u8]| {
        crate::private_fs::create_file(&path)
            .unwrap()
            .write_all(bytes)
            .unwrap();
    };
    if !shown.is_empty() {
        crate::private_fs::create_dir(&folder.join("media")).unwrap();
        store(folder.join("media").join(sha256_hex(PHOTO)), PHOTO);
    }
    let file = folder.join("package.jsonl");
    store(file.clone(), &bytes);
    let package = Package {
        folder,
        file,
        sha256: sha256_hex(&bytes),
        id: "pkg_sample".into(),
        session_ref: "chat".into(),
        through: FreezeThrough::new(last.source_mid.clone(), last.source_entry),
        parts: parts(),
        cut: 0,
    };
    (root, package)
}

fn read(package: &Package) -> Result<Vec<Message>, Refusal> {
    let (mut reader, _) = Reader::open(package)?;
    let mut all = Vec::new();
    loop {
        let page = reader.page()?;
        if page.is_empty() {
            return Ok(all);
        }
        assert!(page.len() <= SOURCE_PAGE);
        all.extend(page);
    }
}

fn opus() -> Model {
    Model::new("anthropic".into(), "claude-opus-5".into())
}

/// The rows of `entries` for a destination on `target`, as `[source, role, blocks, from, cuts]`.
fn rows(entries: &[Entry], target: Model) -> Vec<Value> {
    let (_root, package) = write(entries);
    let messages = read(&package).unwrap();
    let spool = Spool::memory();
    let mut rows = Rows::new(Mapping::new(MERGE_LIMIT).apart(), target, 0);
    let mut found = Vec::new();
    for message in &messages {
        found.extend(rows.push(message, &spool).unwrap());
    }
    found.extend(rows.finish());
    let entries = found.into_iter().filter_map(|row| match row {
        Row::Entry(entry) => Some(entry),
        _ => None,
    });
    entries
        .map(|entry: mapping::Entry| {
            let from: Vec<_> = entry
                .from
                .iter()
                .map(|from| {
                    let parts: Vec<_> = from.parts.iter().map(|part| &part.part).collect();
                    json!([
                        from.source.ordinal,
                        [from.blocks.start, from.blocks.end],
                        parts
                    ])
                })
                .collect();
            let source = entry.source.map(|source| source.mid);
            let cuts: Vec<_> = entry
                .cuts
                .iter()
                .map(|cut| json!([cut.call_id, cut.block, cut.cut]))
                .collect();
            json!([source, entry.role.as_str(), entry.blocks, from, cuts])
        })
        .collect()
}

fn output(row: &Value, block: usize) -> (&str, &str) {
    let block = &row[2][block];
    (
        block["tool_use_id"].as_str().unwrap(),
        block["content"][0]["text"].as_str().unwrap(),
    )
}

/// Each result follows the reply that asked for it, also when the chat uses a call id again and
/// when the results of one reply are stored in the other order.
#[test]
fn a_result_goes_to_its_own_call_when_an_id_repeats() {
    let chat = [
        reply(
            2,
            json!([
                called("a", "again", "first", Some((4, 0))),
                called("b", "other", "second", Some((3, 0)))
            ]),
        ),
        results(3),
        results(4),
        reply(5, json!([called("a", "again", "third", Some((6, 0)))])),
        results(6),
        text(7, "assistant", "Done."),
    ];
    let rows = rows(&chat, opus());
    assert_eq!(rows.len(), 5, "{rows:#?}");
    assert_eq!(output(&rows[1], 0), ("other", "second"));
    assert_eq!(output(&rows[1], 1), ("again", "first"));
    assert_eq!(rows[1][3], json!([[3, [0, 1], []], [4, [1, 2], []]]));
    assert_eq!(output(&rows[3], 0), ("again", "third"));
    assert_eq!(rows[3][3], json!([[6, [0, 1], []]]));
}

/// Results stay in storage order, with the id and counts of the call they answer.
#[test]
fn two_calls_of_a_reply_with_one_id_keep_their_results() {
    let first = called("a", "same", "first", Some((3, 1)));
    let mut second = called("b", "same", "second", Some((3, 0)));
    second["cut"] = json!({"lines_omitted":1,"bytes_omitted":2});
    let chat = [
        reply(2, json!([first, second])),
        results(3),
        text(4, "assistant", "Done."),
    ];
    let rows = rows(&chat, opus());
    let second = "call_d729683f3b629a95024d879e";
    assert_eq!(rows[0][2][0]["id"], "same");
    assert_eq!(rows[0][2][1]["id"], second);
    assert_eq!(output(&rows[1], 0), (second, "second"));
    assert_eq!(output(&rows[1], 1), ("same", "first"));
    assert_eq!(
        rows[1][4],
        json!([[second,0,{"lines_omitted":1,"bytes_omitted":2}]])
    );
}

#[test]
fn three_calls_share_an_id_only_within_their_reply() {
    let chat = [
        reply(
            2,
            json!([
                called("a", "same", "first", None),
                called("b", "same", "second", None),
                called("c", "same", "third", None),
            ]),
        ),
        reply(3, json!([called("a", "same", "later", None)])),
    ];
    let translated = rows(&chat, opus());
    assert_eq!(translated, rows(&chat, opus()));
    let ids = [
        "same",
        "call_d729683f3b629a95024d879e",
        "call_cf88a243ac6c82b4f3994a32",
    ];
    for (at, (id, words)) in ids
        .into_iter()
        .zip(["first", "second", "third"])
        .enumerate()
    {
        assert_eq!(translated[0][2][at]["id"], id);
        assert_eq!(output(&translated[1], at), (id, words));
    }
    assert_eq!(translated[2][2][0]["id"], "same");
    assert_eq!(output(&translated[3], 0), ("same", "later"));
}

#[test]
fn a_notice_stays_with_its_result_when_both_calls_report_the_delivery() {
    let delivery =
        json!([{"send_id":"note","sender":"module","text":"Look again.","text_bytes":11}]);
    let mut first = called("a", "same", "first", None);
    let mut second = called("b", "same", "second", None);
    first["delivered"] = delivery.clone();
    second["delivered"] = delivery;
    let mut reply = reply(2, json!([first, second]));
    reply.facts = Some(
        serde_json::from_value(json!({"notices":[{
            "part":1,"call_key":"m2/same","send_id":"note","sender":"module",
            "text":"Look again.","delivered_as":"tool_result"
        }]}))
        .unwrap(),
    );
    let translated = rows(&[reply], opus());
    assert_eq!(output(&translated[1], 0), ("same", "first"));
    assert_eq!(
        output(&translated[1], 1),
        ("call_d729683f3b629a95024d879e", "second\n\nLook again.")
    );
}

#[test]
fn distinct_ids_leave_the_translated_rows_byte_identical() {
    let chat = [reply(
        2,
        json!([
            called("a", "original_a", "first", None),
            called("b", "original_b", "second", None),
        ]),
    )];
    let expected = json!([
        ["m2","assistant",[
            {"type":"tool_use","id":"original_a","name":"mcp__thalamus__read","input":{"path":"a"}},
            {"type":"tool_use","id":"original_b","name":"mcp__thalamus__read","input":{"path":"b"}}
        ],[[2,[0,2],["a","b"]]],[]],
        [null,"user",[
            {"type":"tool_result","tool_use_id":"original_a","content":[{"type":"text","text":"first"}]},
            {"type":"tool_result","tool_use_id":"original_b","content":[{"type":"text","text":"second"}]}
        ],[[2,[0,2],[]]],[]]
    ]);
    assert_eq!(
        serde_json::to_vec(&rows(&chat, opus())).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
}

/// The results stand right after their reply, also when somebody wrote between them. The
/// message that stores the later one then has no row of its own to be named in.
#[test]
fn a_prompt_between_two_results_doesnt_part_them_from_their_calls() {
    let chat = [
        reply(
            2,
            json!([
                called("a", "one", "first", Some((3, 0))),
                called("b", "two", "second", Some((5, 0)))
            ]),
        ),
        results(3),
        text(4, "user", "Wait."),
        results(5),
        text(6, "assistant", "Done."),
    ];
    let rows = rows(&chat, opus());
    assert_eq!(rows.len(), 4, "{rows:#?}");
    assert_eq!(output(&rows[1], 1), ("two", "second"));
    assert_eq!(rows[1][3], json!([[3, [0, 1], []]]));
    assert_eq!(rows[2][3], json!([[4, [0, 1], ["0"]]]));
}

/// Google's signed reasoning, that of another Anthropic model, and what nobody signed stay
/// behind. None of it becomes a text.
#[test]
fn reasoning_goes_only_to_the_model_that_signed_it() {
    let signed = |id: &str, provider: &str, model: &str| {
        json!({"id":id,"kind":"reasoning","seal":"signed","text":format!("thought {id}"),
            "text_bytes":9,"signature":{"provider":provider,"model":model,
                "data":STANDARD.encode(format!("signature {id}"))}})
    };
    let mut hidden = signed("3", "anthropic", "claude-opus-5");
    hidden.as_object_mut().unwrap().remove("text");
    hidden.as_object_mut().unwrap().remove("text_bytes");
    let mut call = called("5", "c", "found", None);
    call["signature"] = json!({"provider":"google","model":"gemini","data":"Z2VtaW5p"});
    let chat = [reply(
        2,
        json!([
            signed("0", "google", "gemini"),
            signed("1", "anthropic", "claude-opus-5"),
            signed("2", "anthropic", "claude-haiku-5-5"),
            hidden,
            {"id":"4","kind":"reasoning","text":"thought 4","text_bytes":9},
            call,
            {"id":"6","kind":"text","text":"The answer."}
        ]),
    )];
    let there = rows(&chat, opus());
    assert_eq!(
        there[0][2],
        json!([
            {"type":"thinking","thinking":"thought 1","signature":"signature 1"},
            {"type":"redacted_thinking","data":"signature 3"},
            {"type":"tool_use","id":"c","name":"mcp__thalamus__read","input":{"path":"5"}},
            {"type":"text","text":"The answer."}
        ])
    );
    assert_eq!(there[0][3], json!([[2, [0, 4], ["1", "3", "5", "6"]]]));
    for (provider, model) in [("google", "gemini"), ("openai", "claude-opus-5")] {
        let there = rows(&chat, Model::new(provider.into(), model.into()));
        let text = json!(there).to_string();
        assert!(
            !text.contains("thought") && !text.contains("signature"),
            "{text}"
        );
        assert!(!text.contains("Z2VtaW5p"), "{text}");
        assert_eq!(there[0][3], json!([[2, [0, 2], ["5", "6"]]]));
    }
}

/// What a call answered besides plain words: files, a failure, a refusal, no answer at all, and
/// the messages that were delivered with it.
#[test]
fn a_result_keeps_its_files_its_failure_and_what_came_with_it() {
    let file = |id: &str, mime: &str| {
        json!({"kind":"file","id":id,"media_ref":format!("{mime} photo"),"mime":mime,
            "bytes":PHOTO.len(),"sha256":sha256_hex(PHOTO),"name":"dot"})
    };
    let mut with_files = called("a", "files", "two files", None);
    with_files["attachments"] = json!([
        file("1", "image/png"),
        {"kind":"opaque","id":"2","provider_kind":"odd"},
        file("3", "audio/wav"),
    ]);
    with_files["delivered"] = json!([{"sender":"module","text":"by the way","text_bytes":10}]);
    let bare = |id: &str, status: &str| json!({"id":id,"kind":"tool","call_id":id,"name":"read","input":{},"status":status});
    let mut failed = called("b", "failed", "it broke", None);
    failed["status"] = json!("error");
    failed["delivered"] = json!([{"sender":"module","text":"by the way","text_bytes":10}]);
    let chat = [reply(
        2,
        json!([
            with_files,
            failed,
            bare("stopped", "error"),
            bare("refused", "denied"),
            bare("open", "running")
        ]),
    )];
    let rows = rows(&chat, opus());
    let photo = json!({"type":"image","source":{"type":"base64","media_type":"image/png",
        "data":STANDARD.encode(PHOTO)}});
    let failure = |id: &str, words: &str| {
        json!({"type":"tool_result","tool_use_id":id,"is_error":true,
            "content":[{"type":"text","text":words}]})
    };
    assert_eq!(
        rows[1][2],
        json!([
            {"type":"tool_result","tool_use_id":"files","content":[
                {"type":"text","text":"two files"}, photo,
                {"type":"text","text":"[file not carried: dot (audio/wav)]\n\nby the way"}]},
            failure("failed", "it broke\n\nby the way"),
            failure("stopped", INTERRUPTED),
            failure("refused", DENIED),
        ])
    );
}

/// What the source never sent to a model isn't sent now either.
#[test]
fn an_omitted_part_stays_behind_with_its_result() {
    let mut call = called("1", "gone", "never seen", Some((3, 0)));
    call["omitted"] = json!(true);
    let chat = [
        reply(
            2,
            json!([{"id":"0","kind":"text","text":"never sent","omitted":true}, call]),
        ),
        results(3),
        text(4, "user", "Go on."),
        text(5, "assistant", "Done."),
    ];
    let rows = rows(&chat, opus());
    assert_eq!(rows.len(), 2, "{rows:#?}");
    assert!(!json!(rows).to_string().contains("never"));
}

fn refused(package: &Package) -> Value {
    let refusal = read(package).unwrap_err();
    assert_eq!(refusal.code, "harness_move_package_invalid");
    refusal.detail.unwrap()["reason"].clone()
}

/// A package is read only when it is byte for byte the exported one, and the one of this move.
#[test]
fn a_package_that_isnt_this_moves_own_is_refused() {
    let photo = json!({"id":"1","kind":"file","media_ref":"photo","mime":"image/png",
        "bytes":PHOTO.len(),"sha256":sha256_hex(PHOTO)});
    let chat = [
        entry(json!({"source_entry":2,"source_mid":"m2","role":"user","parts":[photo]})),
        text(3, "assistant", "A dot."),
        text(4, "assistant", "Said later."),
    ];
    let (_root, package) = write(&chat);
    assert_eq!(read(&package).unwrap().len(), 3);

    let other = |change: &dyn Fn(&mut Package)| {
        let mut other = package.clone();
        change(&mut other);
        refused(&other)
    };
    assert_eq!(other(&|p| p.sha256 = "0".repeat(64)), "digest_mismatch");
    // The freeze named message 3 as the newest one, so nothing after it may be read.
    let earlier = |p: &mut Package| p.through = FreezeThrough::new("m3", 3);
    assert_eq!(other(&earlier), "header_mismatch");
    let another = |p: &mut Package| p.session_ref = "another chat".into();
    assert_eq!(other(&another), "header_mismatch");
    assert_eq!(other(&|p| p.parts.clear()), "header_mismatch");
    assert_eq!(other(&|p| p.id.push('2')), "header_mismatch");

    let medium = package.folder.join("media").join(sha256_hex(PHOTO));
    let mut changed = PHOTO.to_vec();
    changed[0] ^= 1;
    std::fs::write(&medium, changed).unwrap();
    assert_eq!(refused(&package), "media_mismatch");
    std::fs::remove_file(&medium).unwrap();
    assert_eq!(refused(&package), "media_mismatch");

    let stored = std::fs::read_to_string(&package.file).unwrap();
    std::fs::write(&package.file, stored.replace("A dot.", "A cat.")).unwrap();
    assert_eq!(refused(&package), "digest_mismatch");
}

#[test]
fn a_package_that_cannot_be_opened_can_be_read_again() {
    let (_root, package) = write(&[text(2, "assistant", "A dot.")]);
    let parked = package.file.with_extension("parked");
    std::fs::rename(&package.file, &parked).unwrap();
    assert_eq!(read(&package).unwrap_err().code, "unavailable");
    std::fs::rename(parked, &package.file).unwrap();
    assert_eq!(read(&package).unwrap().len(), 1);
}

/// A package whose header names an earlier newest message than it holds contradicts itself,
/// even with the digest that was recorded for it.
#[test]
fn a_package_that_goes_on_past_its_newest_message_is_refused() {
    let chat = [
        text(2, "user", "A question"),
        text(3, "assistant", "An answer"),
        text(4, "user", "One more"),
    ];
    let (_root, mut package) = write(&chat);
    let stored = std::fs::read_to_string(&package.file).unwrap();
    let shorter = stored.replace(
        r#""through":{"mid":"m4","source_entry":4}"#,
        r#""through":{"mid":"m3","source_entry":3}"#,
    );
    assert_ne!(shorter, stored);
    std::fs::write(&package.file, &shorter).unwrap();
    package.sha256 = sha256_hex(shorter.as_bytes());
    package.through = FreezeThrough::new("m3", 3);
    assert_eq!(refused(&package), "entry_beyond_through");
}

/// However long the package is, a page holds a bounded number of messages.
#[test]
fn a_long_package_is_read_in_pages() {
    let chat: Vec<_> = (2..500)
        .map(|at| text(at, ["user", "assistant"][at as usize % 2], "words"))
        .collect();
    let (_root, package) = write(&chat);
    assert_eq!(read(&package).unwrap().len(), chat.len());
}
