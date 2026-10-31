//! `media: "descriptors"` reads of the OpenCode runner through the real dispatch path:
//! the accepted and refused media values, what a descriptors page and resolve serve,
//! that both come from the descriptor record stored with each entry (never the entry's
//! body), and that the record is erased with the session.
use super::super::store::entries::take_visits;
use super::compaction_tests::{hosted, Hosted};
use super::*;
use cortexkit_role_llm_runner::{
    content_digest::{content_digest, sha256_hex},
    read::{descriptors::PartDigest, ReadMessage, ReadPage},
};

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8ioAAAAASUVORK5CYII=";

fn parent(h: &Hosted) -> Value {
    h.f.host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone())
}

fn assistant(h: &Hosted, mid: &str, parts: Value) {
    h.f.host.push_raw(
        &json!({"info":{"id":mid,"role":"assistant","parentID":parent(h),
        "finish":"stop","time":{"created":12,"completed":13}},"parts":parts})
        .to_string(),
    );
}

/// A completed tool part as OpenCode 1 stores a tool result with an image attachment.
fn image_tool(call: &str, image: &str) -> Value {
    json!({"id":format!("prt_{call}"),"type":"tool","callID":call,"tool":"conformance_echo",
        "state":{"status":"completed","input":{"call":call},"output":"","title":"",
        "metadata":{},"attachments":[{"id":format!("prt_{call}_a"),"type":"file","mime":"image/png",
        "url":format!("data:image/png;base64,{image}")}],"time":{"start":1,"end":2}}})
}

async fn raw(h: &Hosted, method: &str, params: Value) -> Result<String, Refusal> {
    let body = json!({"method": method, "params": params}).to_string();
    h.f.runner.dispatch(&owner(), body.as_bytes()).await
}

async fn page(h: &Hosted, params: Value) -> Value {
    h.f.call(&owner(), "session.read", params).await.unwrap()
}

fn media_rows(h: &Hosted) -> i64 {
    h.f.store
        .with_conn(|c| {
            c.query_row(
                "SELECT count(*) FROM harness_runner_entry_media WHERE session_ref=?1",
                [h.session_ref()],
                |r| r.get(0),
            )
        })
        .unwrap()
}

/// Every ref anywhere under `value`, in document order.
fn refs(value: &Value, out: &mut Vec<Value>) {
    if value["type"].as_str().is_some_and(|t| t.ends_with("_ref")) {
        out.push(value.clone());
    } else if let Some(map) = value.as_object() {
        map.values().for_each(|v| refs(v, out));
    } else if let Some(items) = value.as_array() {
        items.iter().for_each(|v| refs(v, out));
    }
}

fn keys(message: &Value) -> Vec<String> {
    (0..message["parts"].as_array().unwrap().len())
        .map(|i| i.to_string())
        .collect()
}

#[tokio::test]
async fn media_values_are_accepted_or_refused_by_name_on_read_and_resolve() {
    let h = hosted();
    h.admit().await;
    let default = raw(&h, "session.read", json!({"from_ordinal":0}))
        .await
        .unwrap();
    let inline = raw(
        &h,
        "session.read",
        json!({"from_ordinal":0,"media":"inline"}),
    )
    .await
    .unwrap();
    assert_eq!(
        inline, default,
        "explicit inline must be today's default bytes"
    );
    assert!(
        !default.contains("\"digest\""),
        "inline reads carry no digests"
    );
    for media in [json!("bogus"), json!(null), json!(3)] {
        for (method, params) in [
            ("session.read", json!({"media": media})),
            ("session.resolve", json!({"tag":"§1§","media": media})),
        ] {
            let refusal = h.f.call(&owner(), method, params).await.unwrap_err();
            assert_eq!(refusal.code, errors::INVALID_PARAMS, "{method} {media}");
            assert_eq!(
                refusal.detail.unwrap()["field"],
                "media",
                "{method} {media}"
            );
        }
    }
    // The model view is refused naming `media` before any read work, whatever else
    // the request says; without descriptors it is refused naming `view`, as before.
    let refusal =
        h.f.call(
            &owner(),
            "session.read",
            json!({"view":"model","media":"descriptors"}),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.detail.unwrap()["field"], "media");
    let refusal =
        h.f.call(
            &owner(),
            "session.read",
            json!({"view":"model","media":"inline"}),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.detail.unwrap()["field"], "view");
    let resolved =
        h.f.call(
            &owner(),
            "session.resolve",
            json!({"tag":"§1§","media":"inline"}),
        )
        .await
        .unwrap();
    assert_eq!(resolved["content"], "hello there");
    let resolved =
        h.f.call(
            &owner(),
            "session.resolve",
            json!({"tag":"§1§","media":"descriptors"}),
        )
        .await
        .unwrap();
    assert_eq!(
        resolved["content"], "hello there",
        "small text stays a string"
    );
}

#[tokio::test]
async fn descriptors_pages_describe_media_in_place_with_full_inline_digests() {
    let h = hosted();
    h.admit().await;
    let bytes = thalamus_runner_core::media::base64_bytes(PNG).unwrap();
    assistant(
        &h,
        "msg_image",
        json!([{"id":"prt_t","type":"text","text":"here"}, image_tool("call_img", PNG)]),
    );
    h.f.host.push_raw(
        &json!({"info":{"id":"msg_user_image","role":"user","time":{"created":14}},
            "parts":[{"id":"prt_f","type":"file","mime":"image/png","url":format!("data:image/png;base64,{PNG}")}]})
        .to_string(),
    );
    let inline: ReadPage =
        serde_json::from_value(page(&h, json!({"from_ordinal":0})).await).unwrap();
    let described: ReadPage =
        serde_json::from_value(page(&h, json!({"from_ordinal":0,"media":"descriptors"})).await)
            .unwrap();
    assert_eq!(described.messages.len(), inline.messages.len());
    assert_eq!(described.lineage_id, inline.lineage_id);
    let blocks: ReadPage =
        serde_json::from_value(page(&h, json!({"from_ordinal":0,"media":"blocks"})).await).unwrap();
    for (index, (old, new)) in inline.messages.iter().zip(&described.messages).enumerate() {
        let stored = &blocks.messages[index];
        assert_eq!((new.ordinal, &new.mid), (old.ordinal, &old.mid));
        assert_eq!(new.tags, old.tags, "tag rows match the inline read");
        assert_eq!(new.tool_calls, old.tool_calls);
        assert_eq!(new.run, old.run);
        assert_eq!((&new.role, new.written_at), (&old.role, old.written_at));
        assert!(old.digest.is_none() && old.part_digests.is_none());
        assert_eq!(
            new.digest.as_deref(),
            Some(content_digest(&stored.message).as_str())
        );
        let expected: Vec<PartDigest> = stored.message["parts"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(i, part)| PartDigest::new(i.to_string(), part))
            .collect();
        assert_eq!(new.part_digests.as_ref(), Some(&expected));
        new.check_descriptors(&keys(&stored.message)).unwrap();
    }
    let tool = &described.messages[2].message["parts"][1];
    assert_eq!(tool["callID"], "call_img");
    assert_eq!(tool["tool"], "conformance_echo");
    let image = &tool["state"]["attachments"][0]["url"];
    assert_eq!(image["type"], "media_ref");
    assert!(image.get("part").is_none(), "nested media has no part key");
    assert_eq!(image["sha256"], sha256_hex(&bytes));
    assert_eq!(image["byte_size"], bytes.len());
    // A file part keeps its id beside the reference that replaced its data URL.
    let file = &described.messages[3].message["parts"][0];
    assert_eq!(file["id"], "prt_f");
    assert_eq!(file["url"]["type"], "media_ref");
    assert!(file["url"].get("part").is_none());
    // Text and inline-sized payloads are unchanged.
    assert_eq!(described.messages[0].message, inline.messages[0].message);
}

#[tokio::test]
async fn blocks_pages_reuse_stored_digests_and_backfill_legacy_entries() {
    let h = hosted();
    h.admit().await;
    assistant(&h, "msg_image", json!([image_tool("call_img", PNG)]));
    let described: ReadPage =
        serde_json::from_value(page(&h, json!({"from_ordinal":0,"media":"descriptors"})).await)
            .unwrap();
    let records = media_rows(&h);
    assert!(records > 0);
    for legacy in [false, true] {
        if legacy {
            h.f.store
                .with_conn(|c| c.execute("DELETE FROM harness_runner_entry_media", []))
                .unwrap();
        }
        let blocks: ReadPage =
            serde_json::from_value(page(&h, json!({"from_ordinal":0,"media":"blocks"})).await)
                .unwrap();
        assert_eq!(blocks.messages.len(), described.messages.len());
        for (block, descriptor) in blocks.messages.iter().zip(&described.messages) {
            // Blocks mode exposes digests of the stored message and its parts;
            // unlike descriptors, it leaves the stored parts in place.
            assert_eq!(
                block.digest.as_deref(),
                Some(content_digest(&block.message).as_str())
            );
            assert_eq!(block.digest, descriptor.digest);
            assert_eq!(block.part_digests, descriptor.part_digests);
        }
        assert_eq!(
            media_rows(&h),
            records,
            "legacy digests are stored for reuse"
        );
    }
}

/// On a session whose plan renders tags, a descriptors page numbers exactly the parts
/// the inline page numbers, with the same computed numbers: text, a tool's result text
/// and an image-only result all count. The model's text, written by a run that rendered
/// tags, is served cleaned of the notation it wrote in both modes, and the descriptors
/// digest is of that cleaned message.
#[tokio::test]
async fn descriptors_and_inline_pages_carry_the_same_computed_numbers() {
    let h = hosted();
    let mut hello = send("hello", "first");
    hello["plan"] = super::compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", hello).await.unwrap();
    h.f.host
        .answer(&h.f.host.only(), "§7§ general kenobi", Some("call_1"));
    assistant(
        &h,
        "msg_image",
        json!([image_tool("call_img", PNG), {"id":"prt_t","type":"text","text":"after"}]),
    );
    let inline: ReadPage =
        serde_json::from_value(page(&h, json!({"from_ordinal":0})).await).unwrap();
    let described: ReadPage =
        serde_json::from_value(page(&h, json!({"from_ordinal":0,"media":"descriptors"})).await)
            .unwrap();
    assert_eq!(described.lineage_id, inline.lineage_id);
    let rows = |page: &ReadPage| {
        page.messages
            .iter()
            .map(|m| (m.mid.clone(), m.tags.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        rows(&described),
        rows(&inline),
        "tag rows differ by read mode"
    );
    let shown: Vec<String> = inline
        .messages
        .iter()
        .flat_map(|m| m.tags.iter().filter_map(|t| t.tag.clone()))
        .collect();
    assert_eq!(shown, ["§1§", "§2§", "§3§", "§4§", "§5§"]);
    let answer = inline
        .messages
        .iter()
        .position(|m| {
            m.message["parts"][0]["text"].is_string() && m.role.as_deref() == Some("assistant")
        })
        .unwrap();
    assert_eq!(
        inline.messages[answer].message["parts"][0]["text"],
        "general kenobi"
    );
    assert_eq!(
        described.messages[answer].message["parts"][0]["text"], "general kenobi",
        "a descriptors page serves the model's text uncleaned"
    );
    let blocks: ReadPage =
        serde_json::from_value(page(&h, json!({"from_ordinal":0,"media":"blocks"})).await).unwrap();
    for (old, new) in blocks.messages.iter().zip(&described.messages) {
        assert_eq!(
            new.digest.as_deref(),
            Some(content_digest(&old.message).as_str())
        );
    }
}

#[tokio::test]
async fn descriptor_selection_is_independent_of_page_position_and_byte_cap() {
    let h = hosted();
    h.admit().await;
    let texts: Vec<String> = (0..20)
        .map(|i| format!("{i:02}{}", "m".repeat(250 * 1024 - 2)))
        .collect();
    assistant(
        &h,
        "msg_multi",
        json!([{"id":"prt_m","type":"tool","callID":"call_multi","tool":"aft","state":{"status":"completed",
            "input":{},"output":"","title":"","metadata":{"aft":texts},"time":{"start":1,"end":2}}}]),
    );
    // Paged as a provider pages: the described message is over the default byte cap,
    // so it is served alone on its own page.
    let mut all = Vec::new();
    let mut from = 0;
    loop {
        let next: ReadPage = serde_json::from_value(
            page(&h, json!({"from_ordinal":from,"media":"descriptors"})).await,
        )
        .unwrap();
        all.extend(next.messages);
        match next.next_from_ordinal {
            Some(next) => from = next,
            None => break,
        }
    }
    assert_eq!(all.len(), 3);
    let mut found = Vec::new();
    for message in &all {
        refs(&message.message, &mut found);
    }
    assert_eq!(found.iter().filter(|r| r["type"] == "text_ref").count(), 8);
    let mut again: Vec<ReadMessage> = Vec::new();
    for message in &all {
        let one: ReadPage = serde_json::from_value(
            page(
                &h,
                json!({"media":"descriptors","from_ordinal":message.ordinal,"limit":1,"max_bytes":1024}),
            )
            .await,
        )
        .unwrap();
        again.extend(one.messages);
    }
    assert_eq!(again, all);
}

#[tokio::test]
async fn a_descriptors_page_of_a_long_image_session_reads_no_entry_body() {
    const IMAGES: usize = 40;
    let h = hosted();
    h.admit().await;
    // Each image is a distinct 512 KiB payload, so nothing could be shared or cached.
    let mut digests = Vec::new();
    for n in 0..IMAGES {
        let mut bytes = thalamus_runner_core::media::base64_bytes(PNG).unwrap();
        bytes.resize(512 * 1024, n as u8);
        digests.push(sha256_hex(&bytes));
        let encoded = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &bytes);
        assistant(
            &h,
            &format!("msg_img_{n:02}"),
            json!([image_tool(&format!("call_{n:02}"), &encoded)]),
        );
    }
    let key = h.session_ref();
    // Observation still reads the whole lineage on every dispatch; its own reads are
    // measured first so the page's are what it adds on top.
    h.f.observe(&key).await;
    take_visits();
    h.f.observe(&key).await;
    let observe = take_visits();
    let described = page(
        &h,
        json!({"from_ordinal":2,"limit":IMAGES,"media":"descriptors"}),
    )
    .await;
    let visits = take_visits();
    let messages = described["messages"].as_array().unwrap();
    assert_eq!(messages.len(), IMAGES);
    for (n, message) in messages.iter().enumerate() {
        let image = &message["message"]["parts"][0]["state"]["attachments"][0]["url"];
        assert_eq!(image["type"], "media_ref");
        assert_eq!(image["sha256"], digests[n], "image {n}");
        assert_eq!(image["byte_size"], 512 * 1024);
    }
    // The runner keeps no described copy: each served entry's message is read once
    // (from the harness's store, or the runner's own copy while it holds one) and its
    // stored references are applied. No other entry is read.
    assert_eq!(
        visits.body_rows,
        observe.body_rows + IMAGES,
        "a descriptors page read entries it doesn't serve"
    );
    assert_eq!(
        visits.media_rows, IMAGES,
        "one descriptor record per served entry"
    );
    // Each record holds digests and references: a few hundred bytes per image entry,
    // never the half-megabyte payload it describes.
    assert!(
        visits.media_bytes < IMAGES * 4096,
        "descriptor records carried payload bytes: {visits:?}"
    );
    assert_eq!(visits.written_rows, 0);
}

#[tokio::test]
async fn an_entry_stored_without_a_record_gets_one_computed_once_from_its_body() {
    let h = hosted();
    h.admit().await;
    assistant(&h, "msg_image", json!([image_tool("call_img", PNG)]));
    let first = page(&h, json!({"from_ordinal":0,"media":"descriptors"})).await;
    let stored = media_rows(&h);
    assert!(stored > 0);
    // An entry stored before descriptor records existed has none.
    h.f.store
        .with_conn(|c| c.execute("DELETE FROM harness_runner_entry_media", []))
        .unwrap();
    let key = h.session_ref();
    h.f.observe(&key).await;
    take_visits();
    h.f.observe(&key).await;
    let observe = take_visits();
    let backfilled = page(&h, json!({"from_ordinal":0,"media":"descriptors"})).await;
    let backfill = take_visits();
    assert_eq!(backfilled, first);
    assert_eq!(media_rows(&h), stored, "the computed records are stored");
    assert!(
        backfill.body_rows > observe.body_rows,
        "the backfill read the bodies once"
    );
    // Whether a later read touches the body again is the cost test's to prove.
    let again = page(&h, json!({"from_ordinal":0,"media":"descriptors"})).await;
    assert_eq!(again, first);
    assert_eq!(media_rows(&h), stored);
}

#[tokio::test]
async fn a_large_resolved_text_is_a_text_ref_over_the_requested_range() {
    let h = hosted();
    h.admit().await;
    let text = format!("{}🦀{}", "a".repeat(4095), "z".repeat(300_000));
    assistant(
        &h,
        "msg_long",
        json!([{"id":"prt_long","type":"text","text":text}]),
    );
    let page = page(&h, json!({})).await;
    let tag = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "msg_long")
        .unwrap()["tags"][0]["tag"]
        .as_str()
        .unwrap()
        .to_owned();
    let inline =
        h.f.call(&owner(), "session.resolve", json!({"tag":tag}))
            .await
            .unwrap();
    assert_eq!(inline["content"], text);
    let described =
        h.f.call(
            &owner(),
            "session.resolve",
            json!({"tag":tag,"media":"descriptors"}),
        )
        .await
        .unwrap();
    assert_eq!(described["part"], "0");
    assert_eq!(
        described["content"],
        serde_json::to_value(thalamus_runner_core::media::Reference::text(
            Some("0".into()),
            &text
        ))
        .unwrap()
    );
    assert_eq!(described["content"]["head"], "a".repeat(4095));
    let ranged =
        h.f.call(
            &owner(),
            "session.resolve",
            json!({"tag":tag,"media":"descriptors","range":{"start":0,"end":5}}),
        )
        .await
        .unwrap();
    assert_eq!(
        ranged["content"], "aaaaa",
        "the range is applied before describing"
    );
    assert_eq!(ranged["range"], json!({"start":0,"end":5}));
}
