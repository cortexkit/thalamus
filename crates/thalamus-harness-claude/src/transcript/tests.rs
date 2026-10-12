use super::*;
use serde_json::json;
use std::io::Write;

const STEER: &[u8] = include_bytes!("fixtures/steer-and-next.jsonl");
const MOD_APPEND: &[u8] = include_bytes!("fixtures/mod-append.jsonl");
const MANUAL_CUT: &[u8] = include_bytes!("fixtures/manual-cut.jsonl");

fn id(value: &str) -> Uuid {
    Uuid::parse_str(value).unwrap()
}

fn small_id(number: u128) -> Uuid {
    Uuid::from_u128(number)
}

fn user(number: u128, parent: Option<u128>, text: &str) -> Value {
    json!({"type":"user", "uuid":small_id(number), "parentUuid":parent.map(small_id),
        "message":{"role":"user", "content":text}})
}

fn bytes(rows: &[Value]) -> Vec<u8> {
    rows.iter()
        .flat_map(|row| {
            let mut line = serde_json::to_vec(row).unwrap();
            line.push(b'\n');
            line
        })
        .collect()
}

fn session(rows: &[Value]) -> SessionFile {
    SessionFile::from_bytes(&bytes(rows)).unwrap()
}

fn ids(page: &TranscriptPage) -> Vec<RowId> {
    page.rows.iter().map(|row| row.uuid).collect()
}

#[test]
fn recorded_steer_and_folded_next_land_by_distinct_keys() {
    let file = SessionFile::from_bytes(STEER).unwrap();
    let steer = id("c0c81a9d-3efe-4cf4-a519-13e3e3930e6c");
    let next = id("682db5c7-3325-443e-a05e-91ed0083c95b");
    let attachment = id("17278b12-084e-44e3-adf4-f2cef572c14e");
    assert_eq!(
        file.landing(steer, "STEER_DURING_TOOL"),
        Landing::Landed { row: steer }
    );
    assert_eq!(
        file.landing(next, "NEXT_DURING_TOOL"),
        Landing::Landed { row: attachment }
    );
    assert_eq!(
        file.landing(attachment, "NEXT_DURING_TOOL"),
        Landing::Absent
    );
    assert_eq!(file.landing(next, "NEXT_DURING_TOOL\n"), Landing::Conflict);
    let all = file.page(None, usize::MAX).unwrap();
    assert_eq!(
        all.rows.first().unwrap().uuid,
        id("c6de02e4-edfc-4eac-a26c-eb203b51bd8a")
    );
    assert_eq!(
        all.rows.last().unwrap().uuid,
        id("2c796636-0175-4b25-b324-6b2e46916477")
    );
    assert!(all.rows.iter().any(|row| row.uuid == attachment));
    assert!(all
        .rows
        .windows(2)
        .all(|pair| pair[1].parent_uuid == Some(pair[0].uuid)));
}

#[test]
fn recorded_mod_append_keeps_meta_rows_and_landing_ref() {
    let file = SessionFile::from_bytes(MOD_APPEND).unwrap();
    let appended = id("70c223e2-c174-4d37-a19b-df77f94037d3");
    assert_eq!(
        file.landing(appended, "MOD_STEER_TEXT"),
        Landing::Landed { row: appended }
    );
    let page = file.page(None, usize::MAX).unwrap();
    let row = page.rows.iter().find(|row| row.uuid == appended).unwrap();
    assert!(row.is_meta);
    assert_eq!(row.raw["type"], "user");
    assert!(page
        .rows
        .iter()
        .any(|row| row.raw["message"]["content"] == "MOD_QUEUE_TEXT"));
}

#[test]
fn recorded_manual_cut_starts_at_boundary_but_keeps_old_landing_evidence() {
    let file = SessionFile::from_bytes(MANUAL_CUT).unwrap();
    let page = file.page(None, usize::MAX).unwrap();
    let boundary = &page.rows[0];
    assert_eq!(boundary.uuid, id("1deffc21-927e-4b7d-b900-414ede1b0ced"));
    assert!(boundary.is_compact_boundary());
    assert_eq!(boundary.raw["compactMetadata"]["trigger"], "manual");
    assert_eq!(page.rows[1].raw["message"]["content"], "PROBE_BOUNDARY");
    assert!(!page
        .rows
        .iter()
        .any(|row| row.raw.to_string().contains("CP_ONE first")));
    let first = file
        .rows
        .iter()
        .find(|row| row.delivery_text().as_deref() == Some("CP_ONE first"))
        .unwrap();
    assert_eq!(
        file.landing(first.uuid, "CP_ONE first"),
        Landing::Landed { row: first.uuid }
    );
    assert_eq!(
        file.page(Some(first.uuid), 3),
        Err(PageError::InvalidCursor(first.uuid))
    );
}

#[test]
fn recorded_pages_use_exclusive_row_uuid_cursors() {
    let file = SessionFile::from_bytes(STEER).unwrap();
    let all = file.page(None, usize::MAX).unwrap();
    let mut collected = Vec::new();
    let mut cursor = None;
    loop {
        let page = file.page(cursor, 3).unwrap();
        assert!(!page.rows.is_empty());
        assert!(page.rows.len() <= 3);
        if let Some(next) = page.next {
            assert_eq!(next, page.rows.last().unwrap().uuid);
        }
        collected.extend(ids(&page));
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(collected, ids(&all));
    assert!(file
        .page(Some(*collected.last().unwrap()), 3)
        .unwrap()
        .rows
        .is_empty());
    assert_eq!(file.page(None, 0), Err(PageError::ZeroLimit));
    assert_eq!(
        file.page(Some(small_id(999)), 3),
        Err(PageError::InvalidCursor(small_id(999)))
    );
}

#[test]
fn partial_last_line_is_not_a_row() {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    let first = bytes(&[user(1, None, "first")]);
    let mut last = serde_json::to_vec(&user(2, Some(1), "last")).unwrap();
    file.write_all(&first).unwrap();
    file.write_all(&last).unwrap();
    let before = SessionFile::open(file.path()).unwrap();
    assert_eq!(before.landing(small_id(2), "last"), Landing::Absent);
    assert_eq!(ids(&before.page(None, 10).unwrap()), vec![small_id(1)]);
    file.write_all(b"\n").unwrap();
    let after = SessionFile::open(file.path()).unwrap();
    assert_eq!(
        after.landing(small_id(2), "last"),
        Landing::Landed { row: small_id(2) }
    );
    assert_eq!(before.landing(small_id(2), "last"), Landing::Absent);
    last.truncate(last.len() - 5);
    let mut truncated = first;
    truncated.extend(last);
    assert_eq!(
        ids(&SessionFile::from_bytes(&truncated)
            .unwrap()
            .page(None, 10)
            .unwrap()),
        vec![small_id(1)]
    );
    assert!(SessionFile::from_bytes(b"{\"uuid\":\"")
        .unwrap()
        .page(None, 10)
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn two_matching_rows_conflict() {
    let prompt = user(1, None, "same");
    let queued = json!({"type":"attachment", "uuid":small_id(2), "parentUuid":small_id(1),
        "attachment":{"type":"queued_command", "source_uuid":small_id(1), "prompt":"same"}});
    assert_eq!(
        session(&[prompt.clone(), queued]).landing(small_id(1), "same"),
        Landing::Conflict
    );
    assert_eq!(
        session(&[prompt.clone(), prompt]).landing(small_id(1), "same"),
        Landing::Conflict
    );
}

#[test]
fn landing_requires_byte_identical_text_not_rendered_or_tool_text() {
    let file = session(&[
        json!({"type":"user", "uuid":small_id(1), "message":{"content":[
            {"type":"text", "text":"a\r\n"}, {"type":"text", "text":"é\u{2028}b"}]}}),
        json!({"type":"user", "uuid":small_id(2), "message":{"content":[
            {"type":"tool_result", "content":"a"}]}}),
        json!({"type":"assistant", "uuid":small_id(3), "message":{"content":"a"}}),
        json!({"type":"queue-operation", "commandUuid":small_id(4), "content":"a"}),
        json!({"type":"attachment", "uuid":small_id(5), "attachment":{
            "type":"queued_command", "source_uuid":small_id(6), "prompt":"original"},
            "rendered":[{"content":"rendered"}]}),
    ]);
    assert_eq!(
        file.landing(small_id(1), "a\r\né\u{2028}b"),
        Landing::Landed { row: small_id(1) }
    );
    assert_eq!(
        file.landing(small_id(1), "a\né\u{2028}b"),
        Landing::Conflict
    );
    assert_eq!(file.landing(small_id(2), "a"), Landing::Conflict);
    assert_eq!(file.landing(small_id(3), "a"), Landing::Absent);
    assert_eq!(file.landing(small_id(4), "a"), Landing::Absent);
    assert_eq!(file.landing(small_id(6), "rendered"), Landing::Conflict);
    assert_eq!(
        file.landing(small_id(6), "original"),
        Landing::Landed { row: small_id(5) }
    );
}

#[test]
fn pages_follow_parents_not_disk_order_or_sidechains() {
    let mut side = user(5, Some(2), "side");
    side["isSidechain"] = json!(true);
    let file = session(&[
        user(1, None, "root"),
        user(2, Some(1), "abandoned"),
        user(4, Some(3), "leaf"),
        user(3, Some(1), "active"),
        side,
    ]);
    assert_eq!(
        ids(&file.page(None, 10).unwrap()),
        vec![small_id(1), small_id(3)]
    );
    let file = session(&[
        user(1, None, "root"),
        user(3, Some(1), "active"),
        user(2, Some(1), "abandoned"),
        user(4, Some(3), "leaf"),
    ]);
    assert_eq!(
        ids(&file.page(None, 10).unwrap()),
        vec![small_id(1), small_id(3), small_id(4)]
    );
}

fn boundary(number: u128, metadata: Value) -> Value {
    json!({"type":"system", "subtype":"compact_boundary", "uuid":small_id(number),
        "parentUuid":null, "logicalParentUuid":small_id(3), "compactMetadata":metadata})
}

#[test]
fn compact_preserved_messages_override_segment_and_old_parents() {
    let file = session(&[
        user(1, None, "dropped"),
        user(2, Some(1), "kept first"),
        user(3, Some(2), "dropped middle"),
        user(4, Some(3), "kept last"),
        boundary(
            5,
            json!({"preservedMessages":{"anchorUuid":small_id(6),
            "uuids":[small_id(2), small_id(4)]}, "preservedSegment":{"not":"used"}}),
        ),
        user(6, Some(5), "summary"),
    ]);
    let page = file.page(None, 10).unwrap();
    assert_eq!(
        ids(&page),
        vec![small_id(5), small_id(6), small_id(2), small_id(4)]
    );
    assert_eq!(page.rows[2].parent_uuid, Some(small_id(6)));
    assert_eq!(page.rows[2].raw["parentUuid"], small_id(1).to_string());
    assert_eq!(page.rows[3].parent_uuid, Some(small_id(2)));
    assert_eq!(
        ids(&file.page(Some(small_id(6)), 1).unwrap()),
        vec![small_id(2)]
    );
}

#[test]
fn compact_preserved_segment_splices_head_to_anchor() {
    let file = session(&[
        user(1, None, "dropped"),
        user(2, Some(1), "head"),
        user(3, Some(2), "tail"),
        boundary(
            4,
            json!({"preserved_segment":{"anchor_uuid":small_id(4),
            "head_uuid":small_id(2), "tail_uuid":small_id(3)}}),
        ),
    ]);
    let page = file.page(None, 10).unwrap();
    assert_eq!(ids(&page), vec![small_id(4), small_id(2), small_id(3)]);
    assert_eq!(page.rows[1].parent_uuid, Some(small_id(4)));
}

#[test]
fn compact_relinks_survive_later_append_and_second_cut() {
    let mut rows = vec![
        user(1, None, "dropped"),
        user(2, Some(1), "kept"),
        boundary(
            3,
            json!({"preservedMessages":{"anchorUuid":small_id(3), "uuids":[small_id(2)]}}),
        ),
        user(4, Some(2), "later"),
    ];
    assert_eq!(
        ids(&session(&rows).page(None, 10).unwrap()),
        vec![small_id(3), small_id(2), small_id(4)]
    );
    rows.push(boundary(5, json!({})));
    rows.push(user(6, Some(5), "new summary"));
    assert_eq!(
        ids(&session(&rows).page(None, 10).unwrap()),
        vec![small_id(5), small_id(6)]
    );
}

#[test]
fn broken_chains_and_compaction_fail_closed() {
    assert_eq!(
        session(&[user(1, Some(2), "missing")]).page(None, 10),
        Err(PageError::MissingParent(small_id(2)))
    );
    assert_eq!(
        session(&[user(1, Some(2), "a"), user(2, Some(1), "b")]).page(None, 10),
        Err(PageError::Cycle(small_id(2)))
    );
    assert_eq!(
        session(&[user(1, None, "a"), user(1, None, "b")]).page(None, 10),
        Err(PageError::AmbiguousRow(small_id(1)))
    );
    assert_eq!(
        session(&[boundary(
            1,
            json!({"preservedMessages":{"anchorUuid":small_id(1), "uuids":[small_id(9)]}})
        )])
        .page(None, 10),
        Err(PageError::MissingParent(small_id(9)))
    );
    assert_eq!(
        session(&[boundary(1, json!({"preservedMessages":{}}))]).page(None, 10),
        Err(PageError::InvalidCompaction(small_id(1)))
    );
}

#[test]
fn malformed_complete_lines_are_not_hidden_as_absence() {
    assert!(matches!(
        SessionFile::from_bytes(b"{\n"),
        Err(ReadError::InvalidJson { line: 1, .. })
    ));
    assert!(matches!(
        SessionFile::from_bytes(b"null\n"),
        Err(ReadError::InvalidRow { line: 1 })
    ));
    assert!(matches!(
        SessionFile::from_bytes(b"{\"uuid\":\"bad\"}\n"),
        Err(ReadError::InvalidRow { line: 1 })
    ));
    assert!(matches!(
        SessionFile::from_bytes(&bytes(&[json!({"uuid":small_id(1), "parentUuid":"bad"})])),
        Err(ReadError::InvalidRow { line: 1 })
    ));
    let dir = tempfile::tempdir().unwrap();
    assert!(matches!(
        SessionFile::open(dir.path().join("absent.jsonl")),
        Err(ReadError::Io(_))
    ));
}
