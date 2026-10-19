use std::path::Path;

use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};

use super::*;

fn descriptor(dir: &Path) -> StorageDescriptor {
    StorageDescriptor {
        module_id: "runner-core-tests".into(),
        storage_namespace: "runner-core-tests".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: dir.join("store.db").to_string_lossy().into_owned(),
        },
    }
}

/// Open the ledger on the store in `dir`. Dropping it releases the store's lease, so
/// opening again is what a restarted runner does.
fn open(dir: &Path) -> TagLedger {
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor(dir)).unwrap());
    crate::test_support::ledger(store).unwrap()
}

fn kind(kind: &str) -> PartKind {
    PartKind::new(kind).unwrap()
}

/// A text part whose digest is its text's.
struct Part {
    mid: &'static str,
    part: u32,
    kind: PartKind,
    digest: String,
    content: &'static str,
}

impl Part {
    fn text(mid: &'static str, part: u32, content: &'static str) -> Self {
        Self {
            mid,
            part,
            kind: kind(PartKind::TEXT),
            digest: part_digest(content),
            content,
        }
    }

    fn new_part(&self) -> NewPart<'_> {
        NewPart {
            mid: self.mid,
            part: self.part,
            kind: &self.kind,
            digest: &self.digest,
            content: self.content,
        }
    }
}

fn assign(ledger: &TagLedger, session: &str, part: &Part) -> Result<Tag, TagError> {
    ledger.assign(session, "lineage-1", part.new_part())
}

fn number(tag: Tag) -> u64 {
    tag.number()
}

#[test]
fn assign_is_idempotent_for_the_same_digest() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    let first = Part::text("m1", 0, "hello");
    let tag = assign(&ledger, "s", &first).unwrap();
    assert_eq!(number(tag), 1);
    for _ in 0..3 {
        assert_eq!(assign(&ledger, "s", &first).unwrap(), tag);
    }
    assert_eq!(ledger.high_water("s").unwrap(), 1);
    let next = assign(&ledger, "s", &Part::text("m1", 1, "world")).unwrap();
    assert_eq!(number(next), 2);
}

#[test]
fn changed_digest_is_refused_not_retagged() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    let original = Part::text("m1", 0, "same text");
    let tag = assign(&ledger, "s", &original).unwrap();
    // The digest covers more than the text (tool arguments, say), so the same text
    // can come back under a different digest. That is a changed part.
    let mut changed = Part::text("m1", 0, "same text");
    changed.digest = "a-different-digest".into();
    match assign(&ledger, "s", &changed) {
        Err(TagError::DigestChanged {
            tag: refused_tag,
            recorded,
            offered,
            ..
        }) => {
            assert_eq!(refused_tag, tag);
            assert_eq!(recorded, original.digest);
            assert_eq!(offered, "a-different-digest");
        }
        other => panic!("changed digest was not refused: {other:?}"),
    }
    let edited = Part::text("m1", 0, "edited text");
    assert!(matches!(
        assign(&ledger, "s", &edited),
        Err(TagError::DigestChanged { .. })
    ));
    let resolved = ledger.resolve("s", tag, None).unwrap();
    assert_eq!(resolved.text, "same text");
    assert_eq!(resolved.row.digest, original.digest);
    assert_eq!(ledger.high_water("s").unwrap(), 1);
}

#[test]
fn changed_kind_content_or_lineage_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    let original = Part::text("m1", 0, "text");
    assign(&ledger, "s", &original).unwrap();

    let mut other_kind = Part::text("m1", 0, "text");
    other_kind.kind = kind(PartKind::REASONING);
    assert!(matches!(
        assign(&ledger, "s", &other_kind),
        Err(TagError::KindChanged { .. })
    ));

    let mut other_content = Part::text("m1", 0, "other");
    other_content.digest = original.digest.clone();
    assert!(matches!(
        assign(&ledger, "s", &other_content),
        Err(TagError::ContentChanged { .. })
    ));

    // Lineage is per message: a new part of the same message cannot claim another one.
    assert!(matches!(
        ledger.assign("s", "lineage-2", Part::text("m1", 1, "more").new_part()),
        Err(TagError::LineageChanged { .. })
    ));
    assert_eq!(ledger.high_water("s").unwrap(), 1);
    assert_eq!(ledger.message_rows("s", "m1").unwrap().len(), 1);
}

#[test]
fn empty_ids_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    let part = Part::text("m1", 0, "text");
    assert!(matches!(
        ledger.assign("", "l", part.new_part()),
        Err(TagError::EmptyField { field: "session" })
    ));
    assert!(matches!(
        ledger.assign("s", "", part.new_part()),
        Err(TagError::EmptyField { field: "lineage" })
    ));
    let no_mid = Part::text("", 0, "text");
    assert!(matches!(
        assign(&ledger, "s", &no_mid),
        Err(TagError::EmptyField { field: "mid" })
    ));
    let mut no_digest = Part::text("m1", 0, "text");
    no_digest.digest.clear();
    assert!(matches!(
        assign(&ledger, "s", &no_digest),
        Err(TagError::EmptyField { field: "digest" })
    ));
}

#[test]
fn numbers_are_per_session() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    let a = assign(&ledger, "a", &Part::text("m1", 0, "x")).unwrap();
    let b = assign(&ledger, "b", &Part::text("m1", 0, "x")).unwrap();
    assert_eq!((number(a), number(b)), (1, 1));
    assert_eq!(
        number(assign(&ledger, "a", &Part::text("m2", 0, "y")).unwrap()),
        2
    );
    assert_eq!(ledger.high_water("b").unwrap(), 1);
    assert_eq!(ledger.high_water("unseen").unwrap(), 0);
}

#[test]
fn numbers_stay_monotonic_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let first = Part::text("m1", 0, "one");
    let second = Part::text("m1", 1, "two");
    let tags = {
        let ledger = open(dir.path());
        (
            assign(&ledger, "s", &first).unwrap(),
            assign(&ledger, "s", &second).unwrap(),
        )
    };
    assert_eq!((number(tags.0), number(tags.1)), (1, 2));

    let ledger = open(dir.path());
    assert_eq!(assign(&ledger, "s", &first).unwrap(), tags.0);
    let third = assign(&ledger, "s", &Part::text("m2", 0, "three")).unwrap();
    assert_eq!(number(third), 3, "a number was reused after reopen");
    drop(ledger);

    let ledger = open(dir.path());
    let fourth = assign(&ledger, "s", &Part::text("m3", 0, "four")).unwrap();
    assert_eq!(number(fourth), 4, "a number was reused after reopen");
    assert_eq!(ledger.resolve("s", tags.1, None).unwrap().text, "two");
    assert_eq!(ledger.resolve("s", third, None).unwrap().text, "three");
}

#[test]
fn a_new_lineage_continues_the_session_numbering() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    ledger
        .assign("s", "before-reset", Part::text("m1", 0, "x").new_part())
        .unwrap();
    let after = ledger
        .assign("s", "after-reset", Part::text("m2", 0, "y").new_part())
        .unwrap();
    assert_eq!(number(after), 2);
    assert_eq!(
        ledger.resolve("s", after, None).unwrap().lineage,
        "after-reset"
    );
}

#[test]
fn fork_continues_from_parent_high_water() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    let m1 = Part::text("m1", 0, "first");
    let m2a = Part::text("m2", 0, "second a");
    let m2b = Part::text("m2", 1, "second b");
    let m3 = Part::text("m3", 0, "third");
    for part in [&m1, &m2a, &m2b, &m3] {
        assign(&ledger, "parent", part).unwrap();
    }
    assert_eq!(ledger.high_water("parent").unwrap(), 4);

    let outcome = ledger.fork("child", "parent", "m2").unwrap();
    assert_eq!(
        outcome,
        ForkOutcome {
            high_water: 4,
            inherited_parts: 3,
            created: true,
        }
    );
    // Retained parts keep their parent tags; the child can resolve them.
    for (part, tag) in [(&m1, 1), (&m2a, 2), (&m2b, 3)] {
        assert_eq!(number(assign(&ledger, "child", part).unwrap()), tag);
        let resolved = ledger
            .resolve("child", Tag::new(tag).unwrap(), None)
            .unwrap();
        assert_eq!(resolved.text, part.content);
        assert_eq!(resolved.row.digest, part.digest);
    }
    assert!(matches!(
        ledger.resolve("child", Tag::new(4).unwrap(), None),
        Err(TagError::UnknownTag { .. })
    ));
    // The child's next number follows the parent's highest, including the parent's
    // number 4 that the child did not keep.
    let next = assign(&ledger, "child", &Part::text("c1", 0, "child")).unwrap();
    assert_eq!(number(next), 5);
    // A message the child did not keep is new in the child.
    assert_eq!(number(assign(&ledger, "child", &m3).unwrap()), 6);
    assert_eq!(ledger.high_water("parent").unwrap(), 4);

    // A fork of the fork continues from the child.
    let grandchild = ledger.fork("grandchild", "child", "c1").unwrap();
    assert_eq!(grandchild.high_water, 6);
    assert_eq!(grandchild.inherited_parts, 4);
    assert_eq!(
        number(assign(&ledger, "grandchild", &Part::text("g1", 0, "g")).unwrap()),
        7
    );
}

#[test]
fn fork_survives_reopen_and_retries_are_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    {
        let ledger = open(dir.path());
        assign(&ledger, "parent", &Part::text("m1", 0, "a")).unwrap();
        assign(&ledger, "parent", &Part::text("m2", 0, "b")).unwrap();
        ledger.fork("child", "parent", "m1").unwrap();
    }
    let ledger = open(dir.path());
    let retry = ledger.fork("child", "parent", "m1").unwrap();
    assert_eq!(
        retry,
        ForkOutcome {
            high_water: 2,
            inherited_parts: 1,
            created: false,
        }
    );
    let next = assign(&ledger, "child", &Part::text("c1", 0, "c")).unwrap();
    assert_eq!(number(next), 3);
}

#[test]
fn fork_refuses_an_unknown_parent_message_or_an_existing_child() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    assign(&ledger, "parent", &Part::text("m1", 0, "a")).unwrap();
    assign(&ledger, "parent", &Part::text("m2", 0, "b")).unwrap();
    assign(&ledger, "busy", &Part::text("x", 0, "x")).unwrap();
    assert!(matches!(
        ledger.fork("child", "nobody", "m1"),
        Err(TagError::UnknownSession { .. })
    ));
    assert!(matches!(
        ledger.fork("child", "parent", "missing"),
        Err(TagError::UnknownMessage { .. })
    ));
    assert!(matches!(
        ledger.fork("busy", "parent", "m1"),
        Err(TagError::ForkTargetExists { .. })
    ));
    assert!(matches!(
        ledger.fork("parent", "parent", "m1"),
        Err(TagError::ForkIntoSelf { .. })
    ));
    ledger.fork("child", "parent", "m1").unwrap();
    assert!(matches!(
        ledger.fork("child", "parent", "m2"),
        Err(TagError::ForkTargetExists { .. })
    ));
    assert_eq!(ledger.high_water("busy").unwrap(), 1);
}

#[test]
fn resolve_returns_exact_bytes_and_digest() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    // Escapes, CRLF, a BOM-like scalar and astral characters must come back as given.
    let content = "line one\r\n\t\"quoted\" \\ \u{feff}🚀 §3§ not ours";
    let mut part = Part::text("m1", 0, "placeholder");
    part.content = content;
    part.digest = part_digest(content);
    part.kind = kind(PartKind::TOOL_RESULT);
    let tag = assign(&ledger, "s", &part).unwrap();
    let resolved = ledger.resolve("s", tag, None).unwrap();
    assert_eq!(resolved.text.as_bytes(), content.as_bytes());
    assert_eq!(resolved.row.kind, kind(PartKind::TOOL_RESULT));
    assert_eq!(resolved.row.mid, "m1");
    assert_eq!(resolved.row.part, 0);
    assert_eq!(resolved.row.digest, part_digest(content));
    assert_eq!(resolved.row.tag, tag);
    assert_eq!(resolved.len_chars, content.chars().count());
    assert_eq!(resolved.range, None);
    assert!(matches!(
        ledger.resolve("s", Tag::new(2).unwrap(), None),
        Err(TagError::UnknownTag { .. })
    ));
    assert!(matches!(
        ledger.resolve("other-session", tag, None),
        Err(TagError::UnknownTag { .. })
    ));
}

#[test]
fn resolve_with_range_counts_unicode_scalars() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    let tag = assign(&ledger, "s", &Part::text("m1", 0, "日本語 café 🚀!")).unwrap();
    let slice = |range: Range<usize>| ledger.resolve("s", tag, Some(range)).map(|r| r.text);
    assert_eq!(slice(0..3).unwrap(), "日本語");
    assert_eq!(slice(4..8).unwrap(), "café");
    assert_eq!(slice(9..10).unwrap(), "🚀");
    assert_eq!(slice(9..11).unwrap(), "🚀!");
    assert_eq!(slice(0..11).unwrap(), "日本語 café 🚀!");
    assert_eq!(slice(11..11).unwrap(), "");
    assert_eq!(slice(5..5).unwrap(), "");
    let resolved = ledger.resolve("s", tag, Some(4..8)).unwrap();
    assert_eq!(resolved.range, Some(4..8));
    assert_eq!(resolved.len_chars, 11);
    for range in [0..12, 11..12, 12..12, Range { start: 5, end: 4 }, 20..30] {
        match ledger.resolve("s", tag, Some(range.clone())) {
            Err(TagError::RangeOutOfBounds {
                range: refused,
                len_chars: 11,
                ..
            }) => assert_eq!(refused, range),
            other => panic!("{range:?} was not refused: {other:?}"),
        }
    }
}

#[test]
fn rows_keep_kind_and_digest_and_go_on_the_wire_as_part_and_tag() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    let mut call = Part::text("m1", 1, "{\"cmd\":\"ls\"}");
    call.kind = kind(PartKind::TOOL_CALL);
    let text = Part::text("m1", 0, "running ls");
    assign(&ledger, "s", &call).unwrap();
    assign(&ledger, "s", &text).unwrap();
    let rows = ledger.message_rows("s", "m1").unwrap();
    assert_eq!(
        rows,
        [
            TagRow {
                mid: "m1".into(),
                part: 0,
                tag: Tag::new(2).unwrap(),
                kind: kind(PartKind::TEXT),
                digest: part_digest("running ls"),
            },
            TagRow {
                mid: "m1".into(),
                part: 1,
                tag: Tag::new(1).unwrap(),
                kind: kind(PartKind::TOOL_CALL),
                digest: part_digest("{\"cmd\":\"ls\"}"),
            },
        ]
    );
    let wire: Vec<WireTagRow> = rows.iter().map(TagRow::wire).collect();
    let json = serde_json::to_value(&wire).unwrap();
    assert_eq!(
        json,
        serde_json::json!([{"part": 0, "tag": 2}, {"part": 1, "tag": 1}])
    );
    assert_eq!(
        serde_json::from_value::<Vec<WireTagRow>>(json).unwrap(),
        wire
    );
    // The wire row is exactly {part, tag}: anything more is refused, not dropped.
    for extra in [
        serde_json::json!({"part": 1, "tag": 1, "mid": "m1"}),
        serde_json::json!({"part": 1, "tag": 1, "kind": "text"}),
        serde_json::json!({"part": 1, "tag": 1, "digest": "d"}),
        serde_json::json!({"part": 1, "tag": 0}),
        serde_json::json!({"part": 1}),
    ] {
        assert!(
            serde_json::from_value::<WireTagRow>(extra.clone()).is_err(),
            "{extra} was accepted"
        );
    }
    assert!(ledger.message_rows("s", "missing").unwrap().is_empty());
}

#[test]
fn the_ledger_uses_its_own_migration_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor(dir.path())).unwrap());
    crate::test_support::ledger(store.clone()).unwrap();
    // A second attach applies nothing and still opens.
    crate::test_support::ledger(store.clone()).unwrap();
    let outcome = store.migrate(NAMESPACE, MIGRATIONS).unwrap();
    assert_eq!((outcome.applied, outcome.recorded), (0, 1));
    // A store whose runner_tags chain is ahead of this binary is refused.
    store
        .migrate(
            NAMESPACE,
            &[
                MIGRATIONS[0],
                Migration {
                    version: 2,
                    statements: "SELECT 1;",
                },
            ],
        )
        .unwrap();
    assert!(matches!(
        crate::test_support::ledger(store),
        Err(TagError::Store(StoreError::Migration(_)))
    ));
}

#[test]
fn part_digest_is_sha256_hex() {
    assert_eq!(
        part_digest(""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_ne!(part_digest("a"), part_digest("b"));
}

#[test]
fn lineage_reset_keeps_shared_prefix_tags_and_never_reuses_numbers() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    let kept = Part::text("m1", 0, "kept");
    let edited = Part::text("m2", 0, "old text");
    assert_eq!(number(assign(&ledger, "s", &kept).unwrap()), 1);
    assert_eq!(number(assign(&ledger, "s", &edited).unwrap()), 2);
    ledger
        .reset_lineage("s", "lineage-1", "lineage-2", &["m1".to_owned()])
        .unwrap();
    // The byte-identical message keeps its number under the new lineage.
    assert_eq!(
        number(ledger.assign("s", "lineage-2", kept.new_part()).unwrap()),
        1
    );
    // The changed message is a new part and never gets its old number back.
    let changed = Part::text("m2", 0, "new text");
    assert_eq!(
        number(ledger.assign("s", "lineage-2", changed.new_part()).unwrap()),
        3
    );
    assert!(matches!(
        ledger.resolve("s", Tag::new(2).unwrap(), None),
        Err(TagError::UnknownTag { .. })
    ));
}

#[test]
fn raised_floor_and_erasure_keep_numbers_above_everything_handed_out() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = open(dir.path());
    assert_eq!(ledger.raise_floor("fresh", 40).unwrap(), 40);
    assert_eq!(
        number(assign(&ledger, "fresh", &Part::text("m1", 0, "a")).unwrap()),
        41
    );
    // A lower floor never lowers the mark.
    assert_eq!(ledger.raise_floor("fresh", 3).unwrap(), 41);
    ledger.erase_session("fresh").unwrap();
    assert!(ledger.all_message_tags("fresh").unwrap().is_empty());
    assert_eq!(
        number(assign(&ledger, "fresh", &Part::text("m1", 0, "a")).unwrap()),
        42
    );
}
