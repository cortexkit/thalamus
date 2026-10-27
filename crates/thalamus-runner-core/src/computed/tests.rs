use super::*;
use cortexkit_role_llm_runner::tags::PartKind as Kind;

const SESSION: &str = "session";

fn part(mid: &str, key: &str, kind: Kind, rendered_at: u64) -> Counted {
    Counted {
        id: PartRef::new(mid, key),
        digest: format!("{mid}:{key}:{kind:?}"),
        kind,
        rendered_at,
    }
}

fn basis(lineage: &str, checkpoint: u64, cut: Option<&str>) -> Basis {
    Basis::new(
        SESSION,
        lineage,
        AnchorSource::Stored {
            checkpoint,
            cut: cut.map(str::to_owned),
        },
    )
}

fn numbers(numbering: &Numbering, stream: &[Counted]) -> Vec<Option<u64>> {
    stream
        .iter()
        .map(|part| numbering.number_of(&part.id.mid, &part.id.part))
        .collect()
}

/// A send delivered with a tool result is a runner-owned entry stored after the host's
/// rows, but the model reads it inside the tool result that carried it. Its number
/// follows that tool result, and the model's text written after the result follows it.
#[test]
fn computed_tags_follow_render_order_not_storage() {
    let stream = vec![
        part("m0", "0", Kind::UserText, 0),
        part("m1", "0", Kind::AssistantText, 1),
        part("m1", "1", Kind::ToolResultText, 2),
        part("m1", "2", Kind::AssistantText, 3),
        // Stored last, rendered right after the carrier's tool result.
        part("send", "0", Kind::UserText, 2),
    ];
    let numbering = Numbering::compute(basis("l", 0, None), &stream).unwrap();
    assert_eq!(
        numbers(&numbering, &stream),
        [Some(1), Some(2), Some(3), Some(5), Some(4)]
    );
    assert_eq!(numbering.part_of(4), Some(&PartRef::new("send", "0")));
    assert_eq!(numbering.next().unwrap(), 6);

    // Kept warm, the same history arriving one entry at a time gives the same numbers:
    // the delivered send renders inside numbered history, so it forces a recompute.
    let mut tagger = Tagger::new();
    for end in 1..=stream.len() {
        tagger
            .observe(basis("l", 0, None), &stream[..end], true)
            .unwrap();
    }
    assert_eq!(
        numbers(&tagger.head().unwrap(), &stream),
        numbers(&numbering, &stream)
    );
}

#[test]
fn only_counted_parts_get_numbers_from_the_checkpoint() {
    let stream = vec![
        part("m0", "0", Kind::UserText, 0),
        part("m0", "1", Kind::UserAttachment, 1),
        part("m1", "0", Kind::Reasoning, 2),
        part("m1", "1", Kind::AssistantText, 3),
        part("m1", "2", Kind::ToolCall, 4),
        part("m1", "3", Kind::EmptyText, 5),
        part("m2", "0", Kind::ToolResultImageOnly, 6),
        part("m3", "0", Kind::TurnSystem, 7),
    ];
    let numbering = Numbering::compute(basis("l", 40, None), &stream).unwrap();
    assert_eq!(
        numbers(&numbering, &stream),
        [Some(41), None, None, Some(42), None, None, Some(43), None]
    );
    assert_eq!(numbering.highest(), 43);
    assert_eq!(numbering.len(), 3);
}

#[test]
fn computed_revert_recomputes_from_cut() {
    let before = vec![
        part("m0", "0", Kind::UserText, 0),
        part("m1", "0", Kind::AssistantText, 1),
        part("m2", "0", Kind::UserText, 2),
        part("m3", "0", Kind::AssistantText, 3),
    ];
    let mut tagger = Tagger::new();
    tagger.observe(basis("l1", 0, None), &before, true).unwrap();
    assert_eq!(tagger.head().unwrap().next().unwrap(), 5);
    // The host reverted past m2 and the person wrote again: the runner moved the session
    // to a new lineage, and the new message takes the number m2 had, never 5.
    let after = vec![
        before[0].clone(),
        before[1].clone(),
        part("m4", "0", Kind::UserText, 2),
    ];
    assert_eq!(
        tagger.observe(basis("l2", 0, None), &after, true).unwrap(),
        Observed::Recomputed { renumbered: true }
    );
    let head = tagger.head().unwrap();
    assert_eq!(head.number_of("m4", "0"), Some(3));
    assert_eq!(head.next().unwrap(), 4);
    assert_eq!(head.part_of(3), Some(&PartRef::new("m4", "0")));
    assert!(head.part_of(4).is_none());
}

/// While a step's tool calls run, a renumbering waits: the head stays the numbering
/// the model saw. At the next boundary the new numbers take over.
#[test]
fn a_renumbering_found_mid_step_waits_for_the_step_boundary() {
    let shown = vec![
        part("m0", "0", Kind::UserText, 0),
        part("m1", "0", Kind::ToolResultText, 1),
        part("m1", "1", Kind::AssistantText, 2),
    ];
    let mut tagger = Tagger::new();
    tagger.observe(basis("l", 0, None), &shown, true).unwrap();
    let mut held = shown.clone();
    held.push(part("steer", "0", Kind::UserText, 1));
    assert_eq!(
        tagger.observe(basis("l", 0, None), &held, false).unwrap(),
        Observed::Staged
    );
    assert!(tagger.staged());
    let head = tagger.head().unwrap();
    assert_eq!(head.number_of("m1", "1"), Some(3));
    assert_eq!(head.number_of("steer", "0"), None);
    assert_eq!(
        tagger.observe(basis("l", 0, None), &held, true).unwrap(),
        Observed::Recomputed { renumbered: true }
    );
    let head = tagger.head().unwrap();
    assert_eq!(head.number_of("steer", "0"), Some(3));
    assert_eq!(head.number_of("m1", "1"), Some(4));
    assert!(!tagger.staged());
    // An append after every numbered part changes no earlier number, so it never waits.
    held.push(part("m2", "0", Kind::UserText, 9));
    assert_eq!(
        tagger.observe(basis("l", 0, None), &held, false).unwrap(),
        Observed::Extended
    );
}

/// A tiny deterministic generator, so the differential test needs no dependency.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % below
    }
}

const KINDS: [Kind; 6] = [
    Kind::UserText,
    Kind::AssistantText,
    Kind::ToolResultText,
    Kind::Reasoning,
    Kind::ToolCall,
    Kind::ToolResultImageOnly,
];

/// Warm against cold: whatever happens to the history (appends, reverts on a new
/// lineage, parts rendered inside numbered history, a fold moving the cut, a restart
/// that loses the in-memory numbering), the numbering the tagger holds at a boundary
/// equals a fresh computation from the cut over the same parts, and a fold keeps every
/// retained number.
#[test]
fn computed_tail_matches_cold_reopen() {
    let mut random = Lcg(7);
    let mut tagger = Tagger::new();
    let mut stream: Vec<Counted> = Vec::new();
    let mut lineage = 0;
    let mut checkpoint = 0;
    let mut cut: Option<String> = None;
    let mut next_mid = 0;
    let mut next_at = 0;
    let mut operations = std::collections::BTreeMap::new();
    for _ in 0..600 {
        let operation = random.next(10);
        match operation {
            // Append a message of one to three parts after everything rendered.
            0..=4 => {
                let mid = format!("m{next_mid}");
                next_mid += 1;
                for key in 0..=random.next(3) {
                    let kind = KINDS[random.next(KINDS.len() as u64) as usize];
                    stream.push(part(&mid, &key.to_string(), kind, next_at));
                    next_at += 1;
                }
            }
            // Revert: drop some trailing messages; the runner moves to a new lineage.
            5 => {
                let keep = random.next(stream.len() as u64 + 1) as usize;
                let start = cut
                    .as_ref()
                    .and_then(|cut| stream.iter().position(|p| p.id.mid == *cut))
                    .unwrap_or(0);
                stream.truncate(keep.max(start + 1).min(stream.len()));
                lineage += 1;
            }
            // A part rendered inside the numbered history, as a delivered send is.
            6 if !stream.is_empty() => {
                let at = stream[random.next(stream.len() as u64) as usize].rendered_at;
                stream.push(part(&format!("m{next_mid}"), "0", Kind::UserText, at));
                next_mid += 1;
            }
            // A fold moves the cut forward to a later message, keeping its numbers.
            7 if !stream.is_empty() => {
                let head = tagger.head().unwrap();
                let candidate = stream[random.next(stream.len() as u64) as usize]
                    .id
                    .mid
                    .clone();
                let start = head.start;
                let at = stream.iter().position(|p| p.id.mid == candidate).unwrap();
                let first_rendered = stream[at..].iter().map(|p| p.rendered_at).min();
                // A runner folds only where everything stored before the cut also
                // renders before it, which is what keeps the retained numbers.
                let clean = stream[..at]
                    .iter()
                    .all(|p| Some(p.rendered_at) < first_rendered);
                if at >= start && clean {
                    let folded = head.checkpoint_at(&stream, &candidate).unwrap();
                    let after = Numbering::compute(
                        basis(&lineage.to_string(), folded, Some(&candidate)),
                        &stream,
                    )
                    .unwrap();
                    for kept in &stream[at..] {
                        assert_eq!(
                            after.number_of(&kept.id.mid, &kept.id.part),
                            head.number_of(&kept.id.mid, &kept.id.part),
                            "a fold renumbered {kept:?}"
                        );
                    }
                    checkpoint = folded;
                    cut = Some(candidate);
                }
            }
            // A restart: the in-memory numbering is gone.
            8 => tagger = Tagger::new(),
            _ => {}
        }
        *operations.entry(operation).or_insert(0) += 1;
        let current = basis(&lineage.to_string(), checkpoint, cut.as_deref());
        tagger.observe(current.clone(), &stream, true).unwrap();
        let cold = Numbering::compute(current, &stream).unwrap();
        let warm = tagger.head().unwrap();
        assert_eq!(numbers(&warm, &stream), numbers(&cold, &stream));
        assert_eq!(warm.by_number, cold.by_number);
        assert_eq!(warm.next().unwrap(), cold.next().unwrap());
    }
    for operation in 0..=8 {
        assert!(operations.contains_key(&operation), "never ran {operation}");
    }
}

/// The numbering extends only a prefix it can prove unchanged: the last part it
/// numbered must still be in place with the same content. A part that changed in
/// place (here the model's text, now cleaned to nothing) is numbered again from the
/// cut rather than keeping the number its earlier content had.
#[test]
fn a_changed_tail_part_is_numbered_again_not_extended() {
    let before = vec![
        part("m0", "0", Kind::UserText, 0),
        part("m1", "0", Kind::AssistantText, 1),
    ];
    let mut tagger = Tagger::new();
    tagger.observe(basis("l", 0, None), &before, true).unwrap();
    let mut after = before.clone();
    after[1].kind = Kind::EmptyText;
    after[1].digest = "changed".into();
    after.push(part("m2", "0", Kind::UserText, 2));
    tagger.observe(basis("l", 0, None), &after, true).unwrap();
    let cold = Numbering::compute(basis("l", 0, None), &after).unwrap();
    assert_eq!(
        numbers(&tagger.head().unwrap(), &after),
        numbers(&cold, &after)
    );
    assert_eq!(tagger.head().unwrap().number_of("m2", "0"), Some(2));
}

#[test]
fn an_overflowing_checkpoint_is_refused_by_name_not_saturated() {
    let stream = vec![
        part("m0", "0", Kind::UserText, 0),
        part("m1", "0", Kind::UserText, 1),
    ];
    assert!(matches!(
        Numbering::compute(basis("l", u64::MAX - 1, None), &stream),
        Err(TagError::NumberingOverflow {
            checkpoint,
            counted: 2,
            ..
        }) if checkpoint == u64::MAX - 1
    ));
    let full = Numbering::compute(basis("l", u64::MAX - 1, None), &stream[..1]).unwrap();
    assert_eq!(full.number_of("m0", "0"), Some(u64::MAX));
    assert!(matches!(
        full.next(),
        Err(TagError::NumbersExhausted { .. })
    ));
    // Extending a numbering at the top is refused the same way.
    let mut tagger = Tagger::new();
    tagger
        .observe(basis("l", u64::MAX - 1, None), &stream[..1], true)
        .unwrap();
    assert!(matches!(
        tagger.observe(basis("l", u64::MAX - 1, None), &stream, true),
        Err(TagError::NumberingOverflow {
            checkpoint: u64::MAX,
            counted: 1,
            ..
        })
    ));
}

/// The contract's overflow vector: two counted parts from `u64::MAX - 1`, with a part
/// between them that does not count. The second counted part has no number left, so
/// the computation returns `TagError::NumberingOverflow` and no part is given
/// `u64::MAX` twice.
#[test]
fn numbering_past_the_top_is_refused_as_overflow_never_a_repeated_number() {
    let stream = vec![
        part("m0", "0", Kind::UserText, 0),
        part("m0", "1", Kind::Reasoning, 1),
        part("m1", "0", Kind::AssistantText, 2),
    ];
    let refused = Numbering::compute(basis("l", u64::MAX - 1, None), &stream).unwrap_err();
    assert!(
        matches!(
            &refused,
            TagError::NumberingOverflow { session, checkpoint, counted: 2 }
                if session == SESSION && *checkpoint == u64::MAX - 1
        ),
        "{refused:?}"
    );
    assert!(
        refused.to_string().starts_with("numbering_overflow:"),
        "{refused}"
    );
    // One number lower, the same parts end exactly at the top and are numbered.
    let fits = Numbering::compute(basis("l", u64::MAX - 2, None), &stream).unwrap();
    assert_eq!(
        numbers(&fits, &stream),
        [Some(u64::MAX - 1), None, Some(u64::MAX)]
    );
}

#[test]
fn resolve_answers_only_the_current_lineage() {
    let stream = vec![
        part("m0", "0", Kind::UserText, 0),
        part("m1", "0", Kind::AssistantText, 1),
    ];
    let numbering = Numbering::compute(basis("l", 10, None), &stream).unwrap();
    assert_eq!(numbering.resolve(11).unwrap(), &PartRef::new("m0", "0"));
    assert_eq!(numbering.resolve(12).unwrap(), &PartRef::new("m1", "0"));
    for unknown in [0, 10, 13, u64::MAX] {
        assert!(matches!(
            numbering.resolve(unknown),
            Err(TagError::UnknownTag { number, .. }) if number == unknown
        ));
    }
}

#[test]
fn a_cut_missing_from_the_stream_or_a_repeated_part_is_refused() {
    let stream = vec![
        part("m0", "0", Kind::UserText, 0),
        part("m0", "0", Kind::UserText, 1),
    ];
    assert!(matches!(
        Numbering::compute(basis("l", 0, Some("gone")), &stream),
        Err(TagError::CutMissing { .. })
    ));
    assert!(matches!(
        Numbering::compute(basis("l", 0, None), &stream),
        Err(TagError::DuplicatePart { .. })
    ));
}

/// A head anchored by a Setup checkpoint holds no entries until its host reports the
/// history the cut is in. Until then nothing is numbered and nothing is refused; once
/// the history arrives, numbering starts at the cut with the checkpoint, exactly as a
/// fresh computation over the same parts does.
#[test]
fn a_cut_waits_for_an_empty_stream_and_numbers_from_it_once_reported() {
    let anchored = || basis("l", 40, Some("marker"));
    let empty = Numbering::compute(anchored(), &[]).unwrap();
    assert!(empty.is_empty());
    let stream = vec![
        part("marker", "0", Kind::UserText, 0),
        part("summary", "0", Kind::AssistantText, 1),
        part("turn", "0", Kind::UserText, 2),
    ];
    let mut tagger = Tagger::new();
    assert_eq!(
        tagger.observe(anchored(), &[], true).unwrap(),
        Observed::Recomputed { renumbered: false }
    );
    assert!(matches!(
        tagger.observe(anchored(), &stream, true).unwrap(),
        Observed::Recomputed { .. }
    ));
    let head = tagger.head().unwrap();
    let fresh = Numbering::compute(anchored(), &stream).unwrap();
    for (mid, number) in [("marker", 41), ("summary", 42), ("turn", 43)] {
        assert_eq!(head.number_of(mid, "0"), Some(number), "{mid}");
        assert_eq!(fresh.number_of(mid, "0"), Some(number), "{mid}");
    }
}

/// The model's text is cleaned by the contract's rules for a tag-rendering writer, and
/// nothing else is: user text, a tool result's text, an untagged writer's text and a
/// structured-output run's final text are exposed byte for byte, and reasoning and tool
/// calls carry no text at all.
#[test]
fn computed_cleaning_matches_standalone_exclusions() {
    let tagged = writer(true);
    for (written, cleaned) in [
        ("§3§ forged answer", "forged answer"),
        ("§1§ §2§ leading run", "leading run"),
        ("see §12§ above", "see  above"),
        ("§4\">§5§ hybrid", "hybrid"),
        ("broken §7\"> hybrid", "broken  hybrid"),
        ("closed §8, oddly", "closed  oddly"),
        ("stray § sigil", "stray  sigil"),
        ("section §5.1 stays", "section 5.1 stays"),
        ("99 files in 2024", "99 files in 2024"),
        ("§3§", ""),
    ] {
        let classified = classify(Content::AssistantText(written.into()), tagged);
        assert_eq!(classified.exposed.as_deref(), Some(cleaned), "{written:?}");
        let expected = if cleaned.is_empty() {
            Kind::EmptyText
        } else {
            Kind::AssistantText
        };
        assert_eq!(classified.kind, expected, "{written:?}");
        for (content, kind) in [
            (Content::UserText(written.into()), Kind::UserText),
            (
                Content::ToolResultText(written.into()),
                Kind::ToolResultText,
            ),
        ] {
            let kept = classify(content, tagged);
            assert_eq!(kept.exposed.as_deref(), Some(written));
            assert_eq!(kept.kind, kind);
        }
        for raw_writer in [writer(false), TextWriter::StructuredOutputFinal] {
            assert_eq!(
                classify(Content::AssistantText(written.into()), raw_writer)
                    .exposed
                    .as_deref(),
                Some(written)
            );
        }
    }
    for kind in [Kind::Reasoning, Kind::ToolCall] {
        assert_eq!(
            classify(Content::Other(kind), tagged),
            Classified {
                kind,
                exposed: None
            }
        );
    }
    // Rendering strips leading notation only, never bare digits, and rendering what it
    // rendered gives the same bytes.
    assert_eq!(tags::render_counted_text(5, "99 files"), "§5§ 99 files");
    let once = tags::render_counted_text(6, "§2§ text");
    assert_eq!(once, "§6§ text");
    assert_eq!(tags::render_counted_text(6, &once), once);
}
