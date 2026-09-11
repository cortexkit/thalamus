//! What a consumer of this ledger is entitled to assume, asserted as effects rather than
//! as return values. Each test below corresponds to a property a draining consumer relies
//! on and could not recover from its own side if this producer got it wrong.

use super::*;
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};

fn store(name: &str) -> Arc<SqliteStore> {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "thalamus-usage-{name}-{}-{unique}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let descriptor = StorageDescriptor {
        module_id: "thalamus".to_string(),
        storage_namespace: "thalamus".to_string(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: dir.join("store.db").to_string_lossy().into_owned(),
        },
    };
    Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap())
}

fn fact(exchange: u64, tokens: MeasuredTokens) -> UsageFact {
    UsageFact {
        exchange_id: exchange,
        occurred_at_ms: Some(1_000),
        emitted_at_ms: 1_100,
        charge_basis: "subscription_included".to_string(),
        model: Some("claude-sonnet-5".to_string()),
        vendor_request_id: Some(format!("req_{exchange}")),
        terminal_status: Some("rewritten".to_string()),
        tokens,
    }
}

/// A quantity the provider did not report must not arrive as a zero. A consumer pricing an
/// unmeasured turn as a free one cannot tell afterwards that it did so.
#[test]
fn an_unreported_quantity_is_absent_while_a_reported_zero_is_present() {
    let shared = store("absent");
    let ledger = UsageFactStore::from_shared(Arc::clone(&shared), 5_000).unwrap();
    ledger
        .record(&fact(
            1,
            MeasuredTokens {
                input: Some(10),
                // Reported as zero by the provider: a measurement, not a silence.
                cache_write_5m: Some(0),
                // Never reported at all.
                cache_write_1h: None,
                ..Default::default()
            },
        ))
        .unwrap();

    let page = ledger.export(None, 10).unwrap();
    let event = &page.events[0];
    let units: Vec<_> = event.measurements.iter().map(|m| m.unit).collect();

    assert!(
        units.contains(&"token_cache_5m"),
        "a quantity the provider reported as zero must travel, or a consumer cannot \
         distinguish a free turn from an unmeasured one: {units:?}"
    );
    assert!(
        !units.contains(&"token_cache_1h"),
        "a quantity the provider never reported must NOT travel: {units:?}"
    );

    let json = serde_json::to_string(event).unwrap();
    assert!(
        !json.contains("null"),
        "an absent field must be omitted rather than nulled, since a null is a value: {json}"
    );
}

/// The output side must be attributed to the terminal event. The provider's first event
/// carries a placeholder there, and a consumer that took output from it would under-report
/// by orders of magnitude with nothing in the data to reveal the error.
#[test]
fn output_and_reasoning_are_attributed_to_the_terminal_event() {
    let shared = store("attribution");
    let ledger = UsageFactStore::from_shared(Arc::clone(&shared), 5_000).unwrap();
    ledger
        .record(&fact(
            1,
            MeasuredTokens {
                input: Some(100),
                output: Some(496),
                reasoning: Some(88),
                ..Default::default()
            },
        ))
        .unwrap();

    let page = ledger.export(None, 10).unwrap();
    for m in &page.events[0].measurements {
        let expected = match m.role {
            "output" | "reasoning" => TERMINAL_EVENT,
            _ => FIRST_EVENT,
        };
        assert_eq!(
            m.kind, expected,
            "{} must be attributed to {expected}, not {}",
            m.role, m.kind
        );
    }
}

/// A backwards clock must not push this process's lineage beneath a cursor already issued.
/// If it did, every later fact would sort below the consumer's position and be skipped
/// forever, while this producer merely looked quiet.
#[test]
fn a_backwards_clock_cannot_lower_the_producer_lineage() {
    let shared = store("floor");
    let first = UsageFactStore::from_shared(Arc::clone(&shared), 9_000).unwrap();
    first.record(&fact(1, MeasuredTokens::default())).unwrap();
    assert_eq!(first.boot_ms(), 9_000);

    // The machine's clock jumps backwards: an NTP correction, a snapshot, a manual set.
    let second = UsageFactStore::from_shared(Arc::clone(&shared), 3_000).unwrap();
    assert!(
        second.boot_ms() > first.boot_ms(),
        "a later process must take a HIGHER lineage than one already recorded, even when \
         the clock reads lower: got {} after {}",
        second.boot_ms(),
        first.boot_ms()
    );

    // The effect that matters: a consumer holding the first process's cursor still sees
    // the second process's facts.
    let caught_up = first.export(None, 10).unwrap().cursor;
    second.record(&fact(2, MeasuredTokens::default())).unwrap();
    let next = second.export(Some(caught_up), 10).unwrap();
    assert_eq!(
        next.events.len(),
        1,
        "facts written after a backwards clock must still sort ABOVE an earlier cursor"
    );
}

/// An empty page must echo the caller's own cursor. A null there is indistinguishable from
/// a reset, and a consumer would restart from the beginning of time.
#[test]
fn an_empty_page_returns_the_cursor_it_was_given() {
    let shared = store("empty");
    let ledger = UsageFactStore::from_shared(Arc::clone(&shared), 5_000).unwrap();
    ledger.record(&fact(1, MeasuredTokens::default())).unwrap();

    let first = ledger.export(None, 10).unwrap();
    let second = ledger.export(Some(first.cursor), 10).unwrap();

    assert!(second.events.is_empty());
    assert_eq!(
        second.cursor, first.cursor,
        "a drained producer must say where it stands, not forget"
    );
    assert!(!second.more);
}

/// `more` must be observed rather than deduced from the page being full, since a full page
/// is equally consistent with there being nothing behind it.
#[test]
fn a_full_page_states_whether_anything_remains() {
    let shared = store("more");
    let ledger = UsageFactStore::from_shared(Arc::clone(&shared), 5_000).unwrap();
    for id in 1..=4 {
        ledger.record(&fact(id, MeasuredTokens::default())).unwrap();
    }

    let full_with_more = ledger.export(None, 2).unwrap();
    assert_eq!(full_with_more.events.len(), 2);
    assert!(full_with_more.more, "two of four remain");

    let full_without_more = ledger.export(Some(full_with_more.cursor), 2).unwrap();
    assert_eq!(full_without_more.events.len(), 2);
    assert!(
        !full_without_more.more,
        "an exactly-full FINAL page must say so, which is what a caller cannot infer from \
         its length"
    );
}

/// Writing the same turn twice must not produce a second fact. A retry after an uncertain
/// outcome is otherwise a double charge.
#[test]
fn recording_the_same_turn_twice_records_one_fact() {
    let shared = store("once");
    let ledger = UsageFactStore::from_shared(Arc::clone(&shared), 5_000).unwrap();
    let f = fact(
        7,
        MeasuredTokens {
            input: Some(5),
            ..Default::default()
        },
    );
    ledger.record(&f).unwrap();
    ledger.record(&f).unwrap();

    let page = ledger.export(None, 10).unwrap();
    assert_eq!(
        page.events.len(),
        1,
        "the same (lineage, exchange) is one fact however many times it is offered"
    );
}

/// The provider reports usage twice and the two disagree about the output side. Reading it
/// from the opening event under-reports by orders of magnitude, uniformly, and nothing in
/// the data reveals the error.
#[test]
fn the_output_side_is_read_from_the_terminal_event_not_the_opening_one() {
    let sse = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-sonnet-5\",",
        "\"usage\":{\"input_tokens\":1200,\"output_tokens\":2}}}\n\n",
        "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":496,",
        "\"output_tokens_details\":{\"thinking_tokens\":88}}}\n\n",
    );
    let (tokens, model) = measure_from_sse(sse).expect("a streamed reply reports usage");

    assert_eq!(tokens.input, Some(1200));
    assert_eq!(
        tokens.output,
        Some(496),
        "output must come from the terminal event; the opening event's 2 is a placeholder"
    );
    assert_eq!(tokens.reasoning, Some(88));
    assert_eq!(model.as_deref(), Some("claude-sonnet-5"));
}

/// A quantity the provider omits must stay omitted through the parser. This is where the
/// absent-is-not-zero rule is easiest to lose, because the obvious parse supplies a default.
#[test]
fn a_quantity_the_provider_omits_survives_as_absent() {
    let sse = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":10,",
        "\"cache_creation\":{\"ephemeral_1h_input_tokens\":7}}}}\n\n",
    );
    let (tokens, _) = measure_from_sse(sse).unwrap();

    assert_eq!(tokens.cache_write_1h, Some(7));
    assert_eq!(
        tokens.cache_write_5m, None,
        "a tier the provider did not mention must not become a measured zero"
    );
    assert_eq!(
        tokens.output, None,
        "a stream with no terminal event has no settled output figure to report"
    );
}

/// The same parse against BYTES THE PROVIDER ACTUALLY SENT, rather than against a fixture
/// written from my reading of the shape. The two events were extracted verbatim from one
/// recorded response; a hand-written approximation cannot catch a field name that is merely
/// what I expected it to be.
///
/// It also carries a case no hand-written fixture had: the provider sends the split cache
/// figures AND the older unsplit total in the same event, so the parser has to choose rather
/// than encounter them separately.
#[test]
fn the_parser_reads_bytes_the_provider_actually_sent() {
    let sse = include_str!("../tests/fixtures/usage_two_events.sse");
    let (tokens, model) = measure_from_sse(sse).expect("a recorded reply reports usage");

    assert!(model.is_some(), "the model is named in the opening event");
    assert!(
        tokens.input.is_some(),
        "the input side settles in the opening event"
    );
    assert!(
        tokens.output.is_some(),
        "the output side settles in the terminal event"
    );
    assert!(
        tokens.cache_write_5m.is_some() && tokens.cache_write_1h.is_some(),
        "both cache lifetimes are reported when the split form is present"
    );
    assert_eq!(
        tokens.cache_write_flat, None,
        "with the split present, the unsplit total is redundant and must not be carried \
         as a third measurement of the same tokens"
    );
}

/// An error response or a non-streaming reply carries no usage, and inventing a fact for it
/// would assert measurements nobody made.
#[test]
fn a_response_without_an_opening_usage_event_yields_no_fact() {
    assert!(measure_from_sse("data: {\"type\":\"error\"}\n\n").is_none());
    assert!(measure_from_sse("").is_none());
}

/// Facts must arrive oldest-first across process lifetimes, so a cursor advances rather
/// than interleaving.
#[test]
fn facts_drain_in_lineage_then_arrival_order() {
    let shared = store("order");
    let early = UsageFactStore::from_shared(Arc::clone(&shared), 1_000).unwrap();
    early.record(&fact(1, MeasuredTokens::default())).unwrap();
    early.record(&fact(2, MeasuredTokens::default())).unwrap();

    let late = UsageFactStore::from_shared(Arc::clone(&shared), 2_000).unwrap();
    late.record(&fact(3, MeasuredTokens::default())).unwrap();

    let page = late.export(None, 10).unwrap();
    let seen: Vec<_> = page
        .events
        .iter()
        .map(|e| (e.producer_lineage.clone(), e.producer_ref.clone()))
        .collect();
    assert_eq!(
        seen,
        vec![
            ("1000".to_string(), "1".to_string()),
            ("1000".to_string(), "2".to_string()),
            ("2000".to_string(), "3".to_string()),
        ],
        "drain order must be lineage then arrival"
    );
}

#[test]
fn an_out_of_range_quantity_is_refused_without_recording_a_fact() {
    let shared = store("quantity-overflow");
    let ledger = UsageFactStore::from_shared(shared, 5_000).unwrap();
    let invalid = fact(
        1,
        MeasuredTokens {
            input: Some(u64::MAX),
            ..Default::default()
        },
    );
    assert!(ledger.record(&invalid).is_err());
    assert_eq!(ledger.write_failures(), 1);
    assert!(ledger.export(None, 10).unwrap().events.is_empty());
    ledger
        .record(&fact(
            2,
            MeasuredTokens {
                input: Some(i64::MAX as u64),
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        ledger.export(None, 10).unwrap().events[0].measurements[0].quantity_units,
        i64::MAX as u64
    );
}

#[test]
fn an_unreadable_boot_floor_is_not_treated_as_an_empty_store() {
    let shared = store("unreadable-floor");
    let _ledger = UsageFactStore::from_shared(Arc::clone(&shared), 5_000).unwrap();
    shared
        .with_conn(|conn| {
            conn.execute("DROP TABLE usage_facts", [])?;
            Ok(())
        })
        .unwrap();
    assert!(UsageFactStore::from_shared(shared, 6_000).is_err());
}

#[test]
fn an_out_of_range_clock_is_refused() {
    assert!(UsageFactStore::from_shared(store("clock-overflow"), u64::MAX).is_err());
}

#[test]
fn an_empty_boot_still_reserves_its_identity() {
    let shared = store("empty-boot");
    let first = UsageFactStore::from_shared(Arc::clone(&shared), 5000).unwrap();
    let second = UsageFactStore::from_shared(shared, 4000).unwrap();
    assert_eq!(first.boot_ms(), 5000);
    assert_eq!(second.boot_ms(), 5001);
}

#[test]
fn a_superseded_writer_cannot_insert_below_the_replacement_cursor() {
    let shared = store("superseded-writer");
    let first = UsageFactStore::from_shared(Arc::clone(&shared), 5000).unwrap();
    let replacement = UsageFactStore::from_shared(shared, 5000).unwrap();
    replacement
        .record(&fact(2, MeasuredTokens::default()))
        .unwrap();
    let before = replacement.export(None, 10).unwrap();
    assert!(first.record(&fact(1, MeasuredTokens::default())).is_err());
    assert_eq!(first.write_failures(), 1);
    assert_eq!(replacement.export(None, 10).unwrap(), before);
}

#[test]
fn empty_page_exposes_a_ledger_below_the_saved_cursor() {
    let ledger = UsageFactStore::from_shared(store("regressed-high-water"), 1500).unwrap();
    ledger.record(&fact(1, MeasuredTokens::default())).unwrap();
    let retained = ledger.export(None, 1).unwrap().cursor;
    let saved = Cursor {
        boot_ms: 2000,
        rowid: 500,
    };
    let page = ledger.export(Some(saved), 1).unwrap();
    assert!(page.events.is_empty());
    assert_eq!(page.cursor, saved);
    assert_eq!(page.high_water, Some(retained));
    assert_ne!(page.high_water, Some(saved));
    assert!(!page.more);
}

#[test]
fn observed_empty_ledger_serializes_explicit_null_high_water() {
    let ledger = UsageFactStore::from_shared(store("empty-high-water"), 1500).unwrap();
    let saved = Cursor {
        boot_ms: 2000,
        rowid: 500,
    };
    let page = ledger.export(Some(saved), 1).unwrap();
    let wire = serde_json::to_value(page).unwrap();
    assert!(wire.as_object().unwrap().contains_key("high_water"));
    assert!(wire["high_water"].is_null());
    assert_eq!(wire["cursor"]["boot_ms"], 2000);
}

#[test]
fn high_water_is_the_last_real_tuple_not_independent_column_maxima() {
    let shared = store("tuple-high-water");
    let ledger = UsageFactStore::from_shared(Arc::clone(&shared), 5000).unwrap();
    ledger.record(&fact(1, MeasuredTokens::default())).unwrap();
    // A prior boot inserted later gives the largest rowid to a different tuple.
    shared.with_conn_fenced(|conn| {
        conn.execute("INSERT INTO usage_facts (boot_ms, exchange_id, emitted_at_ms, charge_basis) VALUES (4000, 2, 1, 'unknown')", [])?;
        Ok(())
    }).unwrap();
    let page = ledger.export(None, 1).unwrap();
    assert!(page.more);
    assert_eq!(
        page.cursor,
        Cursor {
            boot_ms: 4000,
            rowid: 2
        }
    );
    assert_eq!(
        page.high_water,
        Some(Cursor {
            boot_ms: 5000,
            rowid: 1
        })
    );
}

#[test]
fn invalid_export_cursors_are_rejected_without_wrapping() {
    let ledger = UsageFactStore::from_shared(store("invalid-cursor"), 1500).unwrap();
    assert!(ledger
        .export(
            Some(Cursor {
                boot_ms: u64::MAX,
                rowid: 1
            }),
            1
        )
        .is_err());
    assert!(ledger
        .export(
            Some(Cursor {
                boot_ms: 1,
                rowid: -1
            }),
            1
        )
        .is_err());
}

#[test]
fn unsplit_cache_writes_have_a_distinct_wire_unit() {
    let ledger = UsageFactStore::from_shared(store("unsplit-unit"), 1500).unwrap();
    ledger
        .record(&fact(
            1,
            MeasuredTokens {
                cache_write_flat: Some(73),
                ..Default::default()
            },
        ))
        .unwrap();
    let page = ledger.export(None, 10).unwrap();
    assert_eq!(page.events[0].measurements.len(), 1);
    assert_eq!(page.events[0].measurements[0].unit, "token_cache_unsplit");
    assert_eq!(page.events[0].measurements[0].quantity_units, 73);
}

#[test]
fn negative_measurements_are_not_rendered_as_free_usage() {
    assert!(measurement("input", "token", FIRST_EVENT, -1).is_err());
}

#[test]
fn partial_stream_observations_survive_storage_and_export() {
    let mut stream = crate::usage_stream::UsageStream::default();
    stream.push(b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":8,\"output_tokens\":2}}}\n\n");
    let fact = stream
        .finish(false)
        .into_fact(1, None, 2, "unknown".into(), None);
    let ledger = UsageFactStore::from_shared(store("partial-stream"), 1500).unwrap();
    ledger.record(&fact).unwrap();
    let page = ledger.export(None, 10).unwrap();
    assert_eq!(
        page.events[0].terminal_status.as_deref(),
        Some("incomplete")
    );
    assert_eq!(page.events[0].measurements.len(), 1);
    assert_eq!(page.events[0].measurements[0].role, "input");
    assert_eq!(page.events[0].measurements[0].quantity_units, 8);
}

#[test]
fn fenced_write_latency_sample_preserves_every_fact() {
    let ledger = UsageFactStore::from_shared(store("write-latency"), 1500).unwrap();
    let mut timings = Vec::new();
    for id in 0..200 {
        let started = std::time::Instant::now();
        ledger
            .record(&fact(
                id,
                MeasuredTokens {
                    input: Some(1200),
                    output: Some(496),
                    ..Default::default()
                },
            ))
            .unwrap();
        timings.push(started.elapsed().as_micros());
    }
    assert_eq!(ledger.export(None, 1000).unwrap().events.len(), 200);
    timings.sort_unstable();
    println!(
        "USAGE_WRITE_LATENCY n=200 p50_us={} p95_us={} max_us={}",
        timings[99], timings[189], timings[199]
    );
}
