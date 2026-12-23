use super::*;
use thalamus_harness_archive::SealedThrough;

/// A moved chat's Setup and notices name the last message it serves from sealed files, and
/// only to a provider that declares sealed history.
#[tokio::test]
async fn setup_and_notices_name_the_border_to_a_provider_that_reads_it() {
    for declared in [true, false] {
        let (_dir, compaction) = compaction();
        let mut moved = super::super::Stored::default();
        Arc::make_mut(&mut moved.views).border = Some(SealedThrough::new(7, "sealed", 30));
        compaction.store.put("s1", &moved).unwrap();
        let provider = Provider {
            sealed_history: declared,
            ..Provider::default()
        }
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
        let mut entries = opencode2::entries(
            &[json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "hello"})],
            8,
            &Known::default(),
        )
        .unwrap();
        number(30, &mut entries);
        compaction
            .setup("s1", &facts(), &provider, &entries, 100)
            .await
            .unwrap();
        compaction
            .wrote("s1", &facts(), &provider, &entries, None, 200)
            .await
            .unwrap();
        let expected = if declared {
            json!({"ordinal": 7, "mid": "sealed", "tag_checkpoint": 30})
        } else {
            Value::Null
        };
        let said = |method| {
            let calls = provider.calls(method);
            assert_eq!(calls.len(), 1, "{method}");
            calls[0]["sealed_through"].clone()
        };
        assert_eq!(said("compaction.setup"), expected);
        assert_eq!(said("compaction.notice"), expected);
    }
}

/// A chat that never moved has no border to name.
#[tokio::test]
async fn a_chat_without_a_border_names_none() {
    let (_dir, compaction) = compaction();
    let provider = Provider {
        sealed_history: true,
        ..Provider::default()
    }
    .answer("compaction.setup", vec![json!({"answer": "ready"})]);
    compaction
        .setup("s1", &facts(), &provider, &entries(), 100)
        .await
        .unwrap();
    let setup = &provider.calls("compaction.setup")[0];
    assert!(setup.get("sealed_through").is_none(), "{setup}");
}
