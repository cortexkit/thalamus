use crate::runner::{
    host::OPENCODE2,
    import::{store::RANGE_LOOKUPS, view::tests::InstalledChat},
};

#[test]
fn import_intake_keeps_ranges_across_reopen_and_never_queries_them_for_ordinary_sessions() {
    let mut chat = InstalledChat::new(OPENCODE2);
    for restart in [false, true] {
        if restart {
            chat.f.restart();
        }
        let store = &chat.f.runner.store;
        RANGE_LOOKUPS.set(0);
        store
            .write("ordinary", |tx| {
                assert_eq!(
                    tx.put_message_numbers(1, "first", Some(0), Some(2))?,
                    Some(2)
                );
                assert_eq!(
                    tx.put_message_numbers(2, "reply", Some(2), Some(2))?,
                    Some(4)
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(RANGE_LOOKUPS.get(), 0);

        store
            .write(&chat.reference, |tx| {
                let first = tx.put_message_numbers(1, "first", Some(2), Some(10))?;
                let control = tx.put_message_numbers(2, "control", first, Some(10))?;
                let reply = tx.put_message_numbers(3, "reply", control, None)?;
                tx.put_message_numbers(4, "new", reply, Some(1))?;
                assert_eq!(
                    tx.message_number_rows()?,
                    vec![
                        (1, "first".into(), Some((41, 41))),
                        (2, "control".into(), None),
                        (3, "reply".into(), Some((42, 42))),
                        (4, "new".into(), Some((43, 43))),
                    ]
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(RANGE_LOOKUPS.get(), 4);
    }
}
