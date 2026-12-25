use crate::runner::{host::OPENCODE2, import::view::tests::InstalledChat};

#[test]
fn import_number_fill_overwrites_with_the_installed_ranges() {
    let chat = InstalledChat::new(OPENCODE2);
    chat.f
        .runner
        .store
        .write(&chat.reference, |tx| {
            let counted = [
                (1, "first".into(), Some((1, 1))),
                (2, "control".into(), Some((2, 2))),
                (3, "reply".into(), None),
            ];
            assert_eq!(tx.put_counted(&counted)?, Some(42));
            assert_eq!(
                tx.message_number_rows()?,
                vec![
                    (1, "first".into(), Some((41, 41))),
                    (2, "control".into(), None),
                    (3, "reply".into(), Some((42, 42))),
                ]
            );
            Ok(())
        })
        .unwrap();
}
