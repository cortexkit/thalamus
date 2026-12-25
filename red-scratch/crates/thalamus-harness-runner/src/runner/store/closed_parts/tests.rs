use super::*;
use crate::StoreAssembly;
use thalamus_harness_archive::HARNESSES;

fn store() -> (tempfile::TempDir, super::super::Store) {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = crate::tests::open(&dir.path().join("store.db"));
    (dir, super::super::Store::open(db).unwrap())
}

/// A reference as the storage library could give it: only the ends matter here.
fn reference(store: &str, last: u64) -> SealedPart {
    let identity = cortexkit_role_llm_runner::sealed::PartRef::new(store, "p1.part", "incarnation");
    let through = SealedThrough::new(last, format!("msg_{last}"), last * 2);
    SealedPart::new(identity, format!("s1.{last}"), 1, 0, through)
}

fn advance(store: &super::super::Store, from: Option<u64>, to: u64) -> Result<(), Moved> {
    let from = from.map(|last| reference(HARNESSES, last));
    let to = reference(HARNESSES, to);
    store
        .write("first", |tx| {
            tx.move_closed_through("part", from.as_ref(), &to, 5)
        })
        .unwrap()
}

#[test]
fn a_chat_keeps_its_part_from_session_to_session() {
    let (_dir, store) = store();
    let read = |session: &str| store.snapshot(session, |tx| tx.closed_session()).unwrap();
    assert_eq!(read("first"), None);
    store
        .write("first", |tx| tx.start_closed_part("part", 1, 0, &[], 4))
        .unwrap();
    let new = read("first").unwrap();
    assert_eq!((new.part.first, new.part.reference.clone()), (1, None));
    assert!(!new.spans());

    advance(&store, None, 40).unwrap();
    store
        .write("first", |tx| leave(tx.tx, "first", 41))
        .unwrap();
    store
        .write("second", |tx| tx.join_closed_part("part", 41, 40, &[], &[]))
        .unwrap();
    let second = read("second").unwrap();
    assert_eq!(second.part.reference, Some(reference(HARNESSES, 40)));
    assert_eq!(
        (second.first, second.last, second.undo_floor),
        (41, None, 40)
    );
    assert!(second.spans());
    assert_eq!(read("first").unwrap().last, Some(41));
    assert_eq!(
        store
            .snapshot("second", |tx| tx.closed_part_sessions("part"))
            .unwrap(),
        ["first", "second"]
    );
}

#[test]
fn a_chat_from_another_module_starts_after_that_modules_parts() {
    let (_dir, store) = store();
    let earlier = [reference("broca", 900)];
    store
        .write("here", |tx| {
            tx.start_closed_part("part", 901, 1_800, &earlier, 4)
        })
        .unwrap();
    let here = store
        .snapshot("here", |tx| tx.closed_session())
        .unwrap()
        .unwrap();
    assert_eq!((here.part.first, here.part.tag_before), (901, 1_800));
    assert_eq!((here.first, here.undo_floor), (901, 900));
    assert_eq!(here.earlier, earlier);
    assert!(here.spans());
}

/// Other modules name a part by the reference they were given, not by its name here. One that a
/// chat still names as an earlier part must not be deleted, or the chat loses old messages.
#[test]
fn a_part_is_found_by_its_locator_also_where_it_is_an_earlier_one() {
    let (_dir, store) = store();
    store
        .write("first", |tx| tx.start_closed_part("part", 1, 0, &[], 4))
        .unwrap();
    let at = |locator: &str| store.snapshot("", |tx| tx.closed_part_at(locator)).unwrap();
    let is_earlier = || {
        store
            .snapshot("", |tx| tx.closed_part_is_earlier("p1.part"))
            .unwrap()
    };
    assert_eq!(at("p1.part"), None, "nothing of it is sealed yet");
    advance(&store, None, 40).unwrap();
    assert_eq!(at("p1.part").unwrap().part, "part");
    assert_eq!(at("part"), None);

    let start = |session: &str, name: &str, owner: &str| {
        let earlier = [reference(owner, 40)];
        store
            .write(session, |tx| {
                tx.start_closed_part(name, 41, 80, &earlier, 4)
            })
            .unwrap();
    };
    start("other", "other part", "broca");
    assert!(!is_earlier(), "another module's part has the same locator");
    start("back", "next part", HARNESSES);
    assert!(is_earlier());
}

/// Two writers that both read the part's old end can't both move it, and a damaged part
/// isn't moved at all.
#[test]
fn only_the_first_of_two_changes_moves_the_end_of_a_part() {
    let (_dir, store) = store();
    store
        .write("first", |tx| tx.start_closed_part("part", 1, 0, &[], 4))
        .unwrap();
    advance(&store, None, 40).unwrap();
    assert_eq!(advance(&store, None, 60), Err(Moved));
    advance(&store, Some(40), 60).unwrap();
    assert_eq!(advance(&store, Some(40), 80), Err(Moved));
    // An undo moves the end back.
    advance(&store, Some(60), 30).unwrap();

    for reason in ["a page is unreadable", "later"] {
        store
            .write("first", |tx| tx.damage_closed_part("part", reason, 9))
            .unwrap();
    }
    assert_eq!(advance(&store, Some(30), 50), Err(Moved));
    let part = store
        .snapshot("first", |tx| tx.closed_session())
        .unwrap()
        .unwrap()
        .part;
    assert_eq!(part.reference, Some(reference(HARNESSES, 30)));
    assert_eq!(part.damaged.as_deref(), Some("a page is unreadable"));
}
