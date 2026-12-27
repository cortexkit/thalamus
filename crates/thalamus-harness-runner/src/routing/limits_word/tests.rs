use super::*;
use crate::routing::tests::{scratch_store, Fake};

#[test]
fn spend_check_old_none_does_not_clear_set_that_arrived_later() {
    let store = scratch_store("limits-order");
    crate::store_schema::migrate_main(&store).unwrap();
    let word = LimitsWord::load(store).unwrap();
    let set = word.ask();
    let none = word.ask();
    word.heard(set, Some(SET));
    word.heard(none, Some(NONE));
    assert!(
        !word.word.lock().unwrap().none,
        "a question already in flight cannot clear set"
    );
    word.heard(word.ask(), Some(NONE));
    assert!(
        word.word.lock().unwrap().none,
        "a later question may clear set"
    );
}

#[tokio::test(start_paused = true)]
async fn spend_check_catalog_and_none_survive_tracker_and_runner_restarts() {
    let store = scratch_store("limits-restart");
    crate::store_schema::migrate_main(&store).unwrap();
    let fake = Fake::new();
    let word = LimitsWord::load(store.clone()).unwrap();
    assert!(matches!(word.unavailable(), BudgetAnswer::Wait));
    *fake.budget_catalog.lock().unwrap() = BudgetCatalog::Away;
    word.catalog(fake.as_ref(), false).await;
    assert!(matches!(word.unavailable(), BudgetAnswer::Wait));
    word.heard(word.ask(), Some(NONE));
    for _ in 0..10 {
        word.catalog(fake.as_ref(), false).await;
        assert!(matches!(word.unavailable(), BudgetAnswer::GoOn));
    }
    assert_eq!(
        fake.budget_catalog_reads
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    drop(word);

    let word = LimitsWord::load(store.clone()).unwrap();
    *fake.budget_catalog.lock().unwrap() = BudgetCatalog::Unknown;
    word.catalog(fake.as_ref(), false).await;
    assert!(matches!(word.unavailable(), BudgetAnswer::GoOn));
    word.heard(word.ask(), Some("future-word"));
    assert!(matches!(word.unavailable(), BudgetAnswer::Wait));

    *fake.budget_catalog.lock().unwrap() = BudgetCatalog::NotOffered;
    word.catalog(fake.as_ref(), true).await;
    assert!(matches!(word.unavailable(), BudgetAnswer::GoOn));
    let word = LimitsWord::load(store).unwrap();
    *fake.budget_catalog.lock().unwrap() = BudgetCatalog::Unknown;
    word.catalog(fake.as_ref(), false).await;
    assert!(matches!(word.unavailable(), BudgetAnswer::GoOn));
}

#[tokio::test(start_paused = true)]
async fn spend_check_catalog_wakes_all_waiters_when_the_tracker_runs_again() {
    let store = scratch_store("limits-catalog");
    crate::store_schema::migrate_main(&store).unwrap();
    let fake = Fake::new();
    let limits = Arc::new(LimitsWord::load(store).unwrap());
    *fake.budget_catalog.lock().unwrap() = BudgetCatalog::Away;
    let mut first = limits.watch(fake.clone());
    let mut second = limits.watch(fake.clone());
    tokio::time::timeout(Duration::from_secs(1), async {
        while fake
            .budget_catalog_reads
            .load(std::sync::atomic::Ordering::SeqCst)
            == 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fake.budget_generation.receiver_count(), 1);
    assert!(!first.has_changed().unwrap());
    *fake.budget_catalog.lock().unwrap() = BudgetCatalog::Running;
    fake.budget_generation.send_modify(|g| *g += 1);
    let (a, b) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(first.changed(), second.changed())
    })
    .await
    .unwrap();
    assert!(a.is_ok() && b.is_ok());
    assert_eq!(*first.borrow(), *second.borrow());
}
