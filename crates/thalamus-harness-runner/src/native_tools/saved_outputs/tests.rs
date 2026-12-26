use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

/// Files whose cleaning and saving wait for a word from the test.
struct Waiting {
    go: Mutex<mpsc::Receiver<()>>,
    running: AtomicUsize,
    most: AtomicUsize,
    cleaned: AtomicUsize,
}

impl Waiting {
    fn new() -> (Arc<Self>, mpsc::Sender<()>) {
        let (go, wait) = mpsc::channel();
        let files = Self {
            go: Mutex::new(wait),
            running: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            cleaned: AtomicUsize::new(0),
        };
        (Arc::new(files), go)
    }

    fn wait(&self) {
        let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(running, Ordering::SeqCst);
        let _ = self.go.lock().unwrap().recv();
        self.running.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Files for Waiting {
    fn save(&self, _: &Call, _: &str) -> io::Result<SavedOutput> {
        self.wait();
        Err(io::ErrorKind::Other.into())
    }

    fn forget(&self, _: &str, _: &str) -> io::Result<()> {
        self.wait();
        Ok(())
    }

    fn clean(&self) -> io::Result<()> {
        self.wait();
        self.cleaned.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn until(what: &str, mut holds: impl FnMut() -> bool) {
    for _ in 0..1_000 {
        if holds() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("{what}");
}

#[test]
fn the_folder_is_cleaned_once_at_a_time_and_once_more_for_later_files() {
    let (files, go) = Waiting::new();
    let keeper = Keeper::with(files.clone());
    for _ in 0..5 {
        keeper.clean_soon();
    }
    drop(go);
    until("the folder was never cleaned", || {
        !keeper.cleaning.lock().unwrap().running
    });
    assert_eq!(files.most.load(Ordering::SeqCst), 1);
    assert_eq!(files.cleaned.load(Ordering::SeqCst), 2);
    // A later file is seen by a cleaning of its own.
    keeper.clean_soon();
    until("the folder was not cleaned again", || {
        files.cleaned.load(Ordering::SeqCst) == 3
    });
}

/// A module can run for weeks without writing a file, and the old ones still go.
#[tokio::test(start_paused = true)]
async fn the_folder_is_cleaned_every_day() {
    let (files, go) = Waiting::new();
    drop(go);
    let keeper = Keeper::with(files.clone());
    keeper.clean_daily();
    for day in 1..=3 {
        tokio::time::sleep(DAY).await;
        until("a day passed without a cleaning", || {
            files.cleaned.load(Ordering::SeqCst) >= day
        });
    }
}

/// A writer that hangs keeps its file's name to itself: it takes the file away when it ends,
/// which must not hit the file of the same call's next attempt.
#[tokio::test]
async fn a_file_has_one_writer_at_a_time() {
    let (files, go) = Waiting::new();
    let keeper = Keeper::with(files.clone());
    let saving = Saving::new(
        keeper.clone(),
        &BindIdentity::new("harness", "session"),
        "key",
    );
    let save = |saving: Saving| saving.finish(|save| save("text").map(drop));
    assert_eq!(save(saving.clone()).await, None);
    let started = std::time::Instant::now();
    assert_eq!(save(saving.clone()).await, None);
    assert!(started.elapsed() < WAIT, "the second try waited");
    let other = BindIdentity::new("harness", "another");
    assert_eq!(save(saving.clone().on_route(&other)).await, None);
    assert_eq!(files.running.load(Ordering::SeqCst), 1 + 1);
    drop(go);
    until("the writers never ended", || {
        keeper.writing.lock().unwrap().is_empty()
    });
}

#[tokio::test]
async fn an_erase_does_not_wait_for_a_disk_that_hangs() {
    let (files, _go) = Waiting::new();
    let keeper = Keeper::with(files);
    let forget = keeper.forget("harness", "session");
    tokio::time::timeout(Duration::from_secs(20), forget)
        .await
        .expect("the erase waits for its disk");
}

#[test]
fn a_folder_that_is_not_absolute_holds_no_files() {
    let error = Keeper::below("data".into()).err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
}
