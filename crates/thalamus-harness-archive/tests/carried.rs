//! A part that arrives from another computer beside what this one already has of it: what must
//! not be replaced, and what an earlier deletion left.

mod common;

use std::fs;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};

use broca_session_store::backend::{LocalBackend, SessionAddr};
use common::*;
use thalamus_harness_archive::{part_address, SealedPart, Standing};

/// Seal `messages` as the next step of the part in the archive at `root`.
async fn seal(root: &Path, messages: RangeInclusive<u64>) -> SealedPart {
    let step: Vec<_> = messages.map(|at| text(at, at)).collect();
    let opened = store(root).open_writer(name("carried"), 1, 0).await;
    let mut writer = opened.unwrap();
    writer.begin_step(manifest(&step)).unwrap();
    writer.append_page(step).await.unwrap();
    writer.seal(5_000).await.unwrap()
}

/// As the module copies them, for the owner alone: on Windows a plain copy is readable by
/// administrators, and the archive then refuses to write there.
fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    owner_only(to);
    for item in fs::read_dir(from).unwrap() {
        let item = item.unwrap();
        let to = to.join(item.file_name());
        if item.file_type().unwrap().is_dir() {
            copy(&item.path(), &to);
        } else {
            fs::copy(item.path(), &to).unwrap();
            owner_only(&to);
        }
    }
}

fn owner_only(_copy: &Path) {
    #[cfg(windows)]
    broca_owner_only::repair(_copy).unwrap();
}

/// Copies of one archive at different times. The folder goes when this does.
struct Copies(tempfile::TempDir);

impl Copies {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn at(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn copy(&self, from: &str, to: &str) -> PathBuf {
        copy(&self.at(from), &self.at(to));
        self.at(to)
    }
}

/// What the archive at `here` says to `part`, which arrived in the archive at `arrived`.
async fn standing(
    here: &Path,
    arrived: &Path,
    part: &SealedPart,
    known: Option<&SealedPart>,
) -> Standing {
    let arrived = store(arrived);
    let files = arrived.contents(part).unwrap().files;
    let standing = store(here).standing(&arrived, part, &files, known).await;
    standing.unwrap()
}

fn address() -> SessionAddr {
    SessionAddr(part_address(&name("carried")).unwrap())
}

/// Each head is written twice, first under its number among the kept versions and then as the
/// current head. A computer that stops in between has a later head than its head file says, and
/// every file that both computers have is the same.
#[tokio::test]
async fn a_part_that_went_on_here_is_not_replaced_when_only_its_kept_head_says_so() {
    let copies = Copies::new();
    let here = copies.at("here");
    let part = seal(&here, 1..=3).await;
    let arrived = copies.copy("here", "arrived");
    assert_eq!(
        standing(&here, &arrived, &part, Some(&part)).await,
        Standing::Same
    );

    // Opening the part for writing commits the next head before anything else.
    let later = copies.copy("here", "later");
    let writer = store(&later).open_writer(name("carried"), 1, 0).await;
    drop(writer.expect("the part opens for writing"));
    let versions = |root: &Path| LocalBackend::new(root).head_versions(&address()).unwrap();
    let kept = versions(&here);
    let next = versions(&later).into_iter().find(|at| !kept.contains(at));
    let next = next.expect("the writer committed a head");
    assert!(kept.iter().all(|at| *at < next));
    let file = format!("heads/{}/v/{next}", address().0);
    fs::copy(later.join(&file), here.join(&file)).unwrap();

    assert_eq!(
        standing(&here, &arrived, &part, Some(&part)).await,
        Standing::Differs
    );
}

/// The archive folder can come from an older backup than the records. Its files then don't show
/// that the chat has more sealed messages than the ones that arrive; only the record does.
#[tokio::test]
async fn a_part_without_messages_that_this_computer_recorded_is_refused() {
    let copies = Copies::new();
    let chat = copies.at("chat");
    let first = seal(&chat, 1..=3).await;
    let here = copies.copy("chat", "here");
    let same = copies.copy("chat", "same");
    let second = seal(&chat, 4..=6).await;
    let longer = copies.copy("chat", "longer");
    let third = seal(&chat, 7..=9).await;

    for (arrived, part, by_files, recorded) in [
        (&same, &first, Standing::Same, &second),
        (&longer, &second, Standing::Older, &third),
    ] {
        let through = part.through.ordinal;
        let whole = standing(&here, arrived, part, Some(&first)).await;
        assert_eq!(whole, by_files, "up to message {through}");
        let lacking = standing(&here, arrived, part, Some(recorded)).await;
        assert_eq!(lacking, Standing::Differs, "up to message {through}");
    }
}

/// A deletion first renames the head to a mark and then deletes the rest. After a stop in
/// between, whoever finds the mark finishes the deletion.
#[tokio::test]
async fn a_part_that_comes_back_after_an_unfinished_deletion_is_not_marked_for_deletion() {
    let copies = Copies::new();
    let here = copies.at("here");
    let part = seal(&here, 1..=3).await;
    let arrived = copies.copy("here", "arrived");
    let heads = here.join("heads").join(address().0);
    fs::rename(heads.join("head"), heads.join("head.deleting")).unwrap();
    let marked = || LocalBackend::new(&here).deleted_head(&address()).unwrap();
    assert!(marked().is_some());
    assert_eq!(
        standing(&here, &arrived, &part, None).await,
        Standing::Absent
    );

    let arrived = store(&arrived);
    let files = arrived.contents(&part).unwrap().files;
    let placed = store(&here).place(&arrived, &part, &files, &mut |_| Ok(()));
    placed.unwrap();
    assert!(marked().is_none(), "the part is still to be deleted");
    let reader = store(&here).open_reader(&part).await.unwrap();
    assert_eq!(reader.page(1, 10).await.unwrap().len(), 3);
}
