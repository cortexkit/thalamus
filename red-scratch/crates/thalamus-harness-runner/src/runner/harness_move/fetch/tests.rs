use super::*;
use cortexkit_role_llm_runner::{
    harness_move::{Encoder, Entry, MediaTotals, Model, Source, Through},
    sealed::ImportPackage,
};
use std::sync::Mutex;

const PHOTO: &[u8] = b"not really a photo, but some bytes";
const PAGE_BYTES: usize = 200;

/// What goes wrong with one answer.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// The bytes don't have the digest beside them, this many times.
    Digest(usize),
    /// An answer for another place.
    OtherOffset,
    /// The next page starts somewhere else.
    Gap,
    /// A page follows the last one.
    NeverEnds,
    /// The last page comes too early.
    Short,
    /// More bytes than were announced, in pages that are right by themselves.
    Longer,
    /// The same length, and other bytes.
    Changed,
    NotJson,
    Away,
    Gone,
    NotPermitted,
}

/// Another module that serves a package as the contract says, except for one fault.
struct Other {
    package: Vec<u8>,
    media: Vec<u8>,
    /// The fault, whether it is in a photo, and the offset it begins at.
    fault: Option<(Fault, bool, u64)>,
    asked: Mutex<Vec<(String, u64)>>,
}

#[async_trait::async_trait]
impl PackageRoute for Other {
    async fn call(&self, method: &str, params: Value, _: Duration) -> Result<Value, PageError> {
        let offset = params["offset"].as_u64().unwrap();
        self.asked.lock().unwrap().push((method.to_owned(), offset));
        let photo = method == "harness_move.media_page";
        assert_eq!(params.get("media_ref").is_some(), photo);
        assert_eq!(params["limit"], 1_048_576);
        let fault = self
            .fault
            .filter(|(_, of, at)| *of == photo && offset >= *at);
        let mut whole = if photo { &self.media } else { &self.package }.clone();
        match fault.map(|(fault, ..)| fault) {
            Some(Fault::Longer) => whole.extend([b'x'; 3 * PAGE_BYTES]),
            Some(Fault::Changed) => {
                let last = whole.len() - 2;
                whole[last] ^= 1;
            }
            _ => {}
        }
        if offset as usize > whole.len() {
            return Err(PageError::Refused {
                code: "invalid_params".into(),
                message: "offset".into(),
            });
        }
        let end = whole.len().min(offset as usize + PAGE_BYTES);
        let data = &whole[offset as usize..end];
        let mut answer = json!({"package_id": params["package_id"], "offset": offset,
            "data_base64": STANDARD.encode(data), "sha256": sha256_hex(data),
            "next_offset": (end < whole.len()).then_some(end)});
        if photo {
            answer["media_ref"] = params["media_ref"].clone();
        }
        match fault.map(|(fault, ..)| fault) {
            Some(Fault::Digest(times)) => {
                let asked = self.asked.lock().unwrap();
                if asked
                    .iter()
                    .filter(|asked| **asked == (method.to_owned(), offset))
                    .count()
                    <= times
                {
                    answer["sha256"] = json!(sha256_hex(b"other bytes"));
                }
            }
            Some(Fault::OtherOffset) => answer["offset"] = json!(offset + 1),
            Some(Fault::Gap) => answer["next_offset"] = json!(end + 1),
            Some(Fault::NeverEnds) => {
                if answer["next_offset"].is_null() {
                    answer["next_offset"] = json!(end);
                }
            }
            Some(Fault::Short) => answer["next_offset"] = Value::Null,
            Some(Fault::NotJson) => answer = json!("words"),
            Some(Fault::Away) => return Err(PageError::Away("starting again".into())),
            Some(Fault::Gone) => {
                return Err(PageError::Refused {
                    code: "harness_move_package_gone".into(),
                    message: "gone".into(),
                })
            }
            Some(Fault::NotPermitted) => {
                return Err(PageError::Refused {
                    code: "harness_move_not_permitted".into(),
                    message: "another reader".into(),
                })
            }
            Some(Fault::Longer | Fault::Changed) | None => {}
        }
        Ok(answer)
    }
}

/// A package with a photo, in several pages, as the contract's own encoder writes it.
fn other(fault: Option<(Fault, bool, u64)>) -> (Other, ImportPackage) {
    let source = Source::new(
        "runner-maple".into(),
        "sample-harness".into(),
        "session-origin".into(),
        Model::new("sample-provider".into(), "sample-model".into()),
    );
    let header = Header::new(
        "package-one".into(),
        source,
        Through::new("msg-2".into(), 2),
        2,
        MediaTotals::new(1, PHOTO.len() as u64),
        700,
    );
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for (number, part) in [
        (
            1,
            json!({"kind":"file","id":"p","media_ref":"photo/../1","mime":"image/png",
                "bytes":PHOTO.len(),"sha256":sha256_hex(PHOTO)}),
        ),
        (
            2,
            json!({"kind":"text","id":"p","text":"Look at this. ".repeat(40)}),
        ),
    ] {
        let entry = json!({"source_entry":number,"source_mid":format!("msg-{number}"),
            "role":"user","parts":[part]});
        let entry: Entry = serde_json::from_value(entry).unwrap();
        encoder.write_entry(&entry).unwrap();
    }
    let package = encoder.finish().unwrap();
    assert!(package.len() > 3 * PAGE_BYTES);
    let named = ImportPackage::new(
        "runner-maple".into(),
        "package-one".into(),
        package.len() as u64,
        sha256_hex(&package),
    );
    let other = Other {
        package,
        media: PHOTO.to_vec(),
        fault,
        asked: Mutex::default(),
    };
    (other, named)
}

fn left(root: &Path) -> usize {
    let folder = root.join(FOLDER);
    std::fs::read_dir(folder).map_or(0, Iterator::count)
}

fn root() -> (tempfile::TempDir, PathBuf) {
    let folder = tempfile::tempdir().unwrap();
    let root = folder.path().canonicalize().unwrap();
    (folder, root)
}

#[tokio::test]
async fn a_package_and_its_photos_are_read_whole_and_deleted_after_use() {
    let (_folder, root) = root();
    let (other, named) = other(None);
    let fetched = fetch(&other, &root, &named).await.unwrap();
    assert_eq!(fetched.header.package_id, "package-one");
    assert_eq!(
        fetched.messages,
        [("msg-1".to_owned(), 1), ("msg-2".to_owned(), 2)]
    );
    let file = fetched.folder().join("package.jsonl");
    assert_eq!(std::fs::read(&file).unwrap(), other.package);
    // The other module's name for a photo never becomes part of a path.
    let photo = fetched.folder().join("media").join(sha256_hex(PHOTO));
    assert_eq!(std::fs::read(&photo).unwrap(), PHOTO);
    #[cfg(unix)]
    for (path, mode) in [
        (fetched.folder(), 0o700),
        (&file, 0o600),
        (&fetched.folder().join("media"), 0o700),
        (&photo, 0o600),
    ] {
        use std::os::unix::fs::PermissionsExt;
        let found = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(found, mode, "{}", path.display());
    }
    drop(fetched);
    assert_eq!(left(&root), 0);
}

#[tokio::test]
async fn a_page_with_a_wrong_digest_is_read_again_and_then_refused() {
    let (_folder, root) = root();
    for photo in [false, true] {
        let (other, named) = other(Some((Fault::Digest(TRIES - 1), photo, 0)));
        fetch(&other, &root, &named).await.unwrap();
    }
    let (other, named) = other(Some((Fault::Digest(usize::MAX), false, 200)));
    let refused = fetch(&other, &root, &named).await.err().unwrap();
    assert_eq!(refused.code, "harness_move_package_invalid");
    assert_eq!(
        refused.detail,
        Some(json!({"reason":"page_digest_mismatch"}))
    );
    assert_eq!(other.asked.lock().unwrap().len(), 1 + TRIES);
    assert_eq!(left(&root), 0);
}

#[tokio::test]
async fn whatever_a_source_does_wrong_is_refused_and_leaves_nothing() {
    let (_folder, root) = root();
    let invalid = "harness_move_package_invalid";
    let away = "harness_move_source_unavailable";
    let faults = [
        (Fault::OtherOffset, invalid),
        (Fault::Gap, invalid),
        (Fault::NeverEnds, invalid),
        (Fault::Short, invalid),
        (Fault::Longer, invalid),
        (Fault::Changed, invalid),
        (Fault::NotJson, invalid),
        (Fault::Away, away),
        (Fault::Gone, "harness_move_package_gone"),
        (Fault::NotPermitted, "harness_move_not_permitted"),
    ];
    for (fault, code) in faults {
        for (photo, at) in [(false, 0), (false, 200), (true, 0)] {
            // A page that ends too early is the whole photo here.
            if photo && fault == Fault::Short {
                continue;
            }
            let (other, named) = other(Some((fault, photo, at)));
            let refused = fetch(&other, &root, &named).await.err();
            let refused = refused.unwrap_or_else(|| panic!("{fault:?} in photo {photo} at {at}"));
            assert_eq!(refused.code, code, "{fault:?} in photo {photo} at {at}");
            assert_eq!(left(&root), 0, "{fault:?} in photo {photo} at {at}");
            // However long the source goes on, no more than the announced bytes are asked for.
            let asked = other.asked.lock().unwrap().len();
            let pages = other.package.len().div_ceil(PAGE_BYTES) + 1;
            assert!(asked <= pages, "{fault:?}: {asked} pages");
        }
    }
}

#[tokio::test]
async fn the_announced_size_and_the_package_name_have_to_fit() {
    let (_folder, root) = root();
    let change = |change: fn(&mut ImportPackage)| {
        let (other, mut named) = other(None);
        change(&mut named);
        (other, named)
    };
    for (case, (other, named), reason) in [
        ("smaller", change(|p| p.bytes -= 1), "size_mismatch"),
        ("larger", change(|p| p.bytes += 1), "size_mismatch"),
        (
            "too large for any",
            change(|p| p.bytes = PACKAGE_MAX + 1),
            "package_too_large",
        ),
        (
            "other digest",
            change(|p| p.sha256 = "0".repeat(64)),
            "digest_mismatch",
        ),
        (
            "another runner's",
            change(|p| p.runner_module = "runner-cedar".into()),
            "header_mismatch",
        ),
    ] {
        let refused = fetch(&other, &root, &named).await.err().unwrap();
        assert_eq!(refused.code, "harness_move_package_invalid", "{case}");
        assert_eq!(refused.detail.unwrap()["reason"], reason, "{case}");
        assert_eq!(left(&root), 0, "{case}");
    }
}

#[test]
fn a_start_deletes_what_a_stopped_import_left() {
    let (_folder, root) = root();
    clean(&root).unwrap();
    let folder = root.join(FOLDER).join("spool-1");
    std::fs::create_dir_all(folder.join("media")).unwrap();
    std::fs::write(folder.join("package.jsonl"), b"words").unwrap();
    clean(&root).unwrap();
    assert!(!root.join(FOLDER).exists());
}
