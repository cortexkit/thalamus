use super::*;
use crate::agent_streams::stand_in::StandInDoor;
use cortexkit_role_agent_data::errors::RefusalCode;
use cortexkit_role_llm_runner::sealed::PartRef;
use thalamus_harness_archive::{no_keys, SealedThrough};

const ADDRESS: &str = "00000000000000aa";
const CONTAINER: &str = "0123456789abcdef0123456789abcdef";
const CUT: &str = "00000000000000000000000000000001";

fn locator() -> String {
    format!("p1.{ADDRESS}.{}", "ab".repeat(32))
}

/// A folder with files of these names and contents, and the header that lists them.
fn part(files: &[(&str, Vec<u8>)]) -> (tempfile::TempDir, Header, Vec<(PathBuf, PartFile)>) {
    let folder = tempfile::tempdir().unwrap();
    let mut listed = Vec::new();
    for (at, (name, bytes)) in files.iter().enumerate() {
        let path = folder.path().join(at.to_string());
        std::fs::write(&path, bytes).unwrap();
        let file = PartFile {
            name: format!("objects/{ADDRESS}/{name}"),
            len: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(bytes)),
        };
        listed.push((path, file));
    }
    let header = Header {
        format: STREAM_FORMAT,
        part: SealedPart::new(
            PartRef::new("thalamus-harness", locator(), "cd".repeat(16)),
            "s1.9",
            1,
            0,
            SealedThrough::new(4, "msg_4", 6),
        ),
        session_format: "broca-sessions/1".into(),
        formats: Vec::new(),
        keys: vec![1],
        owner: "prefrontal-core".into(),
        run_by: RunBy::Left,
        pages: 1,
        files: listed.iter().map(|(_, file)| file.clone()).collect(),
    };
    (folder, header, listed)
}

/// Seal the container, download it as the receiver does, and unpack it.
async fn receive(
    door: &Arc<StandInDoor>,
    end: u64,
) -> Result<(tempfile::TempDir, Header), ErrorBody> {
    door.seal_for_move(CUT, CONTAINER, end);
    let folder = tempfile::tempdir().unwrap();
    let root = folder.path().canonicalize().unwrap().join("part");
    let path = root.with_extension("stream");
    let transport: Arc<dyn Transport> = door.clone();
    let digest =
        crate::agent_data::receive::stage::download(&Door::new(transport), CUT, CONTAINER, &path)
            .await?;
    mkdir(&root)?;
    let staged = Arc::new(Store::open(&root, no_keys()));
    let header = unpack(&path, digest.floor, &locator(), &staged, &root)?;
    Ok((folder, header))
}

fn open_door(door: &Arc<StandInDoor>) -> Door<dyn Transport> {
    let transport: Arc<dyn Transport> = door.clone();
    Door::new(transport)
}

#[tokio::test]
async fn a_copy_behind_an_earlier_one_brings_every_byte_of_its_own_files() {
    let door = Arc::new(StandInDoor::uploading());
    let large: Vec<u8> = (0..3 * PAYLOAD_CAP + 17).map(|n| (n % 251) as u8).collect();
    let mut old = large.clone();
    old[5] ^= 1;
    let (_kept, header, files) = part(&[("a/one", b"old".to_vec()), ("a/two", old)]);
    let first = fill(&open_door(&door), CONTAINER, &header, files)
        .await
        .unwrap();
    let (_kept, header, files) = part(&[
        ("a/empty", Vec::new()),
        ("a/one", b"new".to_vec()),
        ("b/two", large.clone()),
        // The same bytes again: two files can be alike.
        ("b/three", b"new".to_vec()),
    ]);
    let second = fill(&open_door(&door), CONTAINER, &header, files)
        .await
        .unwrap();
    assert!(second.end > first.end && second.floor == 0);

    let (folder, got) = receive(&door, second.end).await.unwrap();
    assert_eq!(got, header);
    let read = |name: &str| {
        let path = folder.path().join("part/objects").join(ADDRESS).join(name);
        std::fs::read(path).unwrap()
    };
    assert_eq!(read("a/empty"), b"");
    assert_eq!(read("a/one"), b"new");
    assert_eq!(read("b/three"), b"new");
    assert!(read("b/two") == large, "every byte of the large file");
}

#[tokio::test]
async fn a_copy_after_a_discard_starts_at_the_floor() {
    let door = Arc::new(StandInDoor::uploading());
    let (_kept, header, files) = part(&[("a/one", b"one".to_vec())]);
    let first = fill(&open_door(&door), CONTAINER, &header, files.clone())
        .await
        .unwrap();
    assert_eq!(
        open_door(&door).discard(CONTAINER).await.unwrap(),
        first.end
    );
    let second = fill(&open_door(&door), CONTAINER, &header, files)
        .await
        .unwrap();
    assert_eq!(second.floor, first.end);
    assert_eq!(receive(&door, second.end).await.unwrap().1, header);
}

#[tokio::test]
async fn a_long_list_of_files_takes_several_header_frames() {
    let (_kept, mut header, _) = part(&[]);
    header.files = (0..9_000)
        .map(|n| PartFile {
            name: format!("objects/{ADDRESS}/{n:032}/{n:064}"),
            len: n,
            sha256: format!("{n:064x}"),
        })
        .collect();
    let payloads = header.encode();
    assert!(payloads.len() > 1);
    assert!(payloads.iter().all(|payload| payload.len() <= PAYLOAD));
    let mut read = None;
    for payload in &payloads {
        take_header(&mut read, payload).unwrap();
    }
    let (read, pages) = read.unwrap();
    assert_eq!((read.pages, pages), (payloads.len() as u64, read.pages));
    assert_eq!(read.files, header.files);
    // A page out of its turn is no list.
    let mut broken = None;
    take_header(&mut broken, &payloads[0]).unwrap();
    if payloads.len() > 2 {
        assert!(take_header(&mut broken, &payloads[2]).is_err());
    }
    assert!(take_header(&mut None, &payloads[1]).is_err());
}

#[tokio::test]
async fn a_stream_that_lacks_a_listed_file_or_names_one_elsewhere_is_refused() {
    let door = Arc::new(StandInDoor::uploading());
    let (_kept, mut header, files) = part(&[("a/one", b"one".to_vec())]);
    header.files[0].sha256 = "0".repeat(64);
    let end = fill(&open_door(&door), CONTAINER, &header, files.clone())
        .await
        .unwrap()
        .end;
    let refused = receive(&door, end).await.err().unwrap();
    assert_eq!(refused.code, RefusalCode::ParticipantFailed);

    for name in ["../outside", "objects/00000000000000bb/a/one", "leases/x/y"] {
        header.files[0] = files[0].1.clone();
        header.files[0].name = name.into();
        let end = fill(&open_door(&door), CONTAINER, &header, files.clone())
            .await
            .unwrap()
            .end;
        let refused = receive(&door, end).await.err().unwrap();
        assert_eq!(refused.code, RefusalCode::ParticipantFailed, "{name}");
    }
}

#[tokio::test]
async fn a_file_that_changes_while_it_is_copied_stops_the_copy() {
    let door = Arc::new(StandInDoor::uploading());
    let (_kept, header, files) = part(&[("a/one", b"one".to_vec())]);
    std::fs::write(&files[0].0, b"two").unwrap();
    let refused = fill(&open_door(&door), CONTAINER, &header, files.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::Unavailable);
    std::fs::write(&files[0].0, b"one and more").unwrap();
    assert!(fill(&open_door(&door), CONTAINER, &header, files)
        .await
        .is_err());
}
