use super::*;
use thalamus_harness::test_support::assert_owner_only_pipe;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::windows::named_pipe::ClientOptions,
};
fn private_root(parent: &Path, name: &str) -> std::path::PathBuf {
    let root = parent.join(name);
    broca_owner_only::create_dir(&root).unwrap();
    root
}

#[tokio::test(start_paused = true)]
async fn pipe_instances_grant_only_the_owner_and_the_first_claim_is_exclusive() {
    let dir = tempfile::tempdir().unwrap();
    let data = private_root(dir.path(), "data");
    let endpoint = Endpoint::new(&data).unwrap();
    let first = endpoint.claim().await.unwrap();
    assert_owner_only_pipe(&first);
    let next = endpoint.create(false).unwrap();
    assert_owner_only_pipe(&next);

    let contender = Endpoint::new(&data).unwrap();
    assert_eq!(contender.name, endpoint.name);
    let began = Instant::now();
    assert_eq!(
        contender.claim().await.unwrap_err().raw_os_error(),
        Some(ERROR_ACCESS_DENIED as i32)
    );
    assert_eq!(began.elapsed(), CLAIM_FOR);
    drop((first, next));
    contender.claim().await.unwrap();
}

#[tokio::test]
async fn an_owner_can_round_trip_bytes_over_the_pipe() {
    let dir = tempfile::tempdir().unwrap();
    let endpoint = Endpoint::new(&private_root(dir.path(), "data")).unwrap();
    let mut server = endpoint.claim().await.unwrap();
    let mut client = ClientOptions::new().open(&endpoint.name).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        server.connect().await.unwrap();
        client.write_all(b"request\n").await.unwrap();
        let mut received = [0; 8];
        server.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"request\n");
        server.write_all(b"reply\n").await.unwrap();
        let mut reply = [0; 6];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"reply\n");
    })
    .await
    .unwrap();
}

#[test]
fn the_private_salt_survives_reopen_and_a_bad_one_is_not_rotated() {
    let dir = tempfile::tempdir().unwrap();
    let data = private_root(dir.path(), "data");
    let other = private_root(dir.path(), "other");
    let first = Endpoint::new(&data).unwrap();
    assert_eq!(first.name, Endpoint::new(&data.join(".")).unwrap().name);
    assert_ne!(first.name, Endpoint::new(&other).unwrap().name);
    let salt = data.join(SALT_FILE);
    broca_owner_only::validate(&salt).unwrap();
    fs::write(&salt, b"incomplete").unwrap();
    assert!(Endpoint::new(&data).is_err());
    assert_eq!(fs::read(salt).unwrap(), b"incomplete");
}
