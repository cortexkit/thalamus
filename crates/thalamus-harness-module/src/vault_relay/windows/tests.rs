use super::*;
use std::os::windows::io::AsRawHandle;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::windows::named_pipe::ClientOptions,
};
use windows_sys::Win32::Security::{
    Authorization::{ConvertStringSidToSidW, GetSecurityInfo, SE_KERNEL_OBJECT},
    EqualSid, GetAce, ACCESS_ALLOWED_ACE, ACL, DACL_SECURITY_INFORMATION,
};

fn private_root(parent: &Path, name: &str) -> std::path::PathBuf {
    let root = parent.join(name);
    broca_owner_only::create_dir(&root).unwrap();
    root
}

fn assert_owner_only(pipe: &NamedPipeServer, sid: &str) {
    let (mut acl, mut descriptor) = (ptr::null_mut::<ACL>(), ptr::null_mut());
    // SAFETY: the pipe remains open, and both output pointers address writable storage.
    let status = unsafe {
        GetSecurityInfo(
            pipe.as_raw_handle(),
            SE_KERNEL_OBJECT,
            DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            &mut acl,
            ptr::null_mut(),
            &mut descriptor,
        )
    };
    assert_eq!(status, 0);
    let _descriptor = OwnerDescriptor(descriptor);
    assert!(!acl.is_null());
    // SAFETY: the DACL is part of the descriptor returned by GetSecurityInfo.
    assert_eq!(unsafe { (*acl).AceCount }, 1);
    let mut ace = ptr::null_mut();
    // SAFETY: the DACL contains one entry and `ace` is a writable output pointer.
    assert_ne!(unsafe { GetAce(acl, 0, &mut ace) }, 0);
    let ace = ace.cast::<ACCESS_ALLOWED_ACE>();
    // SAFETY: the ACE's header is present regardless of its kind.
    assert_eq!(
        unsafe { (*ace).Header.AceType },
        0,
        "expected ACCESS_ALLOWED_ACE_TYPE"
    );
    let mut expected = ptr::null_mut();
    let wide: Vec<_> = sid.encode_utf16().chain([0]).collect();
    // SAFETY: the SID string is NUL-terminated and the output pointer is writable.
    assert_ne!(
        unsafe { ConvertStringSidToSidW(wide.as_ptr(), &mut expected) },
        0
    );
    let _expected = OwnerDescriptor(expected);
    // SAFETY: this is an access-allowed ACE; SidStart is the start of its SID.
    let actual = unsafe { ptr::addr_of_mut!((*ace).SidStart).cast() };
    // SAFETY: both SIDs live until the comparison returns.
    assert_ne!(unsafe { EqualSid(actual, expected) }, 0);
}

#[tokio::test(start_paused = true)]
async fn pipe_instances_grant_only_the_owner_and_the_first_claim_is_exclusive() {
    let dir = tempfile::tempdir().unwrap();
    let data = private_root(dir.path(), "data");
    let endpoint = Endpoint::new(&data).unwrap();
    let first = endpoint.claim().await.unwrap();
    assert_owner_only(&first, &endpoint.sid);
    let next = endpoint.create(false).unwrap();
    assert_owner_only(&next, &endpoint.sid);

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
