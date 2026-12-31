//! Read-only census of the executable this Pi-only fixture owns, not of mutable Pi text.
use super::*;
use std::os::unix::fs::MetadataExt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ImageFile {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl ImageFile {
    fn read(path: &Path) -> std::io::Result<Self> {
        let path = std::fs::canonicalize(path)?;
        let metadata = std::fs::metadata(&path)?;
        Ok(Self {
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }

    fn same_file(&self, other: &Self) -> bool {
        self.device == other.device && self.inode == other.inode
    }
}

#[derive(Debug)]
pub(super) struct PrivateNode {
    image: ImageFile,
    /// Processes of this user that ran before the file existed and hide their executable, as
    /// a CI machine's own services can. None of them runs this file.
    hidden_before: Vec<ProcessIdentity>,
}

impl PrivateNode {
    /// A separate inode, not a hard link: every module-started Pi then has a unique,
    /// owner-created executable image even after Pi overwrites its title and arguments.
    pub(super) fn create(root: &Path, source: &Path) -> Self {
        let source = std::fs::canonicalize(source).unwrap();
        let folder = root.join("private-node/bin");
        scratch::create_private_dir_all(&folder).unwrap();
        let destination = folder.join("node");
        assert!(!destination.exists());
        let hidden_before = processes_with_a_hidden_image();
        let copy_style = copy_node(&source, &destination).unwrap();
        let private = Self {
            image: ImageFile::read(&destination).unwrap(),
            hidden_before,
        };
        let original = ImageFile::read(&source).unwrap();
        assert!(
            !private.image.same_file(&original),
            "private Node must not be a hard link"
        );
        let expected = std::fs::metadata(&source).unwrap();
        let actual = std::fs::metadata(&private.image.path).unwrap();
        assert_eq!(actual.len(), expected.len());
        let digest = thalamus_harness_module::holder_launch::digest::file_digest;
        let copied_digest = digest(&private.image.path).unwrap();
        assert_eq!(copied_digest, digest(&source).unwrap());
        // The first launch can trigger macOS executable checks. Finish it before any timer.
        let version = Command::new(&private.image.path)
            .arg("--version")
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .output()
            .unwrap();
        assert!(
            version.status.success(),
            "private Node could not launch; no signature workaround: {}",
            String::from_utf8_lossy(&version.stderr)
        );
        assert!(String::from_utf8_lossy(&version.stdout)
            .trim()
            .starts_with('v'));
        eprintln!(
            "PRIVATE_NODE_COPY {}",
            json!({"source_device":original.device,
            "source_inode":original.inode,"private_device":private.image.device,
            "private_inode":private.image.inode,"bytes":actual.len(),
            "digest":copied_digest,"version":String::from_utf8_lossy(&version.stdout).trim(),
                "separate_file":true,"copy_style":copy_style,"warm_launch_succeeded":true})
        );
        private
    }

    pub(super) fn folder(&self) -> &Path {
        self.image.path.parent().unwrap()
    }

    pub(super) fn image_path(&self) -> &Path {
        &self.image.path
    }

    /// This sees every Pi this rig's module can start, recorded or not, because its
    /// configured Node is this private file. It makes no claim about Pis launched by
    /// anyone else. Pi removes its marker from `ps` when it changes its process title,
    /// so neither that marker nor any other host-controlled text identifies a process.
    /// `expected` is used only to report mismatches, never to select candidates.
    pub(super) fn census(&self, expected: &[ProcessIdentity]) -> Vec<ProcessIdentity> {
        assert_eq!(
            ImageFile::read(&self.image.path).unwrap(),
            self.image,
            "the fixture's private Node file was replaced"
        );
        let uid = thalamus_harness::process_identity::current_uid().unwrap();
        let mut candidates = Vec::new();
        for pid in candidate_pids().expect("enumerate this user's kernel processes") {
            let before = match read_identity(pid) {
                Ok(Some(identity)) => identity,
                Ok(None) => continue,
                Err(error) => panic!("cannot prove a complete Pi census: identity {pid}: {error}"),
            };
            if before.uid != uid || self.hidden_before.contains(&before) {
                continue;
            }
            let Some(actual) = image_unless_gone(
                pid,
                || executable_image(pid),
                || proven_gone(&before),
                IMAGE_WITHIN,
            ) else {
                continue;
            };
            let after = read_identity(pid).unwrap_or_else(|error| {
                panic!("cannot prove a complete Pi census: recheck {pid}: {error}")
            });
            candidates.push(Candidate {
                before,
                actual,
                after,
            });
        }
        assert_eq!(
            ImageFile::read(&self.image.path).unwrap(),
            self.image,
            "the fixture's private Node file changed during the census"
        );
        let found = selected(&self.image, &candidates);
        let mut expected = expected.to_vec();
        expected.sort_by_key(|identity| identity.pid);
        if found != expected {
            for candidate in &candidates {
                eprintln!(
                    "PI_CENSUS_PREDICATE {}",
                    json!({"pid":candidate.before.pid,
                    "start":candidate.before.start,"uid_matches":candidate.before.uid==uid,
                    "same_path":candidate.actual.path==self.image.path,
                    "same_device":candidate.actual.device==self.image.device,
                    "same_inode":candidate.actual.inode==self.image.inode,
                    "identity_stable":candidate.after.as_ref()==Some(&candidate.before)})
                );
            }
            eprintln!(
                "PI_CENSUS_SET {}",
                json!({"observed":found,"expected":expected})
            );
        }
        found
    }
}

impl Drop for PrivateNode {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_file(&self.image.path) {
            if error.kind() != std::io::ErrorKind::NotFound {
                eprintln!(
                    "private Node cleanup failed for {}: {error}",
                    self.image.path.display()
                );
            }
        }
    }
}

/// How long a live process may go without a readable executable image before the census
/// gives up on it.
const IMAGE_WITHIN: std::time::Duration = std::time::Duration::from_secs(2);

/// The executable image of process `pid`, or `None` once the process is proven gone.
///
/// An exiting process gives up its image a moment before the kernel reports it gone: on
/// Linux `/proc/<pid>/exe` stops resolving when the address space is released, which is
/// before the task becomes a zombie. So an image that can't be read is asked for again
/// until the process is proven gone. A process that keeps running for `within` with no
/// readable image can't be classified, and the census can't be called complete.
fn image_unless_gone(
    pid: u32,
    mut image: impl FnMut() -> std::io::Result<ImageFile>,
    mut gone: impl FnMut() -> bool,
    within: std::time::Duration,
) -> Option<ImageFile> {
    let deadline = std::time::Instant::now() + within;
    loop {
        let error = match image() {
            Ok(image) => return Some(image),
            Err(error) => error,
        };
        if gone() {
            return None;
        }
        if std::time::Instant::now() >= deadline {
            panic!("cannot prove a complete Pi census: image {pid}: {error}");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

fn processes_with_a_hidden_image() -> Vec<ProcessIdentity> {
    let uid = thalamus_harness::process_identity::current_uid().unwrap();
    let pids = candidate_pids().expect("enumerate this user's kernel processes");
    let hidden = |pid: &u32| {
        executable_image(*pid)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied)
    };
    let identities = pids.into_iter().filter(hidden).map(read_identity);
    let identities = identities.filter_map(|identity| identity.ok().flatten());
    identities.filter(|identity| identity.uid == uid).collect()
}

struct Candidate {
    before: ProcessIdentity,
    actual: ImageFile,
    after: Option<ProcessIdentity>,
}

fn selected(image: &ImageFile, candidates: &[Candidate]) -> Vec<ProcessIdentity> {
    let mut found: Vec<_> = candidates
        .iter()
        .filter_map(|candidate| {
            confirmed(
                image,
                &candidate.actual,
                &candidate.before,
                candidate.after.as_ref(),
            )
        })
        .collect();
    found.sort_by_key(|identity| identity.pid);
    found
}

fn confirmed(
    expected: &ImageFile,
    actual: &ImageFile,
    before: &ProcessIdentity,
    after: Option<&ProcessIdentity>,
) -> Option<ProcessIdentity> {
    // Resolve the path as well as checking its file identity. A same-inode alias is
    // still the private executable; a same-path replacement with another inode is not.
    let same_path = actual.path == expected.path;
    if same_path != expected.same_file(actual) {
        eprintln!(
            "PI_IMAGE_PREDICATE {}",
            json!({"pid":before.pid,"start":before.start,
            "same_path":same_path,"same_file":expected.same_file(actual),
            "identity_stable":after==Some(before)})
        );
    }
    (expected.same_file(actual) && after == Some(before)).then(|| before.clone())
}

#[cfg(target_os = "macos")]
fn copy_node(source: &Path, destination: &Path) -> std::io::Result<&'static str> {
    use std::os::unix::ffi::OsStrExt;
    let c_path = |path: &Path| {
        std::ffi::CString::new(path.as_os_str().as_bytes())
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))
    };
    let source_c = c_path(source)?;
    let destination_c = c_path(destination)?;
    // SAFETY: both paths are NUL-terminated and remain live for this clone operation.
    let cloned = unsafe { libc::clonefile(source_c.as_ptr(), destination_c.as_ptr(), 0) };
    if cloned == 0 {
        return Ok("filesystem_clone");
    }
    let error = std::io::Error::last_os_error();
    if !matches!(
        error.raw_os_error(),
        Some(libc::ENOTSUP) | Some(libc::EXDEV)
    ) {
        return Err(error);
    }
    thalamus_harness::test_support::write_executable(destination, std::fs::File::open(source)?)?;
    Ok("plain_copy_volume_unsupported")
}

#[cfg(target_os = "linux")]
fn copy_node(source: &Path, destination: &Path) -> std::io::Result<&'static str> {
    let status = Command::new("/bin/cp")
        .args(["--reflink=auto", "--preserve=mode"])
        .arg(source)
        .arg(destination)
        .status()?;
    if !status.success() {
        return Err(std::io::Error::other("private Node copy failed"));
    }
    Ok("reflink_auto")
}

#[cfg(target_os = "macos")]
fn candidate_pids() -> std::io::Result<Vec<u32>> {
    // libproc.h's UID-filtered list selector is not exported by the pinned libc crate.
    const PROC_UID_ONLY: u32 = 4;
    let uid = thalamus_harness::process_identity::current_uid().map_err(std::io::Error::other)?;
    let mut buffer = vec![0i32; 4096];
    loop {
        let capacity = buffer.len() * std::mem::size_of::<i32>();
        // SAFETY: the buffer is writable for capacity bytes; the kernel filters by UID.
        let read = unsafe {
            libc::proc_listpids(
                PROC_UID_ONLY,
                uid,
                buffer.as_mut_ptr().cast(),
                capacity as i32,
            )
        };
        if read < 0 {
            return Err(std::io::Error::last_os_error());
        }
        if read == 0 {
            return Err(std::io::Error::other(
                "kernel user-process inventory is empty",
            ));
        }
        if read as usize + 16 * std::mem::size_of::<i32>() < capacity {
            buffer.truncate(read as usize / std::mem::size_of::<i32>());
            return Ok(buffer
                .into_iter()
                .filter(|pid| *pid > 1)
                .map(|pid| pid as u32)
                .collect());
        }
        if buffer.len() >= 1 << 20 {
            return Err(std::io::Error::other("process inventory exceeds bound"));
        }
        buffer.resize(buffer.len() * 2, 0);
    }
}

#[cfg(target_os = "linux")]
fn candidate_pids() -> std::io::Result<Vec<u32>> {
    let uid = thalamus_harness::process_identity::current_uid().map_err(std::io::Error::other)?;
    let mut pids = Vec::new();
    for entry in std::fs::read_dir("/proc")? {
        let entry = entry?;
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse().ok())
        else {
            continue;
        };
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if pid > 1 && metadata.uid() == uid {
            pids.push(pid);
        }
    }
    Ok(pids)
}

#[cfg(target_os = "macos")]
fn executable_image(pid: u32) -> std::io::Result<ImageFile> {
    use std::os::unix::ffi::OsStrExt;
    let mut bytes = [0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    // SAFETY: the kernel receives the actual capacity of this initialized output buffer.
    let read =
        unsafe { libc::proc_pidpath(pid as i32, bytes.as_mut_ptr().cast(), bytes.len() as u32) };
    if read <= 0 {
        return Err(std::io::Error::last_os_error());
    }
    let end = bytes
        .iter()
        .position(|byte| *byte == 0)
        .ok_or_else(|| std::io::Error::other("unterminated kernel executable path"))?;
    ImageFile::read(Path::new(std::ffi::OsStr::from_bytes(&bytes[..end])))
}

#[cfg(target_os = "linux")]
fn executable_image(pid: u32) -> std::io::Result<ImageFile> {
    let link = PathBuf::from(format!("/proc/{pid}/exe"));
    let metadata = std::fs::metadata(&link)?;
    let path = std::fs::read_link(&link)?;
    // Unrelated unlinked images still expose their kernel device/inode through /proc.
    let path = std::fs::canonicalize(&path).unwrap_or(path);
    Ok(ImageFile {
        path,
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

/// A process caught while exiting has no image for a moment and is not yet reported gone.
/// The census waits for one or the other; it doesn't fail on the first unreadable image.
#[test]
fn a_process_caught_exiting_is_left_out_once_it_is_proven_gone() {
    let mut reads = 0;
    let mut asked = 0;
    let found = image_unless_gone(
        101,
        || {
            reads += 1;
            Err(std::io::Error::from_raw_os_error(libc::ENOENT))
        },
        || {
            asked += 1;
            asked == 3
        },
        std::time::Duration::from_secs(30),
    );
    assert_eq!(found, None);
    assert_eq!((reads, asked), (3, 3));
}

/// A process that keeps running with no readable image is never taken for gone.
#[test]
#[should_panic(expected = "cannot prove a complete Pi census: image 101")]
fn a_running_process_with_no_readable_image_fails_the_census() {
    image_unless_gone(
        101,
        || Err(std::io::Error::from_raw_os_error(libc::ENOENT)),
        || false,
        std::time::Duration::from_millis(30),
    );
}

#[test]
fn an_unrecorded_process_using_the_private_file_is_in_the_census() {
    let image = ImageFile {
        path: "/private-fixture/node".into(),
        device: 7,
        inode: 11,
    };
    let original = ProcessIdentity {
        pid: 101,
        start: "100:1".into(),
        group: 90,
        uid: 501,
    };
    let unrecorded = ProcessIdentity {
        pid: 102,
        start: "100:2".into(),
        group: 90,
        uid: 501,
    };
    let alias = ImageFile {
        path: "/private-fixture/node-alias".into(),
        ..image.clone()
    };
    let found = selected(
        &image,
        &[
            Candidate {
                before: original.clone(),
                actual: image.clone(),
                after: Some(original.clone()),
            },
            Candidate {
                before: unrecorded.clone(),
                actual: alias,
                after: Some(unrecorded.clone()),
            },
        ],
    );
    assert_eq!(found, [original, unrecorded]);
}

#[test]
fn matching_path_text_is_not_a_matching_executable_file() {
    let image = ImageFile {
        path: "/private-fixture/node".into(),
        device: 7,
        inode: 11,
    };
    let identity = ProcessIdentity {
        pid: 101,
        start: "100:1".into(),
        group: 90,
        uid: 501,
    };
    for replacement in [
        ImageFile {
            inode: 12,
            ..image.clone()
        },
        ImageFile {
            device: 8,
            ..image.clone()
        },
    ] {
        assert!(confirmed(&image, &replacement, &identity, Some(&identity)).is_none());
    }
}

#[test]
fn a_pid_reused_between_image_and_identity_reads_is_not_in_the_census() {
    let image = ImageFile {
        path: "/private-fixture/node".into(),
        device: 7,
        inode: 11,
    };
    let first = ProcessIdentity {
        pid: 101,
        start: "100:1".into(),
        group: 90,
        uid: 501,
    };
    for after in [
        Some(ProcessIdentity {
            start: "101:1".into(),
            ..first.clone()
        }),
        Some(ProcessIdentity {
            pid: 102,
            ..first.clone()
        }),
        Some(ProcessIdentity {
            uid: 502,
            ..first.clone()
        }),
        None,
    ] {
        assert!(confirmed(&image, &image, &first, after.as_ref()).is_none());
    }
}
