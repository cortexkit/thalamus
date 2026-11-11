//! Private crash-hook transport fault: an owner-only marker makes the reader see EOF.
//! Normal connection-loss handling still records interrupted runs before stopping hosts;
//! the reader does not choose a shutdown policy or change any shutdown deadline.

use std::{
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::PathBuf,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, ReadBuf};

const MARKER: &str = "runner-close-control.trigger";

pub(super) struct Reader<R> {
    inner: R,
    root: PathBuf,
    identity: Option<thalamus_harness::process_identity::ProcessIdentity>,
    tick: tokio::time::Interval,
}

impl<R> Reader<R> {
    pub(super) fn new(inner: R, root: PathBuf) -> Self {
        Self {
            inner,
            root,
            identity: thalamus_harness::process_identity::read_identity(std::process::id())
                .ok()
                .flatten(),
            tick: tokio::time::interval(Duration::from_millis(50)),
        }
    }

    fn triggered(&self) -> bool {
        // The daemon supplies this module's state root. Neither a path from an RPC nor
        // a marker outside that root can select the transport to close.
        let Some(identity) = &self.identity else {
            return false;
        };
        let private = |metadata: &std::fs::Metadata| {
            metadata.uid() == identity.uid && metadata.mode() & 0o077 == 0
        };
        let Ok(root) = std::fs::symlink_metadata(&self.root) else {
            return false;
        };
        if !root.is_dir() || !private(&root) {
            return false;
        }
        let Ok(file) = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(self.root.join(MARKER))
        else {
            return false;
        };
        if !file.metadata().is_ok_and(|metadata| {
            metadata.is_file() && metadata.len() <= 1024 && private(&metadata)
        }) {
            return false;
        }
        let target: Option<thalamus_harness::process_identity::ProcessIdentity> =
            serde_json::from_reader(file).ok();
        target.is_some() && target == self.identity
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Reader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.tick.poll_tick(cx).is_ready() && self.triggered() {
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn only_an_owner_private_regular_marker_inside_the_state_root_closes_the_reader() {
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let reader = Reader::new(tokio::io::empty(), root.path().to_path_buf());
        let marker = root.path().join(MARKER);
        assert!(!reader.triggered());
        std::fs::write(&marker, serde_json::to_vec(&reader.identity).unwrap()).unwrap();
        std::fs::set_permissions(&marker, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(
            !reader.triggered(),
            "a shared marker authorized a transport fault"
        );
        std::fs::set_permissions(&marker, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(reader.triggered());
        std::fs::remove_file(&marker).unwrap();
        let outside = tempfile::NamedTempFile::new().unwrap();
        std::os::unix::fs::symlink(outside.path(), &marker).unwrap();
        assert!(
            !reader.triggered(),
            "a marker symlink escaped the private root"
        );
    }
}
