use super::*;

// Leave room for interactive work and a full exported session (roughly 2 GiB
// for the largest head) plus its temporary serialization copy. Backups must
// not exhaust the shared store volume.
pub(super) const DISK_FLOOR: u64 = 20 * 1024 * 1024 * 1024;
pub(super) const HEAD_CAP: u64 = 64 * 1024 * 1024;
pub(super) const TOTAL_CAP: u64 = 512 * 1024 * 1024;
pub(super) struct Limits {
    pub head: u64,
    pub total: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            head: HEAD_CAP,
            total: TOTAL_CAP,
        }
    }
}

pub(super) trait FreeSpace: Send + Sync {
    fn available(&self, directory: &std::path::Path) -> Result<u64>;
}
pub(super) struct VolumeSpace;
impl FreeSpace for VolumeSpace {
    fn available(&self, directory: &std::path::Path) -> Result<u64> {
        Ok(thalamus_harness::background::available_bytes(directory)?)
    }
}

impl Backup {
    pub(super) fn disk_room(&self) -> Result<()> {
        check_space(self.space.as_ref(), &self.directory)
    }
    pub(super) fn batch_room(&self) -> Result<u64> {
        // Count only bytes Engram has not yet acknowledged. Acknowledged bytes
        // the spool keeps until Engram's cloud copy reaches them are left out:
        // a slow upload must never read as backpressure, and each head holds
        // at most one such batch because its next batch waits for the cloud.
        let pending = self.store.with_conn(|c| {
            c.query_row("SELECT COALESCE(SUM(end-base),0) FROM hs_spool", [], |r| {
                r.get::<_, u64>(0)
            })
        })?;
        let room = self
            .limits
            .total
            .saturating_sub(pending)
            .min(self.limits.head);
        if room <= 4096 {
            return Err("head_backup_backpressure".into());
        }
        Ok(room)
    }
}

fn check_space(space: &dyn FreeSpace, directory: &std::path::Path) -> Result<()> {
    if space.available(directory)? < DISK_FLOOR {
        return Err("head_backup_disk_low".into());
    }
    Ok(())
}

impl Backup {
    pub(super) fn set_space(&mut self, space: Arc<dyn FreeSpace>) {
        self.space = space.clone();
        let directory = self.directory.clone();
        let store = self.store.clone();
        // Recheck at the actual append, after a potentially long move scan.
        // Only head references trigger this free-space check; other references
        // are unchanged.
        let guard = Arc::new(move |reference: &str| {
            let head = store.with_conn(|c| {
                c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM hb_head WHERE ref=?1)",
                    [reference],
                    |r| r.get::<_, bool>(0),
                )
            })?;
            if head {
                check_space(space.as_ref(), &directory)?;
            }
            Ok(())
        });
        self.digests.set_write_guard(guard.clone());
        if let Some(p) = &self.opencode {
            p.engine.digests.set_write_guard(guard);
        }
    }
}
