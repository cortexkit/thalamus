//! Stop carried hosts that this start cannot serve, without creating a launch path for them.

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::holder::classify::{classify, Classification};
use crate::holder::{compat::Compat, record};
use crate::runner::{held_ends::HeldHost, Runner};

pub(crate) async fn stop(
    root: &Path,
    config: &crate::config::LaunchConfig,
    compat: &Compat,
    generation: u64,
    secrets: &crate::module_secrets::Secrets,
    runner: &Runner,
    health: &crate::health::Health,
) {
    let dir = crate::holder::holders_dir(root);
    let mut disabled = Vec::new();
    if config.opencode2.is_none() {
        let id = crate::opencode2::held::HOST_ID;
        disabled.push((
            id.to_owned(),
            record::record_path(&dir, id),
            Some(HeldHost::Opencode2),
        ));
    }
    if config
        .pi
        .as_ref()
        .is_none_or(|pi| pi.hosted_heads.is_none())
    {
        // With no listed-head supervisor, startup must still retire any previously
        // listed Pi that uses the module's on-demand journal tree.
        let (listed, _) = crate::pi_hosted::read_records(&crate::pi_hosted::folder(root));
        let reserved = crate::pi_hosted::reserved_records(root, listed.values());
        crate::pi_hosted::report_reserved(health, &reserved);
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            let Some(id) = path.file_stem().and_then(|s| s.to_str()).filter(|id| {
                id.strip_prefix("pi-").is_some_and(|name| {
                    crate::pi_hosted::valid_name(name)
                        && (config.pi.is_none() || reserved.contains_key(name))
                })
            }) else {
                continue;
            };
            if path.extension().is_none_or(|ext| ext != "json") {
                continue;
            }
            disabled.push((id.to_owned(), path, None));
        }
    }
    futures_util::future::join_all(disabled.into_iter().map(|(id, path, host)| async move {
        if let Err(error) = stop_one(path, host, compat, generation, secrets, runner).await {
            tracing::warn!(target: "lifecycle", host = %id, %error, "a disabled held host could not be retired");
            health.host(Some(format!("{id}: disabled held host could not be retired")));
        }
    })).await;
}

async fn stop_one(
    path: PathBuf,
    host: Option<HeldHost>,
    compat: &Compat,
    generation: u64,
    secrets: &crate::module_secrets::Secrets,
    runner: &Runner,
) -> Result<(), crate::Error> {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let waited = crate::holder::hello_wait();
    let found = match classify(secrets, &path, generation, waited, tx, None, compat).await {
        Classification::Absent => return Ok(()),
        Classification::Unknown(error) => return Err(error.into()),
        Classification::Gone(found) => found,
        Classification::Live(attached) | Classification::Ended(attached, _) => {
            // Ask the holder to stop at this module's generation, as in normal shutdown.
            // The holder rejects a stale generation and gives the host time to exit.
            if attached.ended().is_none() {
                attached.stop("shutdown").await?;
            }
            let bound = Duration::from_secs(20);
            let deadline = tokio::time::Instant::now() + bound;
            let _ = attached.end(bound).await;
            loop {
                if record::absence(&attached.record) == record::Absence::Gone {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err("the stopped holder and its processes are not proven gone".into());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            attached.record.clone()
        }
    };
    let host = host.or_else(|| {
        found
            .pi
            .as_ref()
            .map(|pi| HeldHost::PiHead(pi.session_file.clone()))
    });
    if let Some(host) = host {
        runner.end_held_runs(&host, "runner_shutdown").await?;
    }
    if record::read_record(&path)?
        .is_some_and(|current| current.holder.identity == found.holder.identity)
    {
        secrets
            .delete(&crate::module_secrets::holder_name(&found.host_id))
            .await?;
        std::fs::remove_file(path)?;
    }
    Ok(())
}
