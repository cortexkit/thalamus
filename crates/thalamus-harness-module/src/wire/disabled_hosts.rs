//! Stop carried hosts that this start cannot serve, without creating a launch path for them.

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::holder_launch::compat::Compat;
use crate::runner::{held_ends::HeldHost, Runner};
use thalamus_holder::classify::{classify, classify_found, Classification};
use thalamus_holder::record;

fn private_pi(id: &str) -> bool {
    #[cfg(any(unix, windows))]
    return crate::pi_hosted::sessions::is_session_holder(id);
    #[cfg(not(any(unix, windows)))]
    {
        let _ = id;
        false
    }
}

pub(crate) async fn stop(
    root: &Path,
    config: &crate::config::LaunchConfig,
    compat: &Compat,
    generation: u64,
    secrets: &crate::module_secrets::Secrets,
    runner: &Runner,
    health: &crate::health::Health,
) {
    let dir = thalamus_holder::holders_dir(root);
    let mut disabled = Vec::new();
    if !config.hosts_opencode2() {
        // Each server's runs end with its own holder: one that can't be stopped yet still works
        // on its runs, and the helpers' server can be the only one that runs.
        for id in [
            crate::opencode2::held::HOST_ID,
            crate::opencode2::held::WORKERS_HOST_ID,
        ] {
            disabled.push((
                id.to_owned(),
                record::record_path(&dir, id),
                Some(HeldHost::Opencode2Server {
                    holder_id: id,
                    root: root.to_owned(),
                }),
            ));
        }
    }
    let pi_disabled = config
        .pi
        .as_ref()
        .is_none_or(|pi| pi.hosted_heads.is_none());
    if pi_disabled {
        // With no listed-head supervisor, startup must still retire any previously
        // listed Pi that uses the module's on-demand journal tree.
        let (listed, _) = crate::pi_hosted::read_records(&crate::pi_hosted::folder(root));
        let reserved = crate::pi_hosted::reserved_records(root, listed.values());
        crate::pi_hosted::report_reserved(health, &reserved);
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            let Some(id) = path.file_stem().and_then(|s| s.to_str()).filter(|id| {
                private_pi(id)
                    || id.strip_prefix("pi-").is_some_and(|name| {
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
            health.host(Some(format!("{id}: disabled held host could not be retired")), None);
        }
    })).await;
    #[cfg(any(unix, windows))]
    if pi_disabled {
        match runner.private_host_launches(crate::pi_head::HARNESS) {
            Ok(launches) => crate::pi_hosted::sweep_session_launches(root, &launches),
            Err(error) => {
                tracing::warn!(target: "pi_hosted", %error, "could not read stored Pi launches for cleanup")
            }
        }
    }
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
    let waited = thalamus_holder::hello_wait();
    let classified = if let Some(id) = path
        .file_stem()
        .and_then(|id| id.to_str())
        .filter(|id| private_pi(id))
    {
        let Some(found) = record::read_record(&path)? else {
            return Ok(());
        };
        if found.host_id != id || found.pi.is_none() {
            return Err("not a matching Pi holder record".into());
        }
        if crate::holder_launch::compat::to_replace(compat, &found).is_some()
            && record::absence(&found) != record::Absence::Gone
        {
            Classification::Live(
                thalamus_holder::attached::Attached::attach_to_replace(
                    secrets, &found, generation, waited, compat,
                )
                .await?,
            )
        } else {
            classify_found(secrets, found, generation, waited, tx, None, compat).await
        }
    } else {
        classify(secrets, &path, generation, waited, tx, None, compat).await
    };
    let found = match classified {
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
    if private_pi(&found.host_id) {
        #[cfg(any(unix, windows))]
        if let Some(pi) = &found.pi {
            if let Some(launch) = runner
                .private_host_launches(crate::pi_head::HARNESS)?
                .get(&pi.head)
            {
                runner
                    .park_exited_generation(
                        &launch.session_ref,
                        &pi.head,
                        &pi.launch_token_hash,
                        crate::held_exit::reason_of(
                            found.exit_reason.or(Some(record::ExitReason::Stopped)),
                        ),
                        &Default::default(),
                    )
                    .await?;
            }
        }
    } else if let Some(host) = host.or_else(|| {
        found
            .pi
            .as_ref()
            .map(|pi| HeldHost::PiHead(pi.session_file.clone()))
    }) {
        runner.end_held_runs(&host, "runner_shutdown").await?;
    }
    if record::read_record(&path)?
        .is_some_and(|current| current.holder.identity == found.holder.identity)
    {
        secrets.delete_holder(&found.host_id).await?;
        std::fs::remove_file(path)?;
    }
    Ok(())
}
