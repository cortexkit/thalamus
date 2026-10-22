//! Only unreferenced module-owned scratch files are disposable. Native storage
//! and files retained by a move or recovery journal are never cleanup targets.
use super::*;
use std::path::Path;

fn references(value: &Value, paths: &mut HashSet<PathBuf>, tokens: &mut HashSet<String>) {
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                if let Some(text) = value.as_str() {
                    if key == "path" || key == "staged" {
                        paths.insert(text.into());
                    }
                    if key == "token" {
                        tokens.insert(text.into());
                    }
                }
                references(value, paths, tokens);
            }
        }
        Value::Array(values) => {
            for value in values {
                references(value, paths, tokens);
            }
        }
        _ => {}
    }
}

fn owned_name(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    let Some(rest) = name
        .strip_prefix("opencode-")
        .or_else(|| name.strip_prefix("head-"))
    else {
        return false;
    };
    rest.split_once('.')
        .is_some_and(|(id, _)| uuid::Uuid::parse_str(id).is_ok())
}

impl Backup {
    pub(super) fn clean_startup(&self) -> Result<()> {
        let mut paths = HashSet::new();
        let mut tokens = HashSet::new();
        for (table, column) in [
            ("hb_state", "state"),
            ("hb_move", "state"),
            ("oc_agent_bundle", "bundle"),
            ("oc_agent_stream", "segment"),
        ] {
            let values: Vec<String> = self.store.with_conn(|c| {
                if !c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
                    [table],
                    |r| r.get::<_, bool>(0),
                )? {
                    return Ok(Vec::new());
                }
                let mut q = c.prepare(&format!("SELECT {column} FROM {table}"))?;
                let rows = q.query_map([], |r| r.get(0))?;
                rows.collect()
            })?;
            for value in values {
                let Ok(value) = serde_json::from_str::<Value>(&value) else {
                    // Unknown references must be preserved, not interpreted as garbage.
                    tracing::warn!(table, "backup cleanup deferred: unreadable reference state");
                    return Ok(());
                };
                references(&value, &mut paths, &mut tokens);
            }
        }
        self.store.with_conn(|c| {
            if c.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='oc_rows_prepare')",[],|r|r.get::<_,bool>(0))? {
                let orphaned: Vec<String> = {
                    let mut q = c.prepare("SELECT token FROM oc_rows_prepare")?;
                    let rows = q.query_map([],|r|r.get::<_,String>(0))?;
                    rows.collect::<rusqlite::Result<Vec<_>>>()?.into_iter().filter(|t|!tokens.contains(t)).collect()
                };
                for token in orphaned {
                    c.execute("DELETE FROM oc_rows_pending WHERE token=?1",[&token])?;
                    c.execute("DELETE FROM oc_rows_prepare WHERE token=?1",[&token])?;
                }
                // The scan tables sit in the attached scan file.
                if c.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_list WHERE name='hb_scan_delta')",[],|r|r.get::<_,bool>(0))? {
                    c.execute("DELETE FROM hb_scan_delta WHERE token NOT IN (SELECT token FROM oc_rows_prepare)",[])?;
                    c.execute("DELETE FROM hb_scan_cut WHERE token NOT IN (SELECT token FROM oc_rows_prepare)",[])?;
                }
            }
            Ok(())
        })?;
        for entry in std::fs::read_dir(&self.directory)? {
            let entry = entry?;
            let path = entry.path();
            if !owned_name(&path) {
                continue;
            }
            if entry.file_type()?.is_dir() {
                if paths.contains(&path) {
                    if let Err(error) = self.digests.clean_files(&path) {
                        tracing::warn!(path = %path.display(), %error, "backup spool cleanup deferred");
                    }
                } else {
                    self.digests.forget(&path)?;
                    std::fs::remove_dir_all(&path)?;
                }
                continue;
            }
            if !entry.file_type()?.is_file() || paths.contains(&path) {
                continue;
            }
            let companion = path.to_str().and_then(|s| {
                ["-wal", "-shm", "-journal"]
                    .into_iter()
                    .find_map(|suffix| s.strip_suffix(suffix))
            });
            if companion.is_some_and(|base| paths.contains(Path::new(base))) {
                continue;
            }
            std::fs::remove_file(path)?;
        }
        Ok(())
    }
}
