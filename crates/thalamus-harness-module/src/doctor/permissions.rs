use super::{causes::Problem, count, evidence, finding_saying, path_value, within, Paths};
use cortexkit_doctor::{Finding, PathCategory};
use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

pub(super) fn check(paths: &Paths, out: &mut Vec<Finding>) -> io::Result<()> {
    let root = paths.root();
    let resolved = match within(root, &paths.data_home) {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let mut seen = 0;
    let mut entries = evidence([("folder", path_value(root, PathCategory::Data))]);
    for (name, directory) in [
        ("", true),
        ("store.db", false),
        ("payer", true),
        ("holders", true),
        ("vault-relay", true),
    ] {
        let observed = join(&resolved, name);
        let meta = match fs::symlink_metadata(&observed) {
            Ok(meta) => meta,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if !(if directory {
            meta.is_dir()
        } else {
            meta.is_file()
        }) || meta.permissions().mode() & 0o066 == 0
        {
            continue;
        }
        seen += 1;
        let field = format!("path_{seen}");
        entries.extend(evidence([(
            &field,
            path_value(&join(root, name), PathCategory::Data),
        )]));
    }
    if seen > 0 {
        entries.extend(evidence([("count", count(seen))]));
        finding_saying(
            out,
            "data.permissions",
            None,
            entries,
            [Problem::OthersCanRead(root).into()],
        );
    }
    Ok(())
}

fn join(base: &Path, name: &str) -> std::path::PathBuf {
    if name.is_empty() {
        base.to_path_buf()
    } else {
        base.join(name)
    }
}
