use super::*;
use std::io;

fn known(name: &str) -> bool {
    exchangeable().any(|known| known == name)
}

fn extra_name(name: &str) -> bool {
    let path = Path::new(name);
    let mut parts = path.components();
    let Some(Component::Normal(first)) = parts.next() else {
        return false;
    };
    let reserved = first.to_str().is_some_and(|first| {
        known(first)
            || [
                UNDO_DIR,
                EXTERNAL_UNDO_FILE,
                INCOMING_DIR,
                CALLER_FILE,
                PLACING_FILE,
                PLACED_FILE,
                UNDONE_FILE,
            ]
            .contains(&first)
            || first.starts_with(TAKEN_BACK_DIR)
    });
    // Alternate spellings must not evade checks for duplicate or overlapping paths.
    !reserved
        && !name.contains('\0')
        && parts.all(|part| matches!(part, Component::Normal(_)))
        && path.components().collect::<PathBuf>().as_os_str() == path.as_os_str()
}

fn refuse(detail: String) -> Refusal {
    Refusal::InterruptedInstall(detail)
}

impl Plan {
    pub(super) fn extra_moved(&self) -> Vec<String> {
        self.moved
            .iter()
            .filter(|name| !known(name))
            .cloned()
            .collect()
    }

    pub(in super::super) fn add_undo_files(
        &mut self,
        dir: &Path,
        source: &Path,
        earlier: &Plan,
        selection: UndoSelection,
    ) -> Result<(), Refusal> {
        for name in &selection.paths {
            if !extra_name(name) || !check_under(dir, name)? {
                return Err(refuse(format!(
                    "cannot exchange {name:?} from {}",
                    dir.display()
                )));
            }
        }
        let incoming = earlier.moved.iter().filter(|name| !known(name));
        for name in incoming {
            check_under(source, name)?;
            if check_under(dir, name)? && !selection.paths.contains(name) {
                return Err(refuse(format!(
                    "cannot put {name:?} back: it already exists in {}",
                    dir.display()
                )));
            }
            self.names.push(name.clone());
            // Extras go in before the store becomes visible, just like its other files.
            self.placed.insert(0, name.clone());
        }
        for name in selection.paths {
            if !self.placed.contains(&name) {
                self.names.push(name.clone());
            }
            self.moved.push(name);
        }
        self.stayed = selection.stayed;
        if !self.valid_names() {
            return Err(refuse("additional paths to exchange overlap".into()));
        }
        Ok(())
    }

    pub(in super::super) fn valid_names(&self) -> bool {
        let extras: Vec<_> = self.names.iter().filter(|name| !known(name)).collect();
        let listed = |list: &[String]| {
            list.iter().enumerate().all(|(at, name)| {
                known(name) || (extras.contains(&name) && !list[..at].contains(name))
            })
        };
        extras.iter().enumerate().all(|(at, name)| {
            extra_name(name)
                && (self.moved.contains(name) || self.placed.contains(name))
                && extras[..at].iter().all(|other| {
                    !Path::new(name).starts_with(other) && !Path::new(other).starts_with(name)
                })
        }) && listed(&self.moved)
            && listed(&self.placed)
            && (extras.is_empty() || self.takes_back.is_some())
    }

    pub(in super::super) fn check_paths(&self, dir: &Path, undo: &Path) -> Result<(), Refusal> {
        let source = self.source(undo);
        for name in self.names.iter().filter(|name| !known(name)) {
            check_under(dir, name)?;
            check_under(undo, name)?;
            check_under(&source, name)?;
        }
        Ok(())
    }
}

/// A missing component is fine. A link, or something other than a directory in the
/// middle, is not: the move must only touch the tree rooted at `root`.
fn check_under(root: &Path, name: &str) -> io::Result<bool> {
    let mut parts = Path::new(name).components().peekable();
    let mut path = root.to_path_buf();
    loop {
        let needs_dir = parts.peek().is_some();
        match fs::symlink_metadata(&path) {
            Ok(meta) if !meta.is_symlink() && (!needs_dir || meta.is_dir()) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
            _ => {
                return Err(io::Error::other(format!(
                    "{} is a link or not a directory",
                    path.display()
                )))
            }
        }
        let Some(part) = parts.next() else {
            return Ok(true);
        };
        path.push(part);
    }
}

pub(super) fn rename(from: &Path, to: &Path, name: &str) -> io::Result<()> {
    if known(name) {
        return fs::rename(from.join(name), to.join(name));
    }
    check_under(from, name)?;
    if check_under(to, name)? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            to.join(name).display().to_string(),
        ));
    }
    let (source, target) = (from.join(name), to.join(name));
    let parent = target
        .parent()
        .expect("a relative name has a parent in its target");
    let missing: Vec<_> = parent
        .ancestors()
        .take_while(|path| !path.is_dir())
        .collect();
    for path in missing.into_iter().rev() {
        super::super::create_private_dir(path).map_err(io::Error::other)?;
        sync_dir(path.parent().expect("a new parent is below its root"))?;
    }
    fs::rename(&source, &target)?;
    sync_dir(
        source
            .parent()
            .expect("a relative name has a parent in its source"),
    )?;
    sync_dir(parent)
}
