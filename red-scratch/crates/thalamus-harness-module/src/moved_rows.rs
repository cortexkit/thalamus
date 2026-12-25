//! The history of a session moved onto this runner from another host, as rows to take in.
//!
//! A session moved from OpenCode 1 can hold more than a hundred thousand messages. The
//! runner's index of a session (ordinals, digests, part numbers) can only be built by
//! going through its rows in order, and a first driver pass over a session the runner
//! stores nothing of would list the whole session from the shared OpenCode 2 server to do
//! that, holding every row in memory. The move already holds the session's messages in a
//! file, one per line, oldest first, in the shape the server's API serves them. So
//! `ck-thalamus-harness install-moved-rows --data <module data folder> --session <id>
//! --from <rows.jsonl>` checks that file and puts it in the module's `moved-rows` folder,
//! and the driver's first pass over the session takes the file in through the same intake
//! a server read goes through, a batch at a time, after checking a bounded sample of it
//! against the server (`crate::opencode2::driver`). A file once taken is renamed
//! `<session id>.jsonl.taken` and never read again.
//!
//! The command works whether the module is running or stopped. It reads the file as a
//! stream, never whole into memory.

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};

use serde_json::Value;

pub const SUBCOMMAND: &str = "install-moved-rows";

const LINE_BYTES: usize = 64 * 1024 * 1024;
const FILE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const FILE_ROWS: usize = 2_000_000;
const ID_BYTES: usize = 1024;

/// The folder, under the module's data folder, where moved sessions' rows wait.
pub fn folder(root: &Path) -> PathBuf {
    root.join("moved-rows")
}

/// A session id as a file name: letters, digits, `_` and `-`, as session ids are, so the
/// name is valid on every system and can't leave the folder.
fn checked(session: &str) -> Result<&str, String> {
    let valid = !session.is_empty()
        && session.len() <= 128
        && session
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if !valid {
        return Err(format!("{session:?} isn't a session id"));
    }
    Ok(session)
}

/// Where `session`'s rows wait.
pub(crate) fn file(dir: &Path, session: &str) -> Result<PathBuf, String> {
    Ok(dir.join(format!("{}.jsonl", checked(session)?)))
}

/// Where `session`'s rows are kept once they are taken in.
fn taken_file(dir: &Path, session: &str) -> Result<PathBuf, String> {
    Ok(dir.join(format!("{}.jsonl.taken", checked(session)?)))
}

/// The rows file waiting for `session`, if there is one.
pub(crate) fn waiting(dir: &Path, session: &str) -> Result<Option<PathBuf>, String> {
    let path = file(dir, session)?;
    match std::fs::metadata(&path) {
        Ok(meta) if meta.is_file() => Ok(Some(path)),
        Ok(_) => Err(format!("{} isn't a file", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("reading {}: {error}", path.display())),
    }
}

/// Give `from` the name `to` in the same folder, never replacing a file already named
/// `to`. A hard link fails when its name exists, on Windows, Linux and macOS alike, which
/// a plain rename doesn't (it replaces the target on every one of them).
fn rename_new(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::hard_link(from, to)?;
    std::fs::remove_file(from)
}

/// Rename `session`'s rows file once it is taken in, so no pass reads it again. The file
/// is kept beside the others as a record of what was taken in; a name an earlier taken
/// file already has gets a number after it.
pub(crate) fn mark_taken(dir: &Path, session: &str) -> Result<PathBuf, String> {
    let from = file(dir, session)?;
    let first = taken_file(dir, session)?;
    let mut target = first.clone();
    for n in 1..=1000u32 {
        match rename_new(&from, &target) {
            Ok(()) => return Ok(target),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                target = PathBuf::from(format!("{}.{n}", first.display()));
            }
            Err(error) => return Err(format!("renaming {}: {error}", from.display())),
        }
    }
    Err(format!(
        "renaming {}: every taken name is in use",
        from.display()
    ))
}

/// A rows file read one line at a time.
pub(crate) struct Lines<R = std::io::BufReader<std::fs::File>> {
    reader: R,
    /// The line read last, kept to read the next one into.
    line: Vec<u8>,
    bytes: u64,
    pending: bool,
    /// How many lines were read.
    pub(crate) read: usize,
}

impl Lines {
    pub(crate) fn open(path: &Path) -> Result<Self, String> {
        let file = std::fs::File::open(path)
            .map_err(|error| format!("reading {}: {error}", path.display()))?;
        Ok(Self::new(std::io::BufReader::new(file)))
    }
}

impl<R: BufRead> Lines<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            line: Vec::new(),
            bytes: 0,
            pending: false,
            read: 0,
        }
    }

    /// Fill one line without allocating past the cap, even without a newline.
    fn advance(&mut self) -> Result<bool, String> {
        if std::mem::take(&mut self.pending) {
            return Ok(true);
        }
        self.line.clear();
        let at = self.read + 1;
        loop {
            let buf = self
                .reader
                .fill_buf()
                .map_err(|error| format!("line {at}: {error}"))?;
            if buf.is_empty() {
                break;
            }
            if self.read == FILE_ROWS {
                return Err(format!("moved rows exceed {FILE_ROWS} lines"));
            }
            let newline = buf.iter().position(|b| *b == b'\n');
            let take = newline.map_or(buf.len(), |at| at + 1);
            if take > LINE_BYTES - self.line.len() {
                return Err(format!("line {at} exceeds {LINE_BYTES} bytes"));
            }
            if take as u64 > FILE_BYTES - self.bytes {
                return Err(format!("moved rows exceed {FILE_BYTES} bytes"));
            }
            self.line.extend_from_slice(&buf[..take]);
            self.reader.consume(take);
            self.bytes += take as u64;
            if newline.is_some() {
                break;
            }
        }
        if self.line.is_empty() {
            return Ok(false);
        }
        self.read += 1;
        Ok(true)
    }

    fn row(&self) -> Result<Value, String> {
        let row = serde_json::from_slice(&self.line)
            .map_err(|error| format!("line {}: {error}", self.read))?;
        checked_id(&row, self.read)?;
        Ok(row)
    }

    /// The next line's message, or `None` at the end of the file.
    pub(crate) fn next_row(&mut self) -> Result<Option<Value>, String> {
        self.advance()?.then(|| self.row()).transpose()
    }

    /// The next batch is bounded by both row count and encoded bytes.
    pub(crate) fn next_rows(&mut self, n: usize) -> Result<Vec<Value>, String> {
        let mut rows = Vec::with_capacity(n);
        let mut bytes = 0;
        while rows.len() < n && self.advance()? {
            if self.line.len() > LINE_BYTES - bytes {
                self.pending = true;
                break;
            }
            bytes += self.line.len();
            rows.push(self.row()?);
        }
        Ok(rows)
    }

    /// Read past the next `n` lines without decoding them.
    pub(crate) fn skip(&mut self, n: usize) -> Result<(), String> {
        for _ in 0..n {
            if !self.advance()? {
                break;
            }
        }
        Ok(())
    }
}

/// One line of the rows file, checked when it is read.
fn checked_id(value: &Value, at: usize) -> Result<&str, String> {
    match value["id"].as_str() {
        Some(id) if id.len() > ID_BYTES => Err(format!("line {at}: id exceeds {ID_BYTES} bytes")),
        Some(id) if !id.is_empty() => Ok(id),
        _ => Err(format!("line {at} is no message with an id")),
    }
}

fn line_id(line: &[u8], at: usize) -> Result<String, String> {
    // Survey only needs an ID for most rows; skip the rest without building Values.
    #[derive(serde::Deserialize)]
    struct IdOnly {
        id: String,
    }
    if line.iter().copied().find(|b| !b.is_ascii_whitespace()) != Some(b'{') {
        return Err(format!("line {at} is no message with an id"));
    }
    let IdOnly { id } =
        serde_json::from_slice(line).map_err(|error| format!("line {at}: {error}"))?;
    if id.is_empty() || id.len() > ID_BYTES {
        return Err(format!("line {at}: id must be 1 to {ID_BYTES} bytes"));
    }
    Ok(id)
}

/// What a check of a rows file found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Checked {
    pub lines: usize,
    pub first: String,
    pub last: String,
}

/// Check the rows read from `input` (every line one JSON message with an id, no id twice,
/// at least one line), copying each checked line to `out`. Only the ids are kept, not the
/// messages.
fn check_copy(input: impl BufRead, mut out: impl Write) -> Result<Checked, String> {
    let mut seen = HashSet::new();
    let mut first = None;
    let mut last = String::new();
    let mut input = Lines::new(input);
    while let Some(row) = input.next_row()? {
        let lines = input.read;
        let id = checked_id(&row, lines)?.to_owned();
        if !seen.insert(id.clone()) {
            return Err(format!("line {lines}: message {id} is listed twice"));
        }
        out.write_all(&input.line)
            .map_err(|error| error.to_string())?;
        first.get_or_insert_with(|| id.clone());
        last = id;
    }
    let first = first.ok_or("the file holds no message")?;
    Ok(Checked {
        lines: input.read,
        first,
        last,
    })
}

fn check_uninstalled(dir: &Path, session: &str, path: &Path) -> Result<(), String> {
    if path.exists() {
        return Err(format!("moved rows already wait for {session}"));
    }
    if taken_file(dir, session)?.exists() {
        return Err(format!("moved rows of {session} were already taken in"));
    }
    Ok(())
}

fn lock_install(dir: &Path) -> Result<std::fs::File, String> {
    let path = dir.join(".install.lock");
    #[cfg(unix)]
    let mut options = std::fs::OpenOptions::new();
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(&path)
        .map_err(|error| format!("opening {}: {error}", path.display()))?;
    file.lock()
        .map_err(|error| format!("locking {}: {error}", path.display()))?;
    Ok(file)
}

/// Check the rows file `from` and put a copy in the folder for `session`, owner-only.
fn install(dir: &Path, session: &str, from: &Path) -> Result<(PathBuf, Checked), String> {
    install_with(dir, session, from, || {})
}

fn install_with(
    dir: &Path,
    session: &str,
    from: &Path,
    before_copy: impl FnOnce(),
) -> Result<(PathBuf, Checked), String> {
    let path = file(dir, session)?;
    #[cfg(unix)]
    std::fs::create_dir_all(dir).map_err(|error| format!("creating {}: {error}", dir.display()))?;
    #[cfg(windows)]
    broca_owner_only::create_dir_all(dir)
        .and_then(|()| broca_owner_only::repair(dir))
        .map_err(|error| format!("creating private directory {}: {error}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|error| error.to_string())?;
    }
    check_uninstalled(dir, session, &path)?;
    before_copy();
    let input = std::fs::File::open(from)
        .map_err(|error| format!("reading {}: {error}", from.display()))?;
    let staged = dir.join(format!(".{session}.jsonl.{}", std::process::id()));
    #[cfg(unix)]
    let mut options = std::fs::OpenOptions::new();
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let out = options
        .open(&staged)
        .map_err(|error| format!("writing {}: {error}", staged.display()))?;
    let written = (|| {
        let mut out = std::io::BufWriter::new(out);
        let checked = check_copy(std::io::BufReader::new(input), &mut out)?;
        let out = out.into_inner().map_err(|error| error.to_string())?;
        out.sync_all().map_err(|error| error.to_string())?;
        drop(out);
        // Serialize installers across the final check and publication. The driver
        // links the taken name before removing the waiting name, so one of the two
        // names always exists during intake without the driver taking this lock.
        let _lock = lock_install(dir)?;
        check_uninstalled(dir, session, &path)?;
        std::fs::hard_link(&staged, &path).map_err(|error| match error.kind() {
            std::io::ErrorKind::AlreadyExists => format!("moved rows already wait for {session}"),
            _ => format!("writing {}: {error}", path.display()),
        })?;
        Ok(checked)
    })();
    let _ = std::fs::remove_file(&staged);
    written.map(|checked| (path, checked))
}

/// How a pass finds its way in a rows file before it takes it in: how many lines it has,
/// at which line the newest message the runner stores is (when it stores one), and the
/// intake digest of each line whose id is one of the ids asked for.
#[derive(Debug, Default)]
pub(crate) struct Survey {
    pub lines: usize,
    pub held_at: Option<usize>,
    /// Line index and digest, by id.
    pub found: BTreeMap<String, (usize, String)>,
}

/// Read the rows file at `path` once, as a stream, for a [`Survey`]: `held` is the
/// runner's newest stored message, `wanted` the ids whose lines' digests are asked for.
pub(crate) fn survey(
    path: &Path,
    held: Option<&str>,
    wanted: &HashSet<String>,
) -> Result<Survey, String> {
    let mut lines = Lines::open(path)?;
    let mut survey = Survey::default();
    loop {
        let at = lines.read;
        if !lines.advance()? {
            break;
        }
        let id = line_id(&lines.line, at + 1)?;
        if held == Some(id.as_str()) {
            survey.held_at = Some(at);
        }
        if wanted.contains(&id) {
            let row = lines.row()?;
            let digest = crate::runner::store::transcript::digest(&row);
            survey.found.insert(id, (at, digest));
        }
    }
    survey.lines = lines.read;
    Ok(survey)
}

/// The line indexes of a sample of `count` lines spread evenly over a file of `lines`
/// lines, the first and the last among them; every line when the file is shorter.
pub(crate) fn sample(lines: usize, count: usize) -> Vec<usize> {
    if lines == 0 || count == 0 {
        return Vec::new();
    }
    if lines <= count {
        return (0..lines).collect();
    }
    if count == 1 {
        return vec![0];
    }
    (0..count)
        .map(|j| (j * (lines - 1) + (count - 1) / 2) / (count - 1))
        .collect()
}

/// The id and intake digest of each line of the rows file at `path` whose index is in
/// `at`, in file order. Only those lines are decoded.
pub(crate) fn lines_at(
    path: &Path,
    at: &std::collections::BTreeSet<usize>,
) -> Result<Vec<(usize, String, String)>, String> {
    let mut lines = Lines::open(path)?;
    let mut found = Vec::with_capacity(at.len());
    for &index in at {
        lines.skip(index - lines.read)?;
        let row = lines
            .next_row()?
            .ok_or_else(|| format!("the file ends before line {}", index + 1))?;
        let id = row["id"]
            .as_str()
            .ok_or_else(|| format!("line {} has no id", index + 1))?
            .to_owned();
        found.push((index, id, crate::runner::store::transcript::digest(&row)));
    }
    Ok(found)
}

#[derive(Debug, PartialEq, Eq)]
struct Args {
    data: PathBuf,
    session: String,
    from: PathBuf,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let try_here = || crate::cli::try_help(SUBCOMMAND);
    let (mut data, mut session, mut from) = (None, None, None);
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let mut value = |name: &str| {
            args.next()
                .filter(|v| !v.is_empty())
                .ok_or(format!("{name} requires a value\n{}", try_here()))
        };
        match arg.to_str() {
            Some("--data") if data.is_none() => data = Some(PathBuf::from(value("--data")?)),
            Some("--session") if session.is_none() => {
                session = Some(
                    value("--session")?
                        .into_string()
                        .map_err(|_| format!("--session must be text\n{}", try_here()))?,
                )
            }
            Some("--from") if from.is_none() => from = Some(PathBuf::from(value("--from")?)),
            _ => {
                return Err(format!(
                    "unknown argument: {}\n{}",
                    arg.to_string_lossy(),
                    try_here()
                ))
            }
        }
    }
    Ok(Args {
        data: data.ok_or(format!(
            "--data <module data folder> is required\n{}",
            try_here()
        ))?,
        session: session.ok_or(format!("--session <id> is required\n{}", try_here()))?,
        from: from.ok_or(format!("--from <rows.jsonl> is required\n{}", try_here()))?,
    })
}

/// Run the subcommand; answers the process exit code.
pub fn run(args: Vec<OsString>) -> i32 {
    if crate::cli::contains_help(&args) {
        if let Some(usage) = crate::cli::command_usage(SUBCOMMAND) {
            println!("{usage}");
            return 0;
        }
    }
    let result =
        parse(args).and_then(|args| install(&folder(&args.data), &args.session, &args.from));
    match result {
        Ok((path, checked)) => {
            println!(
                "{} waits in {}; the session's next pass takes it in",
                serde_json::json!({"lines": checked.lines, "first": checked.first, "last": checked.last}),
                path.display()
            );
            0
        }
        Err(error) => {
            eprintln!("install-moved-rows: {error}");
            2
        }
    }
}

#[cfg(test)]
mod tests;
