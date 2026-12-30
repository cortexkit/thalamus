//! What a producer pass reads from a session's harness data, as frames to admit.
use super::cursor::{IdChanges, Position};
use super::frame::Kind;
use std::path::PathBuf;

/// One frame a pass derived, and what admitting it changes.
#[derive(Debug)]
pub(crate) struct Out {
    pub kind: Kind,
    pub payload: Vec<u8>,
    /// The producer's position once this frame is admitted.
    pub after: Position,
    /// Record ids the frame puts or removes. A record snapshot puts every record it holds
    /// and removes every other the stream held.
    pub ids: IdChanges,
    /// A snapshot frame, which starts on a fresh admit, ends on an admit boundary, and is
    /// then checkpointed and trimmed to.
    pub snapshot: bool,
}

/// What a pass derived.
#[derive(Debug, Default)]
pub(crate) struct Produced {
    pub frames: Vec<Out>,
    /// Nothing more is waiting past these frames right now.
    pub caught_up: bool,
    /// The pass compared rows without finding anything to send, and has more to compare.
    pub progressed: bool,
    /// Where a full comparison that isn't at its end goes on.
    pub scan: Option<super::journal::Scan>,
}

/// Why a pass couldn't read the harness data.
#[derive(Debug)]
pub(crate) enum SourceError {
    /// Reading failed in a way a later pass may not (the database was mid-write, the
    /// server was away): try again later.
    Busy(String),
    /// A pending move cannot verify the history because its harness file is missing.
    MoveFileMissing,
    /// The data is in a shape this producer can't stream faithfully: stop the stream by
    /// this name.
    Unsupported { code: &'static str, message: String },
}

/// Where a streamed session's harness data lives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    /// An OpenCode 2 session: rows in the shared server's database. `server` is the
    /// server's state folder, the key its running endpoint is known by.
    Records {
        database: PathBuf,
        native: String,
        server: String,
    },
    /// A Pi or Claude Code session file.
    File { path: PathBuf },
    /// A chat its agent keeps in a database of its own, and the program its steps are read
    /// with.
    Journal {
        file: PathBuf,
        native: String,
        program: Program,
    },
}

/// The program that a chat's record says its steps are read with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Program {
    pub executable: PathBuf,
    pub version: String,
    pub sha256: String,
}

impl Source {
    /// The source a session's content locator names, if this producer streams it.
    pub fn of(
        locator: &crate::runner::store::harness_content::ContentLocator,
    ) -> Option<(Source, String)> {
        use crate::runner::store::harness_content::ContentLocator;
        match locator {
            ContentLocator::Opencode2 { session, server } => Some((
                Source::Records {
                    database: crate::agent_streams::sources::opencode2_database(server),
                    native: session.clone(),
                    server: server.clone(),
                },
                session.clone(),
            )),
            ContentLocator::Pi { file, session } | ContentLocator::ClaudeCode { file, session } => {
                Some((Source::File { path: file.clone() }, session.clone()))
            }
            ContentLocator::Antigravity {
                file,
                session,
                executable,
                version,
                sha256,
            } => Some((
                Source::Journal {
                    file: file.clone(),
                    native: session.clone(),
                    program: Program {
                        executable: executable.clone(),
                        version: version.clone(),
                        sha256: sha256.clone(),
                    },
                },
                session.clone(),
            )),
            ContentLocator::Opencode { .. } | ContentLocator::PersonOpencode2 { .. } => None,
        }
    }

    pub(crate) fn initial_position(&self) -> Position {
        match self {
            Source::Records { .. } => Position::records(),
            Source::File { .. } => Position::file(),
            Source::Journal { .. } => Position::journal(),
        }
    }
}

/// The SQLite database of the OpenCode 2 server whose state folder is `server`.
pub fn opencode2_database(server: &str) -> std::path::PathBuf {
    std::path::Path::new(server).join("data/opencode/opencode.db")
}
