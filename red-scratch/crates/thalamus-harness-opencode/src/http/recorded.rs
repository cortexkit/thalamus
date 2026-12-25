//! Test-only: the requests clients of this crate send, recorded for tests that must prove
//! which reads of a server a piece of code made, and which it didn't (a session listed
//! whole, say). Every request passes [`super::Http`]'s one sending function, which notes
//! it here. Nothing of this exists in a build without the `test-support` feature.
//!
//! Recording is switched on by a [`Recorder`] and lasts while it lives. A recorder for one
//! session ([`session`]) sees only the requests whose path names that session, so tests
//! running in parallel in one process don't read each other's requests; [`all`] sees
//! every request, for a measurement that runs alone.

use std::sync::{Arc, Mutex, Weak};

/// One request a client sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub method: String,
    /// The path with its query, as sent.
    pub path: String,
    /// The bytes of the JSON reply's body, once it was read; `None` for a reply that was
    /// never read as JSON (refused, empty, or a stream).
    pub reply_bytes: Option<u64>,
}

/// A request that lists a session's messages (`GET /api/session/<id>/message`), by its
/// query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListRequest {
    pub order: Option<String>,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

struct Watch {
    /// The session whose requests this watch records, as it appears in a path; `None`
    /// for every request.
    session: Option<String>,
    requests: Mutex<Vec<Request>>,
}

impl Watch {
    fn sees(&self, path: &str) -> bool {
        let Some(session) = &self.session else {
            return true;
        };
        path.strip_prefix("/api/session/")
            .and_then(|rest| rest.strip_prefix(session.as_str()))
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(['/', '?']))
    }
}

static WATCHES: Mutex<Vec<Weak<Watch>>> = Mutex::new(Vec::new());

/// Records requests while it lives.
pub struct Recorder(Arc<Watch>);

fn start(session: Option<String>) -> Recorder {
    let watch = Arc::new(Watch {
        session,
        requests: Mutex::new(Vec::new()),
    });
    let mut watches = WATCHES.lock().unwrap_or_else(|p| p.into_inner());
    watches.retain(|watch| watch.strong_count() > 0);
    watches.push(Arc::downgrade(&watch));
    Recorder(watch)
}

/// Record every request whose path names session `session` (`/api/session/<session>` and
/// below), from now until the recorder drops.
pub fn session(session: &str) -> Recorder {
    start(Some(super::segment(session)))
}

/// Record every request, of any session or none, until the recorder drops.
pub fn all() -> Recorder {
    start(None)
}

/// The value of query parameter `name` in `path`.
fn query<'a>(path: &'a str, name: &str) -> Option<&'a str> {
    path.split_once('?')?.1.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        (key == name).then_some(value)
    })
}

impl Recorder {
    /// Every request recorded, in the order they were sent.
    pub fn requests(&self) -> Vec<Request> {
        self.0
            .requests
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The requests that listed a session's messages, in order, by their query.
    pub fn lists(&self) -> Vec<ListRequest> {
        self.requests()
            .into_iter()
            .filter(|request| request.method == "GET")
            .filter(|request| {
                let path = request.path.split('?').next().unwrap_or_default();
                path.starts_with("/api/session/") && path.ends_with("/message")
            })
            .map(|request| ListRequest {
                order: query(&request.path, "order").map(str::to_owned),
                limit: query(&request.path, "limit").and_then(|limit| limit.parse().ok()),
                cursor: query(&request.path, "cursor").map(str::to_owned),
            })
            .collect()
    }

    /// The message ids read one at a time (`GET /api/session/<id>/message/<mid>`), in
    /// order.
    pub fn reads_by_id(&self) -> Vec<String> {
        self.requests()
            .into_iter()
            .filter(|request| request.method == "GET")
            .filter_map(|request| {
                let path = request.path.split('?').next()?.to_owned();
                let rest = path.strip_prefix("/api/session/")?;
                let (_, mid) = rest.split_once("/message/")?;
                (!mid.is_empty() && !mid.contains('/')).then(|| mid.to_owned())
            })
            .collect()
    }

    /// The bytes of every reply body read.
    pub fn reply_bytes(&self) -> u64 {
        self.requests()
            .iter()
            .filter_map(|request| request.reply_bytes)
            .sum()
    }
}

fn each(path: &str, mut f: impl FnMut(&Watch)) {
    let watches: Vec<Arc<Watch>> = WATCHES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .filter_map(Weak::upgrade)
        .collect();
    for watch in watches.iter().filter(|watch| watch.sees(path)) {
        f(watch);
    }
}

/// Note a request as it is sent.
pub(super) fn sent(method: &str, path: &str) {
    each(path, |watch| {
        watch
            .requests
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(Request {
                method: method.to_owned(),
                path: path.to_owned(),
                reply_bytes: None,
            });
    });
}

/// Note the size of the reply body read for the newest such request that has none yet.
pub(super) fn replied(method: &str, path: &str, bytes: usize) {
    each(path, |watch| {
        let mut requests = watch.requests.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(request) = requests.iter_mut().rev().find(|request| {
            request.method == method && request.path == path && request.reply_bytes.is_none()
        }) {
            request.reply_bytes = Some(bytes as u64);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_session_recorder_sees_only_its_sessions_requests_and_reads_their_queries() {
        let recorder = session("ses_rec_a");
        let other = session("ses_rec_ab");
        sent("GET", "/api/session/ses_rec_a/message?limit=8&order=desc");
        replied(
            "GET",
            "/api/session/ses_rec_a/message?limit=8&order=desc",
            120,
        );
        sent(
            "GET",
            "/api/session/ses_rec_a/message?limit=100&order=desc&cursor=abc",
        );
        sent("GET", "/api/session/ses_rec_a/message/msg_1");
        sent("GET", "/api/session/ses_rec_ab/message/msg_2");
        sent("GET", "/api/session/active");
        assert_eq!(
            recorder.lists(),
            [
                ListRequest {
                    order: Some("desc".into()),
                    limit: Some(8),
                    cursor: None
                },
                ListRequest {
                    order: Some("desc".into()),
                    limit: Some(100),
                    cursor: Some("abc".into())
                },
            ]
        );
        assert_eq!(recorder.reads_by_id(), ["msg_1"]);
        assert_eq!(recorder.reply_bytes(), 120);
        assert_eq!(recorder.requests().len(), 3);
        assert_eq!(other.reads_by_id(), ["msg_2"]);
        drop(recorder);
        sent("GET", "/api/session/ses_rec_a/message/msg_3");
        assert_eq!(other.requests().len(), 1);
    }
}
