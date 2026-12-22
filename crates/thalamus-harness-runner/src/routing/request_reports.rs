use super::{continuation::ExhaustedAccount, Admitted};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const QUESTIONS_PER_SESSION: usize = 256;

pub(crate) fn request_id(value: &Value) -> Option<&str> {
    value.as_str().filter(|id| (1..=256).contains(&id.len()))
}

pub(super) fn report_time(value: &Value, now: u64) -> Option<u64> {
    value
        .as_u64()
        .filter(|t| *t > 0 && *t <= now.saturating_add(5_000))
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Route {
    credential: String,
    provider: String,
    model: String,
}

impl From<&Admitted> for Route {
    fn from(a: &Admitted) -> Self {
        Self {
            credential: a.account.credential_id.clone(),
            provider: a.provider.clone(),
            model: a.model.clone(),
        }
    }
}

pub(super) struct Question {
    id: String,
    // A continuation can change the login without changing the admission ID.
    pub admission: Admitted,
    pub exhausted: Option<ExhaustedAccount>,
}

#[derive(Default)]
pub(super) struct RequestReports {
    questions: BTreeMap<String, VecDeque<Question>>,
    logins: BTreeMap<Route, Login>,
}

#[derive(Default)]
struct Login {
    limited_at: Option<u64>,
    pooled_limit: bool,
    served_from: u64,
    // A timed success that didn't name a question can't disprove a pool limit,
    // including one whose report has not arrived yet.
    unscoped_served_from: u64,
    // Two reports can carry the same limit, even if another limit arrived between them.
    limit_times: BTreeSet<u64>,
    limit_requests: BTreeMap<(String, String), bool>,
}

pub(super) enum Served {
    Blocked,
    Cleared,
    NoLimit,
}

pub(super) struct LimitReport<'a> {
    pub session: &'a str,
    pub id: Option<&'a str>,
    pub observed: Option<u64>,
    pub now: u64,
    pub pooled: bool,
}

impl RequestReports {
    pub fn question(&self, session: &str, id: &str) -> Option<&Question> {
        self.questions.get(session)?.iter().find(|q| q.id == id)
    }

    pub fn record(&mut self, session: &str, id: &str, admission: &Admitted) {
        let questions = self.questions.entry(session.into()).or_default();
        if let Some(index) = questions.iter().position(|q| q.id == id) {
            let previous = &questions[index].admission;
            if previous.id == admission.id && previous.account == admission.account {
                return;
            }
            questions.remove(index);
        }
        if questions.len() == QUESTIONS_PER_SESSION {
            questions.pop_front();
        }
        questions.push_back(Question {
            id: id.into(),
            admission: admission.clone(),
            exhausted: None,
        });
    }

    pub fn release(&mut self, session: &str, run: &str) {
        if let Some(questions) = self.questions.get_mut(session) {
            questions.retain(|q| q.admission.run != run);
            if questions.is_empty() {
                self.questions.remove(session);
            }
        }
    }

    pub fn note_evidence(&mut self, session: &str, id: &str, evidence: ExhaustedAccount) {
        if let Some(q) = self
            .questions
            .get_mut(session)
            .and_then(|qs| qs.iter_mut().find(|q| q.id == id))
        {
            q.exhausted = Some(evidence);
        }
    }

    pub fn take_limit(&mut self, route: Route, report: LimitReport<'_>) -> bool {
        let LimitReport {
            session,
            id,
            observed,
            now,
            pooled,
        } = report;
        let login = self.logins.entry(route).or_default();
        let at = observed.unwrap_or(now);
        if at < login.served_from
            || (!pooled && at < login.unscoped_served_from)
            || observed.is_some_and(|t| login.limit_times.contains(&t))
        {
            return false;
        }
        if let Some(id) = id {
            let missing = observed.is_none();
            let key = (session.into(), id.into());
            if login
                .limit_requests
                .get(&key)
                .is_some_and(|previous_missing| *previous_missing || missing)
            {
                return false;
            }
            login.limit_requests.insert(key, missing);
        }
        login.limit_times.extend(observed);
        login.limited_at = Some(login.limited_at.unwrap_or_default().max(at));
        login.pooled_limit |= pooled;
        true
    }

    pub fn served(
        &mut self,
        route: &Route,
        started: u64,
        restored_limit: bool,
        unscoped: bool,
    ) -> Served {
        if unscoped
            && self
                .logins
                .iter()
                .any(|(key, login)| key.credential == route.credential && login.pooled_limit)
        {
            return Served::Blocked;
        }
        let login = self.logins.entry(route.clone()).or_default();
        if login.limited_at.map_or(
            restored_limit && login.served_from == 0 && login.unscoped_served_from == 0,
            |limit| started <= limit,
        ) {
            return Served::Blocked;
        }
        if unscoped {
            login.unscoped_served_from = login.unscoped_served_from.max(started);
        } else {
            login.served_from = login.served_from.max(started);
        }
        if login.limited_at.take().is_none() {
            return Served::NoLimit;
        }
        login.limit_times.clear();
        login.limit_requests.clear();
        login.pooled_limit = false;
        for q in self.questions.values_mut().flatten() {
            if q.exhausted.is_some() && Route::from(&q.admission) == *route {
                q.exhausted = None;
            }
        }
        Served::Cleared
    }
}
