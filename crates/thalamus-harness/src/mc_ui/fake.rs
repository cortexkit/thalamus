//! Test-only MC stand-in. Fixture state is not a transport or an MC implementation.
use super::*;
use std::sync::Mutex;

pub use super::Response as Reply;

#[derive(Default)]
struct State {
    commands: BTreeMap<(String, String), (Operation, Value, Job)>,
    next_job: u64,
    events: Option<Vec<Event>>,
    acknowledged: u64,
    flush_handoffs: BTreeMap<(String, String), Value>,
}

pub struct FakeMc {
    fixtures: Value,
    state: Mutex<State>,
}

impl Default for FakeMc {
    fn default() -> Self {
        Self {
            fixtures: serde_json::from_str(include_str!("fixtures.json")).unwrap(),
            state: Mutex::new(State::default()),
        }
    }
}

impl FakeMc {
    pub fn events(&self, events: Vec<Event>) {
        self.state.lock().unwrap().events = Some(events);
    }
    pub fn acknowledged(&self) -> u64 {
        self.state.lock().unwrap().acknowledged
    }
    pub fn job_count(&self) -> usize {
        self.state.lock().unwrap().commands.len()
    }

    pub fn request(&self, request: &Request) -> Reply {
        use Operation::*;
        match request.operation {
            UiCapabilities => Reply::Capabilities(self.capabilities()),
            ReadSidebar | ReadStatus | ReadEmbed | ReadCompartmentCount | ReadTodos => {
                Reply::Read(self.read(request))
            }
            Dream => self.refusal("dream"),
            RecompPreview | RecompStart => self.refusal("recomp"),
            Wrapup => self.refusal("wrapup"),
            Flush => self.flush(request),
            FlushHandoff => self.flush_handoff(request),
            Embed | Rescore => self.admit(request),
            JobRead => {
                let mut state = self.state.lock().unwrap();
                let job = Self::find_job(&state, request).cloned();
                if let Some(job) = &job {
                    let key = (job.session.clone(), job.job_id.clone());
                    if job.state == JobState::Armed && state.flush_handoffs.contains_key(&key) {
                        // The fake's next read stands in for the adapter's next transform pass.
                        state
                            .commands
                            .get_mut(&(job.session.clone(), job.command_id.clone()))
                            .unwrap()
                            .2
                            .state = JobState::Drained { count: 3 };
                    }
                }
                Reply::Job(job)
            }
            JobCancel => {
                let mut state = self.state.lock().unwrap();
                let Some(job) = Self::find_job(&state, request).cloned() else {
                    return Reply::Cancel(CancelResult::NotFound);
                };
                let terminal = matches!(
                    job.state,
                    JobState::Completed { .. }
                        | JobState::Failed { .. }
                        | JobState::Cancelled
                        | JobState::Drained { .. }
                        | JobState::Superseded
                );
                if terminal {
                    return Reply::Cancel(CancelResult::TooLate);
                }
                state
                    .commands
                    .get_mut(&(job.session, job.command_id))
                    .unwrap()
                    .2
                    .state = JobState::CancelRequested;
                Reply::Cancel(CancelResult::Pending)
            }
            UiEvents => {
                let after = request.params["after_sequence"].as_u64().unwrap_or(0);
                let mut state = self.state.lock().unwrap();
                if let Some(sequence) = request.params["ack_sequence"].as_u64() {
                    state.acknowledged = sequence;
                    return Reply::Events(EventBatch {
                        after_sequence: after,
                        gap: false,
                        events: vec![],
                    });
                }
                let events: Vec<Event> = state.events.clone().unwrap_or_else(|| {
                    serde_json::from_value(self.fixtures["events"].clone()).unwrap()
                });
                let events: Vec<_> = events
                    .into_iter()
                    .filter(|e| e.target == request.target && e.sequence > after)
                    .collect();
                let mut previous = after;
                let gap = events.iter().any(|e| {
                    let missing = e.sequence != previous + 1;
                    previous = e.sequence;
                    missing
                });
                Reply::Events(EventBatch {
                    after_sequence: after,
                    gap,
                    events,
                })
            }
            NoticeCurrentness => Reply::Currentness(match request.params["notice_id"].as_str() {
                Some("notice-1") => super::NoticeCurrentness::Current,
                Some("withdrawn") => super::NoticeCurrentness::Withdrawn,
                Some("superseded") => super::NoticeCurrentness::Superseded,
                _ => super::NoticeCurrentness::Unknown,
            }),
        }
    }

    fn capabilities(&self) -> Capabilities {
        let mut caps: Capabilities =
            serde_json::from_value(self.fixtures["capabilities"].clone()).unwrap();
        for name in inventory::SHARED_COMMANDS
            .iter()
            .chain(inventory::PI_COMMANDS)
        {
            let support = match *name {
                "ctx-dream" => Support::Unsupported {
                    reason: "dream: Rust dreamer runner unavailable".into(),
                },
                "ctx-recomp" | "ctx-wrapup" => Support::Unsupported {
                    reason: "Rust historian runner unavailable".into(),
                },
                _ => Support::Supported,
            };
            caps.ui_capabilities
                .insert(format!("command/{name}"), support);
        }
        for name in inventory::OPENCODE_RPCS
            .iter()
            .chain(inventory::UNREGISTERED_CLIENT_CALLS)
        {
            let support = match inventory::rpc_mapping(name).unwrap() {
                inventory::Mapping::Unsupported(reason) => Support::Unsupported {
                    reason: reason.into(),
                },
                _ if matches!(*name, "recomp" | "wrapup") => Support::Unsupported {
                    reason: "Rust historian runner unavailable".into(),
                },
                _ => Support::Supported,
            };
            caps.ui_capabilities
                .insert(format!("opencode.rpc/{name}"), support);
        }
        caps
    }

    fn read(&self, request: &Request) -> ReadModel {
        let variant = request.params["variant"].as_str().unwrap_or("available");
        let mut state = self.fixtures["states"][variant].clone();
        assert!(!state.is_null(), "unknown fixture variant");
        if variant == "available" {
            let field = match request.operation {
                Operation::ReadSidebar => "sidebar",
                Operation::ReadStatus => "status",
                Operation::ReadEmbed => "embed",
                Operation::ReadTodos => "todos",
                _ => "",
            };
            if !field.is_empty() {
                state["value"] = self.fixtures[field].clone();
            }
        }
        let object = state.as_object_mut().unwrap();
        object.insert("schema_version".into(), serde_json::json!("1"));
        object.insert("provenance".into(), self.fixtures["provenance"].clone());
        object.insert("generation".into(), 1.into());
        object.insert("as_of_ms".into(), 1000.into());
        let model = match request.operation {
            Operation::ReadSidebar => "sidebar",
            Operation::ReadStatus => "status",
            Operation::ReadEmbed => "embed",
            Operation::ReadTodos => "todos",
            _ => "compartment_count",
        };
        serde_json::from_value(serde_json::json!({"model":model,"read":state})).unwrap()
    }

    fn refusal(&self, name: &str) -> Reply {
        Reply::Admission(Admission::Refusal {
            error: serde_json::from_value(self.fixtures["refusals"][name].clone()).unwrap(),
        })
    }

    fn flush(&self, request: &Request) -> Reply {
        if request.params["compaction_off"] == true {
            return Reply::Admission(
                serde_json::from_value(self.fixtures["flush_off"].clone()).unwrap(),
            );
        }
        let reply = self.admit(request);
        let Reply::Admission(Admission::Accepted { job_id, .. }) = reply else {
            return reply;
        };
        let mut state = self.state.lock().unwrap();
        let newly_queued = state.commands.values().any(|(_, _, job)| {
            job.job_id == job_id
                && job.session == request.target.session
                && job.state == JobState::Queued
        });
        for (_, _, job) in state.commands.values_mut() {
            if newly_queued
                && job.session == request.target.session
                && job.operation == Operation::Flush
            {
                if job.job_id == job_id && job.state == JobState::Queued {
                    job.state = JobState::Armed;
                } else if job.job_id != job_id && job.state == JobState::Armed {
                    job.state = JobState::Superseded;
                }
            }
        }
        let mut value = self.fixtures["flush"]["value"].clone();
        value["job_id"] = job_id.into();
        Reply::Admission(Admission::Completed { value })
    }

    /// Magic Context's adapter owns materialization and history/system refresh on
    /// its next run. `mc.flush_handoff` is a placeholder name until Magic Context names
    /// the real operation.
    fn flush_handoff(&self, request: &Request) -> Reply {
        let mut state = self.state.lock().unwrap();
        let Some(job) = Self::find_job(&state, request).cloned() else {
            return Reply::Admission(Admission::Refusal {
                error: UiError::relay(RelayCode::InvalidArguments, "flush job not found"),
            });
        };
        if job.operation != Operation::Flush
            || request.params["obligations"] != self.fixtures["flush"]["value"]["obligations"]
        {
            return Reply::Admission(Admission::Refusal {
                error: UiError::relay(RelayCode::InvalidArguments, "flush obligations mismatch"),
            });
        }
        state.flush_handoffs.insert(
            (job.session, job.job_id),
            request.params["obligations"].clone(),
        );
        Reply::Admission(Admission::Completed {
            value: serde_json::json!({"handed_off":true}),
        })
    }

    fn admit(&self, request: &Request) -> Reply {
        let command_id = request
            .command_id
            .as_ref()
            .expect("mutations need a stable command ID");
        // Deduplication and command-ID lookup share one lock: no accepted job can
        // be visible without its stable (session, command_id) index entry.
        let mut state = self.state.lock().unwrap();
        let key = (request.target.session.clone(), command_id.clone());
        if let Some((operation, params, job)) = state.commands.get(&key) {
            if operation != &request.operation || params != &request.params {
                return self.refusal("mismatch");
            }
            return Reply::Admission(Admission::Accepted {
                command_id: command_id.clone(),
                job_id: job.job_id.clone(),
            });
        }
        state.next_job += 1;
        let job = Job {
            schema_version: Version::V1,
            session: request.target.session.clone(),
            command_id: command_id.clone(),
            job_id: format!("job-{}", state.next_job),
            operation: request.operation,
            state: JobState::Queued,
        };
        let reply = Reply::Admission(Admission::Accepted {
            command_id: command_id.clone(),
            job_id: job.job_id.clone(),
        });
        state
            .commands
            .insert(key, (request.operation, request.params.clone(), job));
        reply
    }

    fn find_job<'a>(state: &'a State, request: &Request) -> Option<&'a Job> {
        if let Some(command_id) = request.params["command_id"].as_str() {
            return state
                .commands
                .get(&(request.target.session.clone(), command_id.into()))
                .map(|(_, _, job)| job);
        }
        state.commands.values().map(|(_, _, job)| job).find(|job| {
            job.session == request.target.session
                && Some(job.job_id.as_str()) == request.params["job_id"].as_str()
        })
    }

    pub fn complete(&self, session: &str, command_id: &str) {
        self.state
            .lock()
            .unwrap()
            .commands
            .get_mut(&(session.into(), command_id.into()))
            .unwrap()
            .2
            .state = JobState::Completed {
            value: serde_json::json!({"coverage":1}),
        };
    }
}
