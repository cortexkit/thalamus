//! The same measurement for the hosts that keep their own journal, Claude Code and Pi:
//! store each kind of message they send at the end of a short and of a long chat, and
//! compare what every SQL statement of the write costs.
//!
//! The chat's history has the shapes real chats have: many finished runs, each with a
//! prompt, two tool calls, their results and an answer; stretches that belong to no run;
//! a delivery behind every finished run; images; call records; and one long run still
//! going, which holds the newest fifth of the messages.
use super::*;
use crate::bridge::shim_v4::{RowKind, Step, StepEnding, StepFacts, StepTiming, ToolCallFacts};
use crate::runner::{
    host::{CLAUDE_CODE, PI},
    host_journal::{PiHostFacts, PiReplay},
    store::{
        self,
        harness_content::{ContentLocator, HarnessContent},
        projections::RunFacts,
    },
    Binding, RunRecord,
};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::{atomic::AtomicUsize, Arc, Mutex};

const SMALL: i64 = 1_000;
/// About the length of the longest Claude Code chat that held up the writer.
const LARGE: i64 = 60_000;
const NOW: u64 = 1_800_000_000_000;

/// One message of the repeating stretch the history is made of.
struct Shape {
    role: &'static str,
    /// Tool calls this message makes, and whether its parts take a number.
    calls: i64,
    numbered: bool,
    body: Value,
}

fn shapes(harness: &str) -> Vec<Shape> {
    let shape = |role, calls, numbered, body| Shape {
        role,
        calls,
        numbered,
        body,
    };
    if harness == CLAUDE_CODE {
        return vec![
            shape("user", 0, true, claude_prompt("Look at the failing check.")),
            shape("assistant", 2, true, claude_calls(&["old-a", "old-b"], "")),
            shape("user", 0, false, claude_results(&["old-a", "old-b"])),
            shape("assistant", 0, true, claude_answer("The check passes now.")),
        ];
    }
    vec![
        shape("user", 0, true, Value::Null),
        shape("assistant", 2, true, Value::Null),
        shape("toolResult", 0, false, Value::Null),
        shape("toolResult", 0, false, Value::Null),
        shape("assistant", 0, true, Value::Null),
    ]
}

fn claude_prompt(text: &str) -> Value {
    json!({"role": "user", "content": [{"type": "text", "text": text}]})
}

/// A reply that made `calls`. Claude Code first writes it with an empty text block, and
/// drops that block when it rewrites the reply after its calls: `lead` is the block's text,
/// left out when it is empty.
fn claude_calls(calls: &[&str], lead: &str) -> Value {
    let mut content = Vec::new();
    if !lead.is_empty() {
        content.push(json!({"type": "text", "text": lead}));
    }
    content.extend(calls.iter().map(|call| {
        json!({"type": "tool_use", "id": call, "name": "read", "input": {"path": "src/lib.rs"}})
    }));
    json!({"role": "assistant", "content": content})
}

fn claude_results(calls: &[&str]) -> Value {
    let content: Vec<_> = calls
        .iter()
        .map(|call| json!({"type": "tool_result", "tool_use_id": call, "content": "fn main() {}"}))
        .collect();
    json!({"role": "user", "content": content})
}

fn claude_answer(text: &str) -> Value {
    json!({"role": "assistant", "content": [{"type": "text", "text": text}]})
}

fn pi_entry(mid: &str, parent: &str, message: Value) -> Value {
    json!({"type": "message", "id": mid, "parentId": parent,
        "timestamp": "2027-01-15T08:00:00.500Z", "message": message})
}

fn pi_reply(mid: &str, parent: &str, content: Value, stop: &str) -> Value {
    pi_entry(
        mid,
        parent,
        json!({"role": "assistant", "content": content, "provider": "anthropic",
            "model": "claude-opus-5", "stopReason": stop, "responseId": format!("response-{mid}"),
            "timestamp": NOW,
            "usage": {"input": 5, "output": 7, "cacheRead": 11, "cacheWrite": 13}}),
    )
}

/// The host's session file: the history's bodies by position in the repeating stretch,
/// and the messages a test stored since.
pub(super) struct Journal {
    profile: &'static str,
    shapes: Vec<Value>,
    added: Mutex<HashMap<String, Value>>,
    /// Facts the host finished after it wrote the message, by message.
    finished_late: Mutex<HashMap<String, StepFacts>>,
    /// Bodies read so far.
    pub(super) read: AtomicUsize,
    /// How many of the next reads another writer changes the run's stored summary during.
    disturbed: AtomicUsize,
    store: Arc<cortexkit_store::SqliteStore>,
}

impl Journal {
    fn body(&self, mid: &str) -> Option<Value> {
        self.read.fetch_add(1, Ordering::SeqCst);
        if let Some(body) = self.added.lock().unwrap().get(mid) {
            return Some(body.clone());
        }
        let n: usize = mid.strip_prefix("seed-")?.parse().ok()?;
        self.shapes.get((n - 1) % self.shapes.len()).cloned()
    }
}

impl HarnessContent for Journal {
    fn profile(&self) -> &'static str {
        self.profile
    }
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        let left = self.disturbed.load(Ordering::SeqCst);
        if left > 0 {
            self.disturbed.store(left - 1, Ordering::SeqCst);
            self.store
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "UPDATE harness_runner_run_summary SET completed_steps=completed_steps+1",
                        [],
                    )
                })
                .unwrap();
        }
        Ok(mids
            .iter()
            .filter_map(|mid| Some(((*mid).to_owned(), self.body(mid)?)))
            .collect())
    }
    fn entry_facts(&self, mids: &[&str]) -> Result<HashMap<String, StepFacts>, String> {
        let late = self.finished_late.lock().unwrap();
        Ok(mids
            .iter()
            .map(|mid| {
                let facts = late.get(*mid).cloned();
                (
                    (*mid).to_owned(),
                    facts.unwrap_or_else(|| claude_facts(mid, &[])),
                )
            })
            .collect())
    }
}

/// What Claude Code's rows say of message `mid`. Replies named `varied-<n>` differ in
/// model, usage and ending; every other message gets the same facts.
fn claude_facts(mid: &str, calls: &[&str]) -> StepFacts {
    let varied = mid
        .strip_prefix("varied-")
        .and_then(|n| n.parse::<u64>().ok());
    if let Some(n) = varied {
        return StepFacts {
            model: ["claude-opus-5", "claude-sonnet-5", "claude-haiku-5"][(n % 3) as usize].into(),
            input_tokens: Some(n),
            output_tokens: (n % 4 != 0).then_some(n * 3),
            cached_input_tokens: (n % 5 != 0).then_some(n * 7),
            step_timing: Some(StepTiming {
                started_at_ms: NOW,
                finished_at_ms: NOW + n,
                ending: match n % 7 {
                    3 => StepEnding::Interrupted,
                    5 => StepEnding::Failed,
                    _ => StepEnding::Completed,
                },
            }),
            ..claude_facts(&format!("reply-{n}"), calls)
        }
        .named(mid);
    }
    StepFacts {
        mid: mid.to_owned(),
        host_request_id: Some(format!("request-{mid}")),
        host_message_id: Some(mid.to_owned()),
        provider: "anthropic".into(),
        model: "claude-opus-5".into(),
        input_tokens: Some(5),
        output_tokens: Some(7),
        cached_input_tokens: Some(11),
        cache_write_tokens: Some(13),
        finish_reason: Some(
            if calls.is_empty() {
                "end_turn"
            } else {
                "tool_use"
            }
            .into(),
        ),
        row_kind: Some(RowKind::Normal),
        step_timing: Some(StepTiming {
            started_at_ms: NOW,
            finished_at_ms: NOW + 1,
            ending: StepEnding::Completed,
        }),
        tool_calls: calls
            .iter()
            .map(|call| ToolCallFacts {
                call_id: (*call).to_owned(),
                started_at_ms: Some(NOW),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

trait Named {
    fn named(self, mid: &str) -> Self;
}

impl Named for StepFacts {
    fn named(mut self, mid: &str) -> Self {
        self.mid = mid.to_owned();
        self.host_message_id = Some(mid.to_owned());
        self
    }
}

/// What one write cost.
#[derive(Default)]
struct Work {
    statements: BTreeMap<String, (u32, i64)>,
    /// Send, run and call records decoded.
    decoded: [u64; 3],
    /// Bodies read back from the host's journal while the writer was held, and in all.
    held_bodies: usize,
    bodies: usize,
    time: Duration,
}

struct Chat {
    f: stand_in::Fixture,
    harness: &'static str,
    reference: String,
    lineage: String,
    run: String,
    journal: Arc<Journal>,
    messages: i64,
}

fn binding(harness: &str) -> Binding {
    let mut binding = stand_in::owner();
    binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
    binding.set_folder("/tmp/project");
    binding
}

impl Chat {
    async fn new(harness: &'static str, messages: i64) -> Self {
        let f = stand_in::fixture_for(harness);
        f.clock.store(NOW, Ordering::SeqCst);
        f.runner.set_step_publisher(
            crate::session_events::Publisher::open(
                f.store.clone(),
                &crate::session_events::Unreported,
            )
            .unwrap(),
        );
        let owner = binding(harness);
        let reference = owner.session_ref().unwrap();
        f.call(
            &owner,
            "session.send",
            json!({"prompt": "seed", "send_id": "seed",
                    "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
        )
        .await
        .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        // The stand-in stores OpenCode-shaped prompts, which start no turn for these
        // hosts: the run is marked active as their own prompt would.
        let run = f
            .runner
            .store
            .write(&reference, |tx| {
                let mut run = tx.live_runs::<RunRecord>()?.pop().unwrap();
                run.state = "active".into();
                run.started_at = Some(NOW);
                tx.put_run_state(&run.run_id, &run)?;
                Ok(run.run_id)
            })
            .unwrap();
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        session.head = true;
        let shapes = shapes(harness);
        let journal = Arc::new(Journal {
            profile: if harness == CLAUDE_CODE {
                crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
            } else {
                crate::compaction::PI_SERIALIZER_PROFILE
            },
            shapes: shapes.iter().map(|shape| shape.body.clone()).collect(),
            added: Mutex::default(),
            finished_late: Mutex::default(),
            read: AtomicUsize::new(0),
            disturbed: AtomicUsize::new(0),
            store: f.store.clone(),
        });
        let file = std::path::PathBuf::from("unused-test-journal.jsonl");
        let locator = if harness == CLAUDE_CODE {
            ContentLocator::ClaudeCode {
                file,
                session: "s1".into(),
            }
        } else {
            ContentLocator::Pi {
                file,
                session: "s1".into(),
            }
        };
        f.runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1)?;
                tx.put_content_locator(&locator)
            })
            .unwrap();
        f.runner
            .store
            .install_test_reader(&reference, journal.clone());
        let chat = Self {
            f,
            harness,
            reference,
            lineage: session.lineage,
            run,
            journal,
            messages,
        };
        chat.seed(&shapes);
        chat
    }

    /// Fill the store with `messages` messages, as if this chat had held them all.
    fn seed(&self, shapes: &[Shape]) {
        let cycle = i64::try_from(shapes.len()).unwrap();
        assert_eq!(self.messages * 4 / 5 % cycle, 0);
        assert_eq!(self.messages % cycle, 0);
        let (reference, lineage, run) = (&self.reference, &self.lineage, &self.run);
        self.f
            .store
            .with_conn_fenced(|tx| {
                tx.execute_batch(
                    "CREATE TEMP TABLE shape(pos INTEGER PRIMARY KEY, role, calls, numbered, digest);
                     CREATE TEMP TABLE seed(n INTEGER PRIMARY KEY, mid, round, pos, run, first);
                     CREATE TEMP TABLE part(p INTEGER PRIMARY KEY); INSERT INTO part VALUES (0),(1);",
                )?;
                for (pos, shape) in shapes.iter().enumerate() {
                    let digest = if shape.body.is_null() {
                        "seed".to_owned()
                    } else {
                        store::harness_content::entry_digest(&shape.body)
                    };
                    tx.execute(
                        "INSERT INTO shape VALUES (?1,?2,?3,?4,?5)",
                        params![i64::try_from(pos).unwrap(), shape.role, shape.calls, shape.numbered, digest],
                    )?;
                }
                // `first` is the round the message's run starts at.
                tx.execute(
                    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                     INSERT INTO seed SELECT i, printf('seed-%06d',i), (i-1)/?2, (i-1)%?2,
                         CASE WHEN i>?1*4/5 THEN ?3 WHEN (i-1)/?2%7=3 THEN NULL
                              ELSE printf('old-%06d',(i-1)/?2) END,
                         CASE WHEN i>?1*4/5 THEN ?1*4/5/?2 ELSE (i-1)/?2 END
                     FROM n",
                    params![self.messages, cycle, run],
                )?;
                for table in [
                    "message_index", "message_numbers", "entry", "entry_part", "entry_media",
                    "usage_step", "run_summary", "event", "mid_owner", "media",
                ] {
                    tx.execute(&format!("DELETE FROM harness_runner_{table} WHERE session_ref=?1"), [reference])?;
                }
                let key = if self.harness == PI { "s1/" } else { "" };
                for sql in [
                    "INSERT INTO harness_runner_entry(session_ref,lineage,ordinal,mid,written_at,role,origin,
                         host_semantic_digest,entry_digest,run_id,tag_rendered,raw_bytes)
                     SELECT ?1,?2,n,mid,n,role,'host',digest,digest,run,0,100 FROM seed JOIN shape USING(pos)",
                    "INSERT INTO harness_runner_message_index SELECT ?1,mid,n,n FROM seed WHERE ?2=?2",
                    "INSERT INTO harness_runner_message_numbers
                     SELECT ?1,n,mid,CASE WHEN numbered THEN n END,CASE WHEN numbered THEN n END
                     FROM seed JOIN shape USING(pos) WHERE ?2=?2",
                    "INSERT INTO harness_runner_entry_part
                     SELECT ?1,?2,mid,0,'0',0,'part' FROM seed",
                    "INSERT INTO harness_runner_entry_media
                     SELECT ?1,?2,n,'seed','[]','[]' FROM seed",
                    "INSERT INTO harness_runner_window_tag SELECT ?1,?2,mid,'0',n FROM seed",
                    // An image in every fourth prompt, the long run's included.
                    "INSERT INTO harness_runner_media
                     SELECT ?1,?2,printf('%064x',n*7919),mid,'$.content[1]','image/png',10
                     FROM seed WHERE pos=0 AND round%4=1",
                    "INSERT INTO harness_runner_event
                     SELECT ?1,n,p,json_object('event',json_object('type',
                         CASE p WHEN 0 THEN 'message_started' ELSE 'message_finished' END,'mid',mid))
                     FROM seed,part WHERE ?2=?2",
                    "INSERT INTO harness_runner_usage_step
                     SELECT ?1,mid FROM seed JOIN shape USING(pos) WHERE role='assistant' AND ?2=?2",
                    "INSERT INTO thalamus_block_order
                     SELECT ?1,mid,'[0]','[]' FROM seed JOIN shape USING(pos) WHERE role='assistant' AND ?2=?2",
                ] {
                    tx.execute(sql, params![reference, lineage])?;
                }
                // The finished runs come first: a row that names a run is refused without it.
                tx.execute(
                    "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
                     SELECT ?1,run,round+100,
                         json_set(record,'$.run_id',run,'$.send_id',run,'$.state','completed','$.ended_at',n),
                         json_set(summary,'$.run_id',run,'$.send_id',run,'$.state','completed','$.ended_at',n)
                     FROM seed,harness_runner_run r WHERE r.session_ref=?1 AND r.run_id=?2 AND pos=0 AND run<>?2",
                    params![reference, run],
                )?;
                // A record of every call, under its run and under its durable key. Most
                // results are in the journal, so only the call's tombstone is left.
                for sql in [
                    "INSERT INTO harness_runner_call
                     SELECT ?1,run,(round-first)*2+p,mid,p,printf('call-%d-%d',round,p),'succeeded',
                         json_object('tool_call_id',printf('call-%d-%d',round,p),'name','read','args',NULL,
                             'ordinal',n,'outcome','succeeded','position',p)
                     FROM seed JOIN shape USING(pos),part WHERE calls>0 AND run IS NOT NULL AND ?2=?2",
                    "INSERT INTO harness_runner_tool_call
                         (session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,
                          scope,deadline_at,state,outcome,provider_key,dispatches,changed_at)
                     SELECT ?1,printf('%s%s/call-%d-%d',?2,mid,round,p),printf('call-%d-%d',round,p),'i','p',
                         'read','s','a','{}',1,CASE WHEN round%5=0 THEN 'done' ELSE 'tombstone' END,
                         CASE WHEN round%5=0 THEN '{\"outcome\":\"completed\"}' END,
                         printf('call-%d-%d',round,p),1,1800000000000
                     FROM seed JOIN shape USING(pos),part WHERE calls>0",
                    "INSERT INTO harness_runner_call_dispatch
                     SELECT session_ref,call_key,'p','s' FROM harness_runner_tool_call WHERE session_ref=?1 AND ?2=?2",
                    "INSERT INTO harness_runner_call_times
                     SELECT session_ref,call_key,1,2 FROM harness_runner_tool_call WHERE session_ref=?1 AND ?2=?2",
                    "INSERT INTO harness_runner_tool_result(session_ref,call_key,lines_omitted,bytes_omitted,result_mid,result_part)
                     SELECT ?1,printf('%s%s/call-%d-%d',?2,mid,round,p),1,1,printf('seed-%06d',n+1),p
                     FROM seed JOIN shape USING(pos),part WHERE calls>0",
                ] {
                    tx.execute(sql, params![reference, key])?;
                }
                // Each finished run has its send, its delivery and its prompt's owner.
                for sql in [
                    "INSERT INTO harness_delivery
                     SELECT 'delivery-'||run,d.session,d.state,
                         json_set(d.receipt,'$.request.delivery_id','delivery-'||run,'$.host_metadata.message_id',mid),
                         d.caller_namespace,'caller-'||run
                     FROM seed,harness_runner_send s JOIN harness_delivery d ON d.id=json_extract(s.record,'$.delivery_id')
                     WHERE s.session_ref=?1 AND json_extract(s.record,'$.run_id')=?2 AND pos=0 AND run<>?2",
                    "INSERT INTO harness_runner_send
                     SELECT ?1,run,round+100,json_set(record,'$.send_id',run,'$.run_id',run,
                         '$.delivery_id','delivery-'||run,'$.first',json('false'),
                         '$.delivered',json('{\"as\":\"turn\"}'))
                     FROM seed,harness_runner_send s
                     WHERE s.session_ref=?1 AND json_extract(s.record,'$.run_id')=?2 AND pos=0 AND run<>?2",
                    "INSERT INTO harness_runner_mid_owner(session_ref,mid,run_id)
                     SELECT ?1,mid,run FROM seed WHERE pos=0 AND run IS NOT NULL AND ?2=?2",
                ] {
                    tx.execute(sql, params![reference, run])?;
                }
                tx.execute(
                    "INSERT INTO harness_runner_run_summary
                     SELECT ?1,?2,run,'',MIN(n),MAX(n),MAX(n),'end_turn',COUNT(*)/2,
                         '{\"steps\":0,\"unreported_steps\":0,\"by_model\":[]}',MAX(n)
                     FROM seed WHERE run IS NOT NULL GROUP BY run",
                    params![reference, lineage],
                )?;
                tx.execute(
                    "UPDATE harness_runner_lineage SET entry_count=?3+1,host_count=?3,
                         last_mid=printf('seed-%06d',?3),last_assistant_ordinal=?3,latest_attributed_run=?4,
                         projection_through=?3+1 WHERE session_ref=?1 AND lineage=?2",
                    params![reference, lineage, self.messages, run],
                )?;
                tx.execute(
                    "UPDATE harness_runner_window SET row_count=?3 WHERE session_ref=?1 AND lineage=?2",
                    params![reference, lineage, self.messages],
                )?;
                tx.execute_batch("DROP TABLE shape; DROP TABLE seed; DROP TABLE part;")
            })
            .unwrap();
    }

    fn batch(&self, messages: Vec<(&str, Value)>, facts: Vec<StepFacts>) -> Batch {
        let mut added = self.journal.added.lock().unwrap();
        for (mid, body) in &messages {
            added.insert((*mid).to_owned(), body.clone());
        }
        Batch {
            historical: false,
            lineage: self.lineage.clone(),
            base: None,
            messages: messages
                .into_iter()
                .map(|(mid, message)| Message {
                    mid: mid.to_owned(),
                    live: false,
                    point_read: false,
                    tag_rendered: None,
                    digest: store::transcript::digest(&message),
                    edit: None,
                    tags: Vec::new(),
                    message,
                })
                .collect(),
            steps: if facts.is_empty() {
                Vec::new()
            } else {
                vec![Step {
                    step_facts: facts,
                    ..Default::default()
                }]
            },
            refusal: None,
        }
    }

    /// Count the work `store` does inside its write.
    async fn measure<T>(&self, store: impl Future<Output = Result<T, &'static str>>) -> Work {
        self.f
            .store
            .with_conn_mut(|conn| {
                conn.flush_prepared_statement_cache();
                conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(trace))
            })
            .unwrap();
        MEASURE.with_borrow_mut(|probe| {
            *probe = Some(Cost {
                journal: Some(self.journal.clone()),
                ..Default::default()
            });
        });
        let before = self.journal.read.load(Ordering::SeqCst);
        let stored = store.await;
        let cost = MEASURE.with_borrow_mut(|probe| probe.take().unwrap());
        assert!(stored.is_ok(), "{:?}", stored.err());
        assert!(!cost.statements.is_empty(), "the write was not measured");
        Work {
            statements: cost.statements,
            decoded: cost.decoded,
            held_bodies: cost.bodies,
            bodies: self.journal.read.load(Ordering::SeqCst) - before,
            time: cost.elapsed,
        }
    }

    async fn append(&self, messages: Vec<(&str, Value)>, facts: Vec<StepFacts>) -> Work {
        let batch = self.batch(messages, facts);
        let runner = &self.f.runner;
        let mark = runner.dispatch_mark();
        if self.harness == CLAUDE_CODE {
            return self
                .measure(runner.batch_read_at(&self.reference, batch, mark))
                .await;
        }
        let (replay, cut_mids) = (Mutex::new(PiReplay::default()), BTreeSet::new());
        let facts = PiHostFacts {
            publish: &|| {},
            replay: &replay,
            promotion: None,
            cut_mids: &cut_mids,
            observes: true,
        };
        self.measure(runner.batch_with_host_facts(&self.reference, batch, None, mark, facts))
            .await
    }

    /// The host rewrote everything after the chat's first `kept` messages.
    async fn rewrite(
        &self,
        kept: i64,
        messages: Vec<(&str, Value)>,
        facts: Vec<StepFacts>,
    ) -> Work {
        let batch = self.batch(messages, facts);
        self.measure(self.f.runner.replace_after_prefix(
            &self.reference,
            usize::try_from(kept).unwrap(),
            batch,
            BTreeMap::new(),
            self.f.runner.dispatch_mark(),
        ))
        .await
    }

    fn end_run(&self) {
        self.f
            .runner
            .store
            .write(&self.reference, |tx| {
                let mut run: RunRecord = tx.run_state(&self.run)?.unwrap();
                run.state = "interrupted".into();
                run.ended_at = Some(NOW);
                tx.put_run_state(&self.run, &run)
            })
            .unwrap();
    }

    /// How many images of message `mid` the media index holds.
    fn images(&self, mid: &str) -> i64 {
        self.f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM harness_runner_media WHERE session_ref=?1 AND mid=?2",
                    params![self.reference, mid],
                    |row| row.get(0),
                )
            })
            .unwrap()
    }

    /// The long run's stored summary, and the one folding all its messages again gives.
    fn summaries(&self) -> (Option<RunFacts>, Option<RunFacts>) {
        let store = &self.f.runner.store;
        let memo = store.fold_memo_for_test(&self.reference);
        let found = store
            .write(&self.reference, |tx| {
                let stored = tx.run_facts(&self.lineage, &self.run)?;
                tx.reproject_runs(&self.lineage, [self.run.as_str()])?;
                Ok((stored, tx.run_facts(&self.lineage, &self.run)?))
            })
            .unwrap();
        // Folding a run again makes the store forget what it remembered of it.
        store.put_fold_memo_for_test(&self.reference, memo);
        found
    }

    /// Bind prompt `mid` to the long run, as its landed delivery does.
    fn delivered(&self, mid: &str) {
        self.f
            .runner
            .store
            .write(&self.reference, |tx| {
                tx.bind_mid_owner(mid, &self.run, Some(r#"{"mode":"steer"}"#))
            })
            .unwrap();
    }

    /// The module's own records of `calls`, which it ran for reply `mid`.
    fn ran(&self, mid: &str, calls: &[&str]) {
        let prefix = if self.harness == PI { "s1/" } else { "" };
        self.f
            .store
            .with_conn_fenced(|tx| {
                for call in calls {
                    let key = format!("{prefix}{mid}/{call}");
                    tx.execute(
                        "INSERT INTO harness_runner_tool_call
                             (session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,
                              scope,deadline_at,state,outcome,provider_key,dispatches,changed_at)
                         VALUES (?1,?2,?3,'i','p','read','s','a','{}',1,'done','{\"outcome\":\"completed\"}',?2,1,?4)",
                        params![self.reference, key, call, i64::try_from(NOW).unwrap()],
                    )?;
                    tx.execute(
                        "INSERT INTO harness_runner_call_dispatch VALUES (?1,?2,'p','s')",
                        params![self.reference, key],
                    )?;
                    tx.execute(
                        "INSERT INTO harness_runner_call_times VALUES (?1,?2,1,2)",
                        params![self.reference, key],
                    )?;
                }
                Ok(())
            })
            .unwrap();
    }
}

/// What storing each kind of message cost, in the order a turn stores them.
async fn turn(harness: &'static str, messages: i64) -> Vec<(&'static str, Work)> {
    let chat = Chat::new(harness, messages).await;
    let calls = ["new-a", "new-b", "new-c"];
    let mut works = Vec::new();
    chat.delivered("prompt");
    if harness == CLAUDE_CODE {
        let reply = |lead: &str| ("reply", claude_calls(&calls, lead));
        let results = || {
            let mut body = claude_results(&calls);
            body["content"][2]["content"] = json!([{"type": "image",
                "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}}]);
            ("results", body)
        };
        let answer = || ("answer", claude_answer("Fixed."));
        works.push((
            "a prompt",
            chat.append(
                vec![("prompt", claude_prompt("Also fix the test."))],
                Vec::new(),
            )
            .await,
        ));
        works.push((
            "a reply with three calls",
            chat.append(vec![reply("\n")], vec![claude_facts("reply", &calls)])
                .await,
        ));
        chat.ran("reply", &calls);
        works.push((
            "the calls' results",
            chat.append(vec![results()], Vec::new()).await,
        ));
        works.push((
            "a plain answer",
            chat.append(vec![answer()], vec![claude_facts("answer", &[])])
                .await,
        ));
        for kind in [FIRST_REWRITE, "a later rewrite of the newest messages"] {
            works.push((
                kind,
                chat.rewrite(
                    messages + 1,
                    vec![reply(""), results(), answer()],
                    vec![claude_facts("reply", &calls), claude_facts("answer", &[])],
                )
                .await,
            ));
            assert_eq!(chat.images("results"), 1, "the image is indexed once");
        }
        return works;
    }
    let last = format!("seed-{messages:06}");
    let text = |text: &str| json!([{"type": "text", "text": text}]);
    works.push((
        "a prompt",
        chat.append(
            vec![(
                "prompt",
                pi_entry(
                    "prompt",
                    &last,
                    json!({"role": "user", "content": text("Also fix the test.")}),
                ),
            )],
            Vec::new(),
        )
        .await,
    ));
    let content: Vec<_> = calls
        .iter()
        .map(|call| json!({"type": "toolCall", "id": call, "name": "read", "arguments": {"path": "src/lib.rs"}}))
        .collect();
    works.push((
        "a reply with three calls",
        chat.append(
            vec![(
                "reply",
                pi_reply("reply", "prompt", json!(content), "toolUse"),
            )],
            Vec::new(),
        )
        .await,
    ));
    chat.ran("reply", &calls);
    let result = |mid, parent, call: &str| {
        (
            mid,
            pi_entry(
                mid,
                parent,
                json!({"role": "toolResult", "toolCallId": call, "toolName": "read",
                    "content": text("fn main() {}"), "isError": false}),
            ),
        )
    };
    works.push((
        "the calls' results",
        chat.append(
            vec![
                result("result-a", "reply", calls[0]),
                result("result-b", "result-a", calls[1]),
                result("result-c", "result-b", calls[2]),
            ],
            Vec::new(),
        )
        .await,
    ));
    works.push((
        "a plain answer",
        chat.append(
            vec![(
                "answer",
                pi_reply("answer", "result-c", text("Fixed."), "stop"),
            )],
            Vec::new(),
        )
        .await,
    ));
    // The long run is over: a person typing in Pi starts one of their own.
    chat.end_run();
    works.push((
        "a typed prompt that starts a run",
        chat.append(
            vec![(
                "typed",
                pi_entry(
                    "typed",
                    "answer",
                    json!({"role": "user", "content": text("Now release it.")}),
                ),
            )],
            Vec::new(),
        )
        .await,
    ));
    works
}

/// The first rewrite since the module started. It reads the running turn back once, before
/// its write, so later ones only read what came since.
const FIRST_REWRITE: &str = "the first rewrite of the newest messages";

/// The statements of `small` and `large` whose cost differs, worst first.
fn growth(small: &Work, large: &Work) -> Vec<String> {
    let none = (0, 0);
    let names: BTreeSet<_> = small
        .statements
        .keys()
        .chain(large.statements.keys())
        .collect();
    let mut grown: Vec<_> = names
        .into_iter()
        .map(|sql| {
            let before = *small.statements.get(sql).unwrap_or(&none);
            let after = *large.statements.get(sql).unwrap_or(&none);
            (after.1 - before.1, before, after, sql)
        })
        .filter(|(_, before, after, _)| before != after)
        .collect();
    grown.sort_by_key(|(more, ..)| std::cmp::Reverse(*more));
    grown
        .into_iter()
        .map(|(_, before, after, sql)| {
            let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
            format!(
                "{} runs, {} instructions -> {} runs, {} instructions: {sql}",
                before.0, before.1, after.0, after.1
            )
        })
        .collect()
}

async fn compare(harness: &'static str) {
    let small = turn(harness, SMALL).await;
    let large = turn(harness, LARGE).await;
    let mut failures = Vec::new();
    for ((kind, small), (_, large)) in small.iter().zip(&large) {
        let total = |work: &Work| {
            work.statements
                .values()
                .map(|(_, steps)| steps)
                .sum::<i64>()
        };
        eprintln!(
            "{harness}, {kind}: {} -> {} instructions, records decoded {:?} -> {:?}, bodies read {} -> {} ({} -> {} in the write), {:?} -> {:?}",
            total(small), total(large), small.decoded, large.decoded, small.bodies, large.bodies,
            small.held_bodies,
            large.held_bodies,
            small.time, large.time,
        );
        for line in growth(small, large) {
            eprintln!("    {line}");
            failures.push(format!("{kind}: {line}"));
        }
        if small.decoded != large.decoded {
            failures.push(format!(
                "{kind}: decoded {:?} -> {:?}",
                small.decoded, large.decoded
            ));
        }
        if small.held_bodies + large.held_bodies > 0 {
            failures.push(format!(
                "{kind}: bodies read in the write {} -> {}",
                small.held_bodies, large.held_bodies
            ));
        }
        if small.bodies != large.bodies && *kind != FIRST_REWRITE {
            failures.push(format!(
                "{kind}: bodies read {} -> {}",
                small.bodies, large.bodies
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "storing a message in a chat of {LARGE} messages costs more than in one of {SMALL}:\n{}",
        failures.join("\n")
    );
}

#[tokio::test]
async fn claude_code_window_writer_cost_does_not_grow_with_history() {
    compare(CLAUDE_CODE).await;
}

#[tokio::test]
async fn pi_window_writer_cost_does_not_grow_with_history() {
    compare(PI).await;
}

/// Rewrites reaching back a random way, compared after each with a fold of every message
/// of the run. Most of them continue from the fold the last one left. One that cuts below
/// it, and the first after a restart, reads the whole run.
#[tokio::test]
async fn a_rewritten_runs_summary_is_the_fold_of_all_its_messages() {
    let mut chat = Chat::new(CLAUDE_CODE, SMALL).await;
    let in_run = SMALL / 5;
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    let (mut total, mut next) = (SMALL, 0_u64);
    let (mut continued, mut below, mut fresh) = (0, 0, 0);
    for round in 0..120 {
        if round % 25 == 24 {
            chat.f.restart();
            chat.f
                .runner
                .store
                .install_test_reader(&chat.reference, chat.journal.clone());
        }
        // Now and then far enough back to reach below the remembered fold.
        let reach = if random(5) == 0 { 150 } else { 12 };
        let depth = 1 + i64::try_from(random(reach)).unwrap();
        let kept = (total - depth).max(SMALL - in_run + 40);
        let mids: Vec<String> = (0..1 + random(40))
            .map(|_| {
                next += 1;
                format!("varied-{next}")
            })
            .collect();
        let messages = mids
            .iter()
            .map(|mid| (mid.as_str(), claude_answer(&format!("Reply {mid}."))))
            .collect();
        let facts = mids.iter().map(|mid| claude_facts(mid, &[])).collect();
        let memo = chat.f.runner.store.fold_memo_for_test(&chat.reference);
        let covered = memo.map(|(_, memo)| i64::try_from(memo.through).unwrap());
        let work = chat.rewrite(kept, messages, facts).await;
        total = kept + i64::try_from(mids.len()).unwrap();
        let (stored, folded) = chat.summaries();
        assert_eq!(stored, folded, "rewrite {round} kept {kept} messages");
        assert!(stored.is_some());
        // The bodies the fold must have read; storing and observing the new messages reads
        // a few more.
        let first = SMALL - in_run;
        let read = match covered {
            Some(covered) if covered <= kept => {
                continued += 1;
                kept - covered
            }
            Some(_) => {
                below += 1;
                kept - first
            }
            None => {
                fresh += 1;
                kept - first
            }
        };
        let bodies = i64::try_from(work.bodies).unwrap();
        assert!(
            (read..=read + 12).contains(&bodies),
            "rewrite {round} read {bodies} bodies for {read} messages"
        );
    }
    eprintln!("{continued} rewrites continued a fold, {below} cut below it, {fresh} had none");
    assert!(continued >= 60, "{continued}");
    assert!(below >= 5, "{below}");
    assert!(fresh >= 5, "{fresh}");
}

/// A host can finish a message's facts after storing it, which changes no history version.
/// A remembered fold therefore ends `MEMO_MARGIN` messages below the cut, and the next
/// rewrite reads the messages after it again.
#[tokio::test]
async fn facts_finished_after_a_rewrite_count_in_the_next_one() {
    let chat = Chat::new(CLAUDE_CODE, SMALL).await;
    let kept = SMALL - 4;
    let rewrite = |mid: &'static str| {
        chat.rewrite(
            kept,
            vec![(mid, claude_answer("Again."))],
            vec![claude_facts(mid, &[])],
        )
    };
    rewrite("varied-1").await;
    let (_, memo) = chat
        .f
        .runner
        .store
        .fold_memo_for_test(&chat.reference)
        .unwrap();
    // The oldest reply the remembered fold must leave out. Every fourth seeded message is
    // a reply without calls ([`shapes`]).
    let oldest = kept + 1 - i64::try_from(store::run_folds::MEMO_MARGIN).unwrap();
    let reply = (oldest..=kept).find(|n| n % 4 == 0).unwrap();
    let mid = format!("seed-{reply:06}");
    let mut finished = claude_facts(&mid, &[]);
    finished.output_tokens = Some(900);
    chat.journal
        .finished_late
        .lock()
        .unwrap()
        .insert(mid, finished);
    let work = rewrite("varied-2").await;
    let read = usize::try_from(kept).unwrap() - usize::try_from(memo.through).unwrap();
    assert!(work.bodies <= read + 12, "read the whole run again");
    let (stored, folded) = chat.summaries();
    assert_eq!(stored, folded);
}

/// The run's stored summary changes while its messages are read for a rewrite: the read is
/// made once more, and only a second change leaves the fold to the write.
#[tokio::test]
async fn a_summary_changed_during_a_rewrites_read_is_read_again() {
    let chat = Chat::new(CLAUDE_CODE, SMALL).await;
    let run = usize::try_from(SMALL / 5 - 4).unwrap();
    for (changes, held) in [(0, 0), (1, 0), (2, run)] {
        // Each rewrite starts without a remembered fold.
        chat.f
            .runner
            .store
            .put_fold_memo_for_test(&chat.reference, None);
        chat.journal.disturbed.store(changes, Ordering::SeqCst);
        let mid = format!("varied-{}", 1 + changes);
        let work = chat
            .rewrite(
                SMALL - 4,
                vec![(mid.as_str(), claude_answer("Again."))],
                vec![claude_facts(&mid, &[])],
            )
            .await;
        assert_eq!(chat.journal.disturbed.load(Ordering::SeqCst), 0);
        assert_eq!(work.held_bodies, held, "{changes} changes");
        let (stored, folded) = chat.summaries();
        assert_eq!(stored, folded, "{changes} changes");
    }
}

/// A Pi message is stored without the one mark the module puts in front of a prompt Pi
/// would take for a command. A rewrite planned twice takes only that mark off, not one the
/// person typed.
#[tokio::test]
async fn a_rewrite_planned_again_keeps_the_mark_a_person_typed() {
    use crate::runner::store::entry_codec::pi_delivery::MARK;
    let chat = Chat::new(PI, SMALL).await;
    let entry = |mid: &str, parent: &str, text: &str| {
        pi_entry(
            mid,
            parent,
            json!({"role": "user", "content": [{"type": "text", "text": text}]}),
        )
    };
    // A run whose messages the journal serves: the seeded ones have no bodies on Pi.
    chat.end_run();
    let text = json!([{"type": "text", "text": "Done."}]);
    for (mid, message) in [
        ("typed", entry("typed", "answer", "Now release it.")),
        ("kept", pi_reply("kept", "typed", text.clone(), "stop")),
        ("dropped", pi_reply("dropped", "kept", text, "stop")),
    ] {
        chat.append(vec![(mid, message)], Vec::new()).await;
    }
    chat.journal.disturbed.store(1, Ordering::SeqCst);
    let marked = |marks: usize| MARK.to_string().repeat(marks) + "/release";
    let work = chat
        .rewrite(
            SMALL + 2,
            vec![("command", entry("command", "kept", &marked(2)))],
            Vec::new(),
        )
        .await;
    assert_eq!(chat.journal.disturbed.load(Ordering::SeqCst), 0);
    assert_eq!(work.held_bodies, 0);
    let digest: String = chat
        .f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT entry_digest FROM harness_runner_entry WHERE session_ref=?1 AND mid='command'",
                [&chat.reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    let served = store::harness_content::served_message(
        chat.journal.profile,
        crate::neutral::reply_text::Cleaning::AsWritten,
        &entry("command", "kept", &marked(1)),
    )
    .unwrap();
    assert_eq!(digest, store::harness_content::entry_digest(&served));
}

/// A finished run keeps no fold: nothing of it is remembered once it ended.
#[tokio::test]
async fn an_ended_runs_fold_is_forgotten() {
    let chat = Chat::new(CLAUDE_CODE, SMALL).await;
    chat.rewrite(
        SMALL - 4,
        vec![("varied-1", claude_answer("Again."))],
        vec![claude_facts("varied-1", &[])],
    )
    .await;
    let store = &chat.f.runner.store;
    assert!(store.fold_memo_for_test(&chat.reference).is_some());
    chat.end_run();
    assert!(store.fold_memo_for_test(&chat.reference).is_none());
}
