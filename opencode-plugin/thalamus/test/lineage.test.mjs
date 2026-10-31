import assert from "node:assert/strict";
import test from "node:test";
import { readFileSync } from "node:fs";
import { createWindow } from "../shim/window.mjs";
import { createShim, windowMarker } from "../shim/index.mjs";
import { createCost } from "../shim/cost.mjs";
import { createQueue } from "../shim/queue.mjs";
import { digest, frozenDigest } from "../shim/digest.mjs";

const initial = { lineage: "root", first_ordinal: 0, cut: null, render_tags: true, checkpoint: 0,
  view: { view_version: 0, edits: [] } };
const user = (id) => ({ info: { id, role: "user" }, parts: [{ id: `${id}-text`, type: "text", text: id }] });
const answer = (id) => ({ info: { id, role: "assistant", time: { completed: 1 } }, parts: [
  { id: `${id}-call`, type: "tool", callID: id, tool: "read", state: { status: "completed", input: {}, output: "result" } },
  { id: `${id}-text`, type: "text", text: "after result" },
] });

test("module_view_tag_vectors_match", () => {
  const vectors=JSON.parse(readFileSync(new URL("../../../crates/thalamus-harness-module/test-vectors/opencode-view-tags.json",import.meta.url),"utf8"));
  assert.equal(vectors.authority,"thalamus-harness-module::compaction::service::Compaction::numbering");
  assert.deepEqual(vectors.cases.map((row)=>row.name),["history_head","middle_fold","dropped_placeholder","reminder_carrier","empty_cut"]);
  for (const row of vectors.cases) {
    const window=createWindow({initial:{...initial,lineage:row.name,first_ordinal:row.first_ordinal,checkpoint:row.checkpoint,cut:row.cut??null}});
    if (row.landings) {
      window.step(structuredClone(row.raw.slice(0,1)));
      window.acknowledge({accepted:true,assigned:[{mid:row.raw[0].info.id,ordinal:0}]});
      window.push({pending_landings:row.landings});
      const messages=structuredClone(row.raw);
      window.step(messages);
      assert.deepEqual(messages,row.expected,row.name);
      const restarted=createWindow({initial:window.snapshot()});
      const replay=[...structuredClone(row.raw),user("probe")];
      restarted.step(replay);
      assert.deepEqual(replay.slice(0,-1),row.expected,`${row.name}: restart`);
      assert.equal(replay.at(-1).parts[0].text,`§${row.highest+1}§ probe`);
      continue;
    }
    const pair=row.cut?[{info:{id:row.cut.mid,role:"user"},parts:[{type:"compaction"}]},{info:{id:row.cut.summary_mid,role:"assistant",summary:true,time:{completed:1}},parts:[]}]:[];
    const phases=row.phases??[{raw:row.raw,expected:row.expected,highest:row.highest}];
    window.step([...structuredClone(pair),...structuredClone(phases[0].raw)]);
    window.acknowledge({accepted:true,assigned:phases[0].raw.map((message,index)=>({mid:message.info.id,ordinal:row.first_ordinal+index}))});
    window.push({view:{view_version:1,edits:row.edits}});
    for (const phase of phases) {
      const messages=[...structuredClone(pair),...structuredClone(phase.raw)];
      window.step(messages);
      assert.deepEqual(messages,phase.expected,row.name);
      assert.equal(JSON.stringify(messages.map((message)=>message.parts)),JSON.stringify(phase.expected.map((message)=>message.parts)),`${row.name}: painted bytes`);
      window.acknowledge({accepted:true,assigned:phase.raw.map((message,index)=>({mid:message.info.id,ordinal:row.first_ordinal+index}))});
    }
    const phase=phases.at(-1);
    const messages=[...structuredClone(pair),...structuredClone(phase.raw),user("probe")];
    window.step(messages);
    assert.equal(messages.at(-1).parts[0].text,`§${phase.highest+1}§ probe`,row.name);
  }
});

test("history_heads_do_not_consume_numbers", () => {
  const window=createWindow({initial});
  window.step([user("u"),user("a")]);
  window.acknowledge({accepted:true,assigned:[{mid:"u",ordinal:0},{mid:"a",ordinal:1}]});
  window.push({view:{view_version:1,edits:[{op:"replace",from:0,to:0,messages:[user("memory")]}]}});
  const messages=[user("u"),user("a"),user("next")];
  window.step(messages);
  assert.equal(messages[0].parts[0].text,"memory");
  assert.equal(messages[1].parts[0].text,"§1§ u");
  assert.equal(messages[2].parts[0].text,"§2§ a");
  assert.equal(messages[3].parts[0].text,"§3§ next");
});

test("ordinary_folds_never_renumber_surviving_parts", () => {
  const window=createWindow({initial});
  window.step([user("u"),user("a"),user("b")]);
  window.acknowledge({accepted:true,assigned:[{mid:"u",ordinal:0},{mid:"a",ordinal:1},{mid:"b",ordinal:2}]});
  const head={...user("a"),parts:[{id:"replacement",type:"text",text:"folded"}]};
  window.push({view:{view_version:1,edits:[{op:"replace",from:1,to:2,messages:[head]}]}});
  const messages=[user("u"),user("a"),user("b"),user("next")];
  window.step(messages);
  assert.deepEqual(messages.map((message)=>message.parts[0].text),["§1§ u","folded","§3§ b","§4§ next"]);
  assert.equal(window.lineage,"root");
});

test("a_landing_never_renumbers_shown_parts", () => {
  const window = createWindow({ initial });
  const old = [user("u"), answer("a")];
  window.step(structuredClone(old));
  window.acknowledge({ accepted: true, assigned: [{ mid: "u", ordinal: 0 }, { mid: "a", ordinal: 1 }] });
  window.push({ pending_landings: [{ id: "reminder", slot: "slot", text: "remember", fallback: false }] });
  const waiting = structuredClone(old);
  assert.equal(window.step(waiting).landing_changed, false);
  assert.equal(waiting[1].parts[1].text, "§3§ after result");
  assert.deepEqual(window.staged, ["reminder"]);
  const next = [...structuredClone(old), answer("fresh")];
  assert.equal(window.step(next).landing_changed, true);
  assert.equal(next[1].parts[1].text, "§3§ after result");
  assert.equal(next[2].parts[0].state.output, "§4§ result\n\n§5§ remember");
  assert.equal(next[2].parts[1].text, "§6§ after result");
  assert.equal(window.lineage, "root");
});

test("reminder_carrier_numbers_match_rendered_order", () => {
  const window=createWindow({initial});
  window.step([user("u")]);
  window.acknowledge({accepted:true,assigned:[{mid:"u",ordinal:0}]});
  window.push({pending_landings:[{id:"note",slot:"slot",text:"keep §77§ exactly\n\n🦀",fallback:false}]});
  const raw=[user("u"),answer("carrier"),user("later")];
  const messages=structuredClone(raw);
  const batch=window.step(messages);
  assert.equal(messages[1].parts[0].state.output,"§2§ result\n\n§3§ keep §77§ exactly\n\n🦀");
  assert.equal(messages[1].parts[1].text,"§4§ after result");
  assert.equal(messages[2].parts[0].text,"§5§ later");
  assert.equal(batch.steps[0].landings[0].tag,3);
  assert.equal(batch.steps[0].landings[0].rendered,"\n\n§3§ keep §77§ exactly\n\n🦀");
  const restarted=createWindow({initial:window.snapshot()});
  const replay=structuredClone(raw);
  restarted.step(replay);
  assert.deepEqual(replay,messages);
});

test("window_capture_is_opt_in_and_records_native_parts_before_host_reuse", () => {
  const window=createWindow({initial:{...initial,capture_steps:true}});
  const messages=[user("u"),answer("carrier")];
  const first=window.step(messages).steps[0].model_input;
  assert.equal(first.messages[1].info.id,"carrier");
  assert.equal(first.messages[1].parts[0].id,"carrier-call");
  assert.equal(first.messages[1].parts[0].state.output,"§2§ result");
  messages[1].parts[0].state.output="host reused this object";
  assert.equal(first.messages[1].parts[0].state.output,"§2§ result");
  const second=window.step([user("u"),answer("carrier")]).steps[0].model_input;
  assert.notEqual(first.id,second.id);
  const normal=createWindow({initial});
  assert.equal(normal.step([user("u")]).steps[0].model_input,undefined);
});

test("window_capture_preserves_renderer_provenance_across_local_landings", () => {
  const window=createWindow({initial:{...initial,capture_steps:true,capture_source:"initial-render",view:{view_version:1,edits:[{op:"replace",from:0,to:0,messages:[user("memory")]}]}}});
  const first=window.step([user("u")]);
  assert.deepEqual(first.steps[0].model_input.authored,[true,false]);
  assert.equal(first.steps[0].model_input.source,"initial-render");
  window.acknowledge({accepted:true,assigned:[{mid:"u",ordinal:0}]});
  window.push({pending_landings:[{id:"note",slot:"slot",text:"remember",fallback:false}]});
  const next=window.step([user("u"),answer("carrier"),user("later")]);
  assert.deepEqual(next.steps[0].model_input.authored,[true,false,false,false]);
  assert.equal(next.steps[0].model_input.source,"initial-render");
  assert.equal(next.steps[0].model_input.lineage,"root");
});

test("resync_keeps_the_model_trace_without_confirming_old_delivery_controls", async () => {
  const batches=[];
  const queue=createQueue({client:{async batch(batch) {batches.push(batch);return {accepted:true,assigned:batch.messages.map(({mid},ordinal)=>({mid,ordinal}))};}}});
  queue.configure(initial);
  const model_input={id:"real-window-step",messages:[user("u")]};
  queue.resync({lineage:"root",reason:"removed",messages:[user("u")]});
  const frame={lineage:"root",messages:[],steps:[{included_through_mid:"old",steers:["old-send"],model_input}]};
  queue.enqueue({...frame,replay:()=>frame});
  await queue.idle();
  assert.deepEqual(batches[0].steps,[{model_input}]);
  assert.deepEqual(batches.at(-1).steps,[{included_through_mid:"old"}]);
  assert.ok(batches.every((batch)=>batch.steps.every((step)=>!(step.steers?.length||step.landings?.length||step.staged?.length||step.withdrawn?.length))));
  queue.close();
});

test("resync_ack_preserves_a_finished_event_queued_after_the_snapshot", async (t) => {
  const deferred = () => { let resolve; const promise = new Promise((done) => { resolve = done; }); return { promise, resolve }; };
  // Hold a final page and a non-final page so pagination cannot hide or repeat the new event.
  for (const pageSize of [2, 1]) {
    const entered = deferred();
    const release = deferred();
    const cost = createCost();
    const batches = [];
    let nextOrdinal = 0;
    let queue;
    const shim = createShim({ cost, connect: (_settings, _sessionID, { acknowledge }) => {
      queue = createQueue({ cost, acknowledge, client: { async batch(batch) {
        batches.push(batch);
        if (batch.resync?.offset === 0) { entered.resolve(); await release.promise; nextOrdinal = 0; }
        return { accepted: true, staged: batch.resync && !batch.resync.final,
          assigned: batch.messages.map(({ mid }) => ({ mid, ordinal: nextOrdinal++ })) };
      } } });
      queue.configure({ ...initial, bounds: { queue_messages: pageSize } });
      return { open: async () => initial, enqueue: queue.enqueue, resync: queue.resync, close: queue.close };
    } });
    t.after(() => { release.resolve(); shim.forget("resync-event"); });
    await shim.step({}, "resync-event", [user("u0"), user("u1"), user("u2")]);
    await queue.idle();
    batches.length = 0;

    const finished = user("finished-during-report");
    shim.message({}, { sessionID: "resync-event" }, { message: finished.info, parts: finished.parts });
    await shim.step({}, "resync-event", [user("u0"), user("u1")]);
    await entered.promise;
    assert.equal(batches.length, 1);
    assert.equal(batches[0].resync.final, pageSize === 2);
    const reportPages = pageSize === 2 ? [["u0", "u1"]] : [["u0"], ["u1"]];
    assert.deepEqual(batches[0].messages.map(({ mid }) => mid), reportPages[0]);

    cost.start();
    shim.event({ type: "message.updated", properties: { info: finished.info } }, "resync-event");
    shim.event({ type: "message.part.updated", properties: { part: { ...finished.parts[0], messageID: finished.info.id } } }, "resync-event");
    assert.equal(cost.snapshot().serialized, 0, "finishing an event must not serialize the window or pending backlog");
    release.resolve();
    await queue.idle();

    assert.deepEqual(batches.map((batch) => batch.messages.map(({ mid }) => mid)), [...reportPages, [finished.info.id]]);
    assert.equal(batches.at(-1).resync, undefined);
    assert.deepEqual(batches.at(-1).base, { mid: "u1", ordinal: 1 });
    assert.equal(batches.at(-1).messages[0].message.parts[0].text, finished.parts[0].text);
    assert.deepEqual(queue.cursor, { mid: finished.info.id, ordinal: 2 });
    assert.equal(cost.stop().serialized, 3 - pageSize, "only the remaining report page and new event may be serialized");
    shim.forget("resync-event");
  }
});

test("steady_steps_never_call_cut_handshake", async () => {
  const cost = createCost();
  let calls = 0;
  const shim = createShim({ cost, connect: () => ({
    open: async () => initial,
    enqueue() {}, close() {},
    cut: async () => { calls++; return { nothing: true }; },
    synchronize: async () => { throw new Error("a steady transform must not synchronize a window"); },
  }) });
  await shim.step({}, "steady", [user("u")]);
  cost.start();
  for (let index = 0; index < 20; index++) await shim.step({}, "steady", [user("u")]);
  assert.equal(calls, 0);
  assert.equal(cost.stop().awaitedInHook, 0);
  shim.forget("steady");
});

test("unreported_pre_cut_removals_do_not_read_or_serialize_the_native_window", async () => {
  for (const n of [1000, 20000]) {
    const marker = { info: { id: "marker", role: "user" }, parts: [{ type: "compaction", tail_start_id: "u0" }] };
    const summary = { info: { id: "summary", role: "assistant", summary: true, time: { completed: 1 } }, parts: [] };
    const cut = { mid: "marker", summary_mid: "summary", first_mid: "u0", digest: digest(marker) };
    const state = { ...initial, first_ordinal: n - 32, checkpoint: n - 32, cut };
    const reports = [];
    let synchronizations = 0;
    const cost = createCost();
    const shim = createShim({ cost, connect: (_settings, _session, { acknowledge }) => ({
      open: async () => state,
      enqueue(batch) { acknowledge({ accepted: true, assigned: batch.messages.map((message, i) => ({ mid: message.mid, ordinal: n - 32 + i })) }); },
      resync(report) { reports.push(report); },
      synchronize: async () => { synchronizations++; return state; },
      close() {},
    }) });
    try {
      await shim.step({}, "bounded-removal", [marker, summary, ...Array.from({ length: 32 }, (_, i) => user(`u${i}`))]);
      cost.start();
      for (let i = 0; i < n - 32; i++) shim.event({ type: "message.removed", properties: { messageID: `old-${i}` } }, "bounded-removal");
      await new Promise(setImmediate);
      assert.equal(reports.length, 0, `N=${n}: an unreported old message scheduled a native-window read`);
      assert.equal(synchronizations, 0);
      const work = cost.stop();
      assert.equal(work.serialized, 0);
      assert.equal(work.awaitedInHook, 0);
    } finally { shim.forget("bounded-removal"); }
  }
});

test("a_pending_removal_rewrite_uses_the_existing_thirty_second_refusal_budget", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "Date"], now: 0 });
  let release;
  const blocked = new Promise((_, reject) => { release = reject; });
  const cost = createCost();
  let enqueues = 0;
  const shim = createShim({ now: () => Date.now(), cost, connect: (_settings, _session, { acknowledge }) => ({
    open: async () => initial,
    enqueue(batch) { enqueues++; acknowledge({ accepted: true, assigned: batch.messages.map((message, ordinal) => ({ mid: message.mid, ordinal })) }); },
    resync() {},
    synchronize: () => blocked,
    close() {},
  }) });
  let outcome;
  try {
    await shim.step({}, "removal-budget", [user("u0"), user("u1")]);
    const before = enqueues;
    cost.start();
    void shim.step({}, "removal-budget", [user("u0")]).then(() => { outcome = "sent"; }, (error) => { outcome = error; });
    await new Promise(setImmediate);
    t.mock.timers.tick(29_999);
    await new Promise(setImmediate);
    assert.equal(outcome, undefined);
    t.mock.timers.tick(1);
    await new Promise(setImmediate);
    assert.equal(outcome?.reason, "runner_view_unavailable");
    assert.equal(outcome?.detail, "deadline");
    assert.equal(enqueues, before, "a refused rewrite must not confirm a model send against the old history");
    assert.equal(cost.stop().awaitedInHook, 1);
  } finally {
    release(new Error("test cleanup"));
    shim.forget("removal-budget");
  }
});

test("a_cut_of_the_whole_window_numbers_the_next_user_after_the_checkpoint", () => {
  const window = createWindow({ initial });
  window.step([user("u"),answer("a")]);
  window.acknowledge({accepted:true,assigned:[{mid:"u",ordinal:0},{mid:"a",ordinal:1}]});
  const state = { ...initial,lineage:"cut",first_ordinal:2,checkpoint:3,
    cut:{mid:"marker",summary_mid:"summary",first_mid:"",digest:"a".repeat(64),head:{mid:"a"}},
    view:{view_version:2,edits:[{op:"replace",from:2,to:2,messages:[user("head")]}]},
    native_pair:[{info:{id:"marker",role:"user"},parts:[{type:"compaction"}]},{info:{id:"summary",role:"assistant",summary:true,time:{completed:1}},parts:[]}] };
  window.push(state);
  const input = [user("u"),answer("a"),user("next")];
  window.installCut(input,state);
  window.step(input);
  assert.equal(input.at(-1).info.id,"next");
  assert.equal(input.at(-1).parts[0].text,"§4§ next");
  assert.equal(input[0].info.id,"head");
  assert.equal(input[0].parts[0].text,"head");
});

test("an_empty_cut_window_does_not_number_its_history_head", () => {
  const cut={mid:"marker",summary_mid:"summary",first_mid:"",digest:"a".repeat(64)};
  const pair=[{info:{id:"marker",role:"user"},parts:[{type:"compaction"}]},{info:{id:"summary",role:"assistant",summary:true,time:{completed:1}},parts:[]}];
  const window=createWindow({initial:{...initial,lineage:"empty-cut",first_ordinal:2,checkpoint:3,cut,view:{view_version:1,edits:[{op:"replace",from:2,to:2,messages:[user("head")]}]}}});
  const empty=structuredClone(pair);
  window.step(empty);
  assert.equal(empty[0].parts[0].text,"head");
  const next=[...structuredClone(pair),user("next")];
  window.step(next);
  assert.equal(next.at(-1).parts[0].text,"§4§ next");
});

test("a_revert_after_the_cut_reapplies_the_cached_folds", () => {
  const cut = {mid:"marker",summary_mid:"summary",first_mid:"m2",digest:"a".repeat(64)};
  const reports=[];
  const window = createWindow({initial:{...initial,first_ordinal:2,cut,checkpoint:10},resync:(report)=>reports.push(report)});
  const pair = [{info:{id:"marker",role:"user"},parts:[{type:"compaction"}]},{info:{id:"summary",role:"assistant",summary:true,time:{completed:1}},parts:[]}];
  window.step([...structuredClone(pair),user("m2"),user("m3"),user("m4")]);
  window.acknowledge({accepted:true,assigned:[{mid:"m2",ordinal:2},{mid:"m3",ordinal:3},{mid:"m4",ordinal:4}]});
  window.push({view:{view_version:1,edits:[{op:"drop",from:3,to:4}]}});
  const reverted=[...structuredClone(pair),user("m2"),user("m3")];
  window.step(reverted);
  assert.deepEqual(reverted.map((message)=>message.info.id),["m2"]);
  assert.equal(reports.length,1);
  assert.deepEqual(reports[0].messages.map((message)=>message.info.id),["marker","summary","m2","m3"]);
});

test("resync_snapshot_uses_bounded_batches_and_not_an_unbounded_report", async () => {
  const requests = [];
  const messages = Array.from({ length: 40 }, (_, index) => { const message = user(`u${index}`); message.parts[0].text = "x".repeat(100); return message; });
  const queue = createQueue({ client: { async batch(batch) {
    requests.push(batch);
    assert.ok(Buffer.byteLength(JSON.stringify(batch)) < 4096);
    assert.equal(batch.resync.messages, undefined);
    return { accepted: true, staged: true };
  } } });
  // Room for five messages a batch, each with its model-view digest.
  queue.configure({ ...initial, bounds: { chunk_bytes: 7000, queue_messages: 5 } });
  queue.resync({ lineage: "root", reason: "removed", messages });
  await queue.idle();
  assert.equal(requests.length, 8);
  assert.deepEqual(requests.map((request) => request.resync.offset), [0, 5, 10, 15, 20, 25, 30, 35]);
  assert.equal(requests.at(-1).resync.final, true);
  assert.equal(new Set(requests.map((request) => request.resync.id)).size, 1);
  queue.close();
});


test("a_steady_step_never_enters_the_cut_lock_handshake", async () => {
  let cuts = 0;
  const cost = createCost();
  const shim = createShim({ cost, connect: () => ({
    open: async () => ({ ...initial, cut_ready: false }),
    enqueue() {},
    cut() { cuts++; return new Promise(() => {}); },
    close() {},
  }) });
  cost.start();
  const messages = [user("steady")];
  await shim.step({}, "steady-no-cut-wait", messages);
  assert.equal(cuts, 0);
  assert.equal(cost.stop().awaitedInHook, 0);
  assert.equal(messages[0].parts[0].text, "§1§ steady");
  shim.forget("steady-no-cut-wait");
});

test("a_pending_old_render_declines_once_then_the_next_preparation_cuts", async () => {
  const release = Promise.withResolvers();
  let first = true;
  let cuts = 0;
  let declines = 0;
  let seq = 0;
  let queue;
  const captured = [];
  const marker = { info: { id: "marker", role: "user" }, parts: [{ type: "compaction", tail_start_id: "v" }] };
  const summary = { info: { id: "summary", role: "assistant", summary: true, time: { completed: 1 } }, parts: [] };
  const cut = { ...initial, lineage: "after", first_ordinal: 1, checkpoint: 1, cut_ready: false,
    cut: { mid: "marker", summary_mid: "summary", first_mid: "v", digest: digest(marker) }, native_pair: [marker, summary] };
  const cost = createCost();
  const shim = createShim({ cost, connect: (_settings, _session, { push, acknowledge }) => {
    queue = createQueue({ acknowledge, client: { async batch(batch) {
      captured.push(...batch.steps.filter((step) => step.model_input).map((step) => step.model_input));
      if (first) { first = false; await release.promise; }
      declines += batch.steps.filter((step) => step.cut_declined).length;
      push({ seq: ++seq, cut_ready: true });
      return { accepted: true, assigned: batch.messages.map((message, ordinal) => ({ mid: message.mid, ordinal: ordinal + (batch.lineage === "after" ? 1 : 0) })) };
    } } });
    queue.configure(initial);
    queue.enqueue({ messages: [], steps: [{ included_through_mid: "u" }], replay: () => ({ messages: [], steps: [] }) });
    return {
      open: async () => ({ ...initial, cut_ready: true, capture_steps: true }),
      get pendingRenders() { return queue.pendingRenders; },
      enqueue: (batch) => queue.enqueue(batch),
      async cut() { cuts++; queue.configure(cut); push({ ...cut, seq: ++seq }); return cut; },
      close() { queue.close(); },
    };
  } });
  cost.start();
  const old = [user("u")];
  await shim.step({}, "render-fence", old);
  assert.equal(cuts, 0);
  assert.equal(old[0].parts[0].text, "§1§ u");
  assert.equal(cost.stop().awaitedInHook, 0);
  release.resolve();
  await queue.idle();
  assert.equal(declines, 1);
  const next = [user("u"), user("v")];
  await shim.step({}, "render-fence", next);
  assert.equal(cuts, 1);
  assert.equal(next.at(-1).parts[0].text, "§2§ v");
  await queue.idle();
  assert.deepEqual(captured.at(-1).native_mids, ["u", "v"]);
  shim.forget("render-fence");
});

test("a_cut_renders_its_own_numbering_before_the_watch_reports_the_new_line", async () => {
  // The cut's reply carries the new line's whole state. The watch reports the same
  // state separately and can arrive later, so the step that activates the cut must
  // number from the reply, or the model sees the kept messages renumbered from 1.
  let seq = 0;
  let push;
  let queue;
  const marker = { info: { id: "marker", role: "user" }, parts: [{ type: "compaction", tail_start_id: "v" }] };
  const summary = { info: { id: "summary", role: "assistant", summary: true, time: { completed: 1 } }, parts: [] };
  const cut = { ...initial, lineage: "after", first_ordinal: 1, checkpoint: 1, cut_ready: false,
    cut: { mid: "marker", summary_mid: "summary", first_mid: "v", digest: digest(marker) }, native_pair: [marker, summary] };
  const shim = createShim({ connect: (_settings, _session, callbacks) => {
    push = callbacks.push;
    queue = createQueue({ acknowledge: callbacks.acknowledge, client: { async batch(batch) {
      return { accepted: true, assigned: batch.messages.map((message, ordinal) => ({ mid: message.mid, ordinal: ordinal + (batch.lineage === "after" ? 1 : 0) })) };
    } } });
    queue.configure(initial);
    return {
      open: async () => ({ ...initial, cut_ready: false }),
      get pendingRenders() { return queue.pendingRenders; },
      enqueue: (batch) => queue.enqueue(batch),
      // The reply comes back before the watch reports the new line.
      async cut() { queue.configure(cut); return { ...cut, seq: ++seq }; },
      close() { queue.close(); },
    };
  } });
  const first = [user("u"), user("v")];
  await shim.step({}, "cut-before-watch", first);
  assert.deepEqual(first.map((message) => message.parts[0].text), ["§1§ u", "§2§ v"]);
  // A cut waits until the previous render is durable.
  await queue.idle();
  push({ seq: ++seq, cut_ready: true });
  const next = [user("u"), user("v")];
  await shim.step({}, "cut-before-watch", next);
  // The new line's state hides the marker pair from the model, as it does when the
  // watch reports first.
  assert.deepEqual(next.map((message) => message.info.id), ["v"]);
  assert.equal(next.at(-1).parts[0].text, "§2§ v", "the kept message was renumbered");
  shim.forget("cut-before-watch");
});

test("uncounted_rows_are_neither_reported_nor_numbered_but_the_model_still_sees_them", () => {
  // A moved session's window starts at the standalone marker, a real user message with
  // a compaction part, followed by its finished summary; a runner-written marker has
  // only a compaction part. Neither the summary nor a compaction-only message is a
  // counted message (llm-runner §4.8, OpenCode 1).
  const marker = { info: { id: "marker", role: "user" }, parts: [
    { id: "marker-text", type: "text", text: "earlier" }, { id: "marker-compaction", type: "compaction" }] };
  const summary = { info: { id: "summary", role: "assistant", summary: true, finish: "stop", time: { completed: 1 } },
    parts: [{ id: "summary-text", type: "text", text: "what happened" }] };
  const bare = { info: { id: "bare", role: "user" }, parts: [{ id: "bare-compaction", type: "compaction" }] };
  const window = createWindow({ initial });
  const input = [marker, summary, bare, user("next")];
  const batch = window.step(input);
  assert.deepEqual(batch.messages.map((entry) => entry.mid), ["marker", "next"]);
  assert.deepEqual(input.map((message) => message.info.id), ["marker", "summary", "bare", "next"]);
  assert.equal(input[1].parts[0].text, "what happened");
  // The marker's compaction part takes no number, so the next counted part is 2.
  assert.equal(input[0].parts[0].text, "§1§ earlier");
  assert.equal(input[3].parts[0].text, "§2§ next");
});

// A head's plugin sends the compaction key on its window's first message with its open:
// a moved session's key anchors its lineage before Setup reads the session head.
test("the window marker is the first message's compaction key, or null", () => {
  const key = { tag_checkpoint: 40, session: "ses_me", message_count: 12 };
  const marker = { info: { id: "m", role: "user" }, parts: [{ type: "text", text: "summary" }, { type: "compaction", cortexkit: key }] };
  assert.deepEqual(windowMarker([marker, user("later")]), key);
  assert.equal(windowMarker([user("first"), marker]), null);
  assert.equal(windowMarker([{ info: { id: "c" }, parts: [{ type: "compaction" }] }]), null);
  assert.equal(windowMarker([]), null);
  assert.equal(windowMarker(null), undefined);
});

// A host start compares each window message the runner holds with OpenCode's current
// copy before any model call: a model-visible change made while the
// host was stopped resyncs, which starts a new lineage; a change OpenCode makes for
// its own bookkeeping, or a part a plugin adds for one step, does not.
test("a_message_changed_while_the_host_was_stopped_resyncs_at_the_first_step", () => {
  const stored = [user("u1"), answer("a1"), user("u2")];
  const frozen = Object.fromEntries(stored.map((message) => [message.info.id, frozenDigest(message)]));
  const firstStep = (messages) => {
    const resyncs = [];
    const window = createWindow({ initial: { ...initial, frozen_digests: frozen }, resync: (value) => resyncs.push(value) });
    window.step(messages);
    const again = structuredClone(messages);
    window.step(again);
    return resyncs;
  };
  // Unchanged, then only bookkeeping: a user summary and an effort marker part.
  assert.deepEqual(firstStep(structuredClone(stored)), []);
  const bookkept = structuredClone(stored);
  bookkept[0].info.summary = { diffs: [{ file: "a.txt" }] };
  bookkept[2].parts.push({ type: "text", text: "effort: high", synthetic: true });
  assert.deepEqual(firstStep(bookkept), []);
  // The model would see an edited older message: one resync, naming the reason.
  const edited = structuredClone(stored);
  edited[0].parts[0].text = "rewritten while stopped";
  const resyncs = firstStep(edited);
  assert.equal(resyncs.length, 1);
  assert.equal(resyncs[0].reason, "frozen_changed");
  assert.equal(resyncs[0].messages.length, 3);
});

// The digests arrive with the open reply: one pushed before the first step is
// compared, one after it is ignored.
test("only_an_open_before_the_first_step_brings_digests_to_compare", () => {
  const stored = [user("u1"), answer("a1")];
  const edited = structuredClone(stored);
  edited[0].parts[0].text = "rewritten";
  const frozen = { frozen_digests: { u1: frozenDigest(stored[0]) } };
  let resyncs = [];
  let window = createWindow({ initial, resync: (value) => resyncs.push(value) });
  window.push(frozen);
  window.step(structuredClone(edited));
  assert.equal(resyncs[0]?.reason, "frozen_changed");
  resyncs = [];
  window = createWindow({ initial, resync: (value) => resyncs.push(value) });
  window.step(structuredClone(edited));
  window.push(frozen);
  window.step(structuredClone(edited));
  assert.deepEqual(resyncs, []);
});

// A head moved in with its history already written holds none of it in the runner's
// store until its first step's batch reports OpenCode's array, so the open says the
// view is pending. That step sends its batch, opens again through `synchronize`, and
// the request leaves carrying the view, never the unreduced window.
test("a_pending_view_is_rendered_before_the_first_step_leaves", async () => {
  const head = user("memory");
  const view = { view_version: 1, edits: [{ op: "replace", from: 0, to: 2, messages: [head] }] };
  const order = [];
  const shim = createShim({ connect: (_settings, _session, { acknowledge, push }) => ({
    open: async () => ({ ...initial, view_pending: true }),
    enqueue(batch) {
      order.push(`batch:${batch.messages.length}`);
      acknowledge({ accepted: true, assigned: batch.messages.map((message, i) => ({ mid: message.mid, ordinal: i })) });
    },
    synchronize: async () => {
      order.push("synchronize");
      const state = { ...initial, view_pending: false, view };
      push(state);
      return state;
    },
    close() {},
  }) });
  try {
    const messages = [user("a"), user("b"), user("c")];
    await shim.step({}, "pending-view", messages);
    assert.equal(order[0], "batch:3", "the step's batch went first");
    assert.equal(order[1], "synchronize", "the step opened again after its batch");
    assert.deepEqual(messages.map((message) => message.info.id), ["memory", "c"], "the view was not rendered");
  } finally { shim.forget("pending-view"); }
});

test("a_pending_view_that_never_arrives_refuses_the_step", async () => {
  const shim = createShim({ connect: (_settings, _session, { acknowledge }) => ({
    open: async () => ({ ...initial, view_pending: true }),
    enqueue(batch) { acknowledge({ accepted: true, assigned: batch.messages.map((message, i) => ({ mid: message.mid, ordinal: i })) }); },
    synchronize: async () => ({ ...initial, view_pending: true }),
    close() {},
  }) });
  try {
    const refused = await shim.step({}, "pending-never", [user("a")]).then(() => null, (error) => error);
    assert.equal(refused?.message, "THALAMUS_MODEL_SEND_REFUSED");
    assert.equal(refused?.detail ?? refused?.reason, "view_due_unapplied", `${refused?.reason} ${refused?.detail}`);
  } finally { shim.forget("pending-never"); }
});
