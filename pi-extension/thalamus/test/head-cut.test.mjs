import assert from "node:assert/strict";
import test from "node:test";
import { createCut, movedCheckpoint, newestCompaction } from "../head/cut.mjs";
import { FakeSessionManager, message } from "./fake-pi.mjs";

const successor = { lineage: "line-2", first_ordinal: 1, view: { view_version: 3, edits: [] } };
const draft = { type: "compaction", summary: "summary", firstKeptEntryId: "m1",
  details: { cortexkit_checkpoint: { tag_checkpoint: 1 }, thalamus_cut: { cut_id: "cut-1", lineage: "line-2" } } };

function rig({ activate, confirm } = {}) {
  const calls = [];
  const installed = [];
  let idle = Promise.resolve();
  const connection = {
    async cutActivate(payload) {
      calls.push(["activate", payload]);
      return activate ? activate(payload) : { go: true, cut_id: payload.cut_id, draft, successor };
    },
    async cutConfirm(payload) {
      calls.push(["confirm", payload]);
      return confirm ? confirm(payload) : { confirmed: true, ...payload, lineage: "line-2" };
    },
  };
  const window = {
    queue: { idle: () => { calls.push(["idle"]); return idle; } },
    install: (state) => installed.push(state),
  };
  const cut = createCut({ connection, window, deadlineMs: 50 });
  return { cut, calls, installed, holdQueue(promise) { idle = promise; } };
}

// Pi appends a boundary draft the way `_applyBoundaryDrafts` does: as a new leaf.
function append(manager, entry, id = "c1") {
  manager.append({ ...entry, id, parentId: manager.getLeafId(), timestamp: "2026-10-30T00:00:02Z" });
}

test("a_ready_cut_activates_at_the_boundary_and_keeps_earlier_drafts", async () => {
  const r = rig();
  assert.equal(await r.cut.boundary({ entries: [] }), undefined, "no cut ready, no draft");
  r.cut.install({ cut_ready: true, cut_id: "cut-1" });
  const other = { type: "custom", customType: "other" };
  const result = await r.cut.boundary({ entries: [other] });
  assert.deepEqual(result, { entries: [other, draft] });
  assert.equal(result.entries[1].firstKeptEntryId, "m1");
  assert.equal(result.entries[1].details.thalamus_cut.cut_id, "cut-1");
  // The turn's entries reach the module before activation.
  assert.deepEqual(r.calls.map(([name]) => name), ["idle", "activate"]);
  assert.equal(await r.cut.boundary({ entries: [] }), undefined, "one activation per cut");
});

test("a_declined_or_late_activation_returns_no_draft", async () => {
  const declined = rig({ activate: () => ({ go: false, reason: "cut_not_prepared" }) });
  declined.cut.install({ cut_ready: true, cut_id: "cut-1" });
  assert.equal(await declined.cut.boundary({ entries: [] }), undefined);
  const late = rig({ activate: () => new Promise(() => {}) });
  late.cut.install({ cut_ready: true, cut_id: "cut-1" });
  assert.equal(await late.cut.boundary({ entries: [] }), undefined, "a missed deadline returns nothing");
  const stale = rig();
  stale.cut.install({ cut_ready: true, cut_id: "cut-1" });
  stale.cut.install({ cut_ready: false });
  assert.equal(await stale.cut.boundary({ entries: [] }), undefined, "a withdrawn cut is not activated");
});

test("the_appended_entry_is_confirmed_once_after_earlier_batches_then_the_successor_installs", async () => {
  const r = rig();
  const manager = new FakeSessionManager([message("m0"), message("m1", "m0", "assistant", "answer")]);
  r.cut.install({ cut_ready: true, cut_id: "cut-1" });
  await r.cut.boundary({ entries: [] });
  await r.cut.settle(manager);
  assert.equal(r.calls.filter(([name]) => name === "confirm").length, 0, "nothing appended yet");
  assert.equal(r.cut.isOwnCompaction({ type: "compaction", details: { thalamus_cut: { cut_id: "cut-1" } } }), true);
  assert.equal(r.cut.isOwnCompaction({ type: "compaction", details: { thalamus_cut: { cut_id: "cut-9" } } }), false);
  append(manager, draft);
  let release;
  r.holdQueue(new Promise((resolve) => { release = resolve; }));
  const settled = r.cut.settle(manager);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(r.calls.at(-1)[0], "idle", "confirm waits for earlier batches");
  release();
  await settled;
  assert.deepEqual(r.calls.filter(([name]) => name === "confirm"), [["confirm", { cut_id: "cut-1", entry_id: "c1" }]]);
  assert.deepEqual(r.installed, [successor]);
  await r.cut.settle(manager);
  assert.equal(r.calls.filter(([name]) => name === "confirm").length, 1, "confirmed once");
  assert.equal(r.cut.isOwnCompaction(manager.getEntry("c1")), true, "a confirmed cut stays ours");
});

test("newest_compaction_reports_only_thalamus_entries_on_the_leaf_path", () => {
  const manager = new FakeSessionManager([message("m0")]);
  assert.equal(newestCompaction(manager), null);
  append(manager, { type: "compaction", summary: "pi's own", firstKeptEntryId: null }, "pi-own");
  assert.equal(newestCompaction(manager), null, "Pi's own compaction is not reported");
  append(manager, draft, "c1");
  manager.append(message("m2", "c1", "user", "later"));
  assert.deepEqual(newestCompaction(manager), { cut_id: "cut-1", entry_id: "c1" });
});

test("moved_checkpoint_reads_only_the_in_effect_compaction", () => {
  const manager = new FakeSessionManager([message("m0")]);
  assert.equal(movedCheckpoint(manager), null);
  const key = { tag_checkpoint: 40, session: "s", message_count: 12,
    head_cut: { mid: "folded", digest: "d".repeat(64), written_at: 7 } };
  append(manager, { type: "compaction", summary: "moved", firstKeptEntryId: null,
    details: { cortexkit: { legacy: true }, cortexkit_checkpoint: key } }, "moved");
  manager.append(message("m1", "moved", "user", "after the move"));
  assert.deepEqual(movedCheckpoint(manager), key);
  // A later compaction without the member is the one in effect: nothing to report.
  append(manager, { type: "compaction", summary: "pi's own", firstKeptEntryId: null }, "later");
  assert.equal(movedCheckpoint(manager), null);
});
