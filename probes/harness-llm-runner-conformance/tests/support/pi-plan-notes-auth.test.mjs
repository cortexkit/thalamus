import assert from "node:assert/strict";
import { copyFile, mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { pathToFileURL } from "node:url";

async function privateExtension(t) {
  const dir = await mkdtemp(join(tmpdir(), "pi-kit-auth-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  // The rig's layout: the package under auth/@cortexkit/, its state files in auth/kit-state/.
  const pkg = join(dir, "auth", "@cortexkit", "pi-anthropic-auth");
  const state = join(dir, "auth", "kit-state");
  await mkdir(pkg, { recursive: true });
  await mkdir(state, { recursive: true });
  const extension = join(pkg, "index.mjs");
  await copyFile(new URL("./pi-plan-notes-auth.mjs", import.meta.url), extension);
  const { default: standIn } = await import(pathToFileURL(extension).href);
  return { pkg, state, standIn };
}

test("reports only plan-note support and inserts the listed system messages at their anchors", async (t) => {
  const { standIn } = await privateExtension(t);
  const routing = Symbol.for("cortexkit.routing");
  let beforeProviderRequest;
  standIn({ on(name, handler) {
    if (name === "before_provider_request") beforeProviderRequest = handler;
  }, getCommands: () => [] });

  const reported = [];
  let notes = [];
  globalThis[routing] = (session) => {
    assert.equal(session, "kit-session");
    return { report: (report) => reported.push(report), plan_notes: () => notes };
  };
  t.after(() => { delete globalThis[routing]; });

  const user = (content) => ({ role: "user", content });
  const system = (content) => ({ role: "system", content });
  const older = user("start");
  const anchor = user([{ type: "text", text: "deliver notes" }]);
  const newer = user("next run");
  const payload = { model: "script-2", messages: [older, anchor, newer] };
  const ctx = {
    model: { provider: "conformance", id: "script-2" },
    sessionManager: {
      getSessionId: () => "kit-session",
      getEntries: () => [older, anchor, newer].map((message, i) =>
        ({ type: "message", message: { ...message, timestamp: i + 1 } })),
    },
  };

  assert.equal(beforeProviderRequest({ payload }, ctx), undefined);
  assert.deepEqual(reported, [{ kind: "plan_notes_supported", model: "script-2", supported: true }]);
  notes = [
    { after_user_timestamp: 2, texts: ["owner's note", "tool removal"] },
    { after_user_timestamp: 2, texts: ["another listed note"] },
  ];
  const expected = { ...payload, messages: [older, anchor,
    system("owner's note"), system("tool removal"), system("another listed note"), newer] };
  assert.deepEqual(beforeProviderRequest({ payload }, ctx), expected);
  assert.deepEqual(beforeProviderRequest({ payload }, ctx), expected);
  assert.deepEqual(payload.messages, [older, anchor, newer]);
  assert.equal(reported.length, 1);

  assert.equal(beforeProviderRequest({ payload: { ...payload, messages: [older, newer] } }, ctx), undefined);
  assert.deepEqual(reported.at(-1), { kind: "plan_note_unanchored", after_user_timestamp: 2 });
});

test("records the observed Pi commands without adding them to the model request", async (t) => {
  const { pkg, state, standIn } = await privateExtension(t);
  let hook;
  standIn({
    on: (name, handler) => { if (name === "before_provider_request") hook = handler; },
    getCommands: () => [{ name: "review-status", description: "host menu only" }],
  });
  const payload = { model: "script-4", messages: [] };
  assert.equal(hook({ payload }, {
    model: { provider: "conformance", id: "script-4" },
    sessionManager: { getSessionId: () => "session-4" },
  }), undefined);
  const observed = JSON.parse(await readFile(join(state, "session-4.commands.json"), "utf8"));
  assert.deepEqual(observed, [{ name: "review-status" }]);
  // Nothing lands in the package, whose content is part of the hosted Pi's revision.
  await assert.rejects(readFile(join(pkg, "session-4.commands.json"), "utf8"), { code: "ENOENT" });
  assert.deepEqual(payload, { model: "script-4", messages: [] });
});
