import assert from "node:assert/strict";
import { test } from "node:test";

import standIn from "./pi-plan-notes-auth.mjs";

test("reports only plan-note support and inserts the listed system messages at their anchors", (t) => {
  const routing = Symbol.for("cortexkit.routing");
  let beforeProviderRequest;
  standIn({ on(name, handler) {
    assert.equal(name, "before_provider_request");
    beforeProviderRequest = handler;
  } });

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
