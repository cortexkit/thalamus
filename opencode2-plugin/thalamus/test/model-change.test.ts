// A turn that takes another model between two of its requests. OpenCode reads the session's
// model before every attempt, so what these tests hold is which requests are sent, and when
// OpenCode is told to prepare one again.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createAsks } from "../asks.ts";
import type { SessionContext } from "../host.ts";
import { createModelChanges } from "../model-change.ts";
import { createSends } from "../sends.ts";
import { createThalamus } from "../index.ts";
import { installRouting } from "../routing.ts";
import type { RoutingAccessor } from "../routing.ts";
import type { ModuleCall } from "../wire.ts";
import { fake, offeredEvent } from "./fakes.ts";
import type { Recorded } from "./fakes.ts";

const plan = { managed: true, generation: 1, system_text: "The plan's agent.", tools: [] };
const OLD = { providerID: "anthropic", id: "claude-opus-5-6", variant: "xhigh" };
const NEW = { providerID: "openai", id: "gpt-6.3-astra", variant: "high" };

function rig(surface: () => object, failed: () => unknown = () => ({ retry: false })) {
  const calls: Recorded[] = [];
  const call = fake<ModuleCall>(async (path: string, body: Record<string, unknown>) => {
    calls.push({ path, body });
    if (path === "/oc2/surface") return { ...plan, ...surface() };
    if (path === "/oc2/step/failed") return failed();
    return {};
  });
  const changes = createModelChanges(() => call);
  const thalamus = createThalamus({ call, changes });
  const sends = createSends(undefined, changes);
  const ctx = fake<Parameters<typeof thalamus.context>[0]>({ session: { context: async () => [] } });
  return {
    calls,
    async context(model: object) {
      const event = fake<SessionContext>(offeredEvent({
        sessionID: "ses_1", model, system: [], tools: {},
        messages: [{ id: "msg_1", role: "user", content: [{ type: "text", text: "hi" }] }],
      }));
      await thalamus.context(ctx, event);
      return event;
    },
    send: () => sends.http(fake({ sessionID: "ses_1", request: new Request("https://provider.invalid/", { method: "POST", body: "{}" }) })),
    async retry(type: string, message = "no") {
      const event = { sessionID: "ses_1", error: { type, message }, decision: { retry: false } as object };
      await sends.retry(fake(event));
      return event.decision;
    },
  };
}

test("a request names its model with its effort", async () => {
  const { calls, context } = rig(() => ({}));
  await context(OLD);
  const { model, provider, variant } = calls[0].body;
  assert.deepEqual({ provider, model, variant }, { provider: OLD.providerID, model: OLD.id, variant: "xhigh" });
});

test("another effort asks the module, as another model does", () => {
  const asks = createAsks();
  asks.sent("ses_1", { must: "no_facts", bytes: 0 }, { act: true }, "anthropic/opus@xhigh");
  const tail = [{ role: "assistant", content: [] }, { role: "tool", content: [] }];
  const decide = (selection: string) => asks.decide("ses_1", fake(tail), true, selection).must;
  assert.equal(decide("anthropic/opus@xhigh"), undefined);
  assert.equal(decide("anthropic/opus@max"), "model");
});

test("a request for a model that was taken back isn't sent, and is prepared again at once", async () => {
  let superseded = true;
  const { calls, context, send, retry } = rig(() => (superseded ? { superseded: true } : {}));
  const event = await context(NEW);
  assert.deepEqual(event.system, [], "left as OpenCode built it");
  await assert.rejects(send(), /no longer chosen/);
  assert.deepEqual(await retry("unknown", "This request was prepared for a model"), { retry: true, delay: 0 });
  superseded = false;
  await context(OLD);
  await send();
  // The decision is OpenCode's again.
  assert.deepEqual(await retry("provider.internal"), { retry: false });
  assert.ok(!calls.some((call) => call.path === "/oc2/step/failed"));
});

test("a refused first request of a new model asks whether the turn went back", async () => {
  let back = true;
  const { calls, context, send, retry } = rig(() => ({ model_trial: true }), () => ({ retry: back }));
  await context(NEW);
  await send();
  assert.deepEqual(await retry("provider.rate-limit", "used up"), { retry: true, delay: 0 });
  assert.deepEqual(calls.at(-1), { path: "/oc2/step/failed",
    body: { session_id: "ses_1", error: { type: "provider.rate-limit", message: "used up" } } });

  // The module keeps the new model, so OpenCode's own decision stands.
  back = false;
  await context(NEW);
  assert.deepEqual(await retry("provider.internal"), { retry: false });
});

test("a module that can't answer leaves the decision to OpenCode", async () => {
  const { context, retry } = rig(() => ({ model_trial: true }), () => { throw new Error("away"); });
  await context(NEW);
  assert.deepEqual(await retry("provider.rate-limit"), { retry: false });
});

test("only the newest request is on trial", async () => {
  let trial = true;
  const { calls, context, retry } = rig(() => (trial ? { model_trial: true } : {}));
  await context(NEW);
  trial = false;
  await context(NEW);
  assert.deepEqual(await retry("provider.rate-limit"), { retry: false });
  assert.ok(!calls.some((call) => call.path === "/oc2/step/failed"));
});

test("a sign-in plugin reads the name of the model that this request goes out on", async () => {
  let answer: object = { account_choice: "old" };
  const { context, send } = rig(() => answer);
  installRouting(fake<ModuleCall>(async () => ({})));
  const accessor = (globalThis as Record<symbol, unknown>)[Symbol.for("cortexkit.routing")] as RoutingAccessor;
  const choice = () => accessor("ses_1")!.account_choice();
  await context(OLD);
  assert.equal(choice(), "old");
  answer = { account_choice: "new", model_trial: true };
  await context(NEW);
  assert.equal(choice(), "new", "known before the transport hooks run");
  // The pick was taken back while OpenCode prepared the request: it isn't sent, and the
  // request that follows names the model that counts now.
  answer = { superseded: true };
  await context(NEW);
  await assert.rejects(send());
  answer = { account_choice: "old" };
  await context(OLD);
  assert.equal(choice(), "old");
  assert.equal(accessor("ses_2")!.account_choice(), null, "another session has none");
  for (const unusable of [undefined, "", "x".repeat(257), 7]) {
    answer = { account_choice: "old" };
    await context(OLD);
    answer = { account_choice: unusable };
    await context(OLD);
    assert.equal(choice(), null, "an older module, or an unusable name");
  }
});
