import assert from "node:assert/strict";
import test from "node:test";
import { registerModelChanges } from "../head/model-change.ts";

type Handler = (event: unknown, ctx: unknown) => unknown;
const FIRST = { provider: "anthropic", id: "opus" };
const PICKED = { provider: "openai-codex", id: "astra" };

function setUp(failed: (payload: { error: string }) => Promise<{ retry?: unknown }> = async () => ({ retry: true })) {
  const handlers = new Map<string, Handler[]>();
  const pi = {
    level: "high",
    on: (name: string, handler: Handler) => { handlers.set(name, [...(handlers.get(name) ?? []), handler]); },
    getThinkingLevel() { return this.level; },
  };
  const asked: { error: string }[] = [];
  const models = registerModelChanges(pi as never, {
    connection: () => ({ stepFailed: (payload: { error: string }) => { asked.push(payload); return failed(payload); } }) as never,
  });
  const ctx = { model: FIRST, aborted: 0, abort() { this.aborted += 1; }, sessionManager: { getSessionId: () => "s" } };
  const fire = async (name: string, event: unknown = {}) => {
    let answer: unknown;
    for (const handler of handlers.get(name) ?? []) answer = await handler(event, ctx) ?? answer;
    return answer as { message?: { errorMessage?: string } } | undefined;
  };
  const fail = (errorMessage: string, content: unknown[] = []) =>
    fire("message_end", { message: { role: "assistant", stopReason: "error", content, errorMessage } });
  return { pi, models, ctx, fire, fail, asked };
}

test("a step keeps the model that Pi read as the step started", async () => {
  const { pi, models, ctx, fire } = setUp();
  await fire("agent_start");
  // Switched after Pi read the run's first model.
  ctx.model = PICKED;
  pi.level = "low";
  await fire("turn_start");
  assert.deepEqual(models.selected("s"), { provider: "anthropic", model: "opus", level: "high" });
  assert.equal(models.requestModel("s"), FIRST);
  await fire("turn_start");
  assert.deepEqual(models.selected("s"), { provider: "openai-codex", model: "astra", level: "low" });
});

test("a newly picked model that refuses goes to the module, and Pi sends the request again", async () => {
  const { models, fire, fail, asked } = setUp();
  await fire("agent_start");
  await fire("turn_start");
  assert.equal(models.answered("s", { model_trial: true }), false);
  const answer = await fail("429: billing");
  assert.deepEqual(asked, [{ error: "429: billing" }]);
  // What Pi's own rule takes for a failure to try again.
  assert.match(answer!.message!.errorMessage!, /503 service unavailable/);
  // Only the picked model's first request is one that the module can take back.
  assert.equal(await fail("429: billing"), undefined);
  assert.equal(asked.length, 1);
});

test("a failure that the module keeps, or after the first words, stays as it is", async () => {
  const kept = setUp(async () => ({ retry: false }));
  await kept.fire("turn_start");
  kept.models.answered("s", { model_trial: true });
  assert.equal(await kept.fail("500: broken"), undefined);
  const away = setUp(async () => { throw new Error("away"); });
  away.models.answered("s", { model_trial: true });
  assert.equal(await away.fail("429: limit"), undefined);
  const spoke = setUp();
  spoke.models.answered("s", { model_trial: true });
  assert.equal(await spoke.fail("terminated", [{ type: "text", text: "Hel" }]), undefined);
  assert.equal(spoke.asked.length, 0);
});

test("a superseded request gets no account and is sent again, without asking the module", async () => {
  const { models, ctx, fire, fail, asked } = setUp();
  await fire("turn_start");
  assert.equal(models.refusal("s"), undefined);
  assert.equal(models.answered("s", { superseded: true }), true);
  assert.equal(models.refusal("s")!.refused.routing_code, "model_superseded");
  // A plugin that never asked for an account is stopped before it sends.
  await fire("before_provider_request");
  assert.equal(ctx.aborted, 1);
  assert.match((await fail("no account"))!.message!.errorMessage!, /service unavailable/);
  assert.equal(asked.length, 0);
  assert.equal(models.refusal("s"), undefined);
  await fire("before_provider_request");
  assert.equal(ctx.aborted, 1);
});
