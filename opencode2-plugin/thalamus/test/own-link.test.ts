// The way from a person's own OpenCode to the module (own/link.ts, own/service.ts), with the
// service played by the test.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createLink } from "../own/link.ts";
import type { Asked, Route } from "../own/link.ts";
import { serviceDial } from "../own/service.ts";
import type { Client } from "../own/service.ts";
import { neverSent } from "../own/wire.ts";

type Sent = { route: number; method: string; params: unknown };
const coded = (code: string, extra: object = {}) => Object.assign(new Error(`message of ${code}`), { code, ...extra });

// A module whose answers the test gives, on as many routes as it takes.
function module(answer: (sent: Sent) => unknown = () => ({}), dialed: (attempt: number) => void = () => {}) {
  const sent: Sent[] = [];
  const routes: { live: boolean; close(): void }[] = [];
  let attempts = 0;
  const said: string[] = [];
  let clock = 0;
  const link = createLink({
    dial: async () => {
      dialed(++attempts);
      const id = routes.length + 1;
      const route: Route & { live: boolean } = {
        live: true,
        close() { route.live = false; },
        async request(method, params) {
          const one = { route: id, method, params };
          sent.push(one);
          return answer(one);
        },
      };
      routes.push(route);
      return route;
    },
    asked: async () => ({}),
    attach: () => ({ app: "opencode2" }),
    chat: (session) => ({ folder: `/work/${session}` }),
    say: (message) => said.push(message),
    now: () => clock,
  });
  return { link, sent, routes, said, attempts: () => attempts, methods: () => sent.map(({ route, method }) => `${route}:${method}`), pass(ms: number) { clock += ms; } };
}
const step = (session: string) => ({ session_id: session, version: 1 });
const rows = (link: ReturnType<typeof createLink>, session: string) => link.call("/own/marker", step(session), 5_000);

test("a route is introduced once, and each chat once on it", async () => {
  const { link, sent, methods } = module(({ method }) => method === "personal.exchange" ? { summary: "s" } : {});
  assert.deepEqual(await Promise.all([rows(link, "a"), rows(link, "a"), rows(link, "b")]), [{ summary: "s" }, { summary: "s" }, { summary: "s" }]);
  await rows(link, "a");
  assert.deepEqual(methods().toSorted(), ["1:personal.attach", "1:personal.exchange", "1:personal.exchange", "1:personal.exchange", "1:personal.exchange", "1:personal.open", "1:personal.open"]);
  assert.deepEqual(sent[0], { route: 1, method: "personal.attach", params: { app: "opencode2" } });
  assert.deepEqual(sent.find(({ method }) => method === "personal.open")?.params, { session_id: "a", folder: "/work/a" });
  assert.deepEqual(sent.findLast(({ method }) => method === "personal.exchange")?.params, { path: "/own/marker", body: step("a") });
});

test("a new route after a restart of CortexKit gets the introduction and the chat again", async () => {
  const { link, routes, methods } = module();
  await rows(link, "a");
  routes[0]!.close();
  await rows(link, "a");
  assert.deepEqual(methods(), ["1:personal.attach", "1:personal.open", "1:personal.exchange", "2:personal.attach", "2:personal.open", "2:personal.exchange"]);
});

test("a request that never left goes out again on a new route, one that may have arrived doesn't", async () => {
  let ended: "stale_route_handle" | "route_closed" | undefined;
  const { link, routes, methods } = module(({ method }) => {
    if (method !== "personal.exchange" || ended === undefined) return {};
    const code = ended;
    ended = undefined;
    routes.at(-1)!.close();
    throw coded(code, code === "stale_route_handle" ? { unsent: true } : {});
  });
  await rows(link, "a");
  ended = "stale_route_handle";
  await rows(link, "a");
  assert.equal(methods().filter((name) => name.endsWith("exchange")).length, 3);
  ended = "route_closed";
  await assert.rejects(rows(link, "a"), (error) => !neverSent(error));
  assert.equal(methods().filter((name) => name.endsWith("exchange")).length, 4);
});

test("without CortexKit nothing left the app, and one attempt stands for a second", async () => {
  let running = false;
  const { link, attempts, pass } = module(() => ({}), () => { if (!running) throw coded("ECONNREFUSED"); });
  const failed = (error: unknown) => neverSent(error) && (error as { code: string }).code === "ECONNREFUSED";
  await Promise.all([assert.rejects(rows(link, "a"), failed), assert.rejects(rows(link, "b"), failed), assert.rejects(rows(link, "a"), failed)]);
  assert.equal(attempts(), 1);
  running = true;
  await assert.rejects(rows(link, "a"), failed);
  pass(1_000);
  await rows(link, "a");
  assert.equal(attempts(), 2);
});

test("an app that is started in a sandbox hears why once and isn't tried again", async () => {
  const { link, said, attempts, pass } = module(({ method }) => { if (method === "personal.attach") throw coded("personal_app_confined"); });
  await assert.rejects(rows(link, "a"), neverSent);
  pass(1e9);
  await assert.rejects(rows(link, "b"), neverSent);
  assert.deepEqual([said, attempts()], [["message of personal_app_confined"], 1]);
});

test("an app that nobody can judge is tried again, and hears why the second time", async () => {
  let answers = ["personal_app_unclear", "personal_app_unclear"];
  const { link, said, attempts, pass } = module(({ method }) => {
    const code = method === "personal.attach" ? answers.shift() : undefined;
    if (code) throw coded(code);
    return {};
  });
  await assert.rejects(rows(link, "a"), neverSent);
  pass(4_000);
  await assert.rejects(rows(link, "a"), neverSent);
  assert.deepEqual([said, attempts()], [[], 1]);
  pass(1_000);
  await assert.rejects(rows(link, "a"), neverSent);
  assert.deepEqual([said, attempts()], [["message of personal_app_unclear"], 2]);
  pass(60_000);
  await rows(link, "a");
  assert.equal(attempts(), 3);
});

test("personal chats that are switched off are asked about again after a minute, without a word", async () => {
  let on = false;
  const { link, said, pass } = module(({ method }) => { if (method === "personal.attach" && !on) throw coded("personal_chats_off"); return {}; });
  await assert.rejects(rows(link, "a"), neverSent);
  on = true;
  pass(59_000);
  await assert.rejects(rows(link, "a"), neverSent);
  pass(1_000);
  await rows(link, "a");
  assert.deepEqual(said, []);
});

test("a Fonso's chat in an ordinary window is refused by itself, and other chats work", async () => {
  const { link, said, methods } = module(({ method, params }) => {
    if (method === "personal.open" && (params as { session_id: string }).session_id === "fonso") throw coded("personal_chat_managed");
    return {};
  });
  await assert.rejects(rows(link, "fonso"), neverSent);
  await assert.rejects(rows(link, "fonso"), neverSent);
  await rows(link, "mine");
  assert.deepEqual(said, ["message of personal_chat_managed"]);
  assert.equal(methods().filter((name) => name === "1:personal.open").length, 2);
});

test("a closed chat is opened again by its next use, and closing tells a module that knows it", async () => {
  const { link, methods } = module();
  await link.closed("a");
  await rows(link, "a");
  await link.closed("a");
  await link.closed("a");
  await rows(link, "a");
  assert.deepEqual(methods().filter((name) => !name.endsWith("exchange")), ["1:personal.attach", "1:personal.open", "1:personal.closed", "1:personal.open"]);
});

test("after the app stopped nothing is sent any more", async () => {
  const { link, routes } = module();
  await rows(link, "a");
  await link.stop();
  assert.equal(routes[0]!.live, false);
  await assert.rejects(rows(link, "a"), neverSent);
});

// The published client, as far as service.ts uses it.
function client(answer: (body: { method: string }) => unknown) {
  const opened: unknown[] = [];
  const families = new Map<string, (body: Uint8Array, ctx: { method: string; signal: AbortSignal }) => Promise<Uint8Array>>();
  let closed = 0;
  class ReverseRequestRegistry {
    onRequest(family: string, handler: (body: Uint8Array, ctx: { method: string; signal: AbortSignal }) => Promise<Uint8Array>) { families.set(family, handler); }
  }
  const made: Client = {
    ReverseRequestRegistry,
    SubcClient: { connect: async ({ connectionFile }) => ({
      routeOpen: async (target, identity) => { opened.push({ connectionFile, target, identity }); return new ReverseRequestRegistry(); },
      request: async (_handle, body) => ({ result: answer(body as { method: string }) }),
      close() { closed++; },
    }) },
  };
  const dial = serviceDial({ client: async () => made, connectionFile: async () => "/run/subc-connection.json", harness: "opencode2", folder: "/work" });
  return { dial, opened, families, closed: () => closed };
}
const nobody: Asked = async () => ({});

test("the service opens the module's route for this folder and hands its questions over", async () => {
  const { dial, opened, families } = client((body) => body);
  const heard: unknown[] = [];
  const route = await dial(async (method, params) => { heard.push([method, params]); return { known: true }; }, 1_000);
  const { identity, ...rest } = opened[0] as { identity: { session: string } };
  assert.deepEqual(rest, { connectionFile: "/run/subc-connection.json", target: { kind: "management_surface", module_id: "thalamus-harness" } });
  assert.match(identity.session, /^own-app-[0-9a-f-]{36}$/);
  assert.deepEqual({ ...identity, session: "" }, { harness: "opencode2", session: "", project_root: "/work" });
  assert.deepEqual(await route.request("personal.open", { session_id: "a" }, 1_000), { method: "personal.open", params: { session_id: "a" } });
  const answer = await families.get("personal_app")!(Buffer.from(JSON.stringify({ method: "personal_app/chat_changed", params: { session_id: "a" } })),
    { method: "personal_app/chat_changed", signal: new AbortController().signal });
  assert.deepEqual([JSON.parse(Buffer.from(answer).toString()), heard], [{ known: true }, [["chat_changed", { session_id: "a" }]]]);
});

for (const [name, error, live, unsent] of [
  ["the module's refusal leaves the route open", coded("personal_step_refused"), true, false],
  ["an answer that takes too long leaves it open", coded("request_deadline"), true, false],
  ["a module that is stopping never had the request", coded("module_reloading"), false, true],
  ["a route that is gone never had it either", coded("stale_route_handle"), false, true],
  ["a route that ended under a request may have had it", coded("route_closed", { closeReason: "module_gone" }), false, false],
  ["a broken socket may have had it", new Error("socket hang up"), false, false],
] as const) {
  test(name, async () => {
    const { dial, closed } = client(() => { throw error; });
    const route = await dial(nobody, 1_000);
    await assert.rejects(route.request("personal.open", {}, 1_000), (thrown) => thrown === error && neverSent(thrown) === unsent);
    assert.deepEqual([route.live, closed()], [live, live ? 0 : 1]);
  });
}
