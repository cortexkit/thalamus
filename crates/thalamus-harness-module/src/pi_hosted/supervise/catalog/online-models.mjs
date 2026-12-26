// Stands in for pi.dev inside a test's Pi, whose address for the online model lists can't be
// set from outside. Each provider's list is the file `<provider>.json` in ONLINE_MODELS; one
// without a file has none there. A Pi that serves a session gets its answers only once the
// file `online` exists, so that a test can see the models before and after.
import { appendFileSync, existsSync, readFileSync } from "node:fs";
import { join } from "node:path";

const folder = process.env.ONLINE_MODELS;
const listOnly = process.argv.some((argument) => argument.endsWith("catalog.ts"));
const fetchFromNetwork = globalThis.fetch;
globalThis.fetch = async (input, init) => {
  const url = new URL(input instanceof Request ? input.url : input);
  if (url.hostname === "127.0.0.1") return fetchFromNetwork(input, init);
  appendFileSync(join(folder, "asked"), `${process.pid} ${url.href}\n`);
  const provider = /^\/api\/models\/providers\/([^/]+)$/.exec(url.pathname)?.[1];
  if (process.env.ONLINE_MODELS_SILENT) {
    // A network that swallows every request: no answer and no error, and no open socket that
    // would keep Pi running.
    const { signal } = init ?? {};
    return new Promise((_resolve, reject) => signal?.addEventListener("abort", () => reject(signal.reason)));
  }
  if (url.origin !== "https://pi.dev" || !provider) throw new Error(`This test does not contact ${url.origin}`);
  while (!listOnly && !existsSync(join(folder, "online"))) await new Promise((resolve) => setTimeout(resolve, 20));
  const list = join(folder, `${provider}.json`);
  if (!existsSync(list)) return new Response(null, { status: 404 });
  // Pi takes a list only if it is newer than the one it was built with.
  return new Response(readFileSync(list), { headers: { "last-modified": new Date("2099-01-01").toUTCString() } });
};

// As claustrum-auth does, take the list of a provider with the vault's placeholder login as
// it is when the session starts, and serve that one from then on.
export default function keyPlugin(pi) {
  if (!process.env.ONLINE_MODELS_TAKEN) return;
  pi.on("session_start", (_event, ctx) => {
    const provider = process.env.ONLINE_MODELS_TAKEN;
    const models = ctx.modelRegistry.getAll().filter((model) => model.provider === provider);
    const [{ api, baseUrl }] = models;
    pi.registerProvider(provider, { api, baseUrl, apiKey: "fixture-placeholder", models });
  });
}
