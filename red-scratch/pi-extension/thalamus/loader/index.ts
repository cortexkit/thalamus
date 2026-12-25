// The fixed extension a hosted Pi head loads when Agent Runner runs it with a loader. It
// holds no Agent Runner logic of its own. It loads a version of the real extension (the
// extension folder's index.ts, written once per Agent Runner release into a folder of its
// own) with `import()` from a path the module names, and gives that version a stand-in for
// Pi's API.
//
// Pi runs an extension's hooks from lists it fills as the extension registers them, and it
// copies a list when an event starts. So the loader registers each hook with Pi once, as a
// numbered slot: slot i of an event calls the i-th hook the version in use registered for
// it, and does nothing when that version has fewer. A switch only changes which version the
// slots call, and every version's hooks run in the order and with the result handling Pi
// gives an extension's own hooks.
//
// A switch happens only at the start of a run, before any other hook of that run, when
// nothing of the session is in flight. The new version first takes over the session
// (opens it again through the holder, loads Pi's helpers, installs the plan's tools); only
// then do the slots call it. Anything that fails keeps the version in use.
//
// Keep this file self-contained, with only node built-ins. A change to it replaces the Pi
// process, so it should change rarely.
import { randomUUID } from "node:crypto";
import { closeSync, readSync } from "node:fs";
import { pathToFileURL } from "node:url";

// The parts of Pi's extension API and context the loader uses itself. Pi passes each hook
// the event and the context; the loader passes them on untouched.
type Handler = (...args: any[]) => unknown;
export type PiApi = {
  on(event: string, handler: Handler): (() => void) | void;
  registerCommand(name: string, options: unknown): void;
  [member: string]: unknown;
};
type RunContext = { abort?: () => void; shutdown?: () => void; ui?: { notify?: (text: string, kind: string) => void } };

// What this loader says it is, in every module request it or its version sends.
export const LOADER_ID = "pi-loader/1";
// The version interface this loader speaks (the version's own `LOADER_API`).
const LOADER_API = 1;
// How long the extension's load waits for the module to name the first version. Pi starts
// no session before every extension has loaded. The module answers this from its store,
// so it answers even while a newly started module instance is still attaching to this
// Pi's holder, the process that keeps Pi running across module restarts.
const FIRST_LOAD_MS = 30_000;
const REGISTRATIONS_MS = 10_000;
const RETRY_MS = 250;

// The version the module wants, as its answers name it.
export type Wanted = { readonly version: string; readonly entry: string };
type Registered = { session_id: string };
type Registrations = { plugin?: Wanted; sessions?: Registered[] };

// A loaded version (the version's `instance`).
export type Version = {
  hydrate(sessions: readonly Registered[], ctx: unknown): Promise<void>;
  activate(): void;
  retire(): Promise<void>;
};
// What the loader gives a version.
export type VersionHost = {
  headers(): Readonly<Record<string, string>>;
  observe(answer: object): void;
};
type VersionModule = { LOADER_API?: unknown; instance?: unknown; complete?: unknown };

function failure(code: string) {
  return Object.assign(new Error(code), { code });
}
const message = (error: unknown) => (error as Error | undefined)?.message ?? String(error);

// The holder's plugin listener and token, read once per process. Kept in the same
// process-wide slot the versions read it from (`takeHolderLink` in head/connect.ts), since
// the token's descriptor can be read only once.
type Link = { readonly origin: string; readonly token: string };
const HOLDER_LINK = Symbol.for("thalamus.pi.holder-link.v1");
const shared = globalThis as { [HOLDER_LINK]?: Link };

function readToken(fd: number) {
  const chunks: Buffer[] = [];
  const buffer = Buffer.alloc(129);
  let size = 0;
  try {
    while (true) {
      const count = readSync(fd, buffer, 0, buffer.length, null);
      if (count === 0) break;
      size += count;
      if (size > 128) return undefined;
      chunks.push(Buffer.from(buffer.subarray(0, count)));
    }
  } finally {
    try { closeSync(fd); } catch {}
  }
  return Buffer.concat(chunks).toString("latin1").trim();
}

// The same checks as `takeHolderLink`: the address is a loopback port, the descriptor isn't
// one of Pi's own three, and the token is 64 hex digits. The descriptor's variable is
// removed so no process Pi starts can read it.
function holderLink(env: NodeJS.ProcessEnv): Link | undefined {
  if (shared[HOLDER_LINK]) return shared[HOLDER_LINK];
  const endpoint = env.THALAMUS_HOLDER_ENDPOINT;
  const fdText = env.THALAMUS_HOLDER_TOKEN_FD;
  delete env.THALAMUS_HOLDER_TOKEN_FD;
  const match = /^http:\/\/127\.0\.0\.1:([0-9]{1,5})$/.exec(endpoint ?? "");
  if (!match || Number(match[1]) < 1 || Number(match[1]) > 65535) return undefined;
  if (typeof fdText !== "string" || !/^[0-9]{1,9}$/.test(fdText) || Number(fdText) < 3) return undefined;
  let token: string | undefined;
  try { token = readToken(Number(fdText)); } catch { return undefined; }
  if (typeof token !== "string" || !/^[0-9a-f]{64}$/.test(token)) return undefined;
  const link = Object.freeze({ origin: new URL(endpoint!).origin, token });
  shared[HOLDER_LINK] = link;
  return link;
}

// Version entries that failed to load in this process. A failed entry is never imported a
// second time: Pi loads extensions through jiti, which hands back the partial exports of
// an entry whose evaluation threw, so a second try could switch to half a version.
const FAILED = Symbol.for("thalamus.pi.failed-versions");
const failedEntries = ((globalThis as { [FAILED]?: Set<string> })[FAILED] ??= new Set<string>());

function wantedOf(value: unknown): Wanted | undefined {
  const plugin = (value as { plugin?: unknown } | null | undefined)?.plugin as Partial<Wanted> | undefined;
  return typeof plugin?.version === "string" && plugin.version !== "" && typeof plugin.entry === "string" && plugin.entry !== ""
    ? { version: plugin.version, entry: plugin.entry }
    : undefined;
}

export type LoaderOptions = {
  env?: NodeJS.ProcessEnv;
  fetchImpl?: typeof fetch;
  load?: (entry: string) => Promise<VersionModule>;
  onError?: (message: string) => void;
  sleep?: (ms: number) => Promise<unknown>;
  firstLoadMs?: number;
};

// One version as the loader holds it: its hooks by event, the command registrations it
// made before it was in use, and its instance.
type Held = {
  version: string;
  hooks: Map<string, Handler[]>;
  commands: [string, unknown][] | undefined;
  instance?: Version;
};

export function createPiLoader(pi: PiApi, {
  env = process.env,
  fetchImpl = fetch,
  load = (entry) => import(pathToFileURL(entry).href) as Promise<VersionModule>,
  onError = (text) => process.stderr.write(`thalamus loader: ${text}\n`),
  sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  firstLoadMs = FIRST_LOAD_MS,
}: LoaderOptions = {}) {
  let current: Held | undefined;
  let wanted: Wanted | undefined;
  let unreported: string[] = [];
  let sent: string[] = [];
  // How many slots each event has on Pi.
  const slots = new Map<string, number>();

  const host: VersionHost = {
    headers() {
      sent = [...unreported];
      return {
        "x-thalamus-loader": LOADER_ID,
        "x-thalamus-plugin": current?.version ?? "none",
        ...(sent.length > 0 ? { "x-thalamus-plugin-failed": sent.join(",") } : {}),
      };
    },
    observe(answer) {
      if (sent.length > 0) unreported = unreported.filter((id) => !sent.includes(id));
      const named = wantedOf(answer);
      if (named) wanted = named;
    },
  };

  function refuse(want: Wanted, why: string) {
    failedEntries.add(want.entry);
    if (!unreported.includes(want.version)) unreported = [...unreported, want.version];
    onError(`version ${want.version} at ${want.entry} not loaded: ${why}`);
  }

  function slot(event: string, index: number): Handler {
    return (...args) => {
      const hook = current?.hooks.get(event)?.[index];
      return hook ? hook(...args) : undefined;
    };
  }

  // Pi's API as one version sees it: its hooks go to that version's own lists, behind
  // slots, and its commands wait until it is the version in use. Everything else is Pi's.
  function standIn(held: Held): PiApi {
    return {
      ...pi,
      on(event: string, handler: Handler) {
        const list = held.hooks.get(event) ?? [];
        list.push(handler);
        held.hooks.set(event, list);
        for (let count = slots.get(event) ?? 0; count < list.length; count += 1) {
          pi.on(event, slot(event, count));
          slots.set(event, count + 1);
        }
        return () => {
          const at = list.indexOf(handler);
          if (at !== -1) list.splice(at, 1);
        };
      },
      registerCommand(name: string, options: unknown) {
        if (held.commands) held.commands.push([name, options]);
        else pi.registerCommand(name, options);
      },
    };
  }

  // The head's session and the version the module wants, from the module through the
  // holder. None when the module can't answer.
  async function registrations(): Promise<Registrations | undefined> {
    const link = holderLink(env);
    if (!link) throw failure("holder_link_unavailable");
    const requestId = randomUUID();
    try {
      const response = await fetchImpl(`${link.origin}/pi/registrations`, {
        method: "POST",
        redirect: "error",
        headers: { ...host.headers(), Authorization: `Bearer ${link.token}`, "Content-Type": "application/json", Accept: "application/json" },
        body: JSON.stringify({ protocol_version: 4, request_id: requestId }),
        signal: AbortSignal.timeout(REGISTRATIONS_MS),
      });
      if (!response.ok) {
        await response.body?.cancel().catch(() => {});
        return undefined;
      }
      const answer = await response.json() as Registrations & { accepted?: boolean };
      if (answer === null || typeof answer !== "object" || answer.accepted === false) return undefined;
      host.observe(answer);
      return answer;
    } catch (error) {
      onError(`registrations not read: ${message(error)}`);
      return undefined;
    }
  }

  // Imports `want` and makes its instance, with its hooks recorded but not yet called.
  // Undefined, and never tried again, if the version is broken.
  async function prepare(want: Wanted): Promise<Held | undefined> {
    if (failedEntries.has(want.entry)) return undefined;
    let module: VersionModule;
    try {
      module = await load(want.entry);
    } catch (error) {
      refuse(want, `import failed: ${message(error)}`);
      return undefined;
    }
    if (typeof module?.complete !== "string") return void refuse(want, "its entry did not finish evaluating");
    if (module.LOADER_API !== LOADER_API) return void refuse(want, `it speaks loader interface ${String(module.LOADER_API)}`);
    if (typeof module.instance !== "function") return void refuse(want, "it has no instance");
    const held: Held = { version: want.version, hooks: new Map(), commands: [] };
    try {
      held.instance = (module.instance as (pi: PiApi, host: VersionHost) => Version)(standIn(held), host);
    } catch (error) {
      refuse(want, `instance failed: ${message(error)}`);
      return undefined;
    }
    return held;
  }

  // Makes `held` the version in use: its commands go to Pi, the process-wide accessors
  // point at it, and the slots call its hooks from the next event on.
  function use(held: Held) {
    const commands = held.commands ?? [];
    held.commands = undefined;
    for (const [name, options] of commands) pi.registerCommand(name, options);
    held.instance!.activate();
    const old = current;
    current = held;
    if (old) void old.instance!.retire().catch((error) => onError(`retiring ${old.version}: ${message(error)}`));
  }

  // The first version, at the extension's load: Pi starts the session once every
  // extension has loaded, so this version attaches as the extension always has.
  async function start() {
    const until = Date.now() + firstLoadMs;
    for (let pause = RETRY_MS; ; pause = Math.min(pause * 2, 2_000)) {
      let answer: Registrations | undefined;
      try {
        answer = await registrations();
      } catch (error) {
        onError(`first load failed: ${message(error)}`);
        return;
      }
      const want = wantedOf(answer);
      if (want) {
        const held = await prepare(want);
        if (held) use(held);
        return;
      }
      if (Date.now() + pause > until) {
        onError("first load failed: the module named no version");
        return;
      }
      await sleep(pause);
    }
  }

  // A run starts: switch first if the module named another version, then fence a Pi
  // with no version at all, which would otherwise run with Pi's own prompt and tools.
  pi.on("before_agent_start", async (_event: unknown, ctx: RunContext) => {
    const stillWanted = (want: Wanted) => wanted?.entry === want.entry && wanted.version === want.version;
    while (current && wanted && wanted.version !== current.version && !failedEntries.has(wanted.entry)) {
      const want = wanted;
      const held = await prepare(want);
      // Registrations and hydration can both hear from the module. A superseded
      // candidate must not make its hooks or accessors current for this run.
      if (!stillWanted(want)) continue;
      const answer = held ? await registrations() : undefined;
      if (!stillWanted(want)) continue;
      if (held && answer?.sessions) {
        try {
          await held.instance!.hydrate(answer.sessions, ctx);
          if (!stillWanted(want)) {
            await held.instance!.retire();
            continue;
          }
          use(held);
        } catch (error) {
          onError(`version ${want.version} could not take over its session yet: ${message(error)}`);
        }
      }
      break;
    }
    if (!current) {
      ctx.abort?.();
      ctx.ui?.notify?.("Thalamus stopped this run: no version of its extension is loaded; nothing was sent to the model.", "error");
    }
    return undefined;
  });
  pi.on("tool_call", () => (current ? undefined : { block: true, reason: "thalamus_extension_unavailable" }));
  // A Pi that starts its session with no version can't attach: it shuts down, and the
  // module starts it again, as when an attach fails for good.
  pi.on("session_start", (_event: unknown, ctx: RunContext) => {
    if (current) return undefined;
    ctx.ui?.notify?.("Thalamus could not load its extension in this Pi; Pi shuts down.", "error");
    ctx.shutdown?.();
    return undefined;
  });

  return { start, version: () => current?.version, host };
}

// Pi waits for an extension's setup, so the first version is in place, with its hooks
// behind their slots, before Pi starts the session.
export default async function thalamusLoader(pi: PiApi) {
  await createPiLoader(pi).start();
}
