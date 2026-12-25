// The fixed plugin the shared OpenCode server loads when Agent Runner runs it with a
// loader. It holds no Agent Runner logic of its own. It loads a version of the real plugin
// (the plugin folder's index.ts, written once per Agent Runner release into a folder of its
// own) with `import()` from a path the module names, and passes every hook to the version
// in use.
//
// OpenCode finds a plugin's files by scanning its static imports, so a version reached only
// through `import(variable)` is never watched or reloaded by OpenCode. A new version
// therefore never makes OpenCode rebuild this plugin, and a release that changes only the
// plugin keeps every turn running: each project folder switches at its next hook call
// after the module names the new version.
//
// Keep this file self-contained, with only node built-ins and type-only imports. The server
// is replaced whenever the loader changes, so it should change rarely.
import { closeSync, readSync } from "node:fs";
import { createRequire } from "node:module";
import { pathToFileURL } from "node:url";
import type { Plugin } from "@opencode/plugin";
import type { PermissionEvaluation } from "@opencode/plugin/promise/permission";
import type { SessionCompaction, SessionContext, SessionHttpRequest, SessionPrompt, SessionRetry, SessionWebSocketHandshake, SessionWebSocketSend } from "@opencode/plugin/promise/session";

type Context = Plugin.Context;
type ToolCallEvent = { readonly sessionID: string; tool: string };

// What this loader says it is, in every module request it or its version sends.
export const LOADER_ID = "opencode2-loader/1";
// The version interface this loader speaks (the version's own `LOADER_API`).
const LOADER_API = 1;
// The permission action plan tools register under. The server's permission rules deny
// every other action, so a folder that lost this plugin is offered no tool at all.
const PERMISSION = "thalamus";
// How long the loader waits for the module's registrations answer.
const REGISTRATIONS_MS = 10_000;

// The version the module wants, as its answers name it.
export type Wanted = { readonly version: string; readonly entry: string };
// One live session of the folder, as `/oc2/registrations` answers it.
type Registered = { session_id: string; tools: unknown[]; allowed: string[] };
type Registrations = { plugin?: Wanted; sessions?: Registered[] };

// A loaded version for one folder (the version's `instance`).
export type Version = {
  context(event: SessionContext): Promise<unknown>;
  prompt(event: SessionPrompt): Promise<unknown>;
  compaction(event: SessionCompaction): Promise<unknown>;
  gate(event: ToolCallEvent): unknown;
  tierHttp?(event: SessionHttpRequest): Promise<void>;
  tierHandshake?(event: SessionWebSocketHandshake): void | Promise<void>;
  tierFrame?(event: SessionWebSocketSend): void | Promise<void>;
  stopRetry?(event: SessionRetry): void;
  hydrate(sessions: readonly Registered[]): Promise<void>;
  retire(): Promise<void>;
  // The questions this version is answering in fork sessions, which a newer version takes
  // over at the switch (`adoptForks`). Opaque to the loader; a version without them hands
  // none over.
  forks?(): unknown;
  adoptForks?(forks: unknown): void;
};
// What the loader gives a version.
export type VersionHost = {
  headers(): Readonly<Record<string, string>>;
  observe(answer: object): void;
  toolPermission: string;
};
type VersionModule = { LOADER_API?: unknown; instance?: unknown; complete?: unknown };

function failure(code: string) {
  return Object.assign(new Error(code), { code });
}

// The module's endpoint and token. The token pipe can be read only once per process, so
// the link is kept in the same process-wide slot the versions read it from
// (`linkFromEnv` in the plugin's index.ts).
type Link = { readonly url: string; readonly token: string };
const LINK = Symbol.for("thalamus.opencode2.link");
const shared = globalThis as { [LINK]?: Link };

type TokenFfi = {
  dlopen(path: string, definitions: {
    ReadFile: { args: ["ptr", "ptr", "u32", "ptr", "ptr"]; returns: "i32" };
    GetLastError: { args: []; returns: "u32" };
    CloseHandle: { args: ["ptr"]; returns: "i32" };
  }): {
    symbols: {
      ReadFile(handle: number, buffer: number, length: number, count: number, overlapped: null): number;
      GetLastError(): number;
      CloseHandle(handle: number): number;
    };
    close(): void;
  };
  ptr(buffer: Uint8Array | Uint32Array): number;
};

// The inherited Windows value is a Win32 HANDLE, not a Node file descriptor.
export function readWindowsToken(handle: number, ffi: TokenFfi = createRequire(import.meta.url)("bun:ffi")) {
  const buffer = Buffer.alloc(513);
  const count = new Uint32Array(1);
  const kernel = ffi.dlopen("kernel32.dll", {
    ReadFile: { args: ["ptr", "ptr", "u32", "ptr", "ptr"], returns: "i32" },
    GetLastError: { args: [], returns: "u32" },
    CloseHandle: { args: ["ptr"], returns: "i32" },
  });
  let size = 0;
  try {
    while (true) {
      const rest = buffer.subarray(size);
      if (!kernel.symbols.ReadFile(handle, ffi.ptr(rest), rest.length, ffi.ptr(count), null)) {
        // ReadFile reports ERROR_BROKEN_PIPE at EOF on an anonymous pipe.
        if (kernel.symbols.GetLastError() === 109) break;
        throw failure("invalid_launch_settings");
      }
      if (count[0] === 0) break;
      size += count[0];
      if (size > 512) throw failure("invalid_launch_settings");
    }
  } finally {
    try { kernel.symbols.CloseHandle(handle); } finally { kernel.close(); }
  }
  const token = buffer.subarray(0, size).toString("latin1").trim();
  if (!/^[0-9a-f]{64}$/.test(token)) throw failure("invalid_launch_settings");
  return token;
}

function readToken(fd: number) {
  if (process.platform === "win32") return readWindowsToken(fd);
  const chunks: Buffer[] = [];
  const buffer = Buffer.alloc(513);
  let size = 0;
  try {
    while (true) {
      const count = readSync(fd, buffer, 0, buffer.length, null);
      if (count === 0) break;
      size += count;
      if (size > 512) throw failure("invalid_launch_settings");
      chunks.push(Buffer.from(buffer.subarray(0, count)));
    }
  } finally {
    try { closeSync(fd); } catch {}
  }
  const token = Buffer.concat(chunks).toString("latin1").trim();
  if (!/^[0-9a-f]{64}$/.test(token)) throw failure("invalid_launch_settings");
  return token;
}

function link(env: NodeJS.ProcessEnv): Link {
  const kept = shared[LINK];
  if (kept) return kept;
  const url = env.THALAMUS_BRIDGE_URL;
  const fd = Number(env.THALAMUS_BRIDGE_TOKEN_FD);
  if (typeof url !== "string" || !/^http:\/\/127\.0\.0\.1:\d+$/.test(url) || !Number.isSafeInteger(fd)) {
    throw failure("invalid_launch_settings");
  }
  const made = Object.freeze({ url, token: readToken(fd) });
  shared[LINK] = made;
  return made;
}

// Version entries that failed to load in this process, shared by every folder's loader and
// by a loader OpenCode set up again. A failed entry is never imported a second time: Pi's
// module loader hands back the partial exports of an entry whose evaluation threw, and the
// runtime's module cache is per process, so a second try could switch to half a version.
const FAILED = Symbol.for("thalamus.opencode2.failed-versions");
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
  // Imports a version's entry. Tests pass their own; the default is `import()`.
  load?: (entry: string) => Promise<VersionModule>;
  onError?: (message: string) => void;
};

// The loader for one project folder.
export function createLoader(ctx: Context, {
  env = process.env,
  fetchImpl = fetch,
  load = (entry) => import(pathToFileURL(entry).href) as Promise<VersionModule>,
  onError = (message) => process.stderr.write(`thalamus loader: ${message}\n`),
}: LoaderOptions = {}) {
  let current: { version: string; instance: Version } | undefined;
  let wanted: Wanted | undefined;
  // Failed version ids not yet carried to the module by an answered request.
  let unreported: string[] = [];
  let sent: string[] = [];
  // One switch at a time; every hook call waits for the one in progress.
  let switching: Promise<void> | undefined;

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
      // An answered request carried the failures it was sent with.
      if (sent.length > 0) unreported = unreported.filter((id) => !sent.includes(id));
      const named = wantedOf(answer);
      if (named) wanted = named;
    },
    toolPermission: PERMISSION,
  };

  function refuse(want: Wanted, why: string) {
    failedEntries.add(want.entry);
    if (!unreported.includes(want.version)) unreported = [...unreported, want.version];
    onError(`version ${want.version} at ${want.entry} not loaded: ${why}`);
  }

  // The folder's live sessions and the version the module wants, from the module. None
  // when the module can't answer now; the next hook call asks again.
  async function registrations(): Promise<Registrations | undefined> {
    try {
      const { url, token } = link(env);
      const response = await fetchImpl(`${url}/oc2/registrations`, {
        method: "POST",
        headers: { ...host.headers(), authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ location: (ctx as { location?: { directory?: string } }).location?.directory }),
        signal: AbortSignal.timeout(REGISTRATIONS_MS),
      });
      if (!response.ok) {
        await response.body?.cancel().catch(() => {});
        return undefined;
      }
      const answer = await response.json() as Registrations;
      if (answer === null || typeof answer !== "object") return undefined;
      host.observe(answer);
      return answer;
    } catch (error) {
      onError(`registrations not read: ${(error as Error | undefined)?.message ?? error}`);
      return undefined;
    }
  }

  // Loads `want`, has it take over the folder's running sessions, and only then routes
  // hooks to it. Anything that fails keeps the version in use. A version that is broken
  // (it doesn't import, isn't complete, or doesn't speak this loader's interface) is never
  // tried again; a module that doesn't answer is only a reason to try at the next call.
  async function switchTo(want: Wanted, sessions?: readonly Registered[]) {
    if (failedEntries.has(want.entry) || want.version === current?.version) return;
    let module: VersionModule;
    try {
      module = await load(want.entry);
    } catch (error) {
      return refuse(want, `import failed: ${(error as Error | undefined)?.message ?? error}`);
    }
    if (typeof module?.complete !== "string") return refuse(want, "its entry did not finish evaluating");
    if (module.LOADER_API !== LOADER_API) return refuse(want, `it speaks loader interface ${String(module.LOADER_API)}`);
    if (typeof module.instance !== "function") return refuse(want, "it has no instance");
    let instance: Version;
    try {
      instance = (module.instance as (ctx: Context, host: VersionHost) => Version)(ctx, host);
    } catch (error) {
      return refuse(want, `instance failed: ${(error as Error | undefined)?.message ?? error}`);
    }
    const running = sessions ?? (await registrations())?.sessions;
    if (!running) return;
    try {
      await instance.hydrate(running);
    } catch (error) {
      onError(`version ${want.version} could not take over its sessions yet: ${(error as Error | undefined)?.message ?? error}`);
      return;
    }
    const old = current;
    // A question asked in a fork session (a side question against a head's context) has
    // its model requests and tool calls name its run and step, which the version that
    // took its prompt holds: the new version takes them over in the same turn of the
    // event loop it starts answering in, so no hook falls between.
    const forks = old?.instance.forks?.();
    if (forks !== undefined) instance.adoptForks?.(forks);
    current = { version: want.version, instance };
    if (old) void old.instance.retire().catch((error) => onError(`retiring ${old.version}: ${(error as Error | undefined)?.message ?? error}`));
  }

  // The first load: Agent Runner's module (the process behind the registrations route)
  // names the version and the folder's sessions in one answer. It hands this folder a
  // prompt only once it knows a version runs here, and nothing else calls it before a
  // prompt, so the first load's outcome is reported at once, before setup returns: the
  // version now in use, or the one that failed.
  async function start() {
    const answer = await registrations();
    const want = answer ? wantedOf(answer) : undefined;
    if (!want || !answer?.sessions) return;
    await switchTo(want, answer.sessions);
    await registrations();
  }

  function settle(work: () => Promise<void>) {
    switching ??= work().finally(() => { switching = undefined; });
    return switching;
  }

  // The version in use, after any switch the module asked for since the last call.
  async function using(): Promise<Version> {
    if (switching) await switching;
    if (!current) await settle(start);
    else if (wanted && wanted.version !== current.version && !failedEntries.has(wanted.entry)) {
      const want = wanted;
      await settle(() => switchTo(want));
    }
    if (!current) throw failure("thalamus_unavailable");
    return current.instance;
  }

  return {
    using,
    // Transport overrides use the version that rendered the request. They never poll the module.
    loaded: () => current?.instance,
    // Called once at setup; never throws, so OpenCode always keeps the hooks.
    start: () => settle(start).catch((error) => onError(`first load failed: ${(error as Error | undefined)?.message ?? error}`)),
    version: () => current?.version,
  };
}

// The same rule as the plugin's own: a permission check that would need a person's
// answer is answered no, since nobody watches the shared server's prompt.
function answerPermission(event: PermissionEvaluation) {
  if (event.effect !== "ask") return;
  event.effect = "deny";
  event.message = `Thalamus answers permission prompts by rule on hosted sessions: `
    + `${event.action} needs approval, which this session's plan doesn't give`;
}

// Registers every hook before anything can fail: if setup threw first, OpenCode would
// skip the plugin for the folder and send its requests unmanaged. Until a version is
// loaded, every hook refuses.
export function setupLoader(ctx: Context, options?: LoaderOptions) {
  const loader = createLoader(ctx, options);
  const hooks = [
    ctx.session.hook("context", async (event) => { await (await loader.using()).context(event); }),
    ctx.session.hook("prompt", async (event) => { await (await loader.using()).prompt(event); }),
    ctx.session.hook("compaction", async (event) => { await (await loader.using()).compaction(event); }),
    ctx.session.hook("http.request", (event) => loader.loaded()?.tierHttp?.(event)),
    ctx.session.hook("experimental.ws.handshake", (event) => loader.loaded()?.tierHandshake?.(event)),
    ctx.session.hook("experimental.ws.send", (event) => loader.loaded()?.tierFrame?.(event)),
    ctx.session.hook("retry", (event) => loader.loaded()?.stopRetry?.(event)),
    ctx.tool.hook("execute.before", async (event) => { await (await loader.using()).gate(event); }),
    ctx.permission.hook("evaluate", (event) => answerPermission(event)),
    // Auxiliary model requests have no plan: a title or summary run would send the
    // session's history under OpenCode's own system text and tools.
    ...(["title", "generate"] as const).map((kind) =>
      ctx.session.hook(kind, () => { throw failure(`thalamus_${kind}_refused`); })),
  ];
  return { loader, hooks };
}

export default {
  id: "thalamus",
  async setup(ctx: Context) {
    const { loader, hooks } = setupLoader(ctx);
    await Promise.all(hooks);
    // OpenCode holds tool execution and the folder's next step until setup returns, so
    // the first version takes over the folder's running sessions before any of them runs.
    await loader.start();
  },
} satisfies Plugin.Plugin;
