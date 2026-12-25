import { readFile, realpath } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { createHeadConnector, takeHolderLink } from "./connect.ts";
import type { ConnectorOptions, HeadConnection, HolderLink } from "./connect.ts";
import { failure } from "../transport.ts";
import type { ExtensionAPI, ExtensionContext, PiModel, PiSettings } from "../host.ts";
import type { OpenBody, OpenState, ReportedModel } from "../wire.ts";

// The Pi versions tested on real Pi: their session journal, extension events and exported
// helpers. The module keeps the same list (`SUPPORTED_PI_VERSIONS`), and a module test keeps
// the two equal. A newer 1.x attaches too (`versionRefusal`).
export const SUPPORTED_VERSIONS = new Set(["1.6.0", "1.6.1", "1.7.0", "1.8.0", "1.9.0", "1.9.1", "1.10.0", "1.11.0", "1.12.0"]);
const OLDEST_VERSION = "1.6.0";

// Why a head doesn't attach from Pi `version`, in the words the module uses too
// (`pi_refusal` in its harness_versions/pi.rs). Undefined for 1.6.0 and every later 1.x.
export function versionRefusal(version: unknown): string | undefined {
  const parts = typeof version === "string" ? /^(\d+)\.(\d+)\.(\d+)(-.+)?(?:\+.*)?$/.exec(version) : null;
  if (!parts) {
    return `Pi reports the version ${JSON.stringify(version ?? "")}, which CortexKit can't read. It needs Pi ${OLDEST_VERSION} or newer.`;
  }
  const oldest = OLDEST_VERSION.split(".").map(Number);
  const at = oldest.findIndex((number, index) => Number(parts[index + 1]) !== number);
  // A pre-release comes before the release it is named after.
  if (at === -1 ? parts[4] !== undefined : Number(parts[at + 1]) < oldest[at]!) {
    return `Pi ${version} is too old for CortexKit. It needs Pi ${OLDEST_VERSION} or newer.`;
  }
  if (Number(parts[1]) > oldest[0]!) {
    return `Pi ${version} is too new for this CortexKit. It needs a Pi ${oldest[0]}.x, ${OLDEST_VERSION} or newer.`;
  }
  return undefined;
}

// The variable the Pi heads module gives a Pi it starts its launch token in
// (`pi_hosted::LAUNCH_ENV`). The attach names the token, which ties the session to the
// RPC pipe of that Pi: the module reads from it whether a turn runs, stops turns and
// sets each run's model, so this extension does none of those.
export const LAUNCH_ENV = "THALAMUS_HEAD_LAUNCH";
// How the module must say it controls this Pi's turns in its attach reply
// (`RUN_CONTROL` in the module's pi_head/open.rs). A module that doesn't would expect
// this extension to report and stop turns, which it no longer does, so it doesn't
// attach to one.
export const RUN_CONTROL = "rpc";
const MC_TOOLS = new Set(["ctx_reduce", "ctx_expand", "ctx_search", "ctx_memory", "ctx_note"]);
const MC_PATH = /(?:^|[/\\@])(?:magic-context(?:-pi)?|pi-magic-context)(?:[/\\@.]|$)/i;

// The attach-time version check and renderer share the CLI's package resolution. An
// extension-local development dependency must not select a different Pi host.
// The CLI is `dist/cli.js`, or `dist/bundle/cli.js` when run through the package's
// npm bin (Pi 1.5.0 package.json `bin.pi`). Either way the exported helpers come from
// the package's own `dist/index.js`, and `root` is the package's own folder.
// The running Pi's package: its version, its exported helpers' module, and its folder.
export type PiPackage = { version: string; entry: string; root: string };

export async function readPiPackage({ entry = process.argv[1] }: { entry?: string } = {}): Promise<PiPackage> {
  const unknown = () => Object.assign(new Error("unknown_pi_install"), { code: "unknown_pi_install" });
  const cli = await realpath(entry!);
  if (basename(cli) !== "cli.js") throw unknown();
  const parent = dirname(cli);
  const dist = basename(parent) === "bundle" && basename(dirname(parent)) === "dist" ? dirname(parent)
    : basename(parent) === "dist" ? parent : null;
  if (!dist) throw unknown();
  const pkg = JSON.parse(await readFile(join(dist, "..", "package.json"), "utf8")) as { name?: unknown; version: string };
  if (pkg.name !== "@earendil-works/pi-coding-agent") throw unknown();
  return { version: pkg.version, entry: join(dist, "index.js"), root: dirname(dist) };
}

export async function readPiVersion(options?: { entry?: string }) {
  return (await readPiPackage(options)).version;
}

// Pi's `extensions` and `packages` settings, which name the resources it loads.
type ResourceSettings = { extensions?: unknown; packages?: unknown };

function configuredPaths(settings: ResourceSettings) {
  const extensions = Array.isArray(settings.extensions) ? settings.extensions : [];
  const packages = Array.isArray(settings.packages) ? settings.packages : [];
  return [...extensions, ...packages.map((entry) => typeof entry === "string" ? entry : entry?.source)]
    .filter((entry): entry is string => typeof entry === "string");
}

export function magicContextSignal(pi: Pick<ExtensionAPI, "getAllTools" | "getCommands">, settings: ResourceSettings) {
  const tools = pi.getAllTools();
  const commands = pi.getCommands();
  for (const tool of tools) {
    if (MC_TOOLS.has(tool.name)) return `tool ${tool.name}`;
  }
  for (const command of commands) {
    if (/^\/?ctx-/.test(command.name)) return `command /${command.name.replace(/^\//, "")}`;
  }
  // Configured resources may be disabled or fail to load. Refusing those too is
  // intentional: two compactors on one session is worse than an unmanaged Pi.
  for (const path of configuredPaths(settings)) {
    if (MC_PATH.test(path)) return `configured path ${path}`;
  }
  for (const entry of [...tools, ...commands]) {
    if (MC_PATH.test(entry.sourceInfo?.path ?? "")) return `loaded path ${entry.sourceInfo!.path}`;
  }
  return null;
}

// The model and limits Pi reports for a session, in the shape the module records.
function reportedModel(model: PiModel | undefined): ReportedModel | null {
  return model ? {
    provider: model.provider, id: model.id, api: model.api,
    ...(Number.isInteger(model.contextWindow) && model.contextWindow > 0
      ? { context_window: model.contextWindow } : {}),
    ...(Number.isInteger(model.maxTokens) && model.maxTokens > 0
      ? { max_output_tokens: model.maxTokens } : {}),
  } : null;
}

// Takes the launch token once, at extension load, and removes it from the process
// environment, so the tools Pi runs don't inherit it. Answers undefined when there is
// none, or it isn't a token the module makes (64 lowercase hex characters).
// Where a hosted head keeps its sessions' report queues (head/outbox.ts): beside Pi's
// agent folder in the head's own folder of the module's data, `<data>/pi-heads/<head>/`,
// which outlives Pi. Without an agent folder the module named, the extension keeps none.
export function outboxDir(env: NodeJS.ProcessEnv) {
  const agent = env.PI_CODING_AGENT_DIR;
  return typeof agent === "string" && agent.startsWith("/") ? join(dirname(agent), "outbox") : undefined;
}

export function takeLaunchToken(env: NodeJS.ProcessEnv = process.env) {
  const token = env[LAUNCH_ENV];
  delete env[LAUNCH_ENV];
  return typeof token === "string" && /^[0-9a-f]{64}$/.test(token) ? token : undefined;
}

// An attached session: its connection to the module and the module's open answer.
export type HeadSession = { connection: HeadConnection; initial: OpenState };

// Each attached session's open request, kept for the life of the process. A later version
// of this extension, switched to by the loader (loader/index.ts) after Pi started the
// session, sees no session_start and finds no launch token (it is read from the
// environment once), so it opens the same session again with this request. The module
// answers a second open of an attached session with its current state, keeping its plan.
const OPENED = Symbol.for("thalamus.pi.opened.v1");
const openedRequests = ((globalThis as { [OPENED]?: Map<string, Omit<OpenBody, "model">> })[OPENED] ??= new Map());
// What a test passes in place of the running Pi's version, the module connection, the
// environment, the launch token and the holder link.
export type HeadOptions = {
  readVersion?: () => Promise<unknown>;
  connect?: (options: ConnectorOptions) => HeadConnection;
  env?: NodeJS.ProcessEnv;
  launch?: string;
  holder?: HolderLink;
};

// The holder link and the launch token are both taken when the extension loads, before
// Pi can run any tool, so neither can reach a process Pi starts.
export function registerHead(pi: ExtensionAPI, { readVersion = readPiVersion, connect = createHeadConnector, env = process.env,
  launch = takeLaunchToken(env), holder = takeHolderLink(env) }: HeadOptions = {}) {
  const sessions = new Map<string | undefined, {
    connection: HeadConnection | null; initial: OpenState | null; opening: Promise<void> | null;
  }>();
  function warn(ctx: ExtensionContext, message: string) {
    ctx.ui.notify(`Thalamus did not attach this Pi. ${message}`, "warning");
  }

  // session_start is emitted after Pi has loaded every extension, so standalone
  // Magic Context's registrations are visible regardless of extension load order.
  // Pi 1.3: core/agent-session.js:2650-2653,2948-2959; 1.4:2679-2682,2977-2988.
  //
  // The attach runs in the background: this handler starts it and returns. Pi in RPC mode
  // reads no command from its RPC pipe until every session_start handler has returned
  // (Pi 1.5.0 modes/rpc/rpc-mode.js:289 awaits the session's bind, whose
  // core/agent-session.js:2698 awaits session_start; the pipe's reader is attached only at
  // rpc-mode.js:644). The module answers this Pi's open only once it has adopted the Pi,
  // which needs an answer over that pipe, so an attach awaited here would wait on itself
  // for as long as the module's absence is waited out. What needs the attach waits for it
  // through `opened`, and compose.ts sets the session up once it is attached.
  pi.on("session_start", (_event, ctx) => {
    let id: string | undefined;
    try { id = ctx.sessionManager.getSessionId(); } catch { /* Report missing session metadata below. */ }
    if (sessions.has(id)) return;
    const session: { connection: HeadConnection | null; initial: OpenState | null; opening: Promise<void> | null } =
      { connection: null, initial: null, opening: null };
    sessions.set(id, session);
    session.opening = (async () => {
      let connection: HeadConnection | undefined;
      // Whether the module was asked to attach this Pi. From then on it may hold the Pi
      // as attached whatever answer got back here.
      let asked = false;
      try {
        // A Pi the module didn't start has no RPC pipe the module holds, so nothing
        // could tell the module whether its turns run or stop them.
        if (!launch) {
          warn(ctx, "Only a Pi head that thalamus-harness starts attaches; this Pi has no launch token from it.");
          return;
        }
        // A Pi under a holder reaches the module only through it. A link it can't read is
        // named, and the Pi stays unattached rather than looking for the module elsewhere.
        if (holder?.failure) {
          warn(ctx, `Its holder's link could not be read (${holder.failure}).`);
          return;
        }
        if (!holder?.link) {
          warn(ctx, "Only a Pi head under a Thalamus holder can attach; this Pi has no holder link.");
          return;
        }
        const version = await readVersion() as string;
        const refusal = versionRefusal(version);
        if (refusal) {
          warn(ctx, refusal);
          return;
        }
        const settings: PiSettings & ResourceSettings = pi.getSettings();
        if (settings?.compaction?.enabled !== false || settings?.cacheWarming !== "off") {
          warn(ctx, 'Set compaction.enabled to false and cacheWarming to "off" in Pi settings.');
          return;
        }
        const signal = magicContextSignal(pi, settings);
        if (signal) {
          warn(ctx, `Standalone Magic Context detected (${signal}); remove or disable that plugin in Pi's extensions/packages.`);
          return;
        }
        const file = ctx.sessionManager.getSessionFile();
        if (typeof id !== "string" || !id || typeof file !== "string" || !file || typeof ctx.cwd !== "string" || !ctx.cwd) {
          warn(ctx, "A persisted Pi session and project directory are required.");
          return;
        }
        asked = true;
        const queues = outboxDir(env);
        connection = connect({ link: holder.link, ...(queues ? { outboxDir: queues } : {}) });
        const request = { session_id: id, session_file: file, cwd: ctx.cwd, pi_version: version, launch, forks: 1 as const };
        const initial = await connection.open({ ...request, model: reportedModel(ctx.model) });
        if (sessions.get(id) !== session) { connection.close(); return; }
        if (initial?.run_control !== RUN_CONTROL) {
          // The module expects an extension that reports and stops turns itself. Half
          // the work done twice and half not at all is worse than no head: Pi is asked
          // to shut down.
          connection.close();
          ctx.ui.notify("Thalamus did not attach this Pi: the Pi heads module doesn't control Pi's turns as this extension needs; Pi shuts down.", "error");
          ctx.shutdown();
          return;
        }
        session.connection = connection;
        session.initial = initial;
        openedRequests.set(id, request);
      } catch (error) {
        connection?.close();
        const thrown = error as { code?: unknown; name?: unknown } | null | undefined;
        // Never surface a transport error's text, which can contain URLs or credentials.
        // Our refusal codes and Node's system error codes (ECONNREFUSED) are fixed names,
        // so the log says which step failed.
        // A JavaScript fault names only its kind, such as TypeError.
        const named = typeof thrown?.code === "string" && /^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(thrown.code) ? thrown.code
          : ["TypeError", "RangeError", "ReferenceError", "SyntaxError"].includes(thrown?.name as string) ? thrown!.name as string : "";
        const code = named ? ` (${named})` : "";
        if (!asked) {
          warn(ctx, `Could not verify Pi safety or connect to the Pi heads module${code}; check its holder link and module availability.`);
          return;
        }
        // A session Pi already shut down has nothing left to stop.
        if (sessions.get(id) !== session) return;
        // The attach was sent and its answer didn't arrive, so the module may have
        // completed it and now hands this Pi its turns. Left running, Pi would take them
        // with its own tools, system prompt and history. It shuts down; the module
        // starts it again. A Pi under a holder gets here only once its attach failed for
        // good: refused outright, or still unanswered when its link's outage deadline
        // (connect.ts `OUTAGE_MS`) passed. Its holder then sees its host end.
        ctx.ui.notify(`Thalamus did not attach this Pi: the attach to the Pi heads module failed${code}; Pi shuts down.`, "error");
        ctx.shutdown();
      }
      // Nothing in Pi awaits this attach, and `opened` never rejects: a notice that can't be
      // shown any more (Pi has retired the session's context) is dropped.
    })().catch(() => {});
  });
  pi.on("session_shutdown", (_event, ctx) => {
    const id = ctx.sessionManager.getSessionId();
    sessions.get(id)?.connection?.close();
    sessions.delete(id);
    if (typeof id === "string") openedRequests.delete(id);
  });

  // Takes over a session an earlier version of this extension attached, for the loader's
  // switch: opens it again through the holder with the earlier version's open request and
  // the model in use now. Rejects when the session wasn't attached here or the module
  // won't answer; the earlier version then keeps serving it.
  async function adopt(id: string, ctx: ExtensionContext) {
    const request = openedRequests.get(id);
    const previous = sessions.get(id);
    if (!request || !holder?.link) throw failure("pi_session_not_attached");
    const queues = outboxDir(env);
    const connection = connect({ link: holder.link, ...(queues ? { outboxDir: queues } : {}) });
    let initial: OpenState;
    try {
      initial = await connection.open({ ...request, model: reportedModel(ctx.model) });
      // Shutdown belongs to the active version's hooks, which remove the shared
      // request even when the candidate version has no local session yet.
      if (openedRequests.get(id) !== request || sessions.get(id) !== previous) throw failure("pi_session_not_attached");
      if (initial?.run_control !== RUN_CONTROL) throw failure("pi_run_control_changed");
    } catch (error) {
      connection.close();
      throw error;
    }
    previous?.connection?.close();
    sessions.set(id, { connection, initial, opening: Promise.resolve() });
  }

  // Lets go of every session this version serves, once a newer version took them over.
  // Only the connections close here: the module is told nothing, since the newer version
  // serves the same sessions under the same holder.
  function close() {
    for (const session of sessions.values()) session.connection?.close();
    sessions.clear();
  }

  return {
    adopt,
    close,
    session: (id: string | undefined): HeadSession | undefined => {
      const session = sessions.get(id);
      return session?.connection ? { connection: session.connection, initial: session.initial! } : undefined;
    },
    // Settles once this session's attach finished or was declined; never rejects. The
    // attach is started by session_start and isn't awaited there.
    opened: (id: string | undefined) => sessions.get(id)?.opening ?? Promise.resolve(),
  };
}
