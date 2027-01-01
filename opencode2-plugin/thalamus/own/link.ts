// The way from a person's own app to CortexKit: one route to the module for each app process
// and folder. opencode2-plugin/thalamus/own and pi-extension/thalamus/own hold the same copy
// of this file, because each app loads its plugin's folder as it is.
//
// The app can start before CortexKit, and outlives every update of it. So nothing connects
// until something is asked. A route that ended is replaced, by the next request or without
// one, because CortexKit also has news for a chat that rests: a command that ran in the
// background has ended. The new route gets its introduction (`personal.attach`) and its chats
// (`personal.open`) again. A
// request that surely never left goes out once more on the new route. One that may have
// arrived doesn't: its caller knows whether that is safe.
import type { OwnCall, OwnOpened, OwnRoutes } from "./wire.ts";

// A route to the module, as own/service.ts opens it. `request` answers the module's reply and
// throws an error with the module's `code`, or with `unsent` when the request never left.
export type Route = {
  request(method: string, params: unknown, ms: number): Promise<unknown>;
  readonly live: boolean;
  // Settles when the route has ended, also when nothing was asked on it.
  readonly over?: Promise<void>;
  close(): void;
};
// Answers what the module asks the app on the route, for example that a chat's next request
// has a new view to fetch.
export type Asked = (method: string, params: unknown, signal: AbortSignal) => Promise<unknown>;
export type Dial = (asked: Asked, ms: number) => Promise<Route>;

export type LinkOptions = {
  dial: Dial;
  asked: Asked;
  // What the module has to know about the app and this folder.
  attach: () => unknown;
  // What it has to know about a chat, beside its id.
  chat: (session: string) => unknown;
  // Tells the person something, once for each reason.
  say?: (message: string) => void;
  now?: () => number;
  // Waits before a route is opened again without a request. It mustn't keep the app running.
  pause?: (ms: number) => Promise<void>;
};

const INTRODUCE_MS = 10_000;
// How long a failed attempt stands, so that a chat with many requests doesn't try again for
// each of them.
const FAILED_MS = 1_000;
// How long the module's "not here" stands. A person can switch personal chats on in between.
const REFUSED_MS = 60_000;
// The service can be too busy to look, for example when many windows come back at once. So the
// first time it can't say whether this app runs in a sandbox, the person hears nothing.
const UNCLEAR = "personal_app_unclear";
const UNCLEAR_MS = 5_000;

// Refusals of the whole app. `personal_app_confined` stays true for as long as the process
// runs: it was started inside a sandbox.
const APP_REFUSED: Readonly<Record<string, number>> = Object.freeze({
  personal_app_confined: Infinity, personal_app_unsupported: Infinity, personal_chats_off: REFUSED_MS, [UNCLEAR]: REFUSED_MS,
});
// A chat that belongs to a Fonso and was opened in an ordinary window.
const CHAT_REFUSED = "personal_chat_managed";
// Whether the module said no for longer than anybody waits, so that asking again soon changes
// nothing.
export const refusedHere = (error: unknown) => {
  const code = codeOf(error);
  return code === CHAT_REFUSED || (code !== undefined && code !== UNCLEAR && Object.hasOwn(APP_REFUSED, code));
};

// Pauses between the attempts to come back. CortexKit's own update takes a few seconds.
const BACK_FIRST_MS = 2_000;
const BACK_LAST_MS = 60_000;
// How many chats a new route gets without a request, the ones used last. A window can have
// used very many in the days it was open.
const BACK_CHATS = 16;

type Coded = { code?: unknown; message?: unknown; unsent?: unknown };
const coded = (error: unknown) => (error ?? {}) as Coded;
const codeOf = (error: unknown) => (typeof coded(error).code === "string" ? coded(error).code as string : undefined);

// The same error, marked: what the app wanted to ask never left it.
function before(error: unknown): Error {
  const message = typeof coded(error).message === "string" ? coded(error).message as string : "CortexKit didn't answer";
  return Object.assign(new Error(message), { code: codeOf(error) ?? "cortexkit_away", unsent: true });
}

function within<T>(work: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout>;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(Object.assign(new Error("CortexKit didn't answer in time"), { code: "cortexkit_away" })), Math.max(0, ms));
  });
  return Promise.race([work, late]).finally(() => clearTimeout(timer));
}

const resting = (ms: number) => new Promise<void>((resolve) => { setTimeout(resolve, ms).unref(); });

export function createLink({ dial, asked, attach, chat, say = () => {}, now = () => performance.now(), pause = resting }: LinkOptions) {
  // A route with its introduction made, and the chats it knows.
  type Line = { route: Route; chats: Map<string, Promise<unknown>> };
  let line: Promise<Line> | undefined;
  let failed: { error: Error; until: number } | undefined;
  // Chats that the module doesn't serve, with its answer.
  const refused = new Map<string, Error>();
  const said = new Set<string>();
  // The chats that this window uses, the last one at the end.
  const used = new Set<string>();
  // The chats that this process has opened. At the first opening the module asks every part of
  // CortexKit again for the chat's tools and texts, because this process takes them up anew.
  const known = new Set<string>();
  let stopped = false, unclear = false, returning = false;

  function tellPerson(error: Error) {
    const code = codeOf(error)!;
    if (said.has(code)) return;
    said.add(code);
    // Switched off is the person's own choice and no news.
    if (code !== "personal_chats_off") say(error.message);
  }

  async function connect(): Promise<Line> {
    const route = await dial(asked, INTRODUCE_MS);
    if (stopped) {
      route.close();
      throw new Error("the app is closing");
    }
    try {
      await route.request("personal.attach", attach(), INTRODUCE_MS);
    } catch (error) {
      route.close();
      throw error;
    }
    void route.over?.then(comeBack);
    return { route, chats: new Map() };
  }

  async function comeBack(): Promise<void> {
    if (returning || stopped || used.size === 0) return;
    returning = true;
    try {
      for (let wait = BACK_FIRST_MS; ; wait = Math.min(2 * wait, BACK_LAST_MS)) {
        await pause(wait);
        if (stopped) return;
        try {
          const current = await ready();
          let missed = false;
          for (const session of [...used].slice(-BACK_CHATS)) {
            await introduce(current, session).catch((error) => { missed ||= !refusedHere(error); });
          }
          // A chat can be refused while CortexKit still starts. One that is refused every time
          // isn't asked about for as long as the window is open.
          if (current.route.live && (!missed || wait === BACK_LAST_MS)) return;
        } catch (error) {
          if (APP_REFUSED[codeOf(error)!] === Infinity) return;
        }
      }
    } finally {
      returning = false;
    }
  }

  async function ready(): Promise<Line> {
    for (;;) {
      if (stopped) throw before(new Error("the app is closing"));
      const at = line;
      if (at === undefined) break;
      const current = await at.catch(() => undefined);
      if (current?.route.live) return current;
      if (line === at) line = undefined;
    }
    if (failed !== undefined && now() < failed.until) throw failed.error;
    failed = undefined;
    const next = connect();
    line = next;
    try {
      const connected = await next;
      unclear = false;
      return connected;
    } catch (error) {
      if (line === next) line = undefined;
      const marked = before(error);
      let stands = APP_REFUSED[codeOf(marked)!];
      if (codeOf(marked) === UNCLEAR && !unclear) {
        unclear = true;
        stands = UNCLEAR_MS;
      } else if (stands !== undefined) tellPerson(marked);
      failed = { error: marked, until: now() + (stands ?? FAILED_MS) };
      throw marked;
    }
  }

  // Tells the module which chat the next requests are about, once on each route, and answers
  // what the module says about it.
  function introduce(current: Line, session: string): Promise<unknown> {
    let opened = current.chats.get(session);
    if (opened === undefined) {
      opened = (async () => current.route.request("personal.open", { session_id: session, ...(await chat(session) as object), ...(known.has(session) ? {} : { first: true }) }, INTRODUCE_MS))()
        .then((answer) => { known.add(session); return answer; }).catch((error) => {
        current.chats.delete(session);
        const marked = before(error);
        if (codeOf(marked) === CHAT_REFUSED) {
          used.delete(session);
          refused.set(session, marked);
          tellPerson(marked);
        }
        throw marked;
      });
      current.chats.set(session, opened);
    }
    return opened;
  }

  function use(session: string) {
    used.delete(session);
    used.add(session);
  }

  async function send(method: string, params: unknown, session: string | undefined, ms: number): Promise<unknown> {
    const until = now() + ms;
    const no = session === undefined ? undefined : refused.get(session);
    if (no !== undefined) throw no;
    for (let again = false; ; again = true) {
      let current: Line;
      try {
        if (session !== undefined) use(session);
        current = await within(ready(), until - now());
        if (session !== undefined) await within(introduce(current, session), until - now());
      } catch (error) {
        throw before(error);
      }
      try {
        return await current.route.request(method, params, Math.max(1, until - now()));
      } catch (error) {
        if (coded(error).unsent !== true) throw current.route.live ? error : Object.assign(error as Error, { cut: true });
        if (again) throw error;
      }
    }
  }

  // The exchanges of ./wire.ts.
  const call: OwnCall = (path, body, ms) => {
    const session = (body as { session_id?: unknown }).session_id;
    return send("personal.exchange", { path, body }, typeof session === "string" ? session : undefined, ms) as Promise<OwnRoutes[typeof path]["answer"]>;
  };

  return {
    call,
    // Opens a chat ahead of its first request.
    async open(session: string, ms: number): Promise<OwnOpened> {
      const until = now() + ms;
      const no = refused.get(session);
      if (no !== undefined) throw no;
      try {
        use(session);
        const current = await within(ready(), until - now());
        return (await within(introduce(current, session), until - now()) ?? {}) as OwnOpened;
      } catch (error) {
        throw before(error);
      }
    },
    // Everything else that the app tells or asks.
    request: (method: string, params: { session_id?: string } & Record<string, unknown>, ms: number) => send(method, params, params.session_id, ms),
    // Status and previews can inspect a chat the app has not opened with the module.
    appRequest: (method: string, params: Record<string, unknown>, ms: number) => send(method, params, undefined, ms),
    // The chat's window closed, or the chat is gone. Its next use opens it again.
    async closed(session: string, ms = INTRODUCE_MS): Promise<void> {
      refused.delete(session);
      used.delete(session);
      const current = await line?.catch(() => undefined);
      if (!current?.route.live || !current.chats.delete(session)) return;
      await current.route.request("personal.closed", { session_id: session }, ms).catch(() => {});
    },
    // The app is closing. The module sees the route end.
    async stop(): Promise<void> {
      stopped = true;
      const current = await line?.catch(() => undefined);
      current?.route.close();
    },
  };
}

export type Link = ReturnType<typeof createLink>;
