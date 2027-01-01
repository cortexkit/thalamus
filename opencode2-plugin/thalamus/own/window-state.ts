import { randomUUID } from "node:crypto";
import { refusedHere } from "./link.ts";
import type { Link } from "./link.ts";
import { buildOutcome, buildPreview, buildStatus, reasonSentence, simpleStatus, words } from "./status.ts";
import type { Command, CommandView, PreviewView, StatusView } from "./status.ts";

const POLL = 2_000;
const STATUS_WAIT = 1_500;
const COMMAND_WAIT = 10_000;
const RUN_WAIT = 20_000;
const AGE = 60_000;
// The status changes without the person's doing while a model writes a summary, and once more
// when one that failed is tried again.
const WRITING_POLL = 10_000;
const WAITING_POLL = 60_000;
// The code of an error whose own message is for the person.
export const STANDS_ASIDE = "stands_aside";

type UI = {
  show: (preview: PreviewView) => Promise<boolean | undefined>;
  notice: (message: string) => void;
};
type ErrorReply = { code?: string; unsent?: boolean; closeReason?: string; kind?: string };
const fault = (error: unknown) => (error ?? {}) as ErrorReply;
const needsPreview = (answer: unknown, version: string) => {
  const r = answer as { outcome?: unknown; reason?: unknown; code?: unknown; version?: unknown } | null;
  return r?.outcome === "preview_stale" || r?.reason === "preview_stale" || r?.code === "preview_stale"
    || (typeof r?.version === "string" && r.version !== version);
};
const statusMessage = (error: unknown) => {
  const code = fault(error).code;
  if (code === STANDS_ASIDE) return (error as Error).message;
  return code === "not_started" ? words.notStarted : code === "no_memory" ? words.noMemory : words.away;
};
const noticeLine = ({ sentence, lines }: CommandView) =>
  [sentence, ...lines.map(({ label, value }) => `${label}: ${value}`)].join(words.separator);

const changesIn = (reply: unknown) => {
  const { running, waiting, wrap_up } = ((reply as { status?: { summaries?: unknown } } | null)?.status?.summaries ?? {}) as { running?: unknown; waiting?: unknown; wrap_up?: unknown };
  return running === true ? WRITING_POLL : waiting || wrap_up ? WAITING_POLL : undefined;
};

export function createWindowState(request: Link["appRequest"], publish: (view: StatusView | undefined) => void, now = Date.now) {
  let selected: string | undefined;
  let generation = 0;
  let pending: number | undefined;
  let refreshAgain = false;
  let latest: unknown;
  // How long until the status is looked at again, while something changes by itself.
  let pace: number | undefined;
  let ageTimer: ReturnType<typeof setTimeout> | undefined;
  let nextTimer: ReturnType<typeof setTimeout> | undefined;
  let dialogTimer: ReturnType<typeof setInterval> | undefined;
  let activeCommand = false;

  function quiet() {
    clearTimeout(ageTimer);
    clearTimeout(nextTimer);
  }

  function show(reply: unknown, at: number) {
    quiet();
    latest = reply;
    draw(reply, at);
    const { status, reason } = (reply ?? {}) as { status?: unknown; reason?: unknown };
    // Without a status Magic Context may only be starting.
    if (status || reason === "not_started" || reason === "no_memory") pace = changesIn(reply);
    else pace ??= WAITING_POLL;
    follow();
  }

  function follow() {
    if (pace === undefined) return;
    nextTimer = setTimeout(() => { void refresh(); }, pace);
    nextTimer.unref?.();
  }

  // Shows the reply with its age, which goes on by itself: a snapshot that gets older on the
  // screen must not turn into background network polling.
  function draw(reply: unknown, at: number) {
    const time = now();
    const stamp = (reply as { status?: { as_of_ms?: unknown } } | null)?.status?.as_of_ms;
    if (typeof stamp === "number" && Number.isFinite(stamp) && stamp >= 0) {
      const next = stamp > time ? stamp + AGE - time : AGE - (time - stamp) % AGE;
      ageTimer = setTimeout(() => { if (at === generation && latest === reply) draw(reply, at); }, Math.min(next, 2 ** 31 - 1));
      ageTimer.unref?.();
    }
    publish(buildStatus(reply, time));
  }

  async function refresh() {
    const session_id = selected;
    if (!session_id) return;
    const at = generation;
    if (pending === at) {
      refreshAgain = true;
      return;
    }
    pending = at;
    try {
      const reply = await request("personal.status", { session_id }, STATUS_WAIT);
      if (at === generation) show(reply, at);
    } catch (error) {
      if (at !== generation) return;
      latest = undefined;
      quiet();
      if (fault(error).code === "personal_app_unsupported") publish(undefined);
      else {
        publish(simpleStatus(statusMessage(error)));
        // Nobody tells the panel when CortexKit is back.
        if (refusedHere(error)) pace = undefined;
        else pace ??= WAITING_POLL;
        follow();
      }
    } finally {
      if (pending === at) pending = undefined;
      if (at === generation && refreshAgain) {
        refreshAgain = false;
        void refresh();
      }
    }
  }

  // A chat's first request opens it in CortexKit, and its turn can go on for a long time.
  function answering() {
    if ((latest as { reason?: unknown } | undefined)?.reason === "not_started") void refresh();
  }

  function select(session: string | undefined) {
    if (session === selected) return;
    generation++;
    selected = session;
    refreshAgain = false;
    latest = undefined;
    pace = undefined;
    quiet();
    publish(session ? simpleStatus(words.loading) : undefined);
    void refresh();
  }

  function dialog(open: boolean) {
    clearInterval(dialogTimer);
    dialogTimer = undefined;
    if (!open) return;
    void refresh();
    dialogTimer = setInterval(() => { void refresh(); }, POLL);
    dialogTimer.unref?.();
  }

  async function command(spec: Command, ui: UI) {
    const session_id = selected;
    const at = generation;
    if (!session_id) { ui.notice(words.noChat); return; }
    if (activeCommand) return;
    activeCommand = true;
    const args = { session_id, ...spec };
    const sameChat = () => {
      if (at === generation) return true;
      ui.notice(words.changedChat);
      return false;
    };
    const preview = async () => {
      try { return buildPreview(await request("personal.command_preview", args, COMMAND_WAIT)); }
      catch (error) {
        const { code, unsent } = fault(error);
        ui.notice(code === STANDS_ASIDE ? statusMessage(error) : unsent || !code ? words.away : reasonSentence(code));
        return undefined;
      }
    };
    try {
      let next = await preview();
      while (next && sameChat()) {
        const { version, available } = next;
        if (!await ui.show(next) || !available || !version || !sameChat()) return;
        const current = await preview();
        if (!current || !sameChat()) return;
        // The confirmation belongs to the exact preview the person saw.
        if (!current.available || current.version !== version) { next = current; continue; }
        try {
          const result = await request("personal.command_run", { ...args, version, invocation_id: randomUUID() }, RUN_WAIT);
          if (!needsPreview(result, version)) {
            ui.notice(noticeLine(buildOutcome(result)));
            if (at === generation) void refresh();
            return;
          }
        } catch (error) {
          if (!needsPreview(error, version)) {
            const e = fault(error);
            const refusal = reasonSentence(e.code);
            ui.notice(e.unsent ? words.away : (e.closeReason || refusal === words.unavailable) ? words.unknownOutcome : refusal);
            return;
          }
        }
        if (!sameChat()) return;
        next = await preview();
      }
    } finally {
      activeCommand = false;
    }
  }

  return { select, refresh, answering, dialog, command, stop: () => { dialog(false); select(undefined); } };
}
