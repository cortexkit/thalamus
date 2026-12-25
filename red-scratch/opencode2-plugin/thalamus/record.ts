// Step records: what a model request's render was handed and what it handed back, written
// to disk so the render can be replayed and compared byte for byte.
//
// Recording is off unless the server's state folder holds a switch file,
// `thalamus-step-records.json`:
//
//   { "until_ms": <epoch ms>, "dir": "<absolute folder>", "sessions": ["<session id>", ...] }
//
// While `until_ms` is in the future, each render of a listed session (of every session
// when `sessions` is left out) writes one file under `dir/<session>/`. The switch is read
// again at most every few seconds, so recording starts and stops without a restart and
// stops by itself. A record holds whole requests, the conversation included, so `dir`
// belongs somewhere only its owner reads.
//
// A recorded session's requests are always rendered in full: never joined from the last
// one, never sent without asking the module. The same-bytes test joins the requests
// itself from the full answers its records hold and compares them with the recorded
// full renders; a record of a joined request would have nothing to compare with.
//
// Recording costs a serialization of the whole request before and after the render, so
// the render timings of a recorded step are not those of an unrecorded one.
import { mkdir, rename, writeFile } from "node:fs/promises";
import { readFileSync } from "node:fs";
import { isAbsolute, join } from "node:path";

// The switch file's name in the server's state folder.
export const SWITCH_FILE = "thalamus-step-records.json";
// How long a read of the switch file is trusted.
const SWITCH_READ_MS = 5_000;

// One recorded render. `input` and `output` are the request as the hook received it and
// as it left it, each as the JSON text of `{system, messages, tools, options, model}`:
// text, so the record keeps exactly the bytes and key order the render saw. `surface` is
// the module's answer to the request, `rows` the stored rows the render read from the
// host (the session's own; for a fork's request, its head's) and `below` the rows kept
// below a compaction marker, each as the JSON text the module sent, when it used any.
export type StepRecord = {
  session: string;
  // The render's place among this session's recorded renders since the plugin loaded.
  n: number;
  at_ms: number;
  input: string;
  output: string;
  surface: unknown;
  rows?: unknown;
  below?: string[];
};

// What a render gathers for its record while it runs.
export type Gathered = { surface?: unknown; rows?: unknown; below?: string[] };

type Switch = { until: number; dir: string; sessions?: Set<string> };

// The request's parts a render reads or writes, as JSON text.
export function requestText(event: { system?: unknown; messages?: unknown; tools?: unknown; options?: unknown; model?: unknown }) {
  return JSON.stringify({ system: event.system, messages: event.messages, tools: event.tools, options: event.options, model: event.model }, asSent);
}

// A restored attachment (restore.ts `RestoredMedia`) as OpenCode sends it once it has made
// the attachment's asset after the hook: the payload as the asset's JSON (`{ source }`),
// without the `mediaType` OpenCode takes off. So a record holds the request as it goes
// out, the same text OpenCode's own rendering of that attachment gives.
function asSent(_key: string, value: unknown): unknown {
  if (value === null || typeof value !== "object") return value;
  const part = value as { type?: unknown; media?: unknown; mediaType?: unknown };
  if (part.type !== "media" || typeof part.media !== "string" || typeof part.mediaType !== "string") return value;
  const { mediaType, ...rest } = part as Record<string, unknown> & { mediaType: string };
  return { ...rest, media: { source: { type: "base64", data: part.media, mediaType } } };
}

export function createRecorder(stateDir: string | undefined, now: () => number = Date.now,
  onError: (error: unknown) => void = () => {}) {
  let read = -Infinity;
  let current: Switch | undefined;
  const counts = new Map<string, number>();

  // The switch as the file says it now, or none: a missing or malformed file, a folder
  // that isn't absolute and a time already past all mean recording is off.
  function load(): Switch | undefined {
    if (stateDir === undefined) return undefined;
    let parsed: { until_ms?: unknown; dir?: unknown; sessions?: unknown };
    try {
      parsed = JSON.parse(readFileSync(join(stateDir, SWITCH_FILE), "utf8"));
    } catch {
      return undefined;
    }
    if (parsed === null || typeof parsed !== "object") return undefined;
    if (typeof parsed.until_ms !== "number" || typeof parsed.dir !== "string" || !isAbsolute(parsed.dir)) return undefined;
    const sessions = Array.isArray(parsed.sessions) ? new Set(parsed.sessions.filter((id): id is string => typeof id === "string")) : undefined;
    return { until: parsed.until_ms, dir: parsed.dir, sessions };
  }

  return {
    // The folder `session`'s render is recorded under now, or undefined when it isn't
    // recorded.
    wanted(session: string): string | undefined {
      const at = now();
      if (at - read >= SWITCH_READ_MS) {
        read = at;
        current = load();
      }
      if (!current || at >= current.until) return undefined;
      if (current.sessions && !current.sessions.has(session)) return undefined;
      return join(current.dir, encodeURIComponent(session));
    },
    // Write one render's record under `dir`. Never awaited by a render; a record that
    // can't be written is reported and dropped. The record is written under another name
    // and renamed when it is whole, so a `.json` file that exists is a complete record.
    write(dir: string, record: Omit<StepRecord, "n">) {
      const n = (counts.get(record.session) ?? 0) + 1;
      counts.set(record.session, n);
      const name = `${String(n).padStart(6, "0")}-${record.at_ms}.json`;
      void mkdir(dir, { recursive: true, mode: 0o700 })
        .then(() => writeFile(join(dir, `${name}.part`), JSON.stringify({ ...record, n }), { mode: 0o600 }))
        .then(() => rename(join(dir, `${name}.part`), join(dir, name)))
        .catch(onError);
    },
  };
}

export type Recorder = ReturnType<typeof createRecorder>;
