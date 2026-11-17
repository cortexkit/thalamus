// Step records: what a model request's render was handed and what it handed back, written
// to disk so the render can be replayed and compared byte for byte.
//
// Recording is off unless the folder holding the module's discovery file also holds a
// switch file, `thalamus-step-records.json`:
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
// one, never sent without asking the module (head/step.ts). The same-bytes replay joins
// the requests itself from the full answers its records hold and compares them with the
// recorded full renders; a record of a joined request would have nothing to compare with.
//
// Recording serializes the request, the module's answer and every entry the render read,
// so the render timings of a recorded step are not those of an unrecorded one.
//
// The OpenCode 2 plugin has a recorder of the same shape (`opencode2-plugin/thalamus/
// record.ts`). Each host loads its own folder alone, so neither can import the other's.
import { mkdir, rename, writeFile } from "node:fs/promises";
import { readFileSync } from "node:fs";
import { isAbsolute, join } from "node:path";
import type { EntryReader } from "./step.ts";
import type { SessionEntry } from "../host.ts";

// The switch file's name, beside the module's discovery file.
export const SWITCH_FILE = "thalamus-step-records.json";
// How long a read of the switch file is trusted.
const SWITCH_READ_MS = 5_000;

// One recorded render.
export type StepRecord = {
  session: string;
  // The render's place among this session's recorded renders since the extension loaded.
  n: number;
  at_ms: number;
  // The id of the request's model, when Pi named one.
  model?: string;
  // The request's messages as the `context` hook received them, as JSON text (`null` when
  // the event held none): text, so the record keeps the bytes and key order the render saw.
  input: string;
  // The messages the render answered, as JSON text, or null when the request went out as
  // Pi built it. This is the renderer's own answer, before the window takes the module's
  // command marks out of it (head/mark.ts).
  output: string | null;
  // The module's answer to the request.
  answer: unknown;
  // What the render read of Pi's session: the leaf it started from, and every entry it
  // asked for by id (null for an id Pi's session did not hold).
  leaf: string | null;
  entries: Record<string, SessionEntry | null>;
};

type Switch = { until: number; dir: string; sessions?: Set<string> };

// A reader that answers as `manager` does and keeps what it answered, for a record.
export function watched(manager: EntryReader) {
  const seen: { leaf: string | null; entries: Record<string, SessionEntry | null> } = { leaf: null, entries: {} };
  const reader: EntryReader = {
    getLeafId() {
      const leaf = manager.getLeafId();
      seen.leaf = leaf ?? null;
      return leaf;
    },
    getEntry(id) {
      const entry = manager.getEntry(id);
      seen.entries[id] = entry ?? null;
      return entry;
    },
  };
  return { reader, seen };
}

// A reader over what a record kept, for a replay.
export function replayed(record: Pick<StepRecord, "leaf" | "entries">): EntryReader {
  return {
    getLeafId: () => record.leaf,
    getEntry: (id) => record.entries[id] ?? undefined,
  } as EntryReader;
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
    // Write one render's record under `dir`. The record becomes text here, before this
    // returns, so it holds Pi's entries as the render read them and not as they are when
    // the file is written. Never awaited by a render; a record that can't be written is
    // reported and dropped. It is written under another name and renamed when it is
    // whole, so a `.json` file that exists is a complete record.
    write(dir: string, record: Omit<StepRecord, "n">) {
      const n = (counts.get(record.session) ?? 0) + 1;
      counts.set(record.session, n);
      const name = `${String(n).padStart(6, "0")}-${record.at_ms}.json`;
      let text: string;
      try {
        text = JSON.stringify({ ...record, n });
      } catch (error) {
        onError(error);
        return;
      }
      void mkdir(dir, { recursive: true, mode: 0o700 })
        .then(() => writeFile(join(dir, `${name}.part`), text, { mode: 0o600 }))
        .then(() => rename(join(dir, `${name}.part`), join(dir, name)))
        .catch(onError);
    },
  };
}

export type Recorder = ReturnType<typeof createRecorder>;
