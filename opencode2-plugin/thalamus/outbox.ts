// A session's report queue. The step refusals and render reports the plugin makes are
// kept here, one JSON line each, until the module has answered them. While the module
// is away they wait here, and the plugin sends the whole queue before anything else once
// it reaches the module again. The module answers each entry by its key (run, step,
// attempt): `acked`, `discarded` for a report made against a store since restored, or
// `refused` with a reason. Every answer except `refused: "shim_unavailable"` (the module
// couldn't take it yet) drops the entry; that one, and an entry with no answer, is sent
// again. A queue that empties takes its file with it, so a host with many sessions
// leaves no empty files behind.
import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";

export type ReportKey = { run_id: string; step: number; attempt: number };
export type QueuedReport = {
  kind: "refused" | "rendered";
  key: ReportKey;
  // The store the report was made against, as the module named it in its last answer.
  store_epoch?: string;
  // When the plugin queued it, by its clock: a report that names no run is the run's
  // only if that run had started by then.
  made_at_ms: number;
  [field: string]: unknown;
};

export type ReportQueue = {
  // Keeps `entry`, durably, before it is sent.
  add(entry: QueuedReport): void;
  // Every entry kept, oldest first. Throws when the queue can't be read, as `settle` does;
  // it is then as it was.
  entries(): QueuedReport[];
  // Drops each of `sent` the module acknowledged (`acks`, in the same order), keeping
  // whatever was added meanwhile.
  settle(sent: QueuedReport[], acks: unknown): void;
};

// The queue kept in `file`, which only this process writes: owner-only, each entry
// appended and flushed to disk before the report is sent.
export function fileQueue(file: string): ReportQueue {
  function lines(): string[] {
    let text: string;
    try {
      text = readFileSync(file, "utf8");
    } catch (error) {
      // Only a missing file is an empty queue. After any other failure the reports are still
      // there, so nothing may be written over them.
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
      throw error;
    }
    return text.split("\n").filter((line) => line.trim() !== "");
  }
  function parsed(line: string): QueuedReport | undefined {
    try {
      const entry = JSON.parse(line);
      return entry !== null && typeof entry === "object" && typeof entry.kind === "string" ? entry : undefined;
    } catch {
      return undefined;
    }
  }
  return {
    add(entry) {
      mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
      const fd = openSync(file, "a", 0o600);
      try {
        writeFileSync(fd, JSON.stringify(entry) + "\n");
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
    },
    entries() {
      return lines().map(parsed).filter((entry): entry is QueuedReport => entry !== undefined);
    },
    settle(sent, acks) {
      const answers = Array.isArray(acks) ? acks : [];
      const settled = new Set<string>();
      sent.forEach((entry, index) => {
        const ack = answers[index] as Record<string, unknown> | null | undefined;
        if (ack && (ack.acked === true || ack.discarded === true ||
          (typeof ack.refused === "string" && ack.refused !== "shim_unavailable"))) {
          settled.add(JSON.stringify(entry));
        }
      });
      if (settled.size === 0) return;
      // An unreadable line is dropped with the settled ones: no answer could ever take it.
      const left = lines().filter((line) => {
        const entry = parsed(line);
        return entry !== undefined && !settled.has(JSON.stringify(entry));
      });
      if (left.length === 0) {
        rmSync(file, { force: true });
        return;
      }
      const next = `${file}.next`;
      const fd = openSync(next, "w", 0o600);
      try {
        writeFileSync(fd, left.join("\n") + "\n");
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
      renameSync(next, file);
    },
  };
}
