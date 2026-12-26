// A session's report queue. The step refusals and render reports the extension makes are
// kept here, one JSON line each, until the module has answered them. While the module
// is away they wait here, and the extension sends the whole queue before anything else
// once it reaches the module again. The module answers each entry by its key (run, step,
// attempt): `acked`, `discarded` for a report made against a store since restored, or
// `refused` with a reason. Every answer except `refused: "shim_unavailable"` (the module
// couldn't take it yet) drops the entry; that one, and an entry with no answer, is sent
// again. A queue that empties takes its file with it, so a host with many sessions
// leaves no empty files behind.
import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";

export type ReportKey = { run_id: string; step: number; attempt: number };
export type QueuedReport = {
  kind: "refused" | "rendered";
  key: ReportKey;
  // The store the report was made against, as the module named it in its last answer.
  store_epoch?: string;
  // When the extension queued it, by its clock: a report that names no run is the run's
  // only if that run had started by then.
  made_at_ms: number;
  [field: string]: unknown;
};

export type ReportQueue = {
  // Keeps `entry`, durably, before it is sent.
  add(entry: QueuedReport): void;
  // Every entry kept, oldest first. Throws when the queue can't be read, as `refusals` and
  // `settle` do; it is then as it was.
  entries(): QueuedReport[];
  // How many refusals for this run and step are still queued.
  refusals(key: ReportKey): number;
  // Drops each of `sent` the module acknowledged (`acks`, in the same order), keeping
  // whatever was added meanwhile.
  settle(sent: QueuedReport[], acks: unknown): void;
};

const UNREAD = "unread";

// The queue kept in `file`, which only this process writes: owner-only, each entry
// appended and flushed to disk before the report is sent.
export function fileQueue(file: string): ReportQueue {
  // Which state of the file `pending` was read from; undefined is no file.
  let stamp: string | undefined;
  let pending: QueuedReport[] = [];
  const counts = new Map<string, number>();
  const stepKey = (key: ReportKey) => JSON.stringify([key.run_id, key.step]);
  function count(entry: QueuedReport) {
    if (entry.kind !== "refused" || !entry.key) return;
    const key = stepKey(entry.key);
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  function replace(entries: QueuedReport[]) {
    pending = entries;
    counts.clear();
    entries.forEach(count);
  }
  function fingerprint() {
    try {
      const { ino, size, mtimeNs } = statSync(file, { bigint: true });
      return `${ino}:${size}:${mtimeNs}`;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
      throw error;
    }
  }
  // After a write of this queue's own. When the file can't be looked at, the next read takes
  // it whole.
  function written() {
    try {
      stamp = fingerprint();
    } catch {
      stamp = UNREAD;
    }
  }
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
  function refresh() {
    // The old and new connectors can overlap during a loader takeover. Refresh
    // after another connector appends or replaces the file, without rereading it
    // for each report from this connector.
    const found = fingerprint();
    if (found === stamp) return;
    replace(lines().map(parsed).filter((entry): entry is QueuedReport => entry !== undefined));
    stamp = found;
  }
  return {
    add(entry) {
      let known = true;
      try {
        refresh();
      } catch {
        // The new report is kept all the same, and the next read takes the whole file.
        known = false;
      }
      mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
      const fd = openSync(file, "a", 0o600);
      try {
        writeFileSync(fd, JSON.stringify(entry) + "\n");
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
      if (!known) {
        stamp = UNREAD;
        return;
      }
      written();
      pending.push(entry);
      count(entry);
    },
    entries() {
      refresh();
      return pending.slice();
    },
    refusals(key) {
      refresh();
      return counts.get(stepKey(key)) ?? 0;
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
      refresh();
      // An unreadable line is dropped with the settled ones: no answer could ever take it.
      const left = pending.filter((entry) => !settled.has(JSON.stringify(entry)));
      if (left.length === 0) {
        rmSync(file, { force: true });
      } else {
        const next = `${file}.next`;
        const fd = openSync(next, "w", 0o600);
        try {
          writeFileSync(fd, left.map((entry) => JSON.stringify(entry)).join("\n") + "\n");
          fsyncSync(fd);
        } finally {
          closeSync(fd);
        }
        renameSync(next, file);
      }
      written();
      replace(left);
    },
  };
}
