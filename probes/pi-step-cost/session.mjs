import { closeSync, openSync, readSync, writeSync } from "node:fs";

const ROW_BYTES = 1024;
export const entryId = (index) => `e${String(index).padStart(9, "0")}`;
export function entry(index, parentId = index ? entryId(index - 1) : null) {
  return { type: "message", id: entryId(index), parentId,
    timestamp: "2026-10-30T00:00:00.000Z",
    message: { role: "user", content: [{ type: "text", text: "fixed cost-gate body" }], timestamp: 1 } };
}

// Fixed-width JSONL makes an id lookup one pread, without an O(session) JS index.
// Padding is JSON whitespace. Pi's resident session index is a host baseline,
// not memory retained by the extension, and is intentionally not emulated here.
function writeRow(fd, row) {
  const json = JSON.stringify(row);
  if (Buffer.byteLength(json) >= ROW_BYTES) throw new Error("seed_row_too_large");
  writeSync(fd, json.padEnd(ROW_BYTES - 1) + "\n");
}

export function seed(path, count) {
  const fd = openSync(path, "wx");
  try {
    writeRow(fd, { type: "session", version: 3, id: "pi-cost", cwd: "/cost-gate",
      timestamp: "2026-10-30T00:00:00.000Z" });
    for (let i = 0; i < count; i++) {
      const cut = count > 1000 && (i === 49_999 || i === 99_999 || i === count - 1);
      writeRow(fd, cut ? { type: "compaction", id: entryId(i), parentId: entryId(i - 1),
        timestamp: "2026-10-30T00:00:00.000Z", summary: "retained cost-gate window",
        firstKeptEntryId: entryId(i - 1000), tokensBefore: 100_000,
        details: { cortexkit: { cut_id: `cut-${i}`, lineage: "cost-lineage", session: "pi-cost" } } } : entry(i));
    }
  } finally { closeSync(fd); }
}

export function writer(path) {
  const fd = openSync(path, "a");
  return { append: (row) => writeRow(fd, row), close: () => closeSync(fd) };
}

export class ReadOnlySessionManager {
  constructor(path, count) {
    this.fd = openSync(path, "r");
    this.count = count;
  }
  getSessionId() { return "pi-cost"; }
  getLeafId() { return entryId(this.count - 1); }
  getLeafEntry() { return this.getEntry(this.getLeafId()); }
  getEntry(id) {
    if (!/^e\d{9}$/.test(id)) return undefined;
    const index = Number(id.slice(1));
    if (index >= this.count) return undefined;
    const row = Buffer.alloc(ROW_BYTES);
    if (readSync(this.fd, row, 0, ROW_BYTES, (index + 1) * ROW_BYTES) !== ROW_BYTES) throw new Error("torn_seed_row");
    return JSON.parse(row.toString("utf8"));
  }
  getEntries() { return Array.from({ length: this.count }, (_, i) => this.getEntry(entryId(i))); }
  getBranch() { return this.getEntries(); }
  close() { closeSync(this.fd); }
}
