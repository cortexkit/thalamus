import { createHash, randomUUID } from "node:crypto";
import { chmod, lstat, mkdir, open, readFile, rename, rm } from "node:fs/promises";
import { join, isAbsolute } from "node:path";

// Message ordinals saved as contiguous runs: `mids[i]` has ordinal `from + i`.
export type OrdinalRange = { from: number; mids: string[] };

// The saved window: the format and session it belongs to, its ordinals, and the
// window's own fields, which the window (head/window.ts) defines.
export type PersistedWindow = {
  [field: string]: unknown;
  format?: number;
  session_id?: string;
  lineage?: unknown;
  seq?: number;
  ordinals?: OrdinalRange[];
  landing_templates?: { id: string; text: string }[];
  landing_receipts?: LandingReceipt[];
  steer_receipts?: unknown[];
  view?: unknown;
};
// A landing's receipt as saved: its text as rendered, or the tag its template's text was
// rendered under.
export type LandingReceipt = { [field: string]: unknown; id: string; tag?: number | null; rendered?: string; rendered_sha256?: string };
// The landings sidecar, saved on each landing so the full window isn't rewritten.
export type PersistedLandings = {
  [field: string]: unknown;
  lineage?: unknown;
  seq?: number;
  landing_receipts: LandingReceipt[];
  steer_receipts?: unknown[];
};

// Message ids are opaque. Grouping contiguous ordinals avoids repeating an
// ordinal for every id, without relying on a host's id spelling or ordering.
export function ordinalRanges(ordinals: Iterable<[string, number]>) {
  const ranges: OrdinalRange[] = [];
  for (const [mid, ordinal] of [...ordinals].sort((a, b) => a[1] - b[1])) {
    const last = ranges.at(-1);
    if (last && last.from + last.mids.length === ordinal) last.mids.push(mid);
    else ranges.push({ from: ordinal, mids: [mid] });
  }
  return ranges;
}

// Saved ordinal runs back as a map from message id to ordinal. The runs come from a file
// on disk, so each one is checked.
export function ordinalMap(ranges: readonly OrdinalRange[] = []) {
  const result = new Map<string, number>();
  let end = -1;
  for (const range of ranges) {
    if (!Number.isSafeInteger(range.from) || range.from < 0 || range.from <= end || !Array.isArray(range.mids)) throw new Error("invalid_persisted_ordinals");
    for (const [index, mid] of range.mids.entries()) {
      const ordinal = range.from + index;
      if (typeof mid !== "string" || !mid || result.has(mid) || !Number.isSafeInteger(ordinal)) throw new Error("invalid_persisted_ordinals");
      result.set(mid, ordinal);
      end = ordinal;
    }
  }
  return result;
}

export function createPersistence(directory: string, sessionID: string,
  { mergeLanding }: { mergeLanding?: (value: PersistedWindow, landed: PersistedLandings) => unknown } = {}) {
  if (!isAbsolute(directory)) throw new Error("invalid_state_directory");
  const name = createHash("sha256").update(sessionID).digest("hex") + ".json";
  const path = join(directory, name);
  const landingPath = path + ".landings";
  let tail = Promise.resolve();
  async function privateDirectory() {
    await mkdir(directory, { recursive: true, mode: 0o700 });
    const stat = await lstat(directory);
    if (!stat.isDirectory() || (process.getuid && stat.uid !== process.getuid())) throw new Error("unsafe_state_directory");
    await chmod(directory, 0o700);
  }
  async function atomic(destination: string, text: string) {
    await privateDirectory();
    const temp = join(directory, `.${name}.${randomUUID()}`);
    let renamed = false;
    try {
      const file = await open(temp, "wx", 0o600);
      try { await file.writeFile(text, "utf8"); await file.sync(); }
      finally { await file.close(); }
      await rename(temp, destination);
      renamed = true;
    } finally { if (!renamed) await rm(temp, { force: true }); }
  }
  return {
    path,
    async load(): Promise<PersistedWindow | null> {
      try {
        await privateDirectory();
        const stat = await lstat(path);
        if (!stat.isFile() || (stat.mode & 0o077) !== 0 || (process.getuid && stat.uid !== process.getuid())) throw new Error("unsafe_state_file");
        const value = JSON.parse(await readFile(path, "utf8")) as PersistedWindow;
        if (value.format !== 1 || value.session_id !== sessionID) throw new Error("invalid_persisted_window");
        ordinalMap(value.ordinals);
        try {
          const stat = await lstat(landingPath);
          if (!stat.isFile() || (stat.mode & 0o077) !== 0 || (process.getuid && stat.uid !== process.getuid())) throw new Error("unsafe_state_file");
          const landed = JSON.parse(await readFile(landingPath, "utf8")) as PersistedLandings;
          if (landed.lineage === value.lineage && (landed.seq ?? 0) >= (value.seq ?? 0)) {
            for (const field of ["seq", "landing_templates", "staged_landings", "staged_steers"]) if (Object.hasOwn(landed, field)) value[field] = landed[field];
            const templates = new Map((value.landing_templates ?? []).map((landing) => [landing.id, landing]));
            value.landing_receipts = landed.landing_receipts.map((receipt) => {
              const material = templates.get(receipt.id);
              const rendered = receipt.rendered ?? (material ? `\n\n${receipt.tag == null ? "" : `§${receipt.tag}§ `}${material.text}` : null);
              if (rendered === null || (receipt.rendered_sha256 && createHash("sha256").update(rendered).digest("hex") !== receipt.rendered_sha256)) throw new Error("invalid_persisted_landing");
              return { ...receipt, rendered };
            });
            value.steer_receipts = landed.steer_receipts ?? [];
            value.view = mergeLanding!(value, landed);
          }
        } catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
        return value;
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
        throw error;
      }
    },
    save(value: PersistedWindow) {
      // The full window is saved only on view or lineage changes. A landing uses
      // a small sidecar so its durability does not serialize the window on a step.
      const text = JSON.stringify({ ...value, format: 1, session_id: sessionID });
      tail = tail.then(async () => {
        await atomic(path, text);
        await rm(landingPath, { force: true });
      });
      return tail;
    },
    saveLanding(value: PersistedLandings) {
      const text = JSON.stringify(value);
      tail = tail.then(() => atomic(landingPath, text));
      return tail;
    },
    remove() {
      tail = tail.then(async () => { await rm(path, { force: true }); await rm(landingPath, { force: true }); });
      return tail;
    },
    flush: () => tail,
  };
}
