import { createHash, randomUUID } from "node:crypto";
import { chmod, lstat, mkdir, open, readFile, rename, rm } from "node:fs/promises";
import { join, isAbsolute } from "node:path";

// Message ids are opaque. Grouping contiguous ordinals avoids repeating an
// ordinal for every id, without relying on OpenCode's id spelling or ordering.
export function ordinalRanges(ordinals) {
  const ranges = [];
  for (const [mid, ordinal] of [...ordinals].sort((a, b) => a[1] - b[1])) {
    const last = ranges.at(-1);
    if (last && last.from + last.mids.length === ordinal) last.mids.push(mid);
    else ranges.push({ from: ordinal, mids: [mid] });
  }
  return ranges;
}

export function ordinalMap(ranges = []) {
  const result = new Map();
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

export function createPersistence(directory, sessionID) {
  if (!isAbsolute(directory)) throw new Error("invalid_state_directory");
  const name = createHash("sha256").update(sessionID).digest("hex") + ".json";
  const path = join(directory, name);
  let tail = Promise.resolve();
  async function privateDirectory() {
    await mkdir(directory, { recursive: true, mode: 0o700 });
    const stat = await lstat(directory);
    if (!stat.isDirectory() || (process.getuid && stat.uid !== process.getuid())) throw new Error("unsafe_state_directory");
    await chmod(directory, 0o700);
  }
  return {
    path,
    async load() {
      try {
        await privateDirectory();
        const stat = await lstat(path);
        if (!stat.isFile() || (stat.mode & 0o077) !== 0 || (process.getuid && stat.uid !== process.getuid())) throw new Error("unsafe_state_file");
        const value = JSON.parse(await readFile(path, "utf8"));
        if (value.format !== 1 || value.session_id !== sessionID) throw new Error("invalid_persisted_window");
        ordinalMap(value.ordinals);
        return value;
      } catch (error) {
        if (error.code === "ENOENT") return null;
        throw error;
      }
    },
    save(value) {
      // Capture only on control changes, never on an acknowledgement or a step.
      const text = JSON.stringify({ ...value, format: 1, session_id: sessionID });
      tail = tail.then(async () => {
        await privateDirectory();
        const temp = join(directory, `.${name}.${randomUUID()}`);
        try {
          const file = await open(temp, "wx", 0o600);
          try { await file.writeFile(text, "utf8"); await file.sync(); }
          finally { await file.close(); }
          await rename(temp, path);
        } finally { await rm(temp, { force: true }); }
      });
      return tail;
    },
    remove() {
      tail = tail.then(() => rm(path, { force: true }));
      return tail;
    },
    flush: () => tail,
  };
}
