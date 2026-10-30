import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, rmSync } from "node:fs";
import { resolve } from "node:path";
import test from "node:test";
import { entry, entryId, ReadOnlySessionManager, seed, writer } from "./session.mjs";

test("seeded JSONL lookup retains a 1000-message window after three cuts", (t) => {
  const scratch = resolve("target/scratch");
  mkdirSync(scratch, { recursive: true });
  const dir = mkdtempSync(`${scratch}/pi-seed-`);
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  for (const count of [1000, 150_000]) {
    const path = resolve(dir, `${count}.jsonl`);
    seed(path, count);
    const manager = new ReadOnlySessionManager(path, count);
    const append = writer(path);
    try {
      const leaf = manager.getLeafEntry();
      assert.equal(leaf.id, entryId(count - 1));
      if (count === 1000) {
        assert.equal(leaf.type, "message");
        assert.equal(manager.getEntry(entryId(0)).parentId, null);
      } else {
        assert.equal(leaf.type, "compaction");
        assert.equal(leaf.firstKeptEntryId, "e000148999");
        assert.equal(manager.getEntry("e000049999").type, "compaction");
        assert.equal(manager.getEntry("e000099999").type, "compaction");
        let row = manager.getEntry(leaf.parentId);
        let retained = 0;
        while (row) {
          assert.equal(row.type, "message");
          retained++;
          if (row.id === leaf.firstKeptEntryId) break;
          row = manager.getEntry(row.parentId);
        }
        assert.equal(retained, 1000);
      }
      const next = entry(count);
      append.append(next);
      manager.count++;
      assert.deepEqual(manager.getLeafEntry(), next);
      assert.equal(manager.getEntry("missing"), undefined);
      assert.equal(manager.getEntry(entryId(count + 1)), undefined);
      assert.equal(typeof manager.append, "undefined", "the manager must remain read-only");
    } finally { manager.close(); append.close(); }
  }
});
