import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { viewStoreKey, viewsFolder } from "../own/place.ts";
import { storeOf } from "../own/store.ts";

const skip = process.platform !== "win32";

test("the Windows view key is the same byte for byte as the module's", { skip }, () => {
  for (const path of ["C:\\People\\Alice\\opencode.db", "\\\\?\\C:\\People\\Alice\\opencode.db", "C:/People/Alice/opencode.db"]) {
    assert.equal(viewStoreKey("opencode2", path), "fbe05917b1ae9e545aeb8e0cc05d9cb6");
  }
  const key = (path: string) => viewStoreKey("opencode2", path);
  assert.equal(key("\\\\?\\UNC\\server\\share\\opencode.db"), key("\\\\server\\share\\opencode.db"));
  assert.notEqual(key("C:\\Alice\\opencode.db"), key("C:\\ALICE\\opencode.db"));
});

test("Windows realpath keeps the on-disk case and expands existing aliases", { skip }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), "own-place-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const parent = join(root, "Personal App Store");
  await mkdir(parent);
  const store = join(parent, "opencode.db");
  const view = (path: string) => viewsFolder(root, "opencode2", path);
  const future = await view(store);
  await writeFile(store, "existing store");
  assert.equal(await view(store), future);
  assert.equal(await view(join(root, "PERSONAL APP STORE", "OPENCODE.DB")), future);
  assert.equal(await view(store.replaceAll("\\", "/")), future);
  assert.equal(await view("\\\\?\\" + store), future);

  const command = spawnSync("cmd.exe", ["/d", "/c", `for %I in ("${parent}") do @echo %~sI`], {
    encoding: "utf8", windowsVerbatimArguments: true,
  });
  assert.equal(command.status, 0, command.stderr);
  const short = command.stdout.trim();
  assert.ok(short);
  if (short.includes("Personal App Store")) {
    t.diagnostic("This volume does not assign an 8.3 alias to the store directory.");
  } else {
    assert.equal(await view(join(short, "opencode.db")), future);
  }
});

test("Pi recognizes its default sessions through Windows aliases without joining a neighboring store", { skip }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), "own-pi-store-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const sessions = join(root, "sessions");
  const neighbor = join(root, "sessions-elsewhere");
  await Promise.all([mkdir(sessions), mkdir(neighbor)]);
  assert.equal(storeOf(root, "\\\\?\\" + join(root, "SESSIONS", "not-yet-created")).sessions, sessions);
  assert.equal(storeOf(root, neighbor.replaceAll("\\", "/")).sessions, neighbor.replaceAll("\\", "/"));
});
