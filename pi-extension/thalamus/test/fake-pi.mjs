// Pi's entries are append-only; /tree changes the active leaf without changing
// the array. Keep the lookup and traversal counters separate from fixture setup.
export class FakeSessionManager {
  constructor(entries = [], sessionID = "pi-session") {
    this.entries = [...entries];
    this.byId = new Map(entries.map((entry) => [entry.id, entry]));
    this.leafId = entries.at(-1)?.id ?? null;
    this.sessionID = sessionID;
    this.resetCounters();
  }
  resetCounters() { this.calls = { getEntry: 0, getEntries: 0, getBranch: 0 }; }
  getSessionId() { return this.sessionID; }
  getLeafId() { return this.leafId; }
  getLeafEntry() { return this.leafId === null ? undefined : this.getEntry(this.leafId); }
  getEntry(id) { this.calls.getEntry++; return this.byId.get(id); }
  getEntries() { this.calls.getEntries++; return [...this.entries]; }
  getBranch(fromId = this.leafId) {
    this.calls.getBranch++;
    const branch = [];
    for (let entry = this.getEntry(fromId); entry; entry = this.getEntry(entry.parentId)) branch.push(entry);
    return branch.reverse();
  }
  append(entry) {
    if (this.byId.has(entry.id)) throw new Error("duplicate_entry");
    this.entries.push(entry);
    this.byId.set(entry.id, entry);
    this.leafId = entry.id;
    return entry;
  }
  branch(id) {
    if (id !== null && !this.byId.has(id)) throw new Error("unknown_entry");
    this.leafId = id;
  }
}

export function message(id, parentId = null, role = "user", content = id) {
  return { type: "message", id, parentId, timestamp: "2026-10-30T00:00:00.000Z",
    message: { role, content } };
}

export function fakePi() {
  const handlers = new Map();
  return {
    on(name, handler) {
      const list = handlers.get(name) ?? [];
      list.push(handler);
      handlers.set(name, list);
    },
    async emit(name, event, ctx) {
      const results = [];
      for (const handler of handlers.get(name) ?? []) results.push(await handler(event, ctx));
      return results;
    },
  };
}
