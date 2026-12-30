// CortexKit's tools stand under OpenCode's own names (tools.ts), but their texts were written
// for chats where two of them are called something else. A model that reads the other name
// would call a tool that this app doesn't have.
const HERE: Readonly<Record<string, string>> = Object.freeze({ bash: "shell", apply_patch: "patch" });

// A name as a word of its own. In `bash-1f2e` it is part of a task's id, in `node/bash` a
// program, and in `bash_kill` part of another tool's name.
const NAMED = /(?<![\w./-])(bash|apply_patch)(?![\w/-]|\.\w)/g;

export const namedHere = (text: string): string => text.replace(NAMED, (name) => HERE[name]!);

// The same for the texts in a tool's input schema. Everything else in it stays: a property or
// a value may be called like a tool.
export function describedHere<T>(schema: T): T {
  if (Array.isArray(schema)) return schema.map(describedHere) as T;
  if (schema === null || typeof schema !== "object") return schema;
  return Object.fromEntries(Object.entries(schema).map(([key, value]) =>
    [key, key === "description" && typeof value === "string" ? namedHere(value) : describedHere(value)])) as T;
}
