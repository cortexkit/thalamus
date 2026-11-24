import { registryKey } from "../index.ts";

// Stand-ins the tests hand the plugin in place of what OpenCode and the module give it.
// A test builds only the fields the code under test reads, so `fake` gives such a partial
// object the full type the code expects: the test claims the shape, the compiler doesn't
// check it.
export function fake<T>(value: unknown): T {
  return value as T;
}

// A recorded call to the module's endpoint: its route and body.
export type Recorded = { path: string; body: Record<string, unknown> };

// A `context` event as OpenCode hands it: the tools a test names by plan name keyed by the
// registry key the plugin registers them under (`registryKey`). A key already in that
// form is kept, so a test can hand over the registrations it reads back.
export function offeredEvent<T extends object>(event: T): T {
  const tools = (event as { tools?: unknown }).tools;
  if (!tools || typeof tools !== "object") return event;
  const rekeyed = Object.fromEntries(Object.entries(tools).map(([name, tool]) =>
    [name.startsWith(registryKey("")) ? name : registryKey(name), tool]));
  return { ...event, tools: rekeyed };
}
