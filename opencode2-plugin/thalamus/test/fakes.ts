// Stand-ins the tests hand the plugin in place of what OpenCode and the module give it.
// A test builds only the fields the code under test reads, so `fake` gives such a partial
// object the full type the code expects: the test claims the shape, the compiler doesn't
// check it.
export function fake<T>(value: unknown): T {
  return value as T;
}

// A recorded call to the module's endpoint: its route and body.
export type Recorded = { path: string; body: Record<string, unknown> };
