// Stand-ins the tests hand the extension in place of what Pi and the module give it.
// A test builds only the fields the code under test reads, so `fake` gives such a partial
// object the full type the code expects: the test claims the shape, the compiler doesn't
// check it.
export function fake<T>(value: unknown): T {
  return value as T;
}

// A value the code under test produced that a test only reads back: JSON it sent to a
// stand-in server, or what one of its hook handlers answered. Tests reach into it field
// by field and assert on what they find, and the assertions are the check, so it carries
// no static shape.
export type Observed = any;
