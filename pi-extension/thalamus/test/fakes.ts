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

// `T` with every method taking anything for each of its parameters, for a test that
// hands the code under test hand-written stand-ins (a context with two fields, a window
// row with one push) and checks what it does with them.
export type Loose<T> = {
  [Name in keyof T]: T[Name] extends (...args: infer Args) => infer Result ? (...args: { [Index in keyof Args]: unknown }) => Result : T[Name];
};
