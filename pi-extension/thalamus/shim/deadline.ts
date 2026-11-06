// Shared deadline and failure primitives; no host launch or token handling lives here.

// An error that names why it happened in `code`, which callers match on.
export type CodedError = Error & { code: string };

export function failure(code: string): CodedError {
  const error = new Error(code) as CodedError;
  error.code = code;
  return error;
}

// `promise`'s outcome, or a `deadline` failure once `deadline` (on `now`'s clock) passes.
// A null deadline waits for the promise however long it takes.
export async function within<T>(promise: Promise<T>, deadline: number | null, now: () => number = () => performance.now()): Promise<T> {
  if (deadline === null) return await promise;
  const remaining = deadline - now();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        if (remaining <= 0) reject(failure("deadline"));
        else timer = setTimeout(() => reject(failure("deadline")), remaining);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}
