// Shared deadline and failure primitives; no host launch or token handling lives here.
export function failure(code) {
  const error = new Error(code);
  error.code = code;
  return error;
}

export async function within(promise, deadline, now = () => performance.now()) {
  if (deadline === null) return await promise;
  const remaining = deadline - now();
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        if (remaining <= 0) reject(failure("deadline"));
        else timer = setTimeout(() => reject(failure("deadline")), remaining);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}
