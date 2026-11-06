// Opt-in probe instrumentation. Nothing on the head path imports this module.
// Transport serialization is counted separately from the cursor's content digest.

// What one hook's run did, counted.
export type CostCounters = {
  getEntry: number; getBranch: number; getEntries: number; buildSessionProjection: number;
  serializedMessages: number; moduleCallsInHook: number; asyncHooks: number;
};
type CounterName = keyof CostCounters;

export function createStepCost() {
  let active: CostCounters | undefined;
  const increment = (key: CounterName, amount = 1) => { if (active) active[key] += amount; };
  function observe<T extends object>(object: T, names: CounterName[]): T {
    return new Proxy(object, {
      get(target, key, receiver) {
        const value = Reflect.get(target, key);
        if (typeof value !== "function") return value;
        return (...args: unknown[]) => {
          if (names.includes(key as CounterName)) increment(key as CounterName);
          return value.apply(receiver, args);
        };
      },
    });
  }
  return {
    manager: <T extends object>(manager: T) => observe(manager, ["getEntry", "getBranch", "getEntries"]),
    projection: <A extends unknown[], R>(project: (...args: A) => R) => (...args: A) => {
      increment("buildSessionProjection");
      return project(...args);
    },
    client<T extends object>(client: T): T {
      return new Proxy(client, {
        get(target, key) {
          const value = Reflect.get(target, key);
          if (typeof value !== "function") return value;
          return (...args: unknown[]) => {
            // Counting all calls begun in the hook is stricter than counting
            // only awaited calls, and catches an async hook before its first yield.
            increment("moduleCallsInHook");
            return value.apply(target, args);
          };
        },
      });
    },
    hook<R>(invoke: () => R) {
      if (active) throw new Error("nested_cost_hook");
      const counters: CostCounters = { getEntry: 0, getBranch: 0, getEntries: 0,
        buildSessionProjection: 0, serializedMessages: 0, moduleCallsInHook: 0, asyncHooks: 0 };
      const stringify = JSON.stringify;
      active = counters;
      JSON.stringify = ((value: unknown, replacer?: unknown, space?: string | number) => {
        if (replacer !== undefined) throw new Error("cost_probe_replacer_unsupported");
        return stringify(value, (_key, item) => {
          if (item?.type === "message" && item.message) increment("serializedMessages");
          return item;
        }, space);
      }) as typeof JSON.stringify;
      const start = performance.now();
      try {
        const result = invoke();
        if (result && typeof (result as { then?: unknown }).then === "function") counters.asyncHooks++;
        return { result, counters, elapsedMs: performance.now() - start };
      } finally {
        JSON.stringify = stringify;
        active = undefined;
      }
    },
  };
}

export function assertStepCost(counters: CostCounters, delta: number, rowsRead: number) {
  for (const name of ["getBranch", "getEntries", "buildSessionProjection", "serializedMessages", "moduleCallsInHook", "asyncHooks"] as const) {
    if (counters[name] !== 0) throw new Error(`${name}=${counters[name]}, expected 0`);
  }
  if (counters.getEntry > delta + 1) throw new Error(`getEntry=${counters.getEntry} > delta+1=${delta + 1}`);
  if (!Number.isSafeInteger(rowsRead) || rowsRead < 0 || rowsRead > delta + 4) {
    throw new Error(`module entry rows read=${rowsRead} > delta+4=${delta + 4}`);
  }
}
