// Opt-in probe instrumentation. Nothing on the head path imports this module.
// Transport serialization is counted separately from the cursor's content digest.
export function createStepCost() {
  let active;
  const increment = (key, amount = 1) => { if (active) active[key] += amount; };
  function observe(object, names) {
    return new Proxy(object, {
      get(target, key, receiver) {
        const value = Reflect.get(target, key);
        if (typeof value !== "function") return value;
        return (...args) => {
          if (names.includes(key)) increment(key);
          return value.apply(receiver, args);
        };
      },
    });
  }
  return {
    manager: (manager) => observe(manager, ["getEntry", "getBranch", "getEntries"]),
    projection: (project) => (...args) => {
      increment("buildSessionProjection");
      return project(...args);
    },
    client(client) {
      return new Proxy(client, {
        get(target, key) {
          const value = Reflect.get(target, key);
          if (typeof value !== "function") return value;
          return (...args) => {
            // Counting all calls begun in the hook is stricter than counting
            // only awaited calls, and catches an async hook before its first yield.
            increment("moduleCallsInHook");
            return value.apply(target, args);
          };
        },
      });
    },
    hook(invoke) {
      if (active) throw new Error("nested_cost_hook");
      const counters = { getEntry: 0, getBranch: 0, getEntries: 0,
        buildSessionProjection: 0, serializedMessages: 0, moduleCallsInHook: 0, asyncHooks: 0 };
      const stringify = JSON.stringify;
      active = counters;
      JSON.stringify = (value, replacer, space) => {
        if (replacer !== undefined) throw new Error("cost_probe_replacer_unsupported");
        return stringify(value, (_key, item) => {
          if (item?.type === "message" && item.message) increment("serializedMessages");
          return item;
        }, space);
      };
      const start = performance.now();
      try {
        const result = invoke();
        if (result && typeof result.then === "function") counters.asyncHooks++;
        return { result, counters, elapsedMs: performance.now() - start };
      } finally {
        JSON.stringify = stringify;
        active = undefined;
      }
    },
  };
}

export function assertStepCost(counters, delta, rowsRead) {
  for (const name of ["getBranch", "getEntries", "buildSessionProjection", "serializedMessages", "moduleCallsInHook", "asyncHooks"]) {
    if (counters[name] !== 0) throw new Error(`${name}=${counters[name]}, expected 0`);
  }
  if (counters.getEntry > delta + 1) throw new Error(`getEntry=${counters.getEntry} > delta+1=${delta + 1}`);
  if (!Number.isSafeInteger(rowsRead) || rowsRead < 0 || rowsRead > delta + 4) {
    throw new Error(`module entry rows read=${rowsRead} > delta+4=${delta + 4}`);
  }
}
