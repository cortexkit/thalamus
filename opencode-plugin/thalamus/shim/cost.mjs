const empty = () => ({
  digested: 0,
  serialized: 0,
  tagged: 0,
  prefixRenders: 0,
  awaitedInHook: 0,
});

// Cost recording is opt-in so normal model steps do not update counters that no
// test or measurement will read.
export function createCost() {
  let active = false;
  let counts = empty();
  const counter = (name) => Object.freeze({
    increment(amount = 1) {
      if (active) counts[name] += amount;
    },
  });

  return Object.freeze({
    digested: counter("digested"),
    serialized: counter("serialized"),
    tagged: counter("tagged"),
    prefixRenders: counter("prefixRenders"),
    awaitedInHook: counter("awaitedInHook"),
    start() {
      counts = empty();
      active = true;
    },
    stop() {
      const result = { ...counts };
      active = false;
      return result;
    },
    snapshot() { return { ...counts }; },
  });
}
