import { createRides } from "../shim/rides.mjs";

function modelKey(model) {
  return model ? `${model.provider}/${model.id}` : undefined;
}

// Register once per Pi extension. The request-window adapter that sends model
// views calls observe(sessionID, control) with module replies: surface describes
// the tools/system prefix, and cache_ttl (also accepted under view) carries its
// model's lifetime and configured flag. params(sessionID, {model, ms}) reports
// Pi's observed lifetime; model is Pi's {provider, id}, ms is milliseconds or null.
// Await before({settings, ctx, push}) just before a provider request, using Pi's
// extension context and the shared transport's settings; push receives {view}
// from a ride reply. The first request establishes a baseline, not a ride.
// forget(sessionID) discards a detached session's model and cache observations.
// Options are forwarded to the shared core (now, ride, cost, deadlineMs).
export function createHeadRides(pi, options = {}) {
  const rides = createRides(options);
  const selected = new Map();

  pi.on("model_select", (event, ctx) => {
    selected.set(ctx.sessionManager.getSessionId(), modelKey(event.model));
  });

  return {
    observe: rides.observe,
    params(sessionID, { model, ms }) {
      rides.params(sessionID, { model: modelKey(model), ms });
    },
    before({ settings, ctx, push }) {
      const sessionID = ctx.sessionManager.getSessionId();
      return rides.before({ settings, sessionID, push,
        model: selected.get(sessionID) ?? modelKey(ctx.model) });
    },
    forget(sessionID) {
      selected.delete(sessionID);
      rides.forget(sessionID);
    },
  };
}
