// Plain Bun extension: no Pi compatibility imports. An ordinary extension load error
// or request-hook throw does not stop OMP from sending to the model. Require trusted
// loading plus authentication, and call ctx.abort() to refuse a send (§2.7, §4.3).
import fs from "node:fs";
import net from "node:net";

export default function launchBoundary(pi) {
  const fd = Number(process.env.THALAMUS_OMP_TOKEN_FD);
  let token;
  try {
    token = fs.readFileSync(fd, "utf8");
  } finally {
    fs.closeSync(fd);
  }
  delete process.env.THALAMUS_OMP_TOKEN_FD;
  let admitted = false;
  pi.on("session_start", async (_event, ctx) => {
    try {
      await pi.setActiveTools([]);
      if (pi.getActiveTools().length !== 0) throw new Error("native tools active");
      await new Promise((resolve, reject) => {
        const socket = net.createConnection(process.env.THALAMUS_OMP_BRIDGE);
        const timer = setTimeout(() => socket.destroy(new Error("bridge deadline")), 5000);
        let reply = "";
        socket.on("connect", () => socket.write(JSON.stringify({ token, omp: "omp/18.11.1", tools: [], pid: process.pid }) + "\n"));
        socket.on("data", (bytes) => {
          reply += bytes.toString("utf8");
          if (reply.length > 512) socket.destroy(new Error("bridge reply too large"));
          if (reply.includes("\n")) {
            try {
              if (JSON.parse(reply).ready !== true) throw new Error("bridge refused");
              clearTimeout(timer);
              socket.end();
              resolve();
            } catch (error) { socket.destroy(error); }
          }
        });
        socket.on("error", (error) => { clearTimeout(timer); reject(error); });
        socket.on("end", () => { clearTimeout(timer); reject(new Error("bridge closed")); });
      });
      admitted = true;
    } catch {
      ctx.abort();
    } finally {
      token = undefined;
    }
  });
  const fence = (_event, ctx) => {
    if (!admitted || ctx.model?.api !== "openai-completions"
        || ctx.model?.provider !== "thalamus" || ctx.model?.id !== "fixture"
        || ctx.model?.baseUrl !== process.env.THALAMUS_OMP_MODEL_BASE_URL
        || pi.getActiveTools().length !== 0) ctx.abort();
  };
  pi.on("before_agent_start", fence);
  pi.on("context", fence);
  pi.on("before_provider_request", fence);
  pi.on("tool_call", () => ({ block: true, reason: "Tools are not qualified for this host" }));
  pi.on("session_before_compact", () => ({ cancel: true }));
}
