#!/usr/bin/env python3
"""Private first-step trial: project wire fields and script a cached Claude conversation."""

import asyncio
import json
import sys
import time
from pathlib import Path

# Reuse the private routing probes from this checkout, not installed Python modules.
sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "probes/routing-linux"))
import model  # pyright: ignore[reportMissingImports]
import relay  # pyright: ignore[reportMissingImports]


def fields(body, names):
    return {name: body[name] for name in names.split() if name in body}


def record(root, **entry):
    relay.record(root, "first-step-wire.jsonl", {"at_ms": time.time_ns() // 1_000_000, **entry})


class Exchanges(relay.Exchanges):
    def observe(self, outgoing, kind, channel, epoch, corr, raw):
        if channel == 0 and outgoing and kind == relay.REQUEST:
            body = json.loads(raw)
            target = body.get("target", {}).get("module_id")
            if body.get("op") == "route.open" and target in ("striatum", "astrocyte"):
                self.opening[corr] = (target, body.get("consumer_capabilities", []))
        elif channel == 0 and not outgoing and corr in self.opening:
            route = self.opening.pop(corr)
            if kind == relay.RESPONSE:
                body = json.loads(raw)
                self.bound[body["route_channel"], body["route_epoch"]] = route
        elif outgoing and kind == relay.REQUEST and (channel, epoch) in self.bound:
            self.question((channel, epoch, corr), json.loads(raw))
        elif not outgoing and kind in (relay.RESPONSE, relay.ERROR):
            question = self.pending.pop((channel, epoch, corr), None)
            if question is not None:
                return self.answer(question, json.loads(raw))
        return False

    def question(self, slot, body):
        method = body.get("method")
        if method not in ("role.describe", "route.account_for", "route.account_release", "budget.verdict",
                          "budget.release", "budget.withdraw"):
            return
        target, capabilities = self.bound[slot[:2]]
        params = body["params"]
        ask = fields(params, "mode provider model service_tier admission_id request_input_tokens "
                     "expected_cache_read_tokens run_id run kind request_id est_cost_nanos "
                     "hold_id strict_placement card est_covers ended_run_id nothing_sent")
        if "credential_id" in params:
            ask["key"] = ("initial" if params["credential_id"] == "apikey:anthropic:thalamus-fixture-initial"
                          else "unexpected")
        question = {"from": self.module, "to": target, "method": method,
                    "capabilities": capabilities, "ask": ask}
        self.pending[slot] = question
        record(self.root, **question)

    def answer(self, asked, body):
        result = body.get("result", body)
        answer = fields(result, "decision routing_code code reason hold_id hold_expires_at_ms "
                        "card_id released withdrawn limits role version capabilities")
        if isinstance(result.get("budget_hold"), dict):
            answer["budget_hold"] = fields(result["budget_hold"], "hold_id expires_at_ms owner first_step_nanos")
        for name in ("approval", "limit", "error", "detail"):
            value = body.get(name, result.get(name))
            if isinstance(value, dict):
                answer[name] = fields(value, "card_id code reason scope period limit_nanos spent_nanos "
                                      "resets_at_ms estimated_nanos")
        gate = (self.module == "runner" and asked["method"] == "route.account_for"
                and "budget_hold" in answer and (self.root / "gate-first-placement").is_file())
        record(self.root, **asked, answer=answer, held=gate)
        return gate


async def forward_frames(source, sink, outgoing, observer):
    while True:
        header = await source.readexactly(relay.HEADER.size)
        size, version, kind, _, channel, epoch, corr = relay.HEADER.unpack(header)
        if version != 2 or size > 64 * 1024 * 1024:
            raise ValueError("unexpected daemon frame header")
        raw = await source.readexactly(size)
        if observer.observe(outgoing, kind, channel, epoch, corr, raw):
            # Keep the real answer off the runner's socket until session.send confirms the
            # second message joined this run, or until run.cancel returns. Forward unchanged.
            path = observer.root / "gate-first-placement"
            deadline = time.monotonic() + 60
            while path.is_file() and time.monotonic() < deadline:
                await asyncio.sleep(.025)
            if path.is_file():
                raise TimeoutError("the test did not release the first placement answer")
        sink.write(header + raw)
        await sink.drain()


class Model(model.Handler):
    def blocks_for(self, step, body, seq):
        messages = json.dumps(body.get("messages", []))
        self.warmup = "warmup" in messages and "routing-case-prompt" not in messages
        marker = "first-step-joined-message"
        record(self.st.out, model_request=seq, warmup=self.warmup, joined=marker in messages,
               model=body.get("model"), message_bytes=len(messages.encode()),
               cache_control="cache_control" in json.dumps(body))
        return super().blocks_for(step, body, seq)

    def meter(self, usage):
        if self.warmup:
            return dict(usage, input_tokens=5000, cache_creation_input_tokens=145000)
        return dict(usage, input_tokens=100, output_tokens=2)

    def stream(self, ident, model_name, blocks, stop, usage):
        return super().stream(ident, model_name, blocks, stop, self.meter(usage))

    def _send_json(self, status, value):
        if "usage" in value:
            value["usage"] = self.meter(value["usage"])
        return super()._send_json(status, value)


if __name__ == "__main__":
    mode, raw_root, *args = sys.argv[1:]
    root = Path(raw_root)
    if mode == "model":
        with model.Server(("127.0.0.1", 0), Model) as server:
            server.state = model.standin.State(root, None, None)
            print(server.server_port, flush=True)
            server.serve_forever()
    elif mode == "serve":
        relay.Exchanges, relay.forward_frames = Exchanges, forward_frames
        asyncio.run(relay.serve(root, args[0]))
    else:
        relay.launch(root, args[0], args[1], args[2:])
