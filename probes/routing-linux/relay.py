#!/usr/bin/env python3
"""Observe selected calls on the disposable daemon's connections, or hold a grant."""

import asyncio
import json
import os
import struct
import sys
import time
from pathlib import Path


HEADER = struct.Struct("<IBBBHIQ")
REQUEST, RESPONSE, ERROR = 0, 1, 5


async def forward_auth(source, sink):
    # Forward the handshake verbatim; neither peer authenticates to the relay.
    length = await source.readexactly(4)
    size = int.from_bytes(length, "little")
    if size > 4096:
        raise ValueError("unexpected handshake record size")
    sink.write(length + await source.readexactly(size))
    await sink.drain()


def record(root, name, entry):
    with (root / name).open("a") as out:
        out.write(json.dumps(entry) + "\n")


class Exchanges:
    def __init__(self, root, module, held):
        self.root = root
        self.module = module
        self.target = "astrocyte" if module == "striatum" else "striatum"
        self.opening = {}
        self.bound = {}
        self.pending = {}
        self.held = held

    def observe(self, outgoing, kind, channel, epoch, corr, raw):
        if channel == 0 and outgoing and kind == REQUEST:
            body = json.loads(raw)
            if (body.get("op") == "route.open"
                    and body["target"].get("module_id") == self.target):
                self.opening[corr] = body.get("consumer_capabilities", [])
        elif channel == 0 and not outgoing and corr in self.opening:
            words = self.opening.pop(corr)
            if kind == RESPONSE:
                body = json.loads(raw)
                self.bound[body["route_channel"], body["route_epoch"]] = words
        elif outgoing and kind == REQUEST and (channel, epoch) in self.bound:
            body = json.loads(raw)
            self.question((channel, epoch, corr), body)
        elif not outgoing and kind in (RESPONSE, ERROR):
            question = self.pending.pop((channel, epoch, corr), None)
            if question is not None:
                return self.answer(question, json.loads(raw))
        return False

    def question(self, slot, body):
        method = body.get("method")
        if self.module == "striatum" and method in ("budget.verdict", "budget.release", "budget.withdraw"):
            params = body["params"]
            asked = {"method": method, "request_id": params.get("request_id"),
                     "hold_id": params.get("hold_id")}
            if method == "budget.verdict":
                # Compare fixture key names without recording credential identifiers.
                asked["key"] = next((name for name in ("initial", "replacement")
                                     if params.get("credential_id") == f"apikey:anthropic:thalamus-fixture-{name}"),
                                    "unexpected")
                asked["est_cost_nanos"] = params.get("est_cost_nanos")
            else:
                record(self.root, "placement-cleanup-asks.jsonl", asked)
            self.pending[slot] = asked
        if self.module == "runner" and body.get("method") == "route.account_for":
            params = body["params"]
            # Do not record the opaque choice or the offered account on this wire.
            ask = {"provider": params["provider"], "model": params["model"],
                   "consumer_capabilities": self.bound[slot[:2]]}
            if (self.root / "lost-grant-trial").exists():
                ask["admission_id"] = params.get("admission_id")
                self.pending[slot] = ask
            record(self.root, "account-asks.jsonl", ask)
        if (self.module == "runner" and method == "route.account_release"
                and (self.root / "lost-grant-trial").exists()):
            params = body["params"]
            ask = {"method": method, "admission_id": params.get("admission_id"),
                   "has_only_admission_id": set(params) == {"admission_id"},
                   "at_ms": time.time_ns() // 1_000_000}
            record(self.root, "account-release-asks.jsonl", ask)
            self.pending[slot] = ask

    def answer(self, asked, body):
        refusal = body.get("error", body)
        result = body.get("result", {})
        detail = refusal.get("detail") or result.get("detail") or {}
        if self.module == "runner":
            if asked.get("method") == "route.account_release":
                fields = ("admission_id", "state", "released", "lease_ended")
                release = result.get("release") or {}
                record(self.root, "account-release-answers.jsonl", {
                    "admission_id": asked["admission_id"],
                    "code": refusal.get("code"),
                    "release": {field: release[field] for field in fields if field in release},
                })
                return False
            record(self.root, "account-answers.jsonl", {
                "admission_id": asked["admission_id"],
                "code": refusal.get("code") or result.get("routing_code"),
                "reason": detail.get("reason"),
            })
            return False

        held = (result.get("decision") == "allow" and not asked["hold_id"]
                and asked.get("key") == "initial" and (self.root / "hold-placement-answer").exists())
        record(self.root, "placement-exchanges.jsonl", {
            "ask": asked, "held": held, "answer": {
                "decision": result.get("decision"), "hold_id": result.get("hold_id"),
                "hold_expires_at_ms": result.get("hold_expires_at_ms"),
                "code": refusal.get("code") or result.get("code"),
                "reason": detail.get("reason") or result.get("reason"),
                "released": result.get("released"), "withdrawn": result.get("withdrawn"),
            },
        })
        return held


async def forward_frames(source, sink, outgoing, observer):
    while True:
        header = await source.readexactly(HEADER.size)
        size, version, kind, _, channel, epoch, corr = HEADER.unpack(header)
        if version != 2 or size > 64 * 1024 * 1024:
            raise ValueError("unexpected daemon frame header")
        raw = await source.readexactly(size)
        if observer.observe(outgoing, kind, channel, epoch, corr, raw):
            # Never enqueue the grant on Routing's socket. Keep it until the
            # test drops the relay, even if the original connection closes.
            observer.held.append((header, raw))
            continue
        sink.write(header + raw)
        await sink.drain()


async def serve(root, module):
    held = []

    async def connected(reader, writer, local=False):
        upstream = None
        tasks = []
        try:
            info = json.loads((root / "runtime/subc-connection.json").read_text())
            if local:
                server, upstream = await asyncio.open_unix_connection(info["local_endpoint"]["path"])
            else:
                endpoint = info["endpoints"][0]
                server, upstream = await asyncio.open_connection(endpoint["host"], endpoint["port"])
            await forward_auth(reader, upstream)
            await forward_auth(server, writer)
            await forward_auth(reader, upstream)
            asks = Exchanges(root, module, held)
            tasks = [asyncio.create_task(forward_frames(*args, asks)) for args in (
                (reader, upstream, True), (server, writer, False),
            )]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        except Exception as error:
            # Do not dump a frame or exception text; either could hold private data.
            print(f"routing relay: {type(error).__name__}", file=sys.stderr, flush=True)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            writer.close()
            if upstream is not None:
                upstream.close()

    async with await asyncio.start_server(connected, "127.0.0.1", 0) as listener:
        port = listener.sockets[0].getsockname()[1]
        if module == "striatum":
            async with await asyncio.start_unix_server(
                lambda reader, writer: connected(reader, writer, local=True), path=root / "s.sock"
            ):
                print(port, flush=True)
                await listener.serve_forever()
        else:
            print(port, flush=True)
            await listener.serve_forever()


def launch(root, module, program, args):
    if "--subc" in args:
        index = args.index("--subc") + 1
        info = json.loads(Path(args[index]).read_text())
        port = int((root / f"{module}-relay-port").read_text())
        info["endpoints"] = [{"host": "127.0.0.1", "port": port}]
        if module == "striatum" and "local_endpoint" in info:
            info["local_endpoint"] = {"kind": "unix", "path": str(root / "s.sock")}
        private_file = root / f"{module}-relay-connection.json"
        fd = os.open(private_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as out:
            json.dump(info, out)
        args[index] = str(private_file)
        os.environ["SUBC_CONNECTION_FILE"] = str(private_file)
    # Keep the daemon's inherited registration descriptor and process identity.
    os.execv(program, [program, *args])


if __name__ == "__main__":
    mode, root, module, *rest = sys.argv[1:]
    if mode == "serve":
        asyncio.run(serve(Path(root), module))
    else:
        launch(Path(root), module, rest[0], rest[1:])
