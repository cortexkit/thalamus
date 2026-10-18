"""Preparation controls for the local-only MC relay proof; no daemon or operator state."""
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

SOURCE = Path(__file__).with_name("magic-context-live.py")
spec = importlib.util.spec_from_file_location("mc_relay_live", SOURCE)
assert spec is not None and spec.loader is not None
live = importlib.util.module_from_spec(spec)
spec.loader.exec_module(live)


class RelayProbePreparation(unittest.TestCase):
    def test_failure_keeps_module_daemon_and_mc_logs_after_cleanup(self):
        collect = live.Flow.collect_evidence
        roots = []

        class FailedFlow:
            collect_evidence = collect

            def __init__(self, root, guard):
                self.root = root.resolve()
                roots.append(self.root)
                self.processes = []
                (self.root / "daemon.log").write_text("")
                (self.root / "host.json").write_text('{"password":"private-password"}')
                (self.root / "scopes.json").write_text('{"consumer_identity":{"launch_nonce":"private-nonce"}}')
                (self.root / "context.db").write_text("PRIVATE_DATABASE")
                (self.root / "relay.jsonl").write_text('{"error":{"source":"relay","code":"relay_unavailable","message":"PRIVATE_PAYLOAD"}}\n')

            def prove(self):
                live.probe.Mock.requests.append({"body": {"messages": [{"role": "user", "content": "failed provider request private-password"}]}})
                raise RuntimeError("intentional relay refusal")

            def close(self):
                logs = self.root / "data/cortexkit/run/logs"
                logs.mkdir(parents=True)
                (logs / "subc.2026-01-01.log").write_text("DAEMON_FLEET_LOG")
                (logs / "thalamus-harness.stderr.log").write_text('MODULE_WARN private-nonce private-password Bearer unknown-token')
                (logs / "magic-context.stderr.log").write_text("MC_STDERR_LOG")
                mc = self.root / "data/cortexkit/magic-context/logs"
                mc.mkdir(parents=True)
                (mc / "magic-context.2026-01-01.log").write_text("MC_FLEET_LOG")
                server = self.root / "data/host-1/server.log"
                server.parent.mkdir(parents=True)
                server.write_text("OPENCODE_SERVER_LOG private-password")

        with tempfile.TemporaryDirectory() as evidence:
            guard = Mock(private_dir=evidence)
            with patch.dict(os.environ, {"THALAMUS_MC_RELAY_EVIDENCE": evidence}), patch.object(live.probe.Mock, "requests", []), patch.object(live, "ProcessGroupManager", return_value=guard), patch.object(live, "Flow", FailedFlow), patch.object(live, "check_inputs"), patch.object(live, "listener", return_value="same-operator-pid") as listener, patch.object(live.sys, "argv", ["probe"]), patch.object(live.sys, "stdout", new_callable=io.StringIO) as stdout:
                with self.assertRaisesRegex(RuntimeError, "intentional relay refusal"):
                    live.main()
            self.assertEqual(listener.call_count, 2)
            guard.cleanup.assert_called_once()
            self.assertIn("Log data/cortexkit/run/logs/thalamus-harness.stderr.log: exists=true size=63 bytes", stdout.getvalue())
            self.assertFalse(roots[0].exists())
            destination = Path(evidence)
            self.assertIn("DAEMON_FLEET_LOG", (destination / "daemon.log").read_text())
            self.assertEqual((destination / "daemon-stdio.log").read_text(), "")
            self.assertIn("MODULE_WARN", (destination / "module.log").read_text())
            self.assertIn("MC_FLEET_LOG", (destination / "mc.log").read_text())
            self.assertIn("MC_STDERR_LOG", (destination / "mc.log").read_text())
            self.assertIn("OPENCODE_SERVER_LOG", (destination / "opencode.log").read_text())
            self.assertIn("failed provider request", (destination / "provider.json").read_text())
            manifest = json.loads((destination / "log-manifest.json").read_text())
            self.assertEqual(manifest["missing"], [])
            self.assertEqual({entry["component"] for entry in manifest["logs"]}, {"daemon", "module", "mc", "opencode"})
            self.assertTrue(all(entry["exists"] and entry["size_bytes"] > 0 for entry in manifest["logs"]))
            retained = "".join(path.read_text() for path in destination.rglob("*") if path.is_file())
            for secret in ("private-nonce", "private-password", "unknown-token", "PRIVATE_DATABASE", "PRIVATE_PAYLOAD"):
                self.assertNotIn(secret, retained)

    def test_probe_normalizes_scratch_alias_before_constructing_project_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            alias = root / "alias"
            real = root / "real"
            real.mkdir()
            alias.symlink_to(real, target_is_directory=True)
            flow = live.Flow.__new__(live.Flow)
            with patch.object(live, "required", side_effect=RuntimeError("stop before starting components")):
                with self.assertRaisesRegex(RuntimeError, "stop before starting components"):
                    flow.__init__(alias, Mock())
            self.assertEqual(flow.root, real)

    def management_flow(self, peer):
        flow = live.Flow.__new__(live.Flow)
        flow.root = Path("/scratch")
        flow.project = flow.root / "project"
        flow.peer = peer
        return flow

    def test_management_waits_for_route_liveness_after_two_warming_calls(self):
        opened = {"result": {"ok": True, "session": {"native_id": "ses_test"}}}
        peer = Mock(side_effect=[
            live.RouteOpenError("module_warming", "module is running but not live"),
            live.RouteOpenError("target_unavailable", "module is not available"),
            opened,
        ])
        flow = self.management_flow(peer)
        with patch.object(live.time, "monotonic", side_effect=[10, 11, 12, 13]), patch.object(live.time, "sleep") as sleep:
            self.assertIs(flow.management("harness.open", {}), opened)
        self.assertEqual(peer.call_count, 3)
        self.assertEqual([call.kwargs["timeout"] for call in peer.call_args_list], [59, 58, 57])
        self.assertTrue(all(call.args[0] == "management" for call in peer.call_args_list))
        sleep.assert_not_called()

    def test_management_fails_immediately_for_other_route_error(self):
        error = live.RouteOpenError("scope_owner_mismatch", "not the scope owner")
        peer = Mock(side_effect=[error, AssertionError("unexpected retry after permanent route failure")])
        flow = self.management_flow(peer)
        with self.assertRaises(live.RouteOpenError) as caught:
            flow.management("harness.open", {})
        self.assertIs(caught.exception, error)
        self.assertEqual(peer.call_count, 1)

    def test_management_liveness_retry_stops_at_shared_deadline(self):
        error = live.RouteOpenError("module_warming", "not live")
        peer = Mock(side_effect=error)
        flow = self.management_flow(peer)
        with patch.object(live.time, "monotonic", side_effect=[10, 11, 12]):
            with self.assertRaises(TimeoutError) as caught:
                flow.management("harness.open", {}, deadline=12)
        self.assertIs(caught.exception.__cause__, error)
        self.assertEqual(peer.call_count, 2)

    def test_management_does_not_retry_rpc_or_process_errors(self):
        error = RuntimeError("module_warming during the management RPC")
        peer = Mock(side_effect=error)
        flow = self.management_flow(peer)
        with self.assertRaises(RuntimeError) as caught:
            flow.management("harness.open", {})
        self.assertIs(caught.exception, error)
        self.assertEqual(peer.call_count, 1)

    def test_peer_preserves_structured_route_open_code(self):
        flow = live.Flow.__new__(live.Flow)
        flow.bun, flow.host_runner, flow.connection, flow.env = "bun", Path("/host-runner.js"), Path("/connection.json"), {}
        result = subprocess.CompletedProcess([], 1, '{"route_open_error":{"code":"module_warming","message":"not live"}}', "unstructured stderr is not authority")
        with patch.object(live.subprocess, "run", return_value=result) as run:
            with self.assertRaises(live.RouteOpenError) as caught:
                flow.peer("management", timeout=3)
        self.assertEqual(caught.exception.code, "module_warming")
        self.assertEqual(run.call_args.kwargs["timeout"], 3)

    def test_real_peer_tags_only_route_open_failures(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sdk = root / "node_modules/@cortexkit/subc-client"
            sdk.mkdir(parents=True)
            (sdk / "package.json").write_text('{"type":"module","exports":"./index.mjs"}')
            (root / "host-runner.js").touch()
            (root / "scopes.json").write_text('{"consumer_identity":{"module_id":"prefrontal-core","launch_nonce":"test"}}')
            for phase in ("route.open", "management RPC"):
                with self.subTest(phase=phase):
                    (sdk / "index.mjs").write_text('''
export class SubcClient {
  static async connect() { return new SubcClient(); }
  async routeOpen() { ROUTE }
  async request() { throw Object.assign(Error("RPC failed"), {code:"module_warming"}); }
  close() {}
}
'''.replace("ROUTE", 'throw Object.assign(Error("route not live"), {code:"module_warming"});' if phase == "route.open" else 'return {};'))
                    result = subprocess.run([
                        "node", "--experimental-import-meta-resolve", str(live.ROOT / "opencode-plugin/thalamus/test/mc-peer.mjs"),
                        str(root / "host-runner.js"), str(root / "connection.json"), "management", str(root),
                    ], input=json.dumps({"scopeFile": str(root / "scopes.json"), "request": {"method": "harness.open", "params": {}}}), capture_output=True, text=True, timeout=5)
                    self.assertEqual(result.returncode, 1, result.stderr)
                    if phase == "route.open":
                        self.assertEqual(json.loads(result.stdout), {"route_open_error": {"code": "module_warming", "message": "route not live"}})
                    else:
                        self.assertEqual(result.stdout, "")
                        self.assertIn("RPC failed", result.stderr)

    def test_generated_real_adapter_and_plugin_wrappers_parse(self):
        with tempfile.TemporaryDirectory() as directory:
            flow = live.Flow.__new__(live.Flow)
            flow.root = Path(directory)
            (flow.root / "plugin").mkdir()
            flow.host_runner = flow.root / "real-host-runner.js"
            flow.prepare_plugin()
            for name in ("index.mjs", "host-runner.mjs"):
                subprocess.run(["node", "--check", str(flow.root / "plugin" / name)], check=True)
            adapter = (flow.root / "plugin/host-runner.mjs").read_text()
            self.assertIn("direct ck-mc connection attempted", adapter)
            self.assertIn("await realAdapter", adapter)
            self.assertIn("adapter.run(input)", adapter)
            self.assertIn("adapter.recordHostFact(fact)", adapter)
            self.assertIn("relay.request(method, body, opts)", adapter)
            self.assertEqual((flow.root / "mode").read_text(), "normal")

    def test_wrappers_capture_mc_view_and_bridge_output_without_replacing_the_array(self):
        with tempfile.TemporaryDirectory() as directory:
            flow = live.Flow.__new__(live.Flow)
            flow.root = Path(directory)
            (flow.root / "plugin").mkdir()
            flow.host_runner = flow.root / "fake-adapter.mjs"
            flow.host_runner.write_text('''export async function createBridgeAdapter() {
  return {async run({messages}) {return {messages:[...messages, {info:{id:"head"},parts:[{text:"MC view"}]}],receipt:{lineage_id:"mc-lineage"}};}};
}''')
            repo = flow.root / "repo"
            plugin = repo / "opencode-plugin/thalamus/index.mjs"
            plugin.parent.mkdir(parents=True)
            plugin.write_text('''export default async function() {
  return {"experimental.chat.messages.transform": async (input, output) => {
    if (input.refuse) throw {code:"THALAMUS_MODEL_SEND_REFUSED"};
    output.messages.splice(0, output.messages.length, ...input.view);
  }};
}''')
            with patch.object(live, "ROOT", repo):
                flow.prepare_plugin()
            script = f'''import {{createBridgeAdapter}} from {json.dumps((flow.root / "plugin/host-runner.mjs").as_uri())};
import plugin from {json.dumps((flow.root / "plugin/index.mjs").as_uri())};
const raw = [{{info:{{id:"raw",sessionID:"session"}},parts:[{{text:"raw"}}]}}];
const view = await (await createBridgeAdapter({{transport:{{}}}})).run({{sessionId:"session",messages:raw}});
const output = {{messages:[...raw]}};
const array = output.messages;
const hooks = await plugin({{serverUrl:"http://127.0.0.1:1"}});
await hooks["experimental.chat.messages.transform"]({{view:view.messages}}, output);
if (output.messages !== array) throw Error("wrapper replaced the array");
try {{await hooks["experimental.chat.messages.transform"]({{refuse:true}}, output); throw Error("missing refusal");}}
catch (error) {{if (error.code !== "THALAMUS_MODEL_SEND_REFUSED") throw error;}}
'''
            subprocess.run(["node", "--input-type=module", "-e", script], check=True, capture_output=True, text=True)
            rows = flow.view_events()
            self.assertEqual([row["stage"] for row in rows], ["mc.input", "mc.output", "bridge.messages.output", "bridge.messages.refused"])
            self.assertEqual(rows[1]["receipt"]["lineage_id"], "mc-lineage")
            self.assertEqual(rows[0]["messages"], rows[1]["input_after"])
            self.assertEqual(rows[1]["messages"], rows[2]["messages"])
            self.assertEqual(rows[2]["messages"], rows[3]["messages"])
            self.assertTrue(rows[2]["retained_array"] and rows[3]["retained_array"])

    def test_daemon_configuration_uses_one_real_mc_carrier_and_no_direct_file(self):
        with tempfile.TemporaryDirectory() as directory:
            flow = live.Flow.__new__(live.Flow)
            flow.root = Path(directory)
            (flow.root / "config/cortexkit").mkdir(parents=True)
            flow.project = flow.root / "project"
            flow.store = flow.root / "mc"
            flow.connection = flow.root / "runtime/subc-connection.json"
            flow.mc_config = flow.root / "mc.jsonc"
            flow.mc = Path("/staged/ckdev-mc")
            flow.mc_runtime = Path("/staged/private-mc")
            flow.opencode = Path("/staged/ckdev-opencode")
            flow.server = type("Server", (), {"server_port": 12345})()
            with patch.object(live, "required", side_effect=lambda name: Path("/staged") / name):
                flow.prepare_daemon()
            import json
            config = json.loads((flow.root / "harness.json").read_text())
            self.assertTrue(config["magic_context"]["enabled"])
            self.assertTrue(config["mc_relay"]["enabled"])
            self.assertEqual(config["mc_relay"]["connection_file"], str(flow.connection))
            self.assertNotEqual(config["magic_context"]["connection_file"], str(flow.connection))
            self.assertFalse(Path(config["magic_context"]["connection_file"]).exists())
            daemon = json.loads((flow.root / "config/cortexkit/subc.jsonc").read_text())
            self.assertEqual(daemon["scope_authority_owners"], ["prefrontal-core"])
            self.assertIn("thalamus-harness", daemon["modules"])
            self.assertIn(str(flow.mc_runtime), daemon["modules"]["magic-context"]["args"])
            self.assertNotIn(str(flow.mc), daemon["modules"]["magic-context"]["args"])

    def test_retains_private_opencode_error_log_and_failed_provider_requests(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as evidence:
            flow = live.Flow.__new__(live.Flow)
            flow.root = Path(directory).resolve()
            server = flow.root / "data/host/server.log"
            server.parent.mkdir(parents=True)
            server.write_text('level=ERROR message=failed ref=err_probe cause="THALAMUS_MODEL_SEND_REFUSED" private-password')
            (flow.root / "host.json").write_text('{"password":"private-password"}')
            for name in ("views.jsonl", "requests.jsonl"):
                (flow.root / name).write_text('{"message":"retained diagnostic private-password"}\n')
            requests = [{"body": {"messages": [{"role": "user", "content": "failed request private-password"}]}}]
            with patch.object(live.probe.Mock, "requests", requests):
                manifest = flow.collect_evidence(Path(evidence))
            log = (Path(evidence) / "opencode.log").read_text()
            self.assertIn("err_probe", log)
            self.assertIn("THALAMUS_MODEL_SEND_REFUSED", log)
            self.assertNotIn("opencode", manifest["missing"])
            for name in ("opencode.log", "provider.json", "views.jsonl", "requests.jsonl"):
                retained = (Path(evidence) / name).read_text()
                self.assertIn("[redacted]", retained)
                self.assertNotIn("private-password", retained)

    def test_retains_logs_through_a_symlink_root_without_following_escapes(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as evidence:
            base = Path(directory).resolve()
            runtime = base / "real-runtime"
            runtime.mkdir()
            alias = base / "alias-runtime"
            alias.symlink_to(runtime, target_is_directory=True)
            server = runtime / "data/host/server.log"
            server.parent.mkdir(parents=True)
            server.write_text("INSIDE_SERVER_ERROR")
            outside = base / "outside.log"
            outside.write_text("OUTSIDE_SERVER_ERROR")
            escape = runtime / "escape/server.log"
            escape.parent.mkdir()
            escape.symlink_to(outside)
            flow = live.Flow.__new__(live.Flow)
            flow.root = alias
            with patch.object(live.probe.Mock, "requests", []):
                manifest = flow.collect_evidence(Path(evidence))
            retained = (Path(evidence) / "opencode.log").read_text()
            self.assertIn("INSIDE_SERVER_ERROR", retained)
            self.assertNotIn("OUTSIDE_SERVER_ERROR", retained)
            self.assertEqual([entry["source"] for entry in manifest["logs"]], ["data/host/server.log"])

    def test_prompt_retains_mc_view_and_provider_body_for_each_request(self):
        with tempfile.TemporaryDirectory() as directory:
            flow = live.Flow.__new__(live.Flow)
            flow.root = Path(directory)
            flow.base, flow.password, flow.session = "http://127.0.0.1:1", "unused", {"native_id": "session"}

            def request(_base, _method, _path, body, **_kwargs):
                text = body["parts"][0]["text"]
                messages = [{"info": {"id": text, "sessionID": "session", "role": "user"}, "parts": [{"type": "text", "text": text}]}]
                with (flow.root / "views.jsonl").open("a") as log:
                    log.write(json.dumps({"stage": "mc.output", "receipt": {"lineage_id": text}, "messages": messages}) + "\n")
                    log.write(json.dumps({"stage": "bridge.messages.output", "retained_array": True, "messages": messages}) + "\n")
                live.probe.Mock.requests.append({"body": {"messages": [{"role": "user", "content": text}]}})
                return 200, {"ok": True}

            with patch.object(live.probe.Mock, "requests", []), patch.object(live.probe, "request", side_effect=request):
                flow.prompt("ordinary")
                flow.prompt("abort-recovery")
            rows = [json.loads(line) for line in (flow.root / "requests.jsonl").read_text().splitlines()]
            self.assertEqual([row["prompt"] for row in rows], ["ordinary", "abort-recovery"])
            for row in rows:
                self.assertEqual([view["stage"] for view in row["views"]], ["mc.output", "bridge.messages.output"])
                self.assertEqual(row["views"][0]["receipt"]["lineage_id"], row["prompt"])
                self.assertEqual(row["provider_requests"][0]["body"]["messages"][0]["content"], row["prompt"])


class FirstTurnSystemFence(unittest.TestCase):
    def flow(self, segments, events):
        flow = live.Flow.__new__(live.Flow)
        body = {"body": {"messages": [{"role": "system", "content": text} for text in segments]}}
        flow.prompt = Mock(side_effect=[(200, {}, [body]), RuntimeError("stop after first turn")])
        flow.events = Mock(return_value=events)
        return flow

    def test_managed_first_turn_continues_the_probe(self):
        digest = live.hashlib.sha256(b"managed guidance").hexdigest()
        flow = self.flow(["managed guidance"], [{"managed_system_sha256": digest}])
        with self.assertRaisesRegex(RuntimeError, "stop after first turn"):
            flow.prove()
        self.assertEqual(flow.prompt.call_count, 2)

    def test_raw_or_missing_first_turn_system_stops_the_probe(self):
        digest = live.hashlib.sha256(b"managed guidance").hexdigest()
        for segments, events in [(["raw system"], []), (["raw system"], [{"managed_system_sha256": digest}]), ([], [])]:
            with self.subTest(segments=segments, events=events):
                flow = self.flow(segments, events)
                with self.assertRaisesRegex(AssertionError, "turn 1 sent a system without MC-managed guidance"):
                    flow.prove()
                self.assertEqual(flow.prompt.call_count, 1)


class RefusalEvidenceForMC(unittest.TestCase):
    def flow(self, error="THALAMUS_MODEL_SEND_REFUSED"):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        base = Path(directory.name)
        flow = live.Flow.__new__(live.Flow)
        flow.root, flow.evidence, flow.provider_start = base / "runtime", base / "retained", 0
        server = flow.root / "data/host/server.log"
        server.parent.mkdir(parents=True)
        server.write_text(f'timestamp=now level=ERROR ref=err_probe error="Error: {error}"\n')
        return flow

    def test_private_reply_accepts_only_zero_sends(self):
        flow = self.flow()
        with patch.object(live.probe.Mock, "requests", []):
            self.assertEqual(flow.refusal({"code": "THALAMUS_MODEL_SEND_REFUSED"}, [], timeout=0), {"marker": "THALAMUS_MODEL_SEND_REFUSED", "source": "reply"})
            self.assertIsNone(flow.refusal({"code": "THALAMUS_MODEL_SEND_REFUSED"}, [{"body": {}}], timeout=0))

    def test_stock_reply_is_confirmed_from_retained_server_log(self):
        flow = self.flow()
        reply = json.dumps({"name": "UnknownError", "data": {"ref": "err_probe"}})
        with patch.object(live.probe.Mock, "requests", []):
            evidence = flow.refusal(reply, [], timeout=0)
            self.assertEqual(evidence, {"marker": "THALAMUS_MODEL_SEND_REFUSED", "source": "retained-server-log", "ref": "err_probe", "log": str(flow.evidence / "opencode.log")})
            self.assertIn("THALAMUS_MODEL_SEND_REFUSED", (flow.evidence / "opencode.log").read_text())
            (flow.root / "data/host/server.log").write_text('timestamp=now ref=err_probe error="DifferentError"\n')
            self.assertIsNone(flow.refusal(reply, [], timeout=0), "old retained evidence was reused instead of refreshed")

    def test_unknown_error_with_another_cause_fails(self):
        flow = self.flow("DifferentError")
        with patch.object(live.probe.Mock, "requests", []):
            self.assertIsNone(flow.refusal({"name": "UnknownError", "data": {"ref": "err_probe"}}, [], timeout=0))

    def test_stock_reply_with_a_provider_send_fails(self):
        flow = self.flow()
        with patch.object(live.probe.Mock, "requests", [{"body": {}}]):
            self.assertIsNone(flow.refusal({"name": "UnknownError", "data": {"ref": "err_probe"}}, [], timeout=0))

    def test_stock_reply_waits_for_delayed_log_flush(self):
        flow = self.flow()
        clock = [0.0]
        # Simulate a record arriving after the old two-second deadline.
        visible_at = 3.0

        def refresh(destination):
            destination.mkdir(parents=True, exist_ok=True)
            if clock[0] >= visible_at:
                (destination / "opencode.log").write_text('timestamp=now ref=err_probe error="THALAMUS_MODEL_SEND_REFUSED"\n')

        def advance(seconds):
            clock[0] += seconds

        with patch.object(live.probe.Mock, "requests", []), patch.object(flow, "collect_evidence", side_effect=refresh), patch.object(live.time, "monotonic", side_effect=lambda: clock[0]), patch.object(live.time, "sleep", side_effect=advance):
            evidence = flow.refusal(json.dumps({"name": "UnknownError", "data": {"ref": "err_probe"}}), [])
        self.assertIsNotNone(evidence)
        self.assertGreater(clock[0], 2)
        self.assertLess(clock[0], live.REFUSAL_LOG_WAIT_SECONDS)


if __name__ == "__main__":
    unittest.main()
