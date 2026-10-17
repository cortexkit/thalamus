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

            def __init__(self, root):
                self.root = root.resolve()
                roots.append(self.root)
                self.processes = []
                (self.root / "daemon.log").write_text("")
                (self.root / "host.json").write_text('{"password":"private-password"}')
                (self.root / "scopes.json").write_text('{"consumer_identity":{"launch_nonce":"private-nonce"}}')
                (self.root / "context.db").write_text("PRIVATE_DATABASE")
                (self.root / "relay.jsonl").write_text('{"error":{"source":"relay","code":"relay_unavailable","message":"PRIVATE_PAYLOAD"}}\n')

            def prove(self):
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

        with tempfile.TemporaryDirectory() as evidence:
            with patch.dict(os.environ, {"THALAMUS_MC_RELAY_EVIDENCE": evidence}), patch.object(live, "Flow", FailedFlow), patch.object(live, "check_inputs"), patch.object(live, "listener", return_value="same-operator-pid") as listener, patch.object(live.sys, "argv", ["probe"]), patch.object(live.sys, "stdout", new_callable=io.StringIO) as stdout:
                with self.assertRaisesRegex(RuntimeError, "intentional relay refusal"):
                    live.main()
            self.assertEqual(listener.call_count, 2)
            self.assertIn("Log data/cortexkit/run/logs/thalamus-harness.stderr.log: exists=true size=63 bytes", stdout.getvalue())
            self.assertFalse(roots[0].exists())
            destination = Path(evidence)
            self.assertIn("DAEMON_FLEET_LOG", (destination / "daemon.log").read_text())
            self.assertEqual((destination / "daemon-stdio.log").read_text(), "")
            self.assertIn("MODULE_WARN", (destination / "module.log").read_text())
            self.assertIn("MC_FLEET_LOG", (destination / "mc.log").read_text())
            self.assertIn("MC_STDERR_LOG", (destination / "mc.log").read_text())
            manifest = json.loads((destination / "log-manifest.json").read_text())
            self.assertEqual(manifest["missing"], [])
            self.assertEqual({entry["component"] for entry in manifest["logs"]}, {"daemon", "module", "mc"})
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
                    flow.__init__(alias)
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
            self.assertIn(str(flow.mc), daemon["modules"]["magic-context"]["args"])


if __name__ == "__main__":
    unittest.main()
