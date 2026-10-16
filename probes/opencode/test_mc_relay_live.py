"""Preparation controls for the local-only MC relay proof; no daemon or operator state."""
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).with_name("magic-context-live.py")
spec = importlib.util.spec_from_file_location("mc_relay_live", SOURCE)
live = importlib.util.module_from_spec(spec)
spec.loader.exec_module(live)


class RelayProbePreparation(unittest.TestCase):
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
            self.assertIn("return realAdapter", adapter)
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
            original = live.required
            try:
                live.required = lambda name: Path("/staged") / name
                flow.prepare_daemon()
            finally:
                live.required = original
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
