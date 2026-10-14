import importlib.util
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("mc_boundary", ROOT / "probes/mc_import_boundary.py")
if spec is None or spec.loader is None:
    raise RuntimeError("Could not load the production import boundary probe")
boundary = importlib.util.module_from_spec(spec)
spec.loader.exec_module(boundary)


class PublicMCImportBoundary(unittest.TestCase):
    def test_production_uses_only_the_public_mc_export(self):
        errors, count = boundary.violations()
        self.assertGreater(count, 10)
        self.assertEqual(errors, [], "production imported a private MC dependency")

    def test_private_fixture_helper_in_a_new_production_file_is_detected(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "opencode-plugin/thalamus/nested/lane.mjs"
            path.parent.mkdir(parents=True)
            path.write_text('import { resolveProjectIdentity } from "/pin/magic-context/packages/plugin/src/private.ts";')
            errors, _ = boundary.violations(Path(root))
            self.assertTrue(errors)

    def test_unreviewed_dynamic_import_is_detected(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "opencode-plugin/thalamus/lane.mjs"
            path.parent.mkdir(parents=True)
            path.write_text('await import(privatePath);')
            errors, _ = boundary.violations(Path(root))
            self.assertTrue(errors)
