"""The macOS rig must not reuse a dangling per-job dependency link or erase data."""

import pathlib
import subprocess
import tempfile
import unittest


HELPER = pathlib.Path(__file__).parent / "macos-hosts" / "node-link.sh"


class MacosNodeLinkTests(unittest.TestCase):
    def stage(self, source, destination):
        return subprocess.run(
            ["bash", "-c", 'source "$1"; stage_node_modules "$2" "$3"',
             "node-link", str(HELPER), str(source), str(destination)],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_dangling_dependency_link_is_refreshed_but_resolving_link_is_kept(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            source = root / "new job dependencies"
            source.mkdir()
            destination = root / "node_modules"
            destination.symlink_to(root / "deleted prior job")
            result = self.stage(source, destination)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(destination.is_symlink())
            self.assertEqual(destination.resolve(), source)
            another = root / "another job dependencies"
            another.mkdir()
            result = self.stage(another, destination)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(destination.resolve(), source, "a working link was replaced")

    def test_real_dependency_directory_is_refused_by_path_and_never_removed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            source = root / "dependencies"
            source.mkdir()
            destination = root / "node_modules"
            destination.mkdir()
            sentinel = destination / "owned-data"
            sentinel.write_text("preserve")
            result = self.stage(source, destination)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(str(destination), result.stderr)
            self.assertFalse(destination.is_symlink())
            self.assertEqual(sentinel.read_text(), "preserve")


if __name__ == "__main__":
    unittest.main()
