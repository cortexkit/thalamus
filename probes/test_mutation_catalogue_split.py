"""Exercise catalogue comparison with small fixtures, not a pinned master."""

from pathlib import Path
import tempfile
import unittest

from probes.mutation_catalogue_split import compare, field_differences, indexed


class CatalogueSplitTests(unittest.TestCase):
    def test_duplicate_ids_are_refused(self):
        with self.assertRaisesRegex(ValueError, "duplicate ids"):
            indexed([{"id": "same"}, {"id": "same"}], "fragments")

    def test_field_comparison_checks_nested_values_and_types(self):
        self.assertEqual(field_differences({"edits": [{"new": "a"}]},
                                          {"edits": [{"new": "b"}]}, "row"),
                         ["row.edits[0].new: value changed"])
        self.assertEqual(field_differences(True, 1, "row.only"), ["row.only: type changed"])
        self.assertEqual(field_differences({"old": "x"}, {}, "row"),
                         ["row.old: field added or removed"])

    def check_fixture(self, content, pattern, baseline=None):
        baseline = baseline or {"control": [{"id": "a", "file": "probes/a.py", "old": "x"}]}
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / "probes.toml").write_text(content)
            with self.assertRaisesRegex(ValueError, pattern):
                compare(baseline, directory)

    def test_changed_field_is_refused(self):
        self.check_fixture('[[control]]\nid="a"\nfile="probes/a.py"\nold="y"\n', "row a.old")

    def test_missing_row_is_refused(self):
        self.check_fixture("control = []\n", "area membership or row order")

    def test_order_is_checked(self):
        baseline = {"control": [{"id": "a", "file": "probes/a.py"},
                                {"id": "b", "file": "probes/b.py"}]}
        self.check_fixture('[[control]]\nid="b"\nfile="probes/b.py"\n'
                           '[[control]]\nid="a"\nfile="probes/a.py"\n', "row order", baseline)

    def test_shared_setting_cannot_be_copied_to_area_file(self):
        self.check_fixture('prebuild=[]\n[[control]]\nid="a"\nfile="probes/a.py"\nold="x"\n',
                           "belongs in 00-settings")

    def test_discovery_ignores_hidden_files_other_extensions_and_subdirectories(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / "probes.toml").write_text('[[control]]\nid="a"\nfile="probes/a.py"\n')
            (directory / ".hidden.toml").write_text("not toml")
            (directory / "notes.txt").write_text("not toml")
            (directory / "nested.toml").mkdir()
            (directory / "nested.toml" / "bad.toml").write_text("not toml")
            result = compare({"control": [{"id": "a", "file": "probes/a.py"}]}, directory)
            self.assertEqual(result[0], "probes.toml: 1 rows")


if __name__ == "__main__":
    unittest.main()
