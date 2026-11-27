import gzip
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


class PackTest(unittest.TestCase):
    def pack(self, records, *args):
        with TemporaryDirectory() as tmp:
            src = Path(tmp, "in")
            out = Path(tmp, "out")
            session = src / "conversation" / "session"
            session.mkdir(parents=True)
            for i, record in enumerate(records):
                (session / f"{i}-100.json").write_text(json.dumps(record), encoding="utf-8")

            command = [sys.executable, str(Path(__file__).with_name("pack.py")), src, out, *args]
            subprocess.run(command, check=True, stdout=subprocess.DEVNULL)
            tape = out / "conversation.1.jsonl.gz"
            packed = tape.read_bytes()
            subprocess.run(command, check=True, stdout=subprocess.DEVNULL)
            self.assertEqual(packed, tape.read_bytes())
            self.assertEqual(packed[3:8], b"\0" * 5)  # No original filename or mtime.
            return [json.loads(line) for line in gzip.decompress(packed).splitlines()]

    def test_normalizes_checkout_and_scratch_paths_across_the_packed_session(self):
        checkout = "/w/build-account/workspace/thalamus"
        scratch = "/motor-home/tmp/thalamus-tests/harness-record-123-456-0"
        records = [
            {"input": json.dumps(f"cwd:\n{scratch}/work; source: {checkout}")},
            {
                "rows": [f"Error\n  at fn ({checkout}/opencode2-plugin/thalamus/index.ts:3)",
                         f"{scratch}/rows/file.json"],
                "output": {"text": f"{checkout} -> {scratch}/work"},
            },
        ]
        self.assertEqual(self.pack(records), [
            {"input": json.dumps("cwd:\n/scratch/work; source: /repo")},
            {
                "rows": ["Error\n  at fn (/repo/opencode2-plugin/thalamus/index.ts:3)",
                         "/scratch/rows/file.json"],
                "output": {"text": "/repo -> /scratch/work"},
            },
        ])

    def test_recognizes_a_pi_checkout_and_tempfile_root(self):
        self.assertEqual(self.pack([{
            "entries": {
                "cwd": "/var/tmp/.tmpAb1Cd2/work",
                "docs": "/Users/example/work/thalamus/pi-extension/thalamus/node_modules/pi/docs",
            },
            "output": "use /var/tmp/.tmpAb1Cd2/work and /home/example/.config",
        }]), [{
            "entries": {
                "cwd": "/scratch/work",
                "docs": "/repo/pi-extension/thalamus/node_modules/pi/docs",
            },
            "output": "use /scratch/work and /recorder/.config",
        }])

    def test_accepts_original_roots_for_a_nonstandard_layout(self):
        self.assertEqual(self.pack(
            [{"input": "/mnt/checkout name and /vol/test/run; not /mnt/checkout name-old"}],
            "--repo-root", "/mnt/checkout name/", "--scratch-root", "/vol/test/run",
        ), [{"input": "/repo and /scratch; not /mnt/checkout name-old"}])


if __name__ == "__main__":
    unittest.main()
