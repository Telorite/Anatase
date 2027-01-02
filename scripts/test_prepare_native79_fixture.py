"""Mutation and refusal controls for the exact generated fixture materializer."""
import gzip
import shutil
import tempfile
import unittest
from pathlib import Path

from scripts.prepare_native79_fixture import REVERSE_NAMES, SOURCE, prepare, read_exact


class Native79FixtureTest(unittest.TestCase):
    def test_exact_rules_and_reverse(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            prepare(SOURCE, root / "rules", "rules")
            self.assertEqual((root / "rules/target.db").read_bytes(),
                             read_exact(SOURCE, "before.db"))
            self.assertEqual((root / "rules/target.db-wal").read_bytes(),
                             read_exact(SOURCE, "before.db-wal"))
            prepare(SOURCE, root / "reverse", "reverse")
            self.assertEqual({p.name for p in (root / "reverse").iterdir()}, set(REVERSE_NAMES))
            for name in REVERSE_NAMES:
                self.assertEqual((root / "reverse" / name).read_bytes(),
                                 read_exact(SOURCE, name))
            prepare(SOURCE, root / "reverse-deletes", "reverse-deletes")
            self.assertEqual({p.name for p in (root / "reverse-deletes").iterdir()}, set(REVERSE_NAMES))
            for name in REVERSE_NAMES:
                expected = "after-deletes.db-wal" if name == "after.db-wal" else name
                self.assertEqual((root / "reverse-deletes" / name).read_bytes(), read_exact(SOURCE, expected))
            self.assertNotEqual((root / "reverse" / "after.db-wal").read_bytes(),
                                (root / "reverse-deletes" / "after.db-wal").read_bytes())

    def test_dense_and_swapped_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            prepare(SOURCE, root / "dense", "dense")
            expected = {"reference.db": "before.db", "reference.db-wal": "empty.db-wal",
                        "snapshot.jsonl": "dense-snapshot.jsonl", "sequences.json": "dense-sequences.json"}
            for dst, src in expected.items():
                self.assertEqual((root / "dense" / dst).read_bytes(), read_exact(SOURCE, src))
            self.assertEqual({p.name for p in (root / "dense").iterdir()}, set(expected))
            source = root / "wrong-source"
            source.mkdir()
            for src in expected.values():
                shutil.copyfile(SOURCE / (src + ".gz"), source / (src + ".gz"))
            shutil.copyfile(SOURCE / "snapshot.jsonl.gz", source / "dense-snapshot.jsonl.gz")
            with self.assertRaises(ValueError):
                prepare(source, root / "wrong", "dense")
            self.assertFalse((root / "wrong").exists())

    def test_dense_runtime_pair(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "runtime"
            prepare(SOURCE, out, "dense-runtime")
            self.assertEqual((out / "target.db").read_bytes(),
                             read_exact(SOURCE, "dense-runtime.db"))
            self.assertEqual((out / "target.db-wal").read_bytes(),
                             read_exact(SOURCE, "dense-runtime.db-wal"))
            self.assertEqual({p.name for p in out.iterdir()}, {"target.db", "target.db-wal"})

    def test_wrong_after_image_refuses_before_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            source.mkdir()
            for name in REVERSE_NAMES:
                shutil.copyfile(SOURCE / (name + ".gz"), source / (name + ".gz"))
            shutil.copyfile(SOURCE / "after.db-wal.gz", source / "after-deletes.db-wal.gz")
            with self.assertRaises(ValueError):
                prepare(source, root / "wrong", "reverse-deletes")
            self.assertFalse((root / "wrong").exists())

    def test_corruption_rejects_before_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            source.mkdir()
            shutil.copyfile(SOURCE / "before.db-wal.gz", source / "before.db-wal.gz")
            original = read_exact(SOURCE, "before.db")
            for label, wrong in (
                ("missing_byte", original[:-1]),
                ("wrong_byte", bytes([original[0] ^ 1]) + original[1:]),
                ("extra_byte", original + b"x"),
            ):
                with self.subTest(label=label):
                    (source / "before.db.gz").write_bytes(gzip.compress(wrong, mtime=0))
                    out = root / label
                    with self.assertRaises(ValueError):
                        prepare(source, out, "rules")
                    self.assertFalse(out.exists())

    def test_nonempty_output_not_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "already_present"
            out.mkdir()
            sentinel = out / "target.db"
            sentinel.write_bytes(b"synthetic sentinel")
            with self.assertRaises(ValueError):
                prepare(SOURCE, out, "rules")
            self.assertEqual(sentinel.read_bytes(), b"synthetic sentinel")


if __name__ == "__main__":
    unittest.main()
