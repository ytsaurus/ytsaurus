import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from yt.docs.ai.tools.yql_sync_v2.discover import CHECKPOINT, SOURCE, discover

BASE = "1" * 40
SNAPSHOT = "f" * 40


def landing(number, pr_id=None):
    return {
        "commit": f"{number:040x}",
        "parents": [f"{number - 1:040x}", "a" * 40],
        "revision": number,
        "attributes": {"pr.id": pr_id} if pr_id else {},
        "date": "2026-09-10T12:00:00+03:00",
        "message": f"Правка №{number}\n\nОписание",
    }


def reader(entries):
    values = {
        ("show", f"{SNAPSHOT}:{CHECKPOINT}"): f"{BASE};{SOURCE}\n".encode(),
        ("merge-base", "--leftmost", SNAPSHOT, BASE): BASE.encode(),
        ("log", "--first-parent", "--json-lines", f"{BASE}..{SNAPSHOT}", SOURCE): b"\n".join(
            json.dumps(row).encode() for row in entries
        ),
    }
    for row in entries:
        key = ("diff", "--no-color", "--binary", row["parents"][0], row["commit"], "--", SOURCE)
        values[key] = f"diff for {row['revision']}\n".encode()
    return values, Mock(side_effect=lambda *cmd: values[cmd])


class DiscoverTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.output = Path(temp.name) / "batch"

    def test_scoped_patches_in_landing_order_and_limit(self):
        entries = [landing(12, "102"), landing(11), landing(10, "100")]
        _, arc = reader(entries)
        manifest = discover(arc, SNAPSHOT, 2, self.output)
        self.assertEqual(json.loads((self.output / "manifest.json").read_bytes()), manifest)
        self.assertEqual(manifest["merged_checkpoint"], BASE)
        self.assertFalse(manifest["open_import_prs_checked"])
        self.assertEqual(manifest["total_source_changes"], 3)
        self.assertEqual([r["pr_id"] for r in manifest["source_queue"]], ["100", None, "102"])
        self.assertEqual(manifest["remaining_source_changes"], 1)
        self.assertEqual([item["pr_id"] for item in manifest["items"]], ["100", None])
        for item, number in zip(manifest["items"], [10, 11]):
            data = (self.output / item["patch_path"]).read_bytes()
            self.assertEqual(data, f"diff for {number}\n".encode())
            self.assertEqual(hashlib.sha256(data).hexdigest(), item["patch_sha256"])
        self.assertEqual(sum(call.args[0] == "diff" for call in arc.call_args_list), 2)

    def test_empty_interval(self):
        _, arc = reader([])
        manifest = discover(arc, SNAPSHOT, 3, self.output)
        self.assertEqual(manifest["items"], [])
        self.assertEqual(manifest["merged_checkpoint"], BASE)
        self.assertEqual(manifest["remaining_source_changes"], 0)

    def test_unknown_checkpoint_source(self):
        values, arc = reader([])
        values["show", f"{SNAPSHOT}:{CHECKPOINT}"] = f"{BASE};another/dir".encode()
        with self.assertRaisesRegex(ValueError, "источник"):
            discover(arc, SNAPSHOT, 3, self.output)
        self.assertFalse(self.output.exists())

    def test_checkpoint_outside_history(self):
        values, arc = reader([])
        values["merge-base", "--leftmost", SNAPSHOT, BASE] = ("2" * 40).encode()
        with self.assertRaisesRegex(ValueError, "истории"):
            discover(arc, SNAPSHOT, 3, self.output)
        self.assertFalse(self.output.exists())

    def test_failed_second_diff_leaves_no_partial_batch_and_can_be_retried(self):
        rows = [landing(11), landing(10)]
        values, arc = reader(rows)
        row = rows[0]
        key = ("diff", "--no-color", "--binary", row["parents"][0], row["commit"], "--", SOURCE)
        patch = values[key]
        values[key] = b""
        with self.assertRaisesRegex(ValueError, "diff пуст"):
            discover(arc, SNAPSHOT, 3, self.output)
        self.assertEqual(list(self.output.parent.iterdir()), [])
        values[key] = patch
        self.assertEqual(len(discover(arc, SNAPSHOT, 3, self.output)["items"]), 2)

    def test_preserves_existing_result(self):
        _, arc = reader([])
        self.output.mkdir()
        with self.assertRaises(FileExistsError):
            discover(arc, SNAPSHOT, 3, self.output)
        arc.assert_not_called()


if __name__ == "__main__":
    unittest.main()
