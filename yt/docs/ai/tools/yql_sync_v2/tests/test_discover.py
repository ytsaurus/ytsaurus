import hashlib
import json
import tempfile
import unittest
from datetime import date
from functools import partial
from pathlib import Path
from unittest.mock import Mock, patch

from yt.docs.ai.tools.yql_sync_v2.discover import CHECKPOINT, SOURCE, discover, select_period
from yt.docs.ai.tools.yql_sync_v2.summary import write_summary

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

    def summary(self, rows, **dates):
        _, arc = reader(rows)
        select = partial(select_period, today=date(2026, 9, 10))
        with patch("yt.docs.ai.tools.yql_sync_v2.discover.select_period", select):
            batch = discover(arc, SNAPSHOT, None, self.output, **dates)
        with patch("builtins.print"):
            write_summary(self.output, "discover", dict(status="passed"), dict(batch=batch))
        return (self.output / "summary.txt").read_text()

    def test_daily_summary_names_the_pr_that_landed_after_midnight_in_moscow(self):
        text = self.summary([dict(landing(10, "42"), date="2026-09-09T21:00:00Z")])
        self.assertIn("За 9 сентября 2026 года (МСК) новых правок нет.", text)
        reason = "PR 42 влили 10 сентября. Он попадёт в следующий ежедневный запуск."
        self.assertIn(reason, text)
        self.assertIn(reason, json.loads((self.output / "badges.jsonl").read_text())["text"])
        self.assertIn("Остальные этапы пропущены", text)
        self.assertNotIn("очеред", text)

    def test_daily_summary_distinguishes_catchup_and_later_changes(self):
        rows = [dict(landing(n, str(n)), date=f"2026-09-{n:02d}") for n in (8, 9)]
        text = self.summary([*rows, landing(10, "10"), landing(11, "11")])
        self.assertIn("флоу выбрал 1 изменение.", text)
        self.assertIn("включил 1 изменение за предыдущие дни", text)
        self.assertIn("внесли ещё 2 изменения", text)
        self.assertIn("PR 8 —", text)
        self.assertIn("PR 9 —", text)
        self.assertNotIn("PR 10 —", text)

    def test_manual_summary_splits_changes_before_and_after_the_period(self):
        rows = [dict(landing(1), date="2026-09-05"), dict(landing(2), date="2026-09-07")]
        text = self.summary([*rows, *[landing(n) for n in range(3, 14)]], date_from="2026-09-06", date_to="2026-09-09")
        self.assertIn("С 6 по 9 сентября 2026 года", text)
        self.assertIn("1 изменение до его начала и 11 изменений после окончания", text)
        self.assertIn("только отчёт", text)
        self.assertNotIn("следующий ежедневный запуск", text)
        self.assertNotIn("очеред", text)

    def test_empty_summary_has_no_spurious_remaining_count(self):
        text = self.summary([])
        self.assertIn("новых правок нет", text)
        self.assertNotIn("следующий", text)
        self.assertNotIn("очеред", text)

    def test_calendar_window_in_moscow_and_automatic_catchup(self):
        days = [
            "2026-09-08T20:59:59Z",
            "2026-09-08T21:00:00Z",
            "2026-09-09T22:59:59+02:00",
            "2026-09-09T21:00:00Z",
        ]
        rows = [dict(landing(i), date=stamp) for i, stamp in enumerate(days, 1)]
        today = date(2026, 9, 10)
        automatic, period = select_period(rows, today=today)
        self.assertEqual(automatic, rows[:3])
        self.assertEqual(period["earlier_changes"], 1)
        self.assertEqual(period["date_to"], "2026-09-09")
        for start, end in (("2026-09-09", ""), ("", "2026-09-09"), ("2026-09-09", "2026-09-09")):
            explicit, period = select_period(rows, start, end, today=today)
            self.assertEqual(explicit, rows[1:3])
            self.assertFalse(period["automatic"])
        self.assertEqual(select_period(rows, "2026-09-08", "2026-09-09", today=today)[0], rows[:3])

    def test_period_includes_every_change_without_skipping_unseen_revisions(self):
        rows = [dict(landing(9), date="2026-09-08"), *[landing(i, str(i)) for i in range(10, 16)]]
        _, arc = reader(rows[::-1])
        result = discover(arc, SNAPSHOT, None, self.output, date_from="2026-09-10")
        self.assertFalse(result["contiguous"])
        self.assertEqual([r["revision"] for r in result["items"]], list(range(10, 16)))
        self.assertEqual(result["remaining_source_changes"], 1)

    def test_invalid_or_mixed_period_fails_closed(self):
        for start, end in (("2026-09-10", "2026-09-08"), ("20260230", ""), ("bad", ""), ("", "2027-01-01")):
            with self.assertRaises(ValueError):
                select_period([], start, end, today=date(2026, 9, 10))
        with self.assertRaisesRegex(ValueError, "несовместим"):
            discover(Mock(), SNAPSHOT, None, self.output, date_from="2026-09-10", source_pr=17)

    def test_select_whole_source_pr_by_number(self):
        _, arc = reader([landing(10, "17"), landing(11, "17"), landing(12, "18")])
        result = discover(arc, SNAPSHOT, None, self.output, source_pr=17)
        self.assertTrue(result["contiguous"])
        self.assertEqual([r["revision"] for r in result["items"]], [10, 11])

    def test_a_period_that_splits_a_source_pr_can_only_produce_a_report(self):
        _, arc = reader([dict(landing(10, "17"), date="2026-09-09"), landing(11, "17")])
        result = discover(arc, SNAPSHOT, None, self.output, date_from="2026-09-09")
        self.assertFalse(result["contiguous"])
        self.assertEqual([r["revision"] for r in result["items"]], [10])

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
