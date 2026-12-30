import io
import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from yt.docs.ai.tools.yql_sync_v2 import ci_step, pipeline, queue_state, sandbox_state
from yt.docs.ai.tools.yql_sync_v2.example import CHANGE, PARENT, SNAP, ExampleAgent, ExampleRepository
from yt.docs.ai.tools.yql_sync_v2.repository import REMOTE_IMPORT_BRANCH
from yt.docs.ai.tools.yql_sync_v2.summary import stage_lines


def source(n):
    return dict(commit=f"{n:040x}", pr_id=str(n), landed_at="2026-09-10T12:00:00Z", title="Правка")


def receipt(n):
    return dict(pr_id=n, commits=[source(n)["commit"]], outcome="skipped", resource=123, reasons=["Не относится к YT"])


class QueueTest(unittest.TestCase):
    def batch(self, selected):
        return dict(
            source_queue=[source(n) for n in range(1, 5)],
            items=[source(n) for n in selected],
            contiguous=False,
            period=None,
        )

    def test_only_verified_prefix_removes_a_gap_in_the_targeted_run(self):
        batch = self.batch([3])
        queue_state.restore(batch, [receipt(2)])
        self.assertFalse(batch["contiguous"])
        batch = self.batch([3])
        queue_state.restore(batch, [receipt(1), receipt(1), receipt(2), receipt(4)])
        self.assertTrue(batch["contiguous"])
        self.assertEqual(batch["items"], [source(3)])
        carried = list(queue_state.preceding(batch, source(3)["commit"]))
        self.assertEqual([r["pr_id"] for r in carried], [1, 2])
        self.assertEqual(batch["remaining_source_changes"], 0)

    def test_wrong_commit_incomplete_pr_and_conflicting_decisions(self):
        batch = self.batch([1, 2, 3])
        batch["source_queue"][1]["pr_id"] = "1"
        queue_state.restore(batch, [receipt(1), dict(receipt(3), commits=[source(4)["commit"]])])
        self.assertEqual(len(batch["items"]), 3)
        with self.assertRaisesRegex(ValueError, "Разные решения"):
            queue_state.restore(batch, [receipt(3), dict(receipt(3), outcome="already")])

    def test_summary_handles_no_pr_and_blocked_queue(self):
        batch = self.batch([])
        batch.update(blocked_source=dict(pr=4, reason="Закрыт импорт"), period=dict(earlier_changes=2))
        batch["carried"] = [dict(receipt(1), pr_id=None)]
        text = "\n".join(stage_lines("discover", dict(batch=batch)))
        self.assertIn("Коммит " + source(1)["commit"][:12], text)
        self.assertIn("остановлена перед PR 4", text)
        self.assertNotIn("новых правок нет", text.lower())

    def test_failed_second_commit_defers_the_whole_pr(self):
        batch = self.batch([1, 2, 3])
        batch.update(total_source_changes=4)
        batch["items"][2]["pr_id"] = "2"
        state = dict(
            batch=batch,
            claims=[dict(id=n, commit=source(n)["commit"]) for n in (1, 2, 3)],
            decisions=[dict(id=n, technical_failure=n == 3) for n in (1, 2, 3)],
        )
        pipeline.keep_checked_prefix(state)
        self.assertEqual(state["batch"]["items"], [source(1)])
        self.assertEqual([d["id"] for d in state["batch"]["deferred"]["decisions"]], [2, 3])

    def test_already_accounted_target_is_read_only(self):
        with tempfile.TemporaryDirectory() as work, patch.dict(os.environ, SYNC_ALLOW_PUBLISH="yes"), patch.object(
            ci_step, "existing_source", return_value=dict(pr=65, source_pr=42, status="draft")
        ), patch.object(ci_step, "sync_labels") as labels, patch.object(ci_step, "run_stage") as stage:
            result = ci_step.run_job(
                "discover",
                "live",
                ExampleRepository(),
                ExampleAgent(),
                SNAP,
                {},
                Path(work),
                source_pr=42,
                archive=Mock(),
            )
        self.assertEqual(result["state"]["batch"]["items"], [])
        self.assertIn("PR YT 65", next(stage_lines("discover", result["state"])))
        labels.assert_not_called()
        stage.assert_not_called()


NOW = datetime(2026, 12, 30, tzinfo=timezone.utc)


def resource(rid=101, kind="verify", days=6):
    return dict(
        id=rid,
        type="OTHER_RESOURCE",
        owner=sandbox_state.OWNER,
        state="READY",
        attributes=dict(yql_sync_v2=kind, yql_sync_run="32", ttl="30"),
        task=dict(id=500),
        time=dict(expires=(NOW + timedelta(days=days)).isoformat()),
    )


class ArchiveTest(unittest.TestCase):
    def setUp(self):
        self.archive = sandbox_state.Archive(32, now=NOW)
        self.task = dict(type="TASKLET", author="robot-infradocs-exp", owner="INFRADOCS", status="SUCCESS")
        self.node = dict(id=11, head=PARENT, end=CHANGE)
        self.record = dict(
            id=11,
            author=self.task["author"],
            from_id=PARENT,
            from_branch=REMOTE_IMPORT_BRANCH + CHANGE,
            to_branch="trunk",
            status="draft",
            description=f"YQL_DOC_SYNC_SOURCE_REVISION: {CHANGE}\nYQL_DOC_SYNC_STATE: " + sandbox_state.link(101),
        )

    def test_old_launch_cannot_overwrite_newer_work_missing_selection_stops_publish(self):
        with patch.object(self.archive, "resources", return_value=[resource(kind="discover")]):
            self.archive.check_run(publishing=True)
        for publishing in (True, False):
            older = sandbox_state.Archive(31)
            with patch.object(older, "resources", return_value=[resource(kind="discover")]), self.assertRaisesRegex(
                ValueError, "более новым"
            ):
                older.check_run(publishing=publishing)
        with patch.object(self.archive, "resources", return_value=[]), self.assertRaisesRegex(ValueError, "discover"):
            self.archive.check_run(publishing=True)

    def test_foreign_resources_do_not_authorize_skips(self):
        r = resource(kind="publish")
        r["attributes"]["yql_sync_no_edits"] = "true"
        with patch.object(
            sandbox_state,
            "fetch",
            side_effect=[dict(items=[dict(r, owner="other"), r], total=2), dict(self.task, author="other")],
        ) as get:
            self.assertEqual(self.archive.closed([source(1)]), [])
            self.assertEqual(get.call_count, 2)

    def test_renew_only_below_seven_days_and_confirm_expiry(self):
        with patch.object(
            sandbox_state.urllib.request, "urlopen", return_value=io.BytesIO(b"data")
        ) as get, patch.object(sandbox_state, "fetch", return_value=resource(days=30)):
            self.archive.refresh(resource(days=7))
            get.assert_not_called()
            self.archive.refresh(resource(days=6))
            get.assert_called_once_with(sandbox_state.link(101), timeout=30)
        self.assertEqual(self.archive.renewed, [101])

    def test_open_drafts_renew_both_artifacts_once_per_batch(self):
        repo = Mock()
        repo.arc.side_effect = [json.dumps(self.record), json.dumps(dict(self.record, id=12))]
        with patch.object(sandbox_state, "fetch", side_effect=[resource(), self.task]), patch.object(
            self.archive, "resources", return_value=[resource(102, "publish")]
        ) as search, patch.object(self.archive, "refresh") as renew:
            self.assertEqual(self.archive.maintain(repo, [self.node, dict(self.node, id=12)]), [])
        search.assert_called_once_with("publish", yql_sync_verify="101")
        self.assertEqual([c.args[0]["id"] for c in renew.call_args_list], [101, 102])

    def test_untrusted_link_or_failed_renewal_is_visible(self):
        repo = Mock()
        for modified in [
            dict(description=self.record["description"].replace(sandbox_state.PROXY, "https://other.example/")),
            dict(status="merged"),
            dict(author="another"),
            dict(from_id=SNAP),
        ]:
            repo.arc.return_value = json.dumps({**self.record, **modified})
            with patch.object(sandbox_state, "fetch") as get:
                self.assertTrue(self.archive.maintain(repo, [self.node]))
                get.assert_not_called()
        with patch.object(sandbox_state.urllib.request, "urlopen", return_value=io.BytesIO(b"data")), patch.object(
            sandbox_state, "fetch", return_value=resource()
        ), self.assertRaisesRegex(ValueError, "не подтвердил"):
            self.archive.refresh(resource())
        self.assertEqual(self.archive.renewed, [])
