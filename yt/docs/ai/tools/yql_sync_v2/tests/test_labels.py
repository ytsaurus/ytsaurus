import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from yt.docs.ai.tools.yql_sync_v2 import ci_step, labels
from yt.docs.ai.tools.yql_sync_v2.example import BASE, CHANGE, PARENT, SNAP, ExampleAgent, ExampleRepository
from yt.docs.ai.tools.yql_sync_v2.repository import REMOTE_IMPORT_BRANCH


def record(status="open"):
    return dict(
        id=11,
        status=status,
        author=labels.ROBOT,
        to_branch="trunk",
        from_branch=REMOTE_IMPORT_BRANCH + CHANGE,
        from_id=PARENT,
        description=f'YQL_DOC_SYNC_VALIDATION_BASE: {BASE}\nYQL_DOC_SYNC_SOURCE_REVISION: {CHANGE}\n'
        'YQL_DOC_SYNC_OUTCOMES: {"42":"done","43":"skipped"}',
    )


class Repo:
    def __init__(self):
        self.pr = record()
        self.merged = BASE

    def imports(self, status):
        return [self.pr]

    def arc(self, *cmd):
        if cmd[:2] == ("pr", "status"):
            return json.dumps(self.pr).encode()
        assert cmd == ("log", "--first-parent", "--json-lines", f"{BASE}..{CHANGE}", labels.SOURCE)
        return b'{"attributes":{"pr.id":"42"}}\n{"attributes":{"pr.id":43}}'

    def ancestor(self, a, b):
        return a == b or (a, b) in ((BASE, CHANGE), (CHANGE, SNAP))

    def cursor(self, rev):
        return {BASE: BASE, PARENT: CHANGE, SNAP: self.merged}[rev]


class SourceLabelsTest(unittest.TestCase):
    def setUp(self):
        self.repo = Repo()
        self.current = {42: {"yt/doc-translation-not-needed"}, 43: set()}
        self.writes = []
        self.api = patch.object(labels, "request", side_effect=self.request)
        self.api.start()
        self.addCleanup(self.api.stop)
        index = patch.object(labels, "label_index", side_effect=lambda: self.current)
        index.start()
        self.addCleanup(index.stop)

    def request(self, path, data=None, method=None):
        pr = int(path.split("/")[3].split("?")[0])
        if method == "PUT":
            self.assertEqual(path, f"/v1/review-requests/{pr}/labels")
            self.writes.append(pr)
            self.current[pr] = set(data["labels"])
        else:
            self.assertEqual(path, f"/v2/pull-requests/{pr}?fields=id,labels,status")
            return dict(id=pr, status="merged", labels=[dict(name=n) for n in self.current[pr]])

    def test_outcome_per_source_excludes_deferred_and_handles_existing_text(self):
        items = [dict(commit=c, pr_id=pr) for c, pr in zip("abcd", (42, "43", 44, None))]
        claims = [dict(id=str(n), commit=c) for n, c in enumerate("aabcd")]
        actions = ("skipped", "edited", "skipped", "already", "edited")
        rows = [dict(id=str(n), action=action) for n, action in enumerate(actions)]
        field = labels.outcome_field(items, claims, rows)
        self.assertEqual(json.loads(field.partition(": ")[2]), {"42": "done", "43": "skipped", "44": "done"})

    def test_publish_merge_repeat_and_keep_other_labels(self):
        first = labels.sync_labels(self.repo, SNAP, dict(url="https://a.yandex-team.ru/review/11"))
        self.assertFalse(first["warnings"])
        self.assertEqual(self.current[42], {"yt/doc-translation-not-needed", labels.PENDING})
        self.assertEqual(self.current[43], {labels.PENDING})
        self.repo.pr["status"] = "merged"
        self.assertTrue(labels.sync_labels(self.repo, SNAP)["warnings"])
        self.assertEqual(self.current[43], {labels.PENDING})
        self.repo.merged = CHANGE
        self.assertEqual(labels.sync_labels(self.repo, SNAP)["changed"], {"42": labels.DONE, "43": labels.SKIPPED})
        self.assertEqual(self.current[42], {"yt/doc-translation-not-needed", labels.DONE})
        self.assertEqual(self.current[43], {labels.SKIPPED})
        self.assertFalse(labels.sync_labels(self.repo, SNAP)["changed"])
        self.assertEqual(self.writes, [42, 43, 42, 43])

    def test_discarded_removes_pending_only(self):
        self.current[42].add(labels.PENDING)
        self.repo.pr["status"] = "discarded"
        labels.sync_labels(self.repo, SNAP)
        self.assertEqual(self.current[42], {"yt/doc-translation-not-needed"})
        self.assertEqual(self.writes, [42])

    def test_publishing_after_a_verified_skip_does_not_restore_pending(self):
        self.current[43].add(labels.SKIPPED)
        publication = dict(url="https://a.yandex-team.ru/review/11")
        first = labels.sync_labels(self.repo, SNAP, publication, verified_skips={43})
        self.assertEqual(first, dict(changed={"42": labels.PENDING}, warnings=[]))
        self.assertEqual(labels.sync_labels(self.repo, SNAP), dict(changed={}, warnings=[]))
        self.assertEqual(self.current[43], {labels.SKIPPED})
        self.assertEqual(self.writes, [42])

    def test_invalid_description_cannot_block_unrelated_sources(self):
        self.repo.pr = record("discarded")
        self.repo.pr["description"] = self.repo.pr["description"].replace("42", "91")
        self.current[91] = set()
        batch = dict(contiguous=True, items=[dict(pr_id=91)], total_source_changes=1)
        result = labels.sync_labels(self.repo, SNAP, batch=batch)
        self.assertIn("историей", result["warnings"][0])
        self.assertNotIn("blocked_source", batch)
        self.assertEqual(self.writes, [91])

    def test_label_search_failure_does_not_bypass_a_closed_import(self):
        self.repo.pr = record("discarded")
        batch = dict(contiguous=True, items=[dict(pr_id=42)], total_source_changes=1)
        with patch.object(labels, "label_index", side_effect=OSError("unavailable")):
            result = labels.sync_labels(self.repo, SNAP, batch=batch)
        self.assertTrue(result["warnings"])
        self.assertEqual(batch["blocked_source"]["pr"], 42)
        self.assertFalse(self.writes)

    def test_daily_marks_before_analysis_and_recovers_orphan_pending(self):
        batch = dict(contiguous=True, items=[dict(pr_id="42"), dict(pr_id="42"), dict(pr_id=43), dict(pr_id=None)])
        with patch.object(self.repo, "imports", return_value=[]):
            first = labels.sync_labels(self.repo, SNAP, batch=batch)
            self.assertEqual(first["changed"], {"42": labels.PENDING, "43": labels.PENDING})
            retry = labels.sync_labels(self.repo, SNAP, batch=batch)
        self.assertEqual(batch["retry_sources"], [42, 43])
        self.assertEqual(len(batch["items"]), 4)
        self.assertEqual(retry, {"changed": {}, "warnings": []})
        self.assertEqual(self.current[42], {labels.PENDING, "yt/doc-translation-not-needed"})
        self.assertEqual(self.writes, [42, 43])

    def test_discarded_import_blocks_tail_without_reapplying_pending(self):
        self.repo.pr["status"] = "discarded"
        self.current[42].add(labels.PENDING)
        batch = dict(contiguous=True, total_source_changes=3, items=[dict(pr_id=i) for i in [40, 42, 41]])
        self.current.update({40: set(), 41: set()})
        result = labels.sync_labels(self.repo, SNAP, batch=batch)
        self.assertEqual(batch["blocked_source"]["pr"], 42)
        self.assertEqual(batch["items"], [dict(pr_id=40)])
        self.assertEqual(result["changed"], {"42": "removed", "40": labels.PENDING})
        self.assertFalse(self.current[41])

    def test_targeted_repeat_checks_history_before_skipping(self):
        self.repo.pr["status"] = "draft"
        self.assertEqual(labels.existing_source(self.repo, SNAP, 42)["pr"], 11)
        self.assertIsNone(labels.existing_source(self.repo, SNAP, 91))
        self.repo.pr["description"] = record()["description"].replace("42", "91")
        with self.assertRaisesRegex(ValueError, "историей"):
            labels.existing_source(self.repo, SNAP, 91)
        self.assertFalse(self.writes)

    def test_daily_does_not_overwrite_or_trust_unconfirmed_terminal_label(self):
        batch = dict(contiguous=True, items=[dict(pr_id=42)])
        self.current[42].add(labels.SKIPPED)
        with patch.object(self.repo, "imports", return_value=[]):
            result = labels.sync_labels(self.repo, SNAP, batch=batch)
        self.assertEqual(batch["items"], [dict(pr_id=42)])
        self.assertTrue(result["warnings"])
        self.assertFalse(self.writes)

    def test_early_pending_is_limited_to_daily_live(self):
        for profile, enabled, mode in [
            ("live", "yes", {}),
            ("live", "yes", dict(source_pr=42)),
            ("live", "yes", dict(date_from="2026-09-10")),
            ("live", "no", {}),
            ("example", "yes", {}),
            ("shadow", "yes", {}),
        ]:
            with self.subTest(profile=profile, enabled=enabled, mode=mode), tempfile.TemporaryDirectory() as work:
                repo = ExampleRepository()
                repo.imports = lambda status: []
                self.current[42] = set()
                with patch.dict(os.environ, SYNC_ALLOW_PUBLISH=enabled):
                    ci_step.run_job("discover", profile, repo, ExampleAgent(), SNAP, {}, Path(work), **mode)
                self.assertEqual(
                    labels.PENDING in self.current[42], profile == "live" and enabled == "yes" and not mode
                )

    def test_draft_keeps_pending_despite_older_discarded_import(self):
        self.repo.pr = record("draft")
        result = labels.sync_labels(self.repo, SNAP, dict(url="https://a.yandex-team.ru/review/11"))
        self.assertEqual(result, dict(changed={"42": labels.PENDING, "43": labels.PENDING}, warnings=[]))
        discarded = dict(record("discarded"), id=10)
        with patch.object(self.repo, "imports", return_value=[discarded, self.repo.pr]):
            self.assertEqual(labels.sync_labels(self.repo, SNAP), dict(changed={}, warnings=[]))
        self.assertEqual(self.writes, [42, 43])

    def test_no_writes_for_invalid_or_legacy_imports(self):
        for field, value in (
            ("author", "other"),
            ("to_branch", "other"),
            ("from_branch", "wrong"),
            ("description", record()["description"].replace("42", "99")),
        ):
            self.repo.pr = {**record(), field: value}
            self.assertTrue(labels.sync_labels(self.repo, SNAP)["warnings"])
        self.repo.pr = dict(record(), description="Старый импорт")
        self.assertEqual(labels.sync_labels(self.repo, SNAP), dict(changed={}, warnings=[]))
        self.assertEqual(self.writes, [])

    def test_read_failure_or_intervening_change_never_replaces_labels(self):
        for value in (None, {}, {"id": 42, "status": "merged"}, {"id": 42, "status": "merged", "labels": [{}]}):
            with patch.object(labels, "request", return_value=value) as request, self.assertRaises(ValueError):
                labels.set_label(42, labels.PENDING)
            self.assertEqual(request.call_count, 1)
        with patch.object(labels, "read_labels", side_effect=[{"original"}, {"original", "new"}]), self.assertRaises(
            ValueError
        ):
            labels.set_label(42, labels.PENDING)
        self.assertEqual(self.writes, [])

    def test_failed_write_verified_and_retried_without_blocking_others(self):
        def ignore_one(path, data=None, method=None):
            if method == "PUT" and "/42/" in path:
                return
            return self.request(path, data, method)

        with patch.object(labels, "request", side_effect=ignore_one):
            result = labels.sync_labels(self.repo, SNAP)
        self.assertIn("42", result["warnings"][0])
        self.assertEqual(result["changed"], {"43": labels.PENDING})
        self.assertEqual(labels.sync_labels(self.repo, SNAP)["changed"], {"42": labels.PENDING})

    def test_only_live_unfocused_discovery_reconciles(self):
        for profile, source, enabled, expected in (
            ("live", None, "yes", 1),
            ("live", 42, "yes", 0),
            ("shadow", None, "yes", 0),
            ("example", None, "yes", 0),
            ("live", None, "no", 0),
        ):
            with self.subTest(
                profile=profile, source=source, enabled=enabled
            ), tempfile.TemporaryDirectory() as work, patch.dict(os.environ, SYNC_ALLOW_PUBLISH=enabled), patch.object(
                ci_step, "sync_labels", return_value={}
            ) as sync:
                ci_step.run_job(
                    "discover", profile, ExampleRepository(), ExampleAgent(), SNAP, {}, Path(work), source_pr=source
                )
                self.assertEqual(sync.call_count, expected)
