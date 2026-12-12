import copy
import tempfile
import unittest
from pathlib import Path

from yt.docs.ai.tools.yql_sync_v2.discover import CHECKPOINT, SOURCE
from yt.docs.ai.tools.yql_sync_v2.pipeline import STAGES, pr_description, run_stage
from yt.docs.ai.tools.yql_sync_v2.repository import Repository

from yt.docs.ai.tools.yql_sync_v2.example import BASE, SNAP, PARENT, CHANGE, ExampleRepository, ExampleAgent


class FlowTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)
        self.repo, self.agent = ExampleRepository(), ExampleAgent()

    def run_to(self, last="publish", state=None, first="discover", source_pr=None):
        state = state or {}
        for stage in STAGES[STAGES.index(first) : STAGES.index(last) + 1]:
            state = run_stage(stage, state, self.repo, self.agent, self.work, SNAP, 3, source_pr)
        return state

    def test_six_stages_preserve_local_content_and_prepare_review(self):
        state = self.run_to()
        pr = state["proposal"]
        self.assertEqual(pr["status"], "ready")
        self.assertIn("Локальная оговорка YT.", pr["files"][0]["after"])
        self.assertEqual(pr["files"][-1]["after"], CHANGE + ";" + SOURCE + "\n")
        self.assertIn("review/42", pr["description"])
        self.assertTrue(pr["description"].startswith(state["draft"]["pr_summary"]))
        self.assertNotIn("Сохранили оговорку YT", pr["description"])
        self.assertIn("Сохранили оговорку YT", pr["report"])
        self.assertEqual(self.agent.calls, ["analyze", "research", "edit", "verify"])
        self.assertEqual(self.run_to(), state)
        self.assertEqual(len(self.agent.calls), 4)

    def test_summary_lists_distinct_sources_even_without_article_changes(self):
        items = [{"pr_id": x, "commit": CHANGE} for x in (42, 42, 43, None)]
        text = pr_description(items, {"files": [], "pr_summary": "Не публиковать"})
        self.assertNotIn("Не публиковать", text)
        self.assertEqual(text.count("https://a.yandex-team.ru/review/42"), 1)
        self.assertIn("https://a.yandex-team.ru/review/43", text)
        self.assertIn(CHANGE[:12], text)
        self.assertNotIn("review/None", text)

    def test_cannot_swap_summary_after_review(self):
        state = self.run_to("verify")
        state["draft"]["pr_summary"] = "Другой текст."
        with self.assertRaisesRegex(ValueError, "Вход проверки изменился"):
            self.run_to(state=state, first="publish")

    def test_empty_interval_calls_no_model(self):
        self.repo.rows = []
        self.assertEqual(self.run_to()["proposal"]["status"], "empty")
        self.assertEqual(self.agent.calls, [])

    def test_incomplete_diff_coverage(self):
        self.agent.bad = "coverage"
        with self.assertRaises(ValueError):
            self.run_to()

    def test_invalid_evidence(self):
        self.agent.bad = "quote"
        with self.assertRaisesRegex(ValueError, "цитата"):
            self.run_to()

    def test_unknown_applicability_blocks_draft(self):
        self.agent.bad = "manual"
        pr = self.run_to()["proposal"]
        self.assertEqual(pr["status"], "needs_review")
        self.assertFalse(pr["files"])
        self.assertIn("С какой версии", pr["description"])
        self.assertNotIn("edit", self.agent.calls)

    def test_service_file_rejected(self):
        self.agent.bad = "metadata"
        with self.assertRaisesRegex(ValueError, "путь"):
            self.run_to()

    def test_failed_review_and_retry(self):
        self.agent.bad = "reject"
        with self.assertRaisesRegex(ValueError, "отклонила"):
            self.run_to()
        self.agent.bad = None
        self.assertEqual(self.run_to()["proposal"]["status"], "ready")
        self.assertEqual(self.agent.calls.count("verify"), 4)
        self.assertEqual(self.agent.calls.count("edit"), 3)

    def test_patch_changed_after_review(self):
        state = self.run_to("verify")
        state["draft"]["files"][0]["after"] += "Другая строка"
        with self.assertRaisesRegex(ValueError, "изменился"):
            self.run_to(first="publish", state=state)

    def test_parent_changed_before_publication(self):
        state = self.run_to("verify")
        self.repo.open_stack = [{"id": 42, "head": "f" * 40}]
        with self.assertRaisesRegex(ValueError, "Стек изменился"):
            self.run_to(first="publish", state=state)

    def test_conflict_in_open_yt_import_takes_priority_over_new_source_prs(self):
        self.repo.open_stack = [{"id": 7, "head": PARENT, "base": SNAP, "start": BASE}]
        self.repo.stack_conflicts = lambda revision, target: ["yt/docs/ru/yql/x.md"]
        batch = self.run_to("discover")["batch"]
        self.assertEqual(batch["repair"]["id"], 7)
        self.assertEqual(batch["parent_conflicts"], ["yt/docs/ru/yql/x.md"])
        self.assertEqual(batch["items"], [])

    def test_focused_run_cannot_jump_over_unreviewed_commit(self):
        early = copy.deepcopy(self.repo.rows[0])
        early.update(commit="4" * 40, revision=2, attributes={"pr.id": "41"})
        self.repo.rows.append(early)
        state = self.run_to(source_pr=42)
        self.assertEqual(state["proposal"]["status"], "research_only")
        self.assertNotIn(CHECKPOINT, [f["path"] for f in state["proposal"]["files"]])


class StackTest(unittest.TestCase):
    def stack(self, records):
        repo = Repository.__new__(Repository)
        repo.imports = lambda: records
        repo.ancestor = lambda a, b: True
        repo.cursor = lambda rev: {SNAP: BASE, PARENT: BASE, "a" * 40: CHANGE, "b" * 40: "4" * 40}[rev]
        return repo.stack(SNAP)

    def entry(self, id, base, head, end, extra=""):
        return dict(
            id=id,
            from_id=head,
            description=f"YQL_DOC_SYNC_VALIDATION_BASE: {base}\n" f"YQL_DOC_SYNC_SOURCE_REVISION: {end}\n" + extra,
        )

    def test_parent_conflict_blocks_proposal(self):
        repo = Repository.__new__(Repository)
        repo.arc = lambda *args: b"+++ yt/docs/ru/yql/x.md\t(abc)\n+<<<<<<< local\n+text\n+=======\n"
        self.assertEqual(repo.stack_conflicts(BASE, SNAP), ["yt/docs/ru/yql/x.md"])

    def test_stack_order_independent_of_pr_list(self):
        first = self.entry(7, PARENT, "a" * 40, CHANGE)
        second = self.entry(
            9, "a" * 40, "b" * 40, "4" * 40, "YQL_DOC_SYNC_PARENT_ID: 7\nYQL_DOC_SYNC_PARENT_HEAD: " + "a" * 40
        )
        self.assertEqual([x["id"] for x in self.stack([second, first])[1]], [7, 9])

    def test_competing_open_imports(self):
        first = self.entry(7, PARENT, "a" * 40, CHANGE)
        with self.assertRaisesRegex(ValueError, "цепочку"):
            self.stack([first, dict(first, id=9)])
