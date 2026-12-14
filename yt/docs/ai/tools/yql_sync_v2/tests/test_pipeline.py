import copy
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from yt.docs.ai.tools.yql_sync_v2 import discussion
from yt.docs.ai.tools.yql_sync_v2.agent import Eliza, encoded, read_tool
from yt.docs.ai.tools.yql_sync_v2.discover import CHECKPOINT, SOURCE
from yt.docs.ai.tools.yql_sync_v2.pipeline import STAGES, SYNC_RULES, analyze, model_sources, pr_description, run_stage
from yt.docs.ai.tools.yql_sync_v2.repository import Repository

from yt.docs.ai.tools.yql_sync_v2.example import (
    BASE,
    SNAP,
    PARENT,
    CHANGE,
    SOURCE_PAGE,
    PAGE,
    ExampleRepository,
    ExampleAgent,
)


class RejectAnalysis(ExampleAgent):
    def __init__(self, pr, failures=2, code=400):
        super().__init__()
        self.pr, self.failures, self.code = pr, failures, code
        self.requests = []

    def __call__(self, stage, key, payload, identity):
        if stage == "analyze" and payload["pr"] == self.pr:
            self.requests.append(payload)
            if len(self.requests) <= self.failures:
                raise HTTPError("fixture", self.code, "rejected", {}, None)
        return super().__call__(stage, key, payload, identity)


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

    def test_seven_stages_preserve_local_content_and_prepare_review(self):
        state = self.run_to()
        pr = state["proposal"]
        self.assertEqual(pr["status"], "ready")
        self.assertIn("Локальная оговорка YT.", pr["files"][0]["after"])
        self.assertEqual(pr["files"][-1]["after"], CHANGE + ";" + SOURCE + "\n")
        self.assertIn("review/42", pr["description"])
        self.assertTrue(pr["description"].startswith(state["draft"]["pr_summary"]))
        self.assertNotIn("Сохранили оговорку YT", pr["description"])
        self.assertIn("Сохранили оговорку YT", pr["report"])
        self.assertEqual(self.agent.calls, ["analyze", "research", "edit", "writer", "writer", "verify"])
        self.assertEqual(self.run_to(), state)
        self.assertEqual(len(self.agent.calls), 6)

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

    def test_exact_repetition_keeps_raw_diff_without_sending_copies_to_model(self):
        state = self.run_to("discover")
        items = state["batch"]["items"]
        hunk = items[0]["hunks"][0]
        text = "## Условия\n" + "Доступно с версии 2.\n" * 4800
        hunk["diff"] = "-" + text
        original = self.repo.optional

        def optional(revision, path):
            if path == hunk["path"]:
                return text * 2 if revision == PARENT else text
            return original(revision, path)

        self.repo.optional = optional
        claims = analyze(self.repo, state, self.agent)
        self.assertEqual(self.agent.calls, [])
        self.assertEqual(claims[0]["kind"], "editorial")
        self.assertEqual(claims[0]["hunks"], [hunk["id"]])
        self.assertEqual(hunk["repetition"]["copies_before"], 2)
        self.assertEqual(hunk["repetition"]["lines_per_copy"], 4801)
        self.assertNotIn(text, str(model_sources(items)))
        self.assertEqual(hunk["diff"], "-" + text)

    def test_near_duplicate_with_changed_version_still_requires_research(self):
        state = self.run_to("discover")
        item = state["batch"]["items"][0]
        hunk = item["hunks"][0]
        text = "Доступно с версии 2.\n"
        hunk["diff"] = "-Доступно с версии 3.\n"
        original = self.repo.optional

        def optional(revision, path):
            if path == hunk["path"]:
                return text + text.replace("2", "3") if revision == PARENT else text
            return original(revision, path)

        self.repo.optional = optional
        result = self.run_to("analyze", state, "analyze")
        self.assertEqual(self.agent.calls, ["analyze"])
        self.assertNotIn("repetition", hunk)
        self.assertEqual(result["claims"][0]["kind"], "product")

    def test_analysis_retries_with_same_diff_and_smaller_context(self):
        self.agent = RejectAnalysis("42", 1, 413)
        self.repo.data[SOURCE_PAGE] = "# Heading\n" + "tail\n" * 10000
        state = self.run_to()
        first, retry = self.agent.requests
        self.assertIn("Heading", first["pages"][SOURCE_PAGE]["after"]["outline"])
        self.assertLess(len(encoded(first)), 16000)
        self.assertLess(len(encoded(retry)), len(encoded(first)))
        self.assertEqual(first["hunks"], retry["hunks"])
        self.assertEqual(first["source_versions"], retry["source_versions"])
        self.assertEqual(state["proposal"]["status"], "ready")
        attempts = [json.loads(p.read_bytes()) for p in (self.work / "attempts").glob("*.json")]
        self.assertCountEqual([a["status"] for a in attempts if a["stage"] == "analyze"], ["passed", "failed"])

    def test_model_reads_original_versions_and_target_on_demand(self):
        state = self.run_to("discover")
        self.agent = Eliza(self.repo)
        responses = [
            dict(tool=dict(op="read", path=SOURCE_PAGE, version="source_before")),
            dict(tool=dict(op="find", path=SOURCE_PAGE, version="source_after", text="Источник")),
            dict(tool=dict(op="read", path=PAGE)),
            dict(claims=[dict(hunks=["part-1"], kind="product", claim="Feature X")]),
        ]
        replies = [dict(choices=[dict(message=dict(content=json.dumps(r)))]) for r in responses]
        with patch.dict(os.environ, ELIZA_TOKEN="fixture"), patch.object(
            self.agent, "request", side_effect=replies
        ), patch.object(self.repo, "read", wraps=self.repo.read) as reads:
            self.run_to("analyze", state, "analyze")
            self.assertEqual(
                [c.args for c in reads.call_args_list],
                [(SNAP, SYNC_RULES), (PARENT, SOURCE_PAGE), (CHANGE, SOURCE_PAGE), (SNAP, PAGE)],
            )
        for path, version in ((PAGE, "source_before"), ("yql/module/a.cpp", "source_after"), (SOURCE_PAGE, BASE)):
            with self.assertRaises(ValueError):
                read_tool(
                    self.repo,
                    SNAP,
                    BASE,
                    dict(op="read", path=path, version=version),
                    source_versions={"source_before": PARENT, "source_after": CHANGE},
                )

    def test_failed_analysis_keeps_only_verified_prefix_and_one_question(self):
        for n in (4, 5):
            self.repo.rows.append(
                dict(self.repo.rows[0], commit=str(n) * 40, revision=n, attributes={"pr.id": str(39 + n)})
            )
        self.agent = RejectAnalysis("43")
        state = self.run_to()
        batch, pr = state["batch"], state["proposal"]
        self.assertEqual(len(self.agent.requests), 2)
        self.assertEqual(batch["remaining_source_changes"], 2)
        self.assertEqual([i["pr_id"] for i in batch["deferred"]["items"]], ["43", "44"])
        self.assertEqual(batch["deferred"]["analyzed_claims"][0]["pr_id"], "44")
        self.assertEqual([c["pr_id"] for c in state["claims"]], ["42"])
        self.assertEqual(pr["status"], "ready")
        self.assertIn("verify", self.agent.calls)
        self.assertEqual(pr["files"][-1]["after"], CHANGE + ";" + SOURCE + "\n")
        self.assertNotIn("review/43", pr["description"])
        (question,) = pr["questions"]
        self.assertEqual(question["pr"], "43")
        self.assertIn("остаётся в очереди", question["text"])
        existing = dict(user=dict(login=discussion.ROBOT), content=question["text"])
        with patch.object(discussion, "comments", return_value=[existing]), patch.object(
            discussion, "request"
        ) as post:
            self.assertEqual(discussion.publish_questions(state), [])
            post.assert_not_called()

    def test_first_failure_does_not_create_import(self):
        self.agent = RejectAnalysis("42")
        state = self.run_to()
        self.assertEqual(state["proposal"]["status"], "needs_review")
        self.assertFalse(state["proposal"]["files"])
        self.assertEqual(state["batch"]["remaining_source_changes"], 1)
        self.assertEqual(state["proposal"]["questions"][0]["pr"], "42")
        self.assertEqual(self.agent.calls, [])

    def test_access_error_is_not_treated_as_source_problem(self):
        self.agent = RejectAnalysis("42", code=403)
        with self.assertRaises(HTTPError):
            self.run_to()
        self.assertEqual(len(self.agent.requests), 1)

    def test_stand_link_change_alone_needs_no_code_proof(self):
        state = self.run_to("discover")
        hunk = state["batch"]["items"][0]["hunks"][0]
        url = "https://yql.yandex-team.ru/Operations/"
        hunk["diff"] = f"-Можно открыть [пример]({url}old).\n+Можно открыть [пример]({url}new).\n"
        result = self.run_to(state=state, first="analyze")
        self.assertEqual(self.agent.calls, ["verify"])
        self.assertEqual(result["claims"][0]["kind"], "stand_link")
        self.assertEqual(result["draft"]["files"], [])
        self.assertIn("Ссылки на стенд YQL", result["proposal"]["report"])
        self.assertEqual(result["proposal"]["status"], "ready")

    def test_same_line_keeps_instruction_and_skips_stand_url(self):
        state = self.run_to("discover")
        hunk = state["batch"]["items"][0]["hunks"][0]
        url = "https://yql.yandex-team.ru/Operations/"
        hunk["diff"] = f"-Нужно выбрать хост. [Пример]({url}old)\n+Можно указать хост. [Пример]({url}new)\n"
        result = self.run_to("research", state, "analyze")
        self.assertEqual(self.agent.calls, ["analyze", "research"])
        self.assertEqual([r["kind"] for r in result["claims"]], ["stand_link", "product"])
        self.assertEqual([r["public"]["decision"] for r in result["decisions"]], ["skip", "transfer"])
        self.assertIn(url + "new", hunk["diff"])

    def test_rules_reach_every_agent(self):
        seen = {}
        backend = self.agent

        def capture(stage, key, payload, identity):
            seen[stage] = payload.get("sync_rules", payload.get("rules", {}).get(SYNC_RULES))
            return backend(stage, key, payload, identity)

        capture.model = backend.model
        self.agent = capture
        self.repo.data[SYNC_RULES] = "Правило с закреплённой ревизии"
        self.run_to()
        self.assertEqual(
            seen, dict.fromkeys(("analyze", "research", "edit", "writer", "verify"), self.repo.data[SYNC_RULES])
        )

    def test_failed_proof_keeps_verified_prefix(self):
        for n in (4, 5):
            self.repo.rows.append(
                dict(self.repo.rows[0], commit=str(n) * 40, revision=n, attributes={"pr.id": str(39 + n)})
            )
        backend = self.agent
        failures = []

        def fail_second(stage, key, payload, identity):
            if stage == "research" and key.startswith("4" * 40):
                failures.append(key)
                error = ValueError("Нет подтверждения из кода")
                error.usage = [{"total_tokens": 25}]
                raise error
            return backend(stage, key, payload, identity)

        fail_second.model = backend.model
        self.agent = fail_second
        result = self.run_to()
        self.assertEqual(len(failures), 2)
        self.assertEqual(result["proposal"]["status"], "ready")
        self.assertEqual(result["proposal"]["files"][-1]["after"], CHANGE + ";" + SOURCE + "\n")
        self.assertEqual([q["pr"] for q in result["proposal"]["questions"]], ["43"])
        self.assertIn("verify", backend.calls)
        tail = result["batch"]["deferred"]
        self.assertEqual([i["pr_id"] for i in tail["items"]], ["43", "44"])
        self.assertIn("research_error", tail["decisions"][0])
        self.assertEqual(tail["decisions"][1]["public"]["decision"], "transfer")

    def test_only_confirmed_editorial_change_can_leave_research(self):
        state = self.run_to("analyze")
        backend = self.agent

        def request_review(stage, key, payload, identity):
            if stage == "research" and "feedback" not in payload:
                return {"reclassify": "Исправлена опечатка", "quotes": ["цвет"]}, []
            if stage == "reclassify":
                return {"kind": "editorial", "reason": "Изменено написание слова"}, []
            return backend(stage, key, payload, identity)

        request_review.model = backend.model
        self.agent = request_review
        hunk = state["batch"]["items"][0]["hunks"][0]
        hunk["diff"] = "-цввет\n+цвет"
        fixed = self.run_to("research", copy.deepcopy(state), "research")
        self.assertEqual(fixed["decisions"][0]["public"]["decision"], "adapt")
        self.assertEqual(fixed["claims"][0]["kind"], "editorial")
        hunk["diff"] = "-Нужно выбрать цвет, допустим только красный.\n+Выберите цвет."
        guarded = self.run_to("research", state, "research")
        self.assertEqual(guarded["decisions"][0]["public"]["decision"], "transfer")
        self.assertTrue(guarded["decisions"][0]["public"]["evidence"])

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
