import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from yt.docs.ai.tools.yql_sync_v2.agent import Eliza, WRITER_DIR, digest
from yt.docs.ai.tools.yql_sync_v2.ci_step import run_job
from yt.docs.ai.tools.yql_sync_v2.discover import CHECKPOINT, SOURCE
from yt.docs.ai.tools.yql_sync_v2.example import PAGE, SNAP, ExampleAgent, ExampleRepository
from yt.docs.ai.tools.yql_sync_v2.grouping import feature_key
from yt.docs.ai.tools.yql_sync_v2.pipeline import STAGES, SYNC_RULES, run_stage
from yt.docs.ai.tools.yql_sync_v2.repository import EN, TARGET
from yt.docs.ai.tools.yql_sync_v2.summary import write_summary
from yt.docs.ai.tools.yql_sync_v2.writer import REFERENCES, apply_prose, passages


class Articles(ExampleRepository):
    def __init__(self):
        super().__init__()
        self.entries = {}
        self.rows = [
            dict(self.rows[0], commit=str(n) * 40, revision=n, attributes={"pr.id": str(n)}, date="2026-09-10")
            for n in range(3, 8)
        ]
        for row, name, feature in zip(
            self.rows, ("a", "b", "a", "c", "d"), ("One", "Other", "Decimal", "Decimal", "Separate"), strict=True
        ):
            self.entries[row["commit"]] = (SOURCE + "/" + name + ".md", feature)

    def arc(self, *cmd):
        if cmd[0] == "diff":
            path, feature = self.entries[cmd[cmd.index("--") - 1]]
            if "--name-only" in cmd:
                return (path + "\n").encode()
            return f"@@ -0,0 +1 @@\n+Опишите `{feature}`.\n".encode()
        return super().arc(*cmd)


class TopicAgent(ExampleAgent):
    def __init__(self, collide=False):
        super().__init__()
        self.collide = collide
        self.edited = []
        self.checked = []

    def __call__(self, stage, key, payload, identity):
        if stage == "edit":
            self.edited.append([c["pr_id"] for c in payload["claims"]])
            files, outcomes = {}, []
            for item in payload["changes"]:
                original = item["hunks"][0]["target"]
                path = TARGET + "/joint.md" if self.collide else original
                en = EN + path[len(TARGET) :]
                for name, text in [(path, "Была добавлена функция."), (en, "Use the function.")]:
                    files[name] = dict(path=name, after=text, before_sha256=None)
                outcomes.append(
                    dict(
                        id=item["commit"] + ":1",
                        action="edited",
                        path=path,
                        audience="public",
                        paths=[path, en],
                        reason="Уточнили описание",
                    )
                )
            return (
                dict(
                    files=list(files.values()),
                    outcomes=outcomes,
                    pr_title="Описание функции",
                    pr_summary="Обновили пример.",
                ),
                [],
            )
        answer, usage = super().__call__(stage, key, payload, identity)
        if stage == "analyze":
            if "Decimal" in payload["hunks"][0]["diff"]:
                answer["claims"][0]["feature"] = "Decimal"
        if stage == "writer" and key.startswith(TARGET + "/"):
            answer.update(
                replacements=[dict(id="p1", before="Была добавлена функция.", after="Используйте функцию.")],
                summary="Начали с действия читателя.",
            )
        if stage == "verify":
            self.checked.append(([c["pr_id"] for c in payload["claims"]], payload["draft"]["diff"]))
        return answer, usage


class TopicTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        self.repo = Articles()
        self.model = TopicAgent()

    def flow(self, **kw):
        state = {}
        for stage in STAGES:
            state = run_stage(stage, state, self.repo, self.model, self.work, SNAP, **kw)
        return state

    def test_interleaved_articles_and_one_feature_across_pages(self):
        state = self.flow(date_from="2026-09-10")
        self.assertEqual(self.model.edited, [["3", "5", "6"], ["4"], ["7"]])
        self.assertEqual([x[0] for x in self.model.checked], self.model.edited)
        for _, diff in self.model.checked:
            self.assertIn("Используйте функцию.", diff)
            self.assertNotIn("Была добавлена", diff)
        self.assertEqual([c["id"] for c in state["claims"]], [r["id"] for r in state["draft"]["outcomes"]])
        self.assertEqual(state["proposal"]["status"], "ready")
        self.assertEqual(state["proposal"]["files"][-1]["after"], "7" * 40 + ";" + SOURCE + "\n")
        self.assertEqual(len(state["proposal"]["files"]), 9)
        self.assertEqual(state["editing"]["files_hash"], digest(state["draft"]["files"]))
        self.assertEqual(len(state["editing"]["pages"]), 8)
        self.assertEqual(self.model.calls.count("summarize"), 1)
        self.assertEqual(state["proposal"]["title"], "[YQL → YT] Функции YQL")

    def test_overlapping_destination_causes_joint_reedit(self):
        self.model.collide = True
        state = self.flow(date_to="2026-09-10")
        self.assertEqual(self.model.edited[-1], ["3", "4", "5", "6", "7"])
        self.assertEqual(len(self.model.checked), 1)
        self.assertEqual(len(state["draft"]["files"]), 2)

    def test_explicit_interval_after_gap_is_read_only(self):
        self.repo.rows[0]["date"] = "2026-09-09"
        state = self.flow(date_from="2026-09-10")
        self.assertEqual(state["proposal"]["status"], "research_only")
        self.assertNotIn(CHECKPOINT, [p["path"] for p in state["proposal"]["files"]])
        self.assertNotIn("PR 3]", state["proposal"]["description"])

    def test_feature_must_appear_in_modified_lines(self):
        parts = [{"diff": " `Unchanged`\n+`Decimal`, `YQL` и `WithTime`."}]
        for term in ("Unchanged", "Missing", "YQL", "With", None, ["Decimal"]):
            self.assertIsNone(feature_key(dict(feature=term), parts))
        self.assertEqual(feature_key(dict(feature="Decimal"), parts), "decimal")

    def test_ci_rejects_period_change_between_jobs(self):
        job = run_job("discover", "example", self.repo, self.model, SNAP, {}, self.work, date_from="2026-09-10")
        with self.assertRaisesRegex(ValueError, "Конфигурация"):
            run_job("analyze", "example", self.repo, self.model, SNAP, job, self.work, date_from="2026-09-09")

    def test_no_comments_or_creation_for_noncontiguous_interval(self):
        from yt.docs.ai.tools.yql_sync_v2 import ci_step, discussion

        backend = Eliza(self.repo)
        prev = dict(
            profile="live",
            stage="verify",
            revision=SNAP,
            config=dict(date_from="2026-09-10", date_to="", source_pr=None, backend=backend.model),
        )
        state = dict(batch=dict(contiguous=False), proposal=dict(status="needs_review", questions=[{}]))
        with patch.object(ci_step, "run_stage", return_value=state), patch.object(
            discussion, "publish_questions"
        ) as comments, patch.object(ci_step, "publish_pr") as publish:
            run_job("publish", "live", self.repo, backend, SNAP, prev, self.work, publish=True, date_from="2026-09-10")
            comments.assert_not_called()
            publish.assert_not_called()

    def test_more_than_five_pr_links_do_not_truncate_summary(self):
        items = [dict(pr_id=str(i), title="Example") for i in range(9)]
        event = dict(status="passed")
        with patch("builtins.print"):
            write_summary(self.work, "discover", event, dict(batch=dict(items=items, contiguous=True)))
        self.assertIn("PR 8", (self.work / "summary.txt").read_text())
        self.assertEqual(len((self.work / "badges.jsonl").read_text().splitlines()), 6)

    def test_analysis_shows_short_phrases_and_keeps_all_claims(self):
        state = self.flow(date_from="2026-09-10")
        for claim in state["claims"]:
            claim["short"] = "Изменился тип результата."
        with patch("builtins.print"):
            write_summary(self.work, "analyze", dict(status="passed"), state)
        text = (self.work / "summary.txt").read_text()
        self.assertEqual(text.count("Изменился тип результата."), 5)
        self.assertNotIn("Feature X", text)
        self.assertEqual(state["claims"][0]["claim"], "Feature X")

    def test_writer_cannot_approve_a_modified_draft(self):
        state = {}
        for stage in STAGES[: STAGES.index("writer")]:
            state = run_stage(stage, state, self.repo, self.model, self.work, SNAP)
        state["draft"]["files"][0]["after"] += "Вне черновика."
        with self.assertRaisesRegex(ValueError, "Черновик изменился"):
            run_stage("writer", state, self.repo, self.model, self.work, SNAP)

    def test_empty_day_has_no_model_calls_and_no_import(self):
        state = self.flow(date_from="2026-09-09")
        self.assertEqual(state["proposal"]["status"], "empty")
        self.assertEqual(self.model.calls, [])
        self.assertEqual(self.model.edited, [])


class WriterTest(unittest.TestCase):
    def setUp(self):
        self.file = dict(
            path=PAGE,
            before="Оговорка YT.\n",
            after="Оговорка YT.\nПример для `List` из 42 строк [здесь](page.md).\n```yql\nSELECT 42;\n```\n",
        )

    def test_only_new_prose_is_editable(self):
        parts = passages(self.file)
        self.assertEqual(len(parts), 1)
        self.assertNotIn("SELECT", parts[0]["text"])
        self.assertNotIn("Оговорка", parts[0]["text"])
        for old, new in (
            ("Оговорка", "Условие"),
            ("SELECT 42", "SELECT 12"),
            ("42", "10"),
            ("`List`", "`Foo`"),
            ("page.md", "url.md"),
            ("Пример", "Пример {{internal}}"),
            ("Пример", "```bash"),
        ):
            with self.subTest(old=old), self.assertRaises(ValueError):
                apply_prose(
                    self.file, parts, dict(summary="Проверка.", replacements=[dict(id="p1", before=old, after=new)])
                )

    def test_deleted_page_toc_and_code_only_skip_model(self):
        for file in (
            dict(self.file, after=None),
            dict(self.file, path=TARGET + "/toc.yaml"),
            dict(self.file, after="```yql\nSELECT 1;\n```\n"),
            dict(self.file, after="---\ntitle: x\n---\n"),
        ):
            self.assertEqual(passages(file), [])

    def test_read_article_guide_on_snapshot_before_accepting_text(self):
        repo = ExampleRepository()
        guide = WRITER_DIR + "/references/article-types/guides.md"
        repo.data[guide] = "Как писать руководство"
        answers = [
            dict(summary="Пропущен обязательный шаг", replacements=[]),
            dict(tool=dict(op="article_guide", name="../../other")),
            dict(tool=dict(op="article_guide", name="guides")),
            dict(summary="Проверено", replacements=[]),
        ]
        replies = [dict(choices=[dict(message=dict(content=json.dumps(r)))]) for r in answers]
        model = Eliza(repo)
        with patch.dict(os.environ, ELIZA_TOKEN="fake"), patch.object(
            model, "request", side_effect=replies
        ), patch.object(repo, "read", wraps=repo.read) as read:
            answer, _ = model("writer", PAGE, {}, dict(snapshot=SNAP, target_revision="1" * 40))
            self.assertEqual(answer["summary"], "Проверено")
            read.assert_called_once_with(SNAP, guide)

    def test_writer_gets_pinned_skill_and_current_draft_on_retry(self):
        class Retry(ExampleAgent):
            def __call__(model, stage, key, payload, identity):
                answer, usage = super().__call__(stage, key, payload, identity)
                if stage == "writer":
                    self.assertEqual(set(payload["skill"]), set(REFERENCES))
                    self.assertIn(SYNC_RULES, payload["rules"])
                    self.assertEqual(payload["page"], identity["reviewed_pages"][key])
                    self.assertTrue(payload["facts"])
                    if key == PAGE:
                        answer["replacements"] = [
                            dict(id="p1", before="Добавлена возможность X.", after="Используйте X.")
                        ]
                if stage == "verify":
                    self.assertIn("Используйте X.", payload["draft"]["diff"])
                    if model.calls.count("verify") == 1:
                        answer.update(verdict="reject", issues=["Поясните пример ещё раз."])
                return answer, usage

        repo, model, state = ExampleRepository(), Retry(), {}
        with tempfile.TemporaryDirectory() as work:
            for stage in STAGES:
                state = run_stage(stage, state, repo, model, Path(work), SNAP)
        self.assertEqual(len(state["verification"]["history"]), 1)
        self.assertIn("Используйте X.", state["proposal"]["patch"])
        self.assertEqual(state["editing"]["revision"], SNAP)
        self.assertEqual(state["editing"]["files_hash"], digest(state["draft"]["files"]))

    def test_summary_does_not_expose_secrets_on_failure(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, ELIZA_TOKEN="secret-test"), patch(
            "builtins.print"
        ):
            write_summary(Path(root), "writer", dict(status="failed", error="Ошибка secret-test OAuth abc"), {})
            for name in ("badges.jsonl", "summary.txt"):
                text = (Path(root) / name).read_text()
                self.assertNotIn("abc", text)
                self.assertNotIn("secret-test", text)
