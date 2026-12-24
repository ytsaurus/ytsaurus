import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from yt.docs.ai.tools.yql_sync_v2 import discussion
from yt.docs.ai.tools.yql_sync_v2.agent import digest
from yt.docs.ai.tools.yql_sync_v2.ci_step import build_candidate, require_built
from yt.docs.ai.tools.yql_sync_v2.doc_checks import (
    ReviewFormatError,
    changes_to_review,
    check_markup,
    check_preservation,
)
from yt.docs.ai.tools.yql_sync_v2.example import BASE, CHANGE, EN_PAGE, PAGE, SNAP, ExampleAgent, ExampleRepository
from yt.docs.ai.tools.yql_sync_v2.pipeline import STAGES, run_stage
from yt.docs.ai.tools.yql_sync_v2.repository import editable


class QualityTest(unittest.TestCase):
    def test_stand_urls_cannot_be_added_or_replaced_in_any_audience(self):
        from yt.docs.ai.tools.yql_sync_v2.repository import INTERNAL

        old = "[Пример](https://yql.yandex-team.ru/Operations/old)"
        for path in (PAGE, EN_PAGE, INTERNAL + "/x.md", INTERNAL + "/toc.yaml"):
            for before, after in (
                ("", old),
                (old, old.replace("/old", "/new")),
                ("", "href: //YQL.yandex-team.ru/Operations/demo"),
            ):
                with self.subTest(path=path, after=after), self.assertRaisesRegex(ValueError, "стенд YQL"):
                    check_markup([dict(path=path, before=before, after=after)])
        check_markup([dict(path=PAGE, before=old, after=old + "\n\nСуществующий пример.")])
        check_markup([dict(path=PAGE, before=old, after="Пример в статье.")])

    def test_document_read_explains_why_code_is_needed(self):
        from yt.docs.ai.tools.yql_sync_v2.agent import register_read, materialize_references

        reads = {}
        observation = dict(text="10: Инструкция")
        register_read(reads, "r4", dict(op="read", path="yql/docs_yfm/main/ru/file.md"), observation)
        self.assertIn("не подтверждает", observation["context_only"])
        self.assertNotIn("read_id", observation)
        register_read(reads, "r3", dict(op="read", path="yql/cli/cli_config.py"), dict(text="111: add_argument()"))
        with self.assertRaisesRegex(ValueError, "r3.*Документация.*reclassify"):
            materialize_references(dict(evidence=[dict(read_id="r4", line=10)]), reads)
        with self.assertRaisesRegex(ValueError, "111"):
            materialize_references(dict(evidence=[dict(read_id="r3", line=10)]), reads)

    def test_editorial_claim_uses_its_own_excerpt_only_with_product_coverage(self):
        from yt.docs.ai.tools.yql_sync_v2.pipeline import needs_research

        hunk = dict(id="h", diff="-Только для A. [Справка](a.md)\n+Для A и B. [Справка](b.md)")
        row = dict(kind="editorial", claim="Исправлен адрес справки", quotes=["[Справка](b.md)"])
        self.assertFalse(needs_research(row, [hunk], {"h"}))
        self.assertTrue(needs_research(row, [hunk]))
        self.assertTrue(needs_research(dict(row, quotes=["не из diff"]), [hunk], {"h"}))
        self.assertTrue(needs_research(dict(row, quotes=["Только для A"]), [hunk], {"h"}))

    def test_pinned_declarations_and_test_results(self):
        from yt.docs.ai.tools.yql_sync_v2.agent import read_tool
        from yt.docs.ai.tools.yql_sync_v2.pipeline import check_evidence

        repo = ExampleRepository()
        for path in (
            "yql/module/data/spec.json",
            "yql/module/ya.make",
            "yql/module/tests/canondata/result.json",
            "yql/module/tests/canondata/test_A_/extracted",
            "yql/module/tests/canondata/test_B_/results.txt",
        ):
            repo.data[path] = "sample"
            found = read_tool(repo, SNAP, BASE, dict(op="find", path=path, text="sample"))
            check_evidence(repo, SNAP, dict(path=path, **found["matches"][0]))
        for path in ("yql/module/config.json", "yql/module/notes.txt", "yql/module/tests/canondata/auth.json"):
            with self.assertRaises(ValueError):
                read_tool(repo, SNAP, BASE, dict(op="read", path=path))

    def test_only_direct_source_dependency_can_be_used_as_evidence(self):
        from yt.docs.ai.tools.yql_sync_v2.agent import materialize_references, read_tool, register_read
        from yt.docs.ai.tools.yql_sync_v2.pipeline import check_evidence
        from yt.docs.ai.tools.yql_sync_v2.publisher import proof_files

        repo = ExampleRepository()
        parent = "yql/udfs/example.cpp"
        repo.data[parent] = '#include "other/lib/rule.h"\n'
        path = "other/lib/rule.cpp"
        repo.data[path] = "return true;"
        query = dict(op="read", path=path, included_by=parent)
        observation = read_tool(repo, SNAP, BASE, query)
        reads = {}
        register_read(reads, "r2", query, observation)
        answer = dict(evidence=[dict(read_id="r2", line=1)])
        materialize_references(answer, reads)
        check_evidence(repo, SNAP, answer["evidence"][0])
        self.assertEqual(proof_files(answer["evidence"]), {path, parent})
        for bad in (
            dict(path="other/lib/different.cpp"),
            dict(included_by=None),
            dict(op="list"),
            dict(included_by=PAGE),
        ):
            with self.assertRaises(ValueError):
                read_tool(repo, SNAP, BASE, {**query, **bad})
        repo.data[parent] = ""
        with self.assertRaises(ValueError):
            check_evidence(repo, SNAP, answer["evidence"][0])

    def test_short_ids_round_trip_only_for_structured_references(self):
        from yt.docs.ai.tools.yql_sync_v2.agent import map_claim_ids

        key = CHANGE + ":1"
        data = {"claims": [{"id": key, "claim": key}], "research_again": [key], "text": "claim-1"}
        short = map_claim_ids(data, {key: "claim-1"})
        self.assertEqual(short["claims"], [dict(id="claim-1", claim=key)])
        self.assertEqual(short["research_again"], ["claim-1"])
        self.assertEqual(map_claim_ids(short, {"claim-1": key}), data)
        hunks = {"hunks": [{"id": "abc", "diff": "abc"}], "claims": [{"hunks": ["abc"]}]}
        short = map_claim_ids(hunks, {"abc": "part-1"})
        self.assertEqual(short["hunks"][0], {"id": "part-1", "diff": "abc"})
        self.assertEqual(short["claims"][0]["hunks"], ["part-1"])
        self.assertEqual(map_claim_ids(short, {"part-1": "abc"}), hunks)

    def test_optional_type_in_comment_is_not_a_second_question(self):
        def change(stage, a, payload):
            if stage == "research":
                a["public"]["decision"] = "manual"
            if stage == "question":
                a["checked"] = "Тест фиксирует тип Bool?."

        self.assertIn("Bool?", self.flow(change)["proposal"]["questions"][0]["text"])

    def test_long_change_is_preserved_in_reviewed_question(self):
        description = (
            "В рекомендации для роботов теперь разрешены только разовые запросы через сервис YQL "
            "для YT QL, QL ORM и внешних кластеров, а для регулярных production-процессов — "
            "прямое обращение к API соответствующей системы."
        )

        def change(stage, a, payload):
            if stage == "research":
                a["public"]["decision"] = "manual"
            if stage == "review_question":
                a["change"] = description

        self.assertIn(description, self.flow(change)["proposal"]["questions"][0]["text"])

    def test_only_reviewed_question_is_published(self):
        def change(stage, a, payload):
            if stage == "research":
                a["public"]["decision"] = "manual"
            if stage == "question":
                a["question"] = "Ошибка возникнет после 300 операций?"
            if stage == "review_question" and correct:
                self.assertEqual(payload["source"]["research"]["public"]["decision"], "manual")
                a["question"] = "Доступна ли функция в публичной сборке?"

        correct = False
        with self.assertRaisesRegex(ValueError, "300"):
            self.flow(change)
        correct = True
        text = self.flow(change)["proposal"]["questions"][0]["text"]
        self.assertIn("публичной сборке", text)
        self.assertNotIn("300", text)

    def test_citation_must_match_all_consecutive_lines(self):
        from yt.docs.ai.tools.yql_sync_v2.pipeline import check_evidence
        from yt.docs.ai.tools.yql_sync_v2.example import CODE

        repo = ExampleRepository()
        ev = dict(path=CODE["yql"], line=1, quote="if (supported) {\n    enable_x();\n}")
        repo.data[ev["path"]] = "// test\n" + ev["quote"]
        check_evidence(repo, SNAP, ev)
        self.assertEqual(ev["line"], 2)
        ev["quote"] = "if (supported) {\n    disable_x();\n}"
        with self.assertRaisesRegex(ValueError, "цитата"):
            check_evidence(repo, SNAP, ev)

    def test_disputed_audience_returns_to_research(self):
        stages = []

        def change(stage, a, payload):
            stages.append(stage)
            if stage == "edit" and stages.count(stage) == 1:
                a["outcomes"][0]["audience"] = "internal"
            if stage == "research" and stages.count(stage) == 2:
                self.assertIn("Internal", payload["feedback"]["issues"][0])

        self.assertEqual(self.flow(change)["proposal"]["status"], "ready")
        self.assertEqual(stages, ["analyze", "plan", "research", "edit", "research", "edit", "verify"])

    def test_repeated_disagreement_requires_review_of_preliminary_edit(self):
        def change(stage, a, payload):
            if stage == "edit" and a["outcomes"][0]["action"] == "edited":
                a["outcomes"][0]["audience"] = "internal"

        state = self.flow(change)
        self.assertEqual(len(state["proposal"]["questions"]), 1)
        self.assertEqual(state["draft"]["outcomes"][0]["action"], "proposed")

    def flow(self, change):
        class Model(ExampleAgent):
            def __call__(self, stage, key, payload, identity):
                answer, usage = super().__call__(stage, key, payload, identity)
                change(stage, answer, payload)
                return answer, usage

        repo, model, state = ExampleRepository(), Model(), {}
        with tempfile.TemporaryDirectory() as work:
            for stage in STAGES:
                state = run_stage(stage, state, repo, model, Path(work), SNAP)
        return state

    def test_one_relevant_proof_is_enough(self):
        def change(stage, a, payload):
            if stage == "research":
                for r in a.values():
                    r["evidence"] = [dict(r["evidence"][0])]
                    del r["evidence"][0]["component"]

        self.assertEqual(self.flow(change)["proposal"]["status"], "ready")

    def test_superficial_approval_cannot_hide_deletion(self):
        def change(stage, a, payload):
            if stage == "edit":
                a["files"][0]["after"] = "# Feature\nДобавлена возможность X.\n"

        with self.assertRaisesRegex(ValueError, "оценки"):
            self.flow(change)

    def test_editorial_deletion_does_not_require_product_proof(self):
        files = [dict(path=PAGE, before="Условие. Лишняя подсказка.\n", after="Условие.\n")]
        changes = changes_to_review(files)
        row = dict(id="yt-2", result="editorial", reason="Убрали повтор вводного совета.")
        answer = dict(
            local_review=[dict(id="yt-1", result="retained", reason="Условие остаётся", quote="Условие."), row]
        )
        check_preservation(changes, answer, files, self.fail)
        row.update(result="obsolete")
        with self.assertRaisesRegex(ValueError, "доказательств"):
            check_preservation(changes, answer, files, self.fail)
        row.update(result="retained", quote="Пропавший текст")
        with self.assertRaisesRegex(ValueError, "цитаты"):
            check_preservation(changes, answer, files, self.fail)

    def test_correct_import_is_not_proof_old_constraint_survived(self):
        files = [
            dict(
                path=PAGE,
                before="Доступно с версии 2. Типы должны совпадать.",
                after="Доступно с версии 2. Типы могут различаться.",
            )
        ]
        changes = changes_to_review(files)
        self.assertEqual([c["before"] for c in changes], ["Доступно с версии 2.", "Типы должны совпадать."])
        old = dict(id="yt-2", result="retained", quote="Типы могут различаться.", reason="Новая правка перенесена")
        answer = dict(
            local_review=[
                dict(id="yt-1", result="retained", quote="Доступно с версии 2.", reason="Срок сохранён"),
                old,
            ]
        )
        with self.assertRaisesRegex(ValueError, "старое условие"):
            check_preservation(changes, answer, files, self.fail)
        old.update(result="obsolete", reason="Проверка допускает разные типы", evidence=[{"line": 12}])
        seen = []
        check_preservation(changes, answer, files, seen.append)
        self.assertEqual(seen, [{"line": 12}])

    def test_list_marker_is_optional_in_quote_but_version_must_match(self):
        for path, condition in (
            (PAGE, "Диапазоны поддерживаются начиная с версии [2026.02](v.md)."),
            (EN_PAGE, "Ranges are supported starting with version [2026.02](v.md)."),
        ):
            with self.subTest(path=path):
                files = [dict(path=path, before=f"* {condition} A.", after=f"* {condition} B.")]
                changes = changes_to_review(files)
                version = dict(id="yt-1", result="retained", reason="Версия сохранена", quote=condition)
                answer = dict(local_review=[version, dict(id="yt-2", result="editorial", reason="Правка примера")])
                check_preservation(changes, answer, files, self.fail)
                version["quote"] = "* " + condition
                check_preservation(changes, answer, files, self.fail)
                version["quote"] = condition.replace("2026.02", "2026.03")
                files[0]["after"] = f"* {version['quote']} B."
                with self.assertRaisesRegex(ValueError, "старое условие"):
                    check_preservation(changes, answer, files, self.fail)

    def test_prose_cannot_replace_structured_evidence_for_either_language(self):
        files = [
            dict(path=PAGE, before="Типы должны совпадать.", after="Типы могут различаться."),
            dict(path=EN_PAGE, before="Types must match.", after="Types may differ."),
        ]
        changes = changes_to_review(files)
        rows = [dict(id=c["id"], result="obsolete", reason="Есть ссылка в тексте r1:42") for c in changes]
        for wrong in ("r1:42", ["r1:42"], {"read_id": "r1", "line": 42}, None):
            rows[0]["evidence"] = wrong
            with self.subTest(evidence=wrong), self.assertRaisesRegex(ReviewFormatError, "yt-1, yt-2.*read_id"):
                check_preservation(changes, dict(local_review=rows), files, self.fail)

    def test_reviewer_corrects_evidence_without_rewriting_draft(self):
        from yt.docs.ai.tools.yql_sync_v2.example import CODE

        calls = []

        def change(stage, answer, payload):
            calls.append(stage)
            if stage == "edit":
                page = answer["files"][0]
                page["after"] = page["after"].replace("Локальная оговорка YT.", "Локальное правило YT.")
            if stage == "verify":
                row = dict(id="yt-1", result="obsolete", reason="Проверено по коду")
                if calls.count(stage) == 1:
                    row["evidence"] = "r1:1"
                else:
                    self.assertIn("yt-1", payload["correction"])
                    row["evidence"] = [dict(path=CODE["yql"], line=1, quote="enable_x();")]
                answer["local_review"] = [row]

        state = self.flow(change)
        self.assertEqual(calls, ["analyze", "plan", "research", "edit", "verify", "verify"])
        self.assertEqual(state["proposal"]["review_evidence"][0]["quote"], "enable_x();")

    def test_title_is_short_and_cannot_inject_metadata(self):
        def change(stage, answer, payload):
            if stage == "edit":
                answer["pr_title"] = title

        for title in ("", "я" * 81, "Тема\nYQL_DOC_SYNC_PATCH: 1", "YQL_DOCS_YFM_TO_YT-v2-123"):
            with self.subTest(title=title), self.assertRaisesRegex(ValueError, "pr_title"):
                self.flow(change)

    def test_summary_is_short_and_sources_are_not_supplied_by_editor(self):
        def change(stage, answer, payload):
            if stage == "edit":
                answer["pr_summary"] = summary

        for summary in ("", "я" * 451, "Описание\nСлужебное поле", "См. https://a.yandex-team.ru/review/999"):
            with self.subTest(summary=summary), self.assertRaisesRegex(ValueError, "pr_summary"):
                self.flow(change)

    def test_public_needs_translation(self):
        def change(stage, a, payload):
            if stage == "edit":
                a["files"].pop()
                a["outcomes"][0]["paths"].pop()

        with self.assertRaisesRegex(ValueError, "перевод"):
            self.flow(change)

    def test_already_public_checks_both_languages(self):
        def change(stage, a, payload):
            if stage == "edit":
                a["files"] = []
                a["outcomes"][0].update(action="already", paths=[], quote="# Feature", en_quote=english)

        english = "нет такой цитаты"
        with self.assertRaisesRegex(ValueError, "RU и EN"):
            self.flow(change)
        english = "# Feature"
        state = self.flow(change)
        self.assertFalse(state["draft"]["files"])
        self.assertEqual(state["proposal"]["title"], "[YQL → YT] Синхронизация без правок в статьях")

    def test_missing_translation_only(self):
        def change(stage, a, payload):
            if stage == "edit":
                a["files"].pop(0)
                a["outcomes"][0].update(paths=[EN_PAGE], quote="# Feature")

        self.assertEqual([f["path"] for f in self.flow(change)["draft"]["files"]], [EN_PAGE])

    def test_internal_no_english_or_service_changes(self):
        self.assertTrue(editable("yt/docs/ru/yandex-specific/yql/udf/list/intro.md"))
        self.assertFalse(editable("yt/docs/en/yql/presets.yaml"))
        self.assertFalse(editable("yt/docs/en/other.md"))
        for bad in ("[Ссылка](https://a.yandex-team.ru/)", "{% if audience %}", "# A {#x}\n# B {#x}"):
            with self.assertRaises(ValueError):
                check_markup([dict(path=EN_PAGE, before="", after=bad)])

    def test_second_correction_is_verified(self):
        calls = []

        def change(stage, a, payload):
            if stage == "verify":
                calls.append(stage)
                if len(calls) < 3:
                    a.update(verdict="reject", issues=["Уточните результат примера."], research_again=[CHANGE + ":1"])

        self.assertEqual(len(self.flow(change)["verification"]["history"]), 2)
        self.assertEqual(len(calls), 3)

    def test_verifier_cannot_pass_a_proposal_as_confirmed(self):
        def change(stage, a, payload):
            if stage == "research":
                a["public"]["decision"] = "manual"
            elif stage == "verify":
                a["items"][0].pop("preliminary")

        with self.assertRaisesRegex(ValueError, "предварительные"):
            self.flow(change)

    def test_preliminary_edit_and_question_match(self):
        def change(stage, a, payload):
            if stage == "research":
                a["public"]["decision"] = "manual"

        state = self.flow(change)
        self.assertTrue(state["proposal"]["files"])
        (q,) = state["proposal"]["questions"]
        self.assertNotIn("manual", q["text"])
        self.assertIn("С какой версии", q["text"])
        self.assertEqual(q["claim_id"], state["claims"][0]["id"])
        self.assertTrue(state["verification"]["review"]["items"][0]["preliminary"])
        self.assertEqual(q["path"], PAGE)
        self.assertEqual(q["quote"], state["draft"]["files"][0]["after"].splitlines()[q["line"] - 1])
        with patch.object(discussion, "request") as api:
            self.assertEqual(discussion.replies(state), {})
            api.assert_not_called()

    def test_arcanum_comments_with_name_only(self):
        marker = discussion.marker([CHANGE])
        question = dict(key=CHANGE, pr=42, marker=marker, text="Вопрос " + marker)
        state = dict(batch=dict(repair=dict(id=111)), claims=[dict(path=PAGE)])
        rows = [
            dict(id=1, user=dict(name=discussion.ROBOT), content=question["text"]),
            dict(id=2, user=dict(name="reviewer"), reply_to_id=1, content="Ответ"),
            dict(id=3, user=None, reply_to_id=1, content="Без автора"),
            dict(id=4, user=dict(name=discussion.ROBOT), reply_to_id=1, content="От робота"),
            dict(id=5, user=dict(name="reviewer"), reply_to_id=1, content=None),
            dict(id=6, user=dict(name="reviewer"), reply_to_id=1, content="Черновик", is_draft=True),
        ]
        with patch.object(discussion, "request", return_value=rows) as api:
            self.assertEqual(discussion.replies(state), {PAGE: [dict(question=question["text"], answer="Ответ")]})
            self.assertIn("/111/", api.call_args.args[0])
            self.assertTrue(all(len(call.args) == 1 for call in api.call_args_list))
        self.assertEqual(discussion.author(dict(user=dict(login="reviewer", name=discussion.ROBOT))), "reviewer")

    def test_long_or_multiple_questions_cannot_be_posted(self):
        for text in ("Подробности " * 18, "Какой режим? С какой версии?", "Что выбрать при merge?"):

            def change(stage, a, payload):
                if stage == "research":
                    a["public"]["decision"] = "manual"
                if stage == "question":
                    a["question"] = text

            with self.subTest(text=text), self.assertRaises(ValueError):
                self.flow(change)

    def test_build_bound_to_files(self):
        state = self.flow(lambda *a: None)
        with self.assertRaises(ValueError):
            require_built(state)
        files = state["draft"]["files"]
        state["verification"]["build"] = dict(base=SNAP, files_hash=digest(files))
        require_built(state)
        state["proposal"]["files"][0]["after"] += "Другая строка"
        with self.assertRaises(ValueError):
            require_built(state)
        state["verification"]["build"]["base"] = BASE
        with patch.dict(os.environ, {"SYNC_STAGE": "publish"}), self.assertRaises(ValueError):
            build_candidate(ExampleRepository(), state, Path("."))

    def test_only_read_lines_can_be_cited(self):
        from yt.docs.ai.tools.yql_sync_v2.agent import register_read, materialize_references

        reads = {}
        register_read(reads, "r3", dict(op="read", path="yql/core/file.cpp"), dict(text="17: exact();\n18: more();"))
        answer = {"items": [{"public": {"evidence": [dict(read_id="r3", line=17)]}}]}
        materialize_references(answer, reads)
        self.assertEqual(answer["items"][0]["public"]["evidence"][0]["quote"], "exact();")
        with self.assertRaises(ValueError):
            materialize_references(dict(evidence=[dict(read_id="r3", line=16)]), reads)

    def test_incorrect_read_label_requires_unique_exact_quote_and_number(self):
        from yt.docs.ai.tools.yql_sync_v2.agent import register_read, materialize_references

        quote = "return CreateDefaultValue();"
        reads = {}

        def proof():
            return dict(evidence=[dict(read_id="r8", line=295, quote=quote)])

        register_read(reads, "r10", dict(op="read", path="yql/one.cpp"), dict(text="295: " + quote))
        value = proof()
        materialize_references(value, reads)
        self.assertEqual(value["evidence"][0]["path"], "yql/one.cpp")
        register_read(reads, "r11", dict(op="read", path="yql/two.cpp"), dict(text="295: " + quote))
        with self.assertRaises(ValueError):
            materialize_references(proof(), reads)

    def test_grouped_search_keeps_individual_results(self):
        from yt.docs.ai.tools.yql_sync_v2.pipeline import research
        from yt.docs.ai.tools.yql_sync_v2.agent import Calls

        claims = [dict(id=str(n), commit=CHANGE, kind="product", hunks=["abc"], claim="Fact") for n in range(2)]
        state = dict(claims=claims, batch=dict(snapshot=SNAP, items=[dict(hunks=[dict(id="abc")])]))
        state["plan"] = [dict(ids=["0", "1"], goal="Проверить функцию", component="YT", paths=[], level="medium")]
        seen = []

        def backend(stage, key, payload, identity):
            seen.append(stage)
            if stage == "research_group":
                items = []
                for c in claims:
                    row, _ = ExampleAgent()("research", key, payload, identity)
                    if c["id"] == "1":
                        row["public"]["decision"] = "manual"
                    items.append(dict(row, id=c["id"]))
                return dict(items=items), []
            return ExampleAgent()(stage, key, payload, identity)

        backend.model = "group"
        with tempfile.TemporaryDirectory() as work:
            result = research(ExampleRepository(), state, Calls(Path(work), backend, {}))
        self.assertEqual(seen, ["research_group"])
        self.assertEqual([r["public"]["decision"] for r in result], ["transfer", "manual"])
        self.assertEqual([r["id"] for r in result], ["0", "1"])

    def test_only_contiguous_prefix_can_move_cursor(self):
        from yt.docs.ai.tools.yql_sync_v2.pipeline import keep_checked_prefix

        ids = ["a", "b", "c"]
        state = dict(
            batch=dict(items=[dict(commit=c) for c in ids], total_source_changes=4),
            claims=[dict(commit=c, id=c) for c in ids],
            decisions=[
                dict(
                    id=c,
                    technical_failure=c == "b",
                    public=dict(decision="manual" if c == "b" else "transfer"),
                    internal=dict(decision="transfer"),
                )
                for c in ids
            ],
        )
        keep_checked_prefix(state)
        self.assertEqual(state["batch"]["items"], [dict(commit="a")])
        self.assertEqual([r["id"] for r in state["batch"]["deferred"]["decisions"]], ["b", "c"])
        self.assertEqual(state["batch"]["remaining_source_changes"], 3)

    def test_only_latest_unpublished_iteration_can_receive_new_issues(self):
        diff_sets = [dict(id=11, status="published"), dict(id=12, status="draft")]
        with patch.object(discussion, "request", return_value={"diff_sets": diff_sets}):
            self.assertEqual(discussion.draft_diff(77), 12)
            diff_sets[-1]["status"] = "published"
            with self.assertRaisesRegex(ValueError, "черновик"):
                discussion.draft_diff(77)

    def test_targeted_replacement_preserves_rest(self):
        def change(stage, a, payload):
            if stage == "edit":
                f = a["files"][0]
                f["after"] = None
                f["replacements"] = [dict(before="# Feature", after="# Feature X", reason="Уточнение")]
            if stage == "verify":
                a["local_review"] = [
                    dict(id="yt-1", result="retained", reason="Уточнили название", quote="# Feature X")
                ]

        state = self.flow(change)
        self.assertIn("Локальная оговорка YT.", state["draft"]["files"][0]["after"])

    def test_repair_updates_english_counterpart(self):
        from yt.docs.ai.tools.yql_sync_v2.conflicts import translation

        en = translation(
            ExampleRepository(),
            dict(target_revision=SNAP, parent_conflicts=[PAGE]),
            PAGE,
            dict(
                audience="public",
                translation=dict(replacements=[dict(before="# Feature", after="# New feature", reason="Перевод")]),
            ),
        )
        self.assertEqual(en["path"], EN_PAGE)
        self.assertIn("# New feature", en["after"])

    def test_automatic_repair_of_line_number_only_when_quote_unique(self):
        from yt.docs.ai.tools.yql_sync_v2.pipeline import check_evidence
        from yt.docs.ai.tools.yql_sync_v2.example import CODE

        repo = ExampleRepository()
        path = CODE["yql"]
        quote = "a_unique_feature();"
        proof = dict(path=path, line=1, quote=quote)
        repo.data[path] = "old();\n" + quote
        check_evidence(repo, SNAP, proof)
        self.assertEqual(proof["line"], 2)
        repo.data[path] += "\n" + quote
        proof["line"] = 1
        with self.assertRaises(ValueError):
            check_evidence(repo, SNAP, proof)

    def test_removed_requirement_cannot_be_editorial(self):
        from yt.docs.ai.tools.yql_sync_v2.pipeline import needs_research

        self.assertTrue(
            needs_research({"kind": "editorial"}, [{"diff": "- Аргументы должны совпадать.\n+ Аргументы."}])
        )
        self.assertFalse(needs_research({"kind": "editorial"}, [{"diff": "- [документ](a.md)\n+ [документ](b.md)"}]))

    def test_conflict_side_must_match_text(self):
        from yt.docs.ai.tools.yql_sync_v2.conflicts import apply_blocks, blocks

        text = "<<<<<<<\nСнято ограничение\n=======\nИсходная оговорка\n>>>>>>>\n"
        with self.assertRaisesRegex(ValueError, "отличается"):
            apply_blocks(text, blocks(text), [dict(id=1, take="right", text="Снято ограничение")])

    def test_loss_detected_even_when_reviewer_agrees_with_wrong_side(self):
        from yt.docs.ai.tools.yql_sync_v2.conflicts import apply_blocks, blocks

        text = "<<<<<<<\nНовое правило\n=======\nМестное ограничение\n>>>>>>>\n"
        after = apply_blocks(text, blocks(text), [dict(id=1, take="left")])
        files = [dict(path=PAGE, before="Местное ограничение\n", after=after)]
        with self.assertRaisesRegex(ValueError, "оценки"):
            check_preservation(changes_to_review(files), dict(verdict="accept", reason="Всё хорошо"), files, self.fail)

    def test_incomplete_review_after_edit_is_not_publishable(self):
        state = self.flow(lambda *a: None)
        state["proposal"]["files"][0]["after"] += "Другой текст"
        with self.assertRaises(ValueError):
            require_built(state)

    def test_internal_translation_cannot_escape_private_tree(self):
        def change(stage, a, payload):
            if stage == "research":
                a["public"]["decision"] = "skip"
            if stage == "edit":
                a["outcomes"][0]["audience"] = "internal"

        with self.assertRaisesRegex(ValueError, "перевод Internal"):
            self.flow(change)

    def test_report_counts_deferred_without_double_counting(self):
        from yt.docs.ai.tools.yql_sync_v2.report import summarize

        state = self.flow(lambda *a: None)
        state["batch"]["deferred"] = dict(items=[dict(commit="b", landed_at="2026-09-10")])
        state["proposal"]["questions"] = [dict(key="b", marker="same")]
        result = summarize([state, state])
        self.assertEqual(result["distinct_questions"], 1)
        self.assertEqual(result["autonomous_sources"], 1)
        self.assertEqual(result["pending_sources"], 1)

    def test_bad_reference_corrected_without_restarting_search(self):
        from yt.docs.ai.tools.yql_sync_v2.agent import Calls, Eliza
        from yt.docs.ai.tools.yql_sync_v2.example import CODE
        import json

        agent = Eliza(ExampleRepository())
        answer = [
            dict(tool=dict(op="read", path=CODE["yql"])),
            dict(evidence=[dict(read_id="r1", line=5)]),
            dict(evidence=[dict(read_id="r1", line=1)]),
        ]
        responses = [dict(choices=[dict(message=dict(content=json.dumps(r)))]) for r in answer]
        with tempfile.TemporaryDirectory() as work, patch.dict(os.environ, ELIZA_TOKEN="fixture"), patch.object(
            agent, "request", side_effect=responses
        ) as requests:
            calls = Calls(Path(work), agent, dict(snapshot=SNAP, target_revision=SNAP))
            result = calls.ask("research", "test", {}, lambda a: None)
            self.assertEqual(result["evidence"][0]["quote"], "enable_x();")
            self.assertEqual(requests.call_count, 3)
