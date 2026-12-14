import copy
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from yt.docs.ai.tools.yql_sync_v2.conflicts import blocks, apply_blocks
from yt.docs.ai.tools.yql_sync_v2.discover import CHECKPOINT
from yt.docs.ai.tools.yql_sync_v2.example import BASE, CHANGE, PAGE, PARENT, SNAP, ExampleRepository
from yt.docs.ai.tools.yql_sync_v2.pipeline import STAGES, run_stage
from yt.docs.ai.tools.yql_sync_v2.publisher import publish_repair
from yt.docs.ai.tools.yql_sync_v2.agent import Eliza, read_tool

NODE = dict(id=17, start=BASE, end=CHANGE, base=BASE, head=PARENT)
TEXT = "Начало\n<<<<<<<\nUpstream\n=======\nЛокальная оговорка\n>>>>>>>\nКонец\n"
AFTER = "Начало\nОбновление и локальная оговорка\nКонец\n"


class RepairAgent:
    model = "test"

    def __init__(self):
        self.reject = False
        self.product = False

    def __call__(self, stage, key, payload, identity):
        if stage == "resolve_conflict":
            return (
                dict(
                    status="resolved",
                    audience="internal",
                    choices=[dict(id=1, take="merge", text="Обновление и локальная оговорка\n")],
                    product_change=self.product,
                    evidence=[],
                    reason="Сохранён локальный пример",
                ),
                [],
            )
        if stage == "writer":
            return dict(replacements=[], summary="Оговорка YT сохранена."), []
        if stage == "review_conflict":
            return (
                dict(
                    verdict="reject" if self.reject else "accept",
                    reason="Сверены стороны",
                    local_review=[
                        dict(id=c["id"], result="retained", reason="Условие сохранено", quote="локальная оговорка")
                        for c in payload["local_changes"]
                    ],
                ),
                [],
            )
        raise AssertionError(stage)


class RepairTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name).resolve()
        self.repo = ExampleRepository()
        self.repo.open_stack = [NODE]
        self.repo.data[PAGE] = TEXT
        optional = self.repo.optional
        self.repo.optional = lambda rev, path: (
            "Начало\nЛокальная оговорка\nКонец\n" if (rev, path) == (BASE, PAGE) else optional(rev, path)
        )
        self.repo.stack_conflicts = lambda base, head: [PAGE]
        self.agent = RepairAgent()

    def flow(self):
        state = {}
        for stage in STAGES:
            state = run_stage(stage, state, self.repo, self.agent, self.work, SNAP)
        return state

    def test_existing_import_is_repaired_without_moving_cursor(self):
        state = self.flow()
        self.assertEqual(state["proposal"]["status"], "repair_ready")
        self.assertEqual(state["proposal"]["files"], [dict(path=PAGE, before=TEXT, after=AFTER)])
        self.assertNotIn(CHECKPOINT, state["proposal"]["patch"])

    def test_rejected_review_blocks_write(self):
        self.agent.reject = True
        state = self.flow()
        self.assertEqual(state["proposal"]["status"], "repair_needs_review")
        with self.assertRaises(ValueError):
            publish_repair(self.repo, state)

    def test_internal_address_in_new_public_page_blocks_publication_after_repair(self):
        extra = "yt/docs/ru/yql/new-page.md"
        self.repo.data[extra] = "[Внутренняя команда](https://abc.yandex-team.ru/services/example)"
        arc = self.repo.arc
        self.repo.arc = lambda *args: f"A       {extra}\n".encode() if "--name-status" in args else arc(*args)
        state = self.flow()
        self.assertEqual(state["verification"]["items"][0]["verdict"], "accept")
        self.assertEqual(state["proposal"]["status"], "repair_needs_review")
        self.assertIn(extra, state["proposal"]["publication_blockers"][0])

    def test_missing_product_proof_and_dependents(self):
        self.agent.product = True
        self.assertEqual(self.flow()["proposal"]["status"], "repair_needs_review")
        self.agent.product = False
        self.repo.open_stack.append(dict(NODE, id=22, head="e" * 40))
        self.assertEqual(self.flow()["proposal"]["status"], "repair_needs_review")

    def test_malformed_markers(self):
        for text in ("<<<<<<<\nx\n", "<<<<<<<\n<<<<<<<\n", "=======\n"):
            with self.assertRaises(ValueError):
                blocks(text)
        diff3 = "<<<<<<< a\nA\n||||||| common\nC\n=======\nB\n>>>>>>> b\n"
        self.assertEqual(apply_blocks(diff3, blocks(diff3), [dict(id=1, take="right")]), "B\n")

    def test_independent_reader_sees_proposed_page(self):
        query = dict(op="find", path=PAGE, text="<<<<<<<")
        self.assertEqual(read_tool(self.repo, SNAP, PARENT, query, BASE, {PAGE: AFTER})["total"], 0)
        original = dict(query, version="preimport_yt")
        self.assertEqual(read_tool(self.repo, SNAP, PARENT, original, BASE, {PAGE: AFTER})["total"], 1)

    def test_gateway_rate_limit_retries_same_request_and_records_wait(self):
        error = HTTPError("https://example.invalid", 429, "slow down", {"Retry-After": "17"}, None)
        usage = []
        with patch("urllib.request.build_opener") as opener, patch("time.sleep") as wait:
            opener.return_value.open.side_effect = [error, io.BytesIO(b'{"ok": true}')]
            self.assertEqual(Eliza(self.repo).request("unchanged", usage), {"ok": True})
            wait.assert_called_once_with(17)
            self.assertEqual(usage, [{"http_status": 429, "retry_after_seconds": 17}])

    def test_move_requires_unique_preimage(self):
        marked = "Заголовок\n" + TEXT
        move = dict(before="Заголовок", after="Новый заголовок", reason="Раздел перемещён в YT")
        result = apply_blocks(marked, blocks(marked), [dict(id=1, take="right")], [move])
        self.assertIn("Новый заголовок\nНачало", result)
        with self.assertRaises(ValueError):
            apply_blocks(marked, blocks(marked), [dict(id=1, take="right")], [dict(move, before="Нет заголовка")])

    def test_editor_gets_feedback_and_corrected_file_is_verified(self):
        first_agent = self.agent

        class CorrectingAgent:
            model = "correcting"

            def __call__(self, stage, key, payload, identity):
                answer, usage = first_agent(stage, key, payload, identity)
                if stage == "resolve_conflict" and "previous_review" not in payload:
                    answer["choices"] = [dict(id=1, take="left")]
                if stage == "review_conflict" and payload["solution"]["choices"][0]["take"] == "left":
                    answer = dict(verdict="reject", reason="Утеряна оговорка YT")
                return answer, usage

        self.agent = CorrectingAgent()
        state = self.flow()
        self.assertEqual(state["verification"]["first_review"][0]["verdict"], "reject")
        self.assertEqual(state["proposal"]["status"], "repair_ready")
        self.assertEqual(state["proposal"]["files"][0]["after"], AFTER)

    def test_fast_forward_updates_only_existing_robot_branch_and_repeat_is_idempotent(self):
        state = self.flow()
        repo = self.repo
        repo.path = self.work
        page = self.work / PAGE
        page.parent.mkdir(parents=True)
        page.write_text(TEXT)
        record = dict(
            id=17,
            author="robot-infradocs-exp",
            from_branch="users/robot-infradocs-exp/import",
            from_id=PARENT,
            to_branch="trunk",
            summary="YQL_DOCS_YFM_TO_YT-test",
            status="open",
            url="pr",
        )
        commit = "7" * 40
        local = [PARENT]

        def arc(*args):
            if args[:2] == ("pr", "status"):
                return json.dumps(record).encode()
            if args[0] == "rev-parse":
                return {"HEAD": local[0], commit + "~1": PARENT, "arcadia/trunk": SNAP}[args[1]].encode()
            if args[0] == "diff":
                return PAGE.encode()
            if args[0] == "commit":
                local[0] = commit
            if args[0] == "push":
                self.assertEqual(
                    args, ("push", "--wait", "--publish", "yql-repair-" + PARENT + ":" + record["from_branch"])
                )
                record["from_id"] = commit
            return b""

        repo.arc = Mock(side_effect=arc)
        repo.read = lambda rev, path: page.read_text() if path == PAGE else ""
        self.assertEqual(publish_repair(repo, state)["status"], "updated")
        self.assertEqual(publish_repair(repo, state)["status"], "existing")
        record["status"] = "discarded"
        with self.assertRaises(ValueError):
            publish_repair(repo, state)
        self.assertEqual(sum(call.args[0] == "push" for call in repo.arc.call_args_list), 1)
        damaged = copy.deepcopy(state)
        damaged["proposal"]["files"][0]["after"] += "другая версия"
        with self.assertRaises(ValueError):
            publish_repair(repo, damaged)
