import copy
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from yt.docs.ai.tools.yql_sync_v2 import planning
from yt.docs.ai.tools.yql_sync_v2.agent import Eliza
from yt.docs.ai.tools.yql_sync_v2.ci_step import run_job
from yt.docs.ai.tools.yql_sync_v2.example import ExampleAgent, ExampleRepository, SNAP
from yt.docs.ai.tools.yql_sync_v2.pipeline import run_stage


class PlanningTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        self.repo = ExampleRepository()
        self.agent = ExampleAgent()
        for n in (4, 5):
            self.repo.rows.append(
                dict(self.repo.rows[0], commit=str(n) * 40, revision=n, attributes={"pr.id": str(39 + n)})
            )
        self.state = {}
        for stage in ("discover", "analyze", "plan"):
            self.state = run_stage(stage, self.state, self.repo, self.agent, self.work, SNAP, 3)
        self.ids = [c["id"] for c in self.state["claims"]]
        self.assertEqual(len(self.ids), 3)
        self.previous = dict(
            stage="plan",
            profile="example",
            status="passed",
            revision=SNAP,
            state=self.state,
            stages=[],
            attempts=[],
            config=dict(backend=self.agent.model, date_from="", date_to="", source_pr=None),
        )

    def part(self, n):
        prior = dict(self.previous, state=copy.deepcopy(planning.select(self.state, n)))
        result = run_job("research", "example", self.repo, self.agent, SNAP, prior, self.work / str(n))
        result.update(
            status="passed", job=n, stages=[dict(stage="research", job=n)], plan_id=planning.fingerprint(self.previous)
        )
        return result

    def test_require_exact_coverage(self):
        stub = self.state["plan"][0]
        for ids in [self.ids[:-1], self.ids + ["unknown"], self.ids * 2, []]:
            with self.assertRaises(ValueError):
                planning.validate_plan([dict(stub, ids=ids)], self.ids)
        with self.assertRaises(ValueError):
            planning.validate_plan([dict(stub, ids=self.ids, paths=["../secret"])], self.ids)

    def test_combined_sources_and_advisory_split(self):
        original = self.agent
        seen = []

        def split(stage, key, payload, identity):
            if stage == "research_group":
                seen.append(payload)
                return dict(split=True, reason="Разные источники"), []
            return original(stage, key, payload, identity)

        split.model = "split"
        self.state["plan"] = [dict(self.state["plan"][0], ids=self.ids, level="complex")]
        self.state["batch"]["replies"] = {c["commit"]: ["ответ"] for c in self.state["claims"]}
        result = run_stage("research", self.state, self.repo, split, self.work, SNAP)
        self.assertEqual([r["id"] for r in result["decisions"]], self.ids)
        self.assertEqual(len(seen), 1)
        self.assertEqual(len(seen[0]["hunks"]), 3)
        self.assertEqual(len(seen[0]["replies"]), 3)
        self.assertEqual(seen[0]["budget"], planning.BUDGETS["complex"])
        self.assertEqual(original.calls.count("research"), 3)

    def test_missing_middle_job_preserves_tail_and_blocks_cursor(self):
        parts = {3: self.part(3), 1: self.part(1)}
        result = planning.collect(self.previous, parts)
        self.assertEqual([r["id"] for r in result["state"]["decisions"]], self.ids)
        self.assertTrue(result["state"]["decisions"][1]["technical_failure"])
        for stage in ("edit", "verify", "publish"):
            result = run_job(stage, "example", self.repo, self.agent, SNAP, result, self.work / stage)
        state = result["state"]
        self.assertEqual([c["id"] for c in state["claims"]], self.ids[:1])
        self.assertEqual(state["batch"]["deferred"]["decisions"][1]["public"]["decision"], "transfer")
        self.assertEqual(state["proposal"]["questions"], [])
        self.assertIn(self.ids[0].split(":")[0] + ";", state["proposal"]["files"][-1]["after"])
        parts[2] = self.part(2)
        complete = planning.collect(self.previous, parts)
        self.assertEqual(len(complete["attempts"]), 3)
        self.assertEqual(self.agent.calls.count("research"), 3)

    def test_failed_first_and_mixed_results(self):
        parts = {n: self.part(n) for n in (1, 2, 3)}
        with self.assertRaisesRegex(ValueError, "research-1"):
            planning.collect(self.previous, parts | {1: dict(status="failed")})
        for change in (dict(job=3), dict(plan_id="old"), dict(revision="wrong"), dict(profile="live")):
            with self.assertRaisesRegex(ValueError, "Чужой"):
                planning.collect(self.previous, parts | {2: dict(parts[2], **change)})
        parts[2]["state"]["decisions"].clear()
        with self.assertRaisesRegex(ValueError, "Неполный"):
            planning.collect(self.previous, parts)

    def test_manual_keeps_question_without_repeating_the_entire_search(self):
        self.agent.bad = "manual"
        piece = self.part(1)
        self.assertEqual(self.agent.calls.count("research"), 1)
        self.assertEqual(piece["state"]["decisions"][0]["public"]["decision"], "manual")

    def test_no_model_for_editorial_or_repair(self):
        for c in self.state["claims"]:
            c["kind"] = "editorial"
        for repair, level in [(None, "local"), ({"id": 42}, "repair")]:
            self.state["batch"]["repair"] = repair
            jobs = planning.plan(self.repo, self.state, None, None, None, [])
            self.assertEqual([j["level"] for j in jobs], [level])

    def test_model_continues_with_read_evidence_after_soft_limit(self):
        agent = Eliza(self.repo)
        path = "yql/yt/source.cpp"
        self.repo.data[path] = "enable_x();"
        turns = []

        def request(req, usage):
            turns.append(json.loads(req.data)["messages"])
            answer = (
                dict(tool=dict(op="read", path=path, line=1))
                if len(turns) <= 2
                else dict(evidence=[dict(read_id="r1", line=1)])
            )
            return dict(choices=[dict(message=dict(content=json.dumps(answer)))])

        with patch.object(agent, "request", request), patch.dict(os.environ, ELIZA_TOKEN="test"):
            result, usage = agent("research", "a", dict(budget=(2, 20)), dict(snapshot=SNAP, target_revision=SNAP))
        self.assertEqual(result["evidence"][0]["path"], path)
        self.assertIn("Продолжай", turns[-1][-1]["content"])
        self.assertTrue(any("extension_at_turn" in u for u in usage))
