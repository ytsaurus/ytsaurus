import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

from yt.docs.ai.tools.yql_sync_v2 import ci_step, example
from yt.docs.ai.tools.yql_sync_v2.pipeline import STAGES
from yt.docs.ai.tools.yql_sync_v2.doc_checks import check_links
from yt.docs.ai.tools.yql_sync_v2.example import BASE, PAGE, ExampleRepository
from yt.docs.ai.tools.yql_sync_v2.repository import TARGET

ROOT = Path(__file__).resolve().parents[1]
if (ROOT / "ci_step.py").exists():
    COMMAND = [sys.executable, "-B", "-m", ROOT.name + ".ci_step"]
    COMMAND_CWD = ROOT.parent
else:
    import yatest.common

    COMMAND_CWD = None

    module = "yt/docs/ai/tools/yql_sync_v2"
    ROOT = Path(yatest.common.source_path(module))
    COMMAND = [yatest.common.binary_path(module + "/runner/yql-docs-sync-v2")]


class CIContractTest(unittest.TestCase):
    def test_sandbox_state_is_bound_to_the_run_and_verified_input(self):
        jobs = yaml.safe_load((ROOT / "ci/flow.a.yaml").read_text())["ci"]["flows"]["yql-docs-sync-v2"]["jobs"]
        for stage in ("discover", "verify", "publish"):
            config = jobs[stage]["input"]["config"]
            values = config["prepare"]["environment"]["values"]
            attrs = config["result"]["sandbox"]["resources"]["data"]["spec"]["attributes"]
            self.assertEqual(attrs["yql_sync_v2"], stage)
            self.assertEqual(attrs["ttl"], "30")
            self.assertIn("context.launch_number", values["SYNC_LAUNCH"])
            self.assertEqual(attrs["yql_sync_run"], values["SYNC_LAUNCH"])
        self.assertIn("tasks.verify.resources", values["SYNC_VERIFIED_RESOURCE"])
        self.assertEqual(attrs["yql_sync_verify"], values["SYNC_VERIFIED_RESOURCE"])
        self.assertIn("tasks.verify.result_output.status", attrs["yql_sync_no_edits"])

    def test_all_following_jobs_use_discover_status(self):
        jobs = yaml.safe_load((ROOT / "ci/flow.a.yaml").read_text())["ci"]["flows"]["yql-docs-sync-v2"]["jobs"]
        self.assertNotIn("if", jobs["discover"])
        result = jobs["discover"]["input"]["config"]["result"]
        label = result["output"]["files"]["status"]["label"]
        self.assertEqual(result["files"][label]["path"], "status.json")
        for stage in STAGES[1:]:
            with self.subTest(stage=stage):
                self.assertEqual(
                    jobs[stage]["if"], "${to_json(single(tasks.discover.result_output.status.strings)).has_work}"
                )

    def test_empty_period_finishes_at_discover_even_with_changes_outside_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(SYNC_PROFILE="example", TASKLET_RESULT_PATH=tmp, SYNC_DATE_FROM="2026-09-09")
            subprocess.run([*COMMAND, "discover"], cwd=COMMAND_CWD, env=env, check=True, capture_output=True)
            lines = (Path(tmp) / "status.json").read_text().splitlines()
            self.assertEqual(len(lines), 1)
            event = json.loads(lines[0])
            self.assertEqual(event["status"], "passed")
            self.assertIs(event["has_work"], False)
            self.assertEqual(event["outcome"], "empty")
            result = json.loads((Path(tmp) / "result.json").read_bytes())
            self.assertEqual(result["stages"], [event])
            self.assertEqual(result["state"]["batch"]["remaining_source_changes"], 1)
            text = (Path(tmp) / "summary.txt").read_text()
            self.assertIn("PR 42 влили 10 сентября, после окончания выбранного периода.", text)
            self.assertNotIn("следующий ежедневный запуск", text)
            self.assertIn("Остальные этапы пропущены", text)

    def test_repair_needs_following_jobs_even_without_source_changes(self):
        repo = ExampleRepository()
        repo.rows = []
        repo.open_stack = [dict(id=17, start=BASE, base=BASE, head=example.PARENT)]
        repo.stack_conflicts = lambda *_: [PAGE]
        with tempfile.TemporaryDirectory() as tmp, patch.dict(
            os.environ, dict(SYNC_PROFILE="example", TASKLET_RESULT_PATH=tmp), clear=True
        ), patch.object(example, "ExampleRepository", return_value=repo), patch.object(sys, "argv", ["ci", "discover"]):
            self.assertEqual(ci_step.main(), 0)
            self.assertIs(json.loads((Path(tmp) / "status.json").read_bytes())["has_work"], True)
            self.assertIn("Исправление конфликта в PR 17", (Path(tmp) / "summary.txt").read_text())

    def test_discovery_error_is_not_an_empty_period(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(SYNC_PROFILE="example", TASKLET_RESULT_PATH=tmp, SYNC_DATE_FROM="invalid")
            proc = subprocess.run([*COMMAND, "discover"], cwd=COMMAND_CWD, env=env, capture_output=True)
            self.assertNotEqual(proc.returncode, 0)
            event = json.loads((Path(tmp) / "status.json").read_bytes())
            self.assertEqual(event["status"], "failed")
            self.assertNotIn("has_work", event)
            self.assertNotEqual(event.get("outcome"), "empty")

    def test_graph_executes_seven_independent_processes(self):
        flow = yaml.safe_load((ROOT / "ci/flow.a.yaml").read_text())["ci"]["flows"]["yql-docs-sync-v2"]
        self.assertEqual(STAGES, ("discover", "analyze", "plan", "research", "edit", "verify", "publish"))
        self.assertEqual(list(flow["jobs"]), list(STAGES))
        with tempfile.TemporaryDirectory() as tmp:
            previous = None
            for index, (stage, job) in enumerate(flow["jobs"].items()):
                self.assertEqual(job.get("needs"), STAGES[index - 1] if index else None)
                config = job["input"]["config"]
                values = config["prepare"]["environment"]["values"]
                self.assertEqual(values["SYNC_PROFILE"], "live")
                self.assertEqual(values["SYNC_ALLOW_PUBLISH"], "yes")
                self.assertNotIn("SYNC_LIMIT", values)
                self.assertIn("flow-vars.date_from", values["SYNC_DATE_FROM"])
                self.assertIn("flow-vars.date_to", values["SYNC_DATE_TO"])
                self.assertEqual(values.get("SYNC_BUILD_DOCS") == "yes", stage == "verify")
                self.assertNotIn("SYNC_REVISION", values)
                self.assertNotIn("SYNC_REPLAY_PR", values)
                self.assertIn("yql-docs-sync-v2", config["run"]["cmd_line"])
                env = dict(
                    SYNC_PROFILE="example",
                    TASKLET_RESULT_PATH=str(Path(tmp) / stage),
                    SYNC_STAGE=config["prepare"]["environment"]["values"]["SYNC_STAGE"],
                )
                if stage == "research":
                    self.assertEqual(
                        job["multiply"]["by"], "${to_json(single(tasks.plan.result_output.status.strings)).jobs}"
                    )
                    env["SYNC_JOB"] = "1"
                if stage == "edit":
                    self.assertEqual(job["needs-type"], "all-complete")
                    self.assertIn("tasks.plan.resources", config["prepare"]["sandbox"]["resources"])
                    self.assertIn("SYNC_PART_", config["prepare"]["environment"]["sources"])
                    env["SYNC_INPUT"] = str(Path(tmp) / "plan/result.json")
                    env["SYNC_PART_1"] = str(previous)
                elif previous:
                    source = config["prepare"]["sandbox"]["resources"]["input"]["filter"]["id"]
                    self.assertIn(f"tasks.{STAGES[index-1]}.resources", source)
                    env["SYNC_INPUT"] = str(previous)
                proc = subprocess.run(
                    [*COMMAND, env["SYNC_STAGE"]], cwd=COMMAND_CWD, env=env, check=True, capture_output=True
                )
                output = Path(tmp) / stage
                result_config = config["result"]
                self.assertEqual(result_config["output"]["files"]["summary"]["label"], "summary")
                self.assertTrue(result_config["files"]["summary"]["process_on_error"])
                self.assertEqual(result_config["ci"]["badges"]["details"]["file"]["label"], "badges")
                exported = result_config["output"]["ci"]["sandbox"]["resources"]
                self.assertEqual(set(exported), {"data", "preview"} if stage == "publish" else {"data"})
                summary = (output / "summary.txt").read_text()
                self.assertIn(summary, proc.stdout.decode())
                badges = [json.loads(row) for row in (output / "badges.jsonl").read_text().splitlines()]
                self.assertEqual(badges[0]["status"], "SUCCESSFUL")
                self.assertTrue(badges[0]["text"])
                if stage == "discover":
                    self.assertIs(json.loads((output / "status.json").read_bytes())["has_work"], True)
                    self.assertIn("PR 42", summary)
                    self.assertEqual(badges[1]["url"], "https://a.yandex-team.ru/review/42")
                elif stage == "analyze":
                    self.assertIn("PR 42 — Feature X", summary)
                elif stage == "research":
                    self.assertIn("Public — перенести · Internal — перенести", summary)
                elif stage == "edit":
                    self.assertIn("Подготовлено файлов — 2", summary)
                self.assertEqual(json.loads((output / "status.json").read_bytes())["status"], "passed")
                previous = output / config["result"]["files"]["data"]["path"]
            result = json.loads(previous.read_bytes())
            self.assertEqual(result["state"]["proposal"]["status"], "ready")
            self.assertEqual(len(result["attempts"]), 5)
            self.assertNotIn("publication", result["state"])
            self.assertIn("Локальная оговорка", (previous.parent / "proposal.diff").read_text())
            preview = config["result"]["files"]["preview"]["path"]
            self.assertIn("Правки для черновиков проверены", (previous.parent / preview).read_text())

    def test_missing_upstream_fails_with_reason(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(SYNC_PROFILE="example", TASKLET_RESULT_PATH=tmp)
            proc = subprocess.run([*COMMAND, "verify"], cwd=COMMAND_CWD, env=env, capture_output=True)
            self.assertNotEqual(proc.returncode, 0)
            event = json.loads((Path(tmp) / "status.json").read_bytes())
            self.assertIn("предыдущему", event["error"])
            self.assertIn("предыдущему", (Path(tmp) / "summary.txt").read_text())
            self.assertEqual(json.loads((Path(tmp) / "badges.jsonl").read_text())["status"], "FAILED")
            self.assertEqual(json.loads((Path(tmp) / "result.json").read_bytes())["status"], "failed")
            from yt.docs.ai.tools.yql_sync_v2.report import summarize

            failure = json.loads((Path(tmp) / "result.json").read_bytes())
            self.assertEqual(summarize([failure])["errors"][0]["stage"], "verify")

    def test_live_cannot_be_enabled_from_test_profile(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(SYNC_PROFILE="live", TASKLET_RESULT_PATH=tmp)
            proc = subprocess.run([*COMMAND, "publish"], cwd=COMMAND_CWD, env=env, capture_output=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("издатель отключён", proc.stdout.decode())


class DocumentChecksTest(unittest.TestCase):
    def test_internal_toc_resolves_overlay_and_rejects_lost_guard(self):
        repo = ExampleRepository()
        repo.files = lambda *_: []
        internal = "yt/docs/ru/yandex-specific/yql/feature.md"
        toc = TARGET + "/toc_i.yaml"
        item = '- {href: feature.md, when: audience == "internal"}'
        files = [dict(path=toc, before="", after=item), dict(path=internal, before=None, after="# Article")]
        self.assertEqual(len(check_links(repo, BASE, files)["checked_links"]), 1)
        files[0].update(before=item, after="- href: feature.md")
        with self.assertRaisesRegex(ValueError, "Цель ссылки"):
            check_links(repo, BASE, files)
        files[0].update(after=item + "\n- href: feature.md")
        with self.assertRaisesRegex(ValueError, "Цель ссылки"):
            check_links(repo, BASE, files)

    def test_links_between_changed_pages_and_anchors(self):
        repo = ExampleRepository()
        files = [
            dict(path=PAGE, before="", after="[См.](new.md#details)"),
            dict(path=TARGET + "/new.md", before=None, after="# Подробнее {#details}"),
        ]
        self.assertEqual(len(check_links(repo, BASE, files)["checked_links"]), 1)
        files[-1]["after"] = "# Другая глава"
        with self.assertRaisesRegex(ValueError, "Якорь"):
            check_links(repo, BASE, files)
