import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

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
    def test_graph_executes_seven_independent_processes(self):
        flow = yaml.safe_load((ROOT / "ci/flow.a.yaml").read_text())["ci"]["flows"]["yql-docs-sync-v2"]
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
                if previous:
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
                    self.assertIn("PR 42", summary)
                    self.assertEqual(badges[1]["url"], "https://a.yandex-team.ru/review/42")
                elif stage == "analyze":
                    self.assertIn("PR 42 — Feature X", summary)
                elif stage == "research":
                    self.assertIn("Public — перенести · Internal — перенести", summary)
                elif stage == "writer":
                    self.assertIn("infradocs-yfm-writer", summary)
                self.assertEqual(json.loads((output / "status.json").read_bytes())["status"], "passed")
                previous = output / config["result"]["files"]["data"]["path"]
            result = json.loads(previous.read_bytes())
            self.assertEqual(result["state"]["proposal"]["status"], "ready")
            self.assertEqual(len(result["attempts"]), 6)
            self.assertNotIn("publication", result["state"])
            self.assertIn("Локальная оговорка", (previous.parent / "proposal.diff").read_text())
            preview = config["result"]["files"]["preview"]["path"]
            self.assertIn("Пакет готов к ревью", (previous.parent / preview).read_text())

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
