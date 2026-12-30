"""Проверки автоперевода. Нет реальных запусков Neurotranslate или отправки в JNS."""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from yt.docs.ai.tools.release_notes import release_notes_policy as policy
from yt.docs.ai.tools.release_notes import release_notes_translation as translation
from yt.docs.ai.tools.release_notes import release_notes_watch as watch

COMMIT = "a" * 40
BASE = "b" * 40
HEAD = "c" * 40
NAME = policy.DIRECTORY + "/ui.md"


def block(version):
    return '{% cut "**' + version + '**" %}\n\nText\n\n{% endcut %}\n\n\n'


class ImportedEntriesTests(TestCase):
    def setUp(self):
        self.row = {
            "commit": COMMIT,
            "revision": 42,
            "parents": [BASE, "d" * 40],
            "attributes": {"pr.id": "5"},
            "author": "robot-piglet",
            "message": f"GitHub-Pr-Id: https://github.com/ytsaurus/ytsaurus/pull/42\nGitHub-Pr-Head-Sha: {HEAD}",
        }
        self.pr = {
            "user": {"login": "ytsaurus-actions[bot]", "type": "Bot", "id": 194938735},
            "head": {"ref": policy.BRANCH, "repo": {"full_name": policy.REPO}, "sha": HEAD},
            "base": {"ref": "main", "repo": {"full_name": policy.REPO}, "sha": BASE},
            "labels": [{"name": "documentation"}, {"name": "release-notes"}],
            "state": "closed",
            "draft": False,
            "commits": 1,
            "changed_files": 1,
            "deletions": 0,
        }
        self.before = policy.MARKER + block("1.0.0")
        self.added = block("1.2.0") + block("1.1.0")
        self.after = policy.MARKER + self.added + block("1.0.0")
        self.changes = "M  " + NAME
        self.arc_base = self.before
        self.arc_head = self.after

    def inspect(self):
        self.pr["additions"] = self.added.count("\n")
        file = dict(
            filename=NAME,
            status="modified",
            deletions=0,
            additions=self.pr["additions"],
            sha=policy.blob(self.after),
            patch="@@ -2,0 +3,12 @@\n" + "\n".join("+" + line for line in self.added.splitlines()),
        )
        header = f"diff --git a/{NAME} b/{NAME}\n"
        patch_body = f"--- a/{NAME}\n+++ b/{NAME}\n" + file["patch"] + "\n"
        raw = header + f"index {policy.blob(self.before)}..{file['sha']} 100644\n" + patch_body
        arc = {
            ("log", "-n", "1", "--json", COMMIT): json.dumps([self.row]),
            ("show", BASE + ":" + NAME): self.arc_base,
            ("show", COMMIT + ":" + NAME): self.arc_head,
            ("diff", "--name-status", BASE, COMMIT): self.changes,
            ("diff", "--git", BASE, COMMIT): header + patch_body,
        }
        with patch.object(watch, "arc", side_effect=lambda *args: arc[args]), patch.object(
            watch, "gh", side_effect=[self.pr, [file], raw, self.pr, {"sha": policy.blob(self.before)}]
        ):
            return translation.imported_entries(COMMIT, "5")

    def test_multiple_versions(self):
        self.assertEqual([v for v, _ in self.inspect()[NAME]], ["1.2.0", "1.1.0"])

    def test_removed_exact_repeat(self):
        self.arc_base = policy.MARKER + block("1.1.0") + block("1.0.0")
        self.assertEqual(self.inspect(), {NAME: [("1.2.0", block("1.2.0"))]})

    def test_mixed_or_renamed(self):
        for changes in (self.changes + "\nM  yt/docs/en/other.md", "R  other  " + NAME):
            self.changes = changes
            with self.assertRaises(policy.Review):
                self.inspect()

    def test_history_edit_or_duplicate(self):
        for head in (self.after.replace("1.0.0", "0.9.9"), self.after + block("1.2.0")):
            self.arc_head = head
            with self.assertRaises(policy.Review):
                self.inspect()

    def test_wrong_origin(self):
        for key, value in (
            ("author", "editor"),
            ("attributes", {"pr.id": "6"}),
            ("message", self.row["message"].replace(HEAD, BASE)),
            ("parents", [BASE]),
        ):
            with patch.dict(self.row, {key: value}), self.assertRaises(policy.Review):
                self.inspect()


class TranslationTests(TestCase):
    def setUp(self):
        self.entries = {NAME: [("1.2.0", block("1.2.0")), ("1.1.0", block("1.1.0"))]}
        self.trunk = block("1.0.0")
        self.change = "-{% cut \"**1.1.0**\" %}\n+Other"
        self.rows = {15: 17}

    def run_checks(self, latest=None):
        def arc(*args):
            if args[0] == "diff":
                self.assertEqual(args[3], translation.RU + "/ui.md")
            return {"diff": self.change, "show": self.trunk, "fetch": "", "merge-base": COMMIT, "rev-parse": HEAD}[
                args[0]
            ]

        with patch.object(watch, "active", return_value=(17, BASE, HEAD)), patch.object(
            watch, "arc", side_effect=arc
        ), patch.object(translation, "open_translations", side_effect=[self.rows, latest]):
            translation.check_russian(self.entries, COMMIT)

    def test_ignore_removed_heading(self):
        self.run_checks(self.rows)

    def test_duplicate_in_russian_trunk(self):
        self.trunk += block("1.1.0")
        with self.assertRaisesRegex(policy.Review, "1.1.0 уже в русском trunk"):
            self.run_checks()

    def test_duplicate_in_open_translation(self):
        self.change = '+{% cut "**v1.2.0**" %}'
        with self.assertRaisesRegex(policy.Review, "уже в PR #15"):
            self.run_checks()

    def test_changed_iteration(self):
        with self.assertRaises(policy.Review):
            self.run_checks({15: 18})
        self.rows = {15: 16}
        with self.assertRaises(policy.Review):
            self.run_checks()

    def test_incomplete_listing(self):
        with patch.object(watch, "api", return_value=dict(total_count=1, review_requests=[])):
            with self.assertRaises(policy.Review):
                translation.open_translations()

    def test_only_success_allows_translation(self):
        with TemporaryDirectory() as root, patch.dict(os.environ, TASKLET_RESULT_PATH=root):
            output = Path(root) / "decision.txt"
            with patch.object(translation, "check"):
                self.assertEqual(translation.write_decision(), 0)
                self.assertEqual(output.read_text(), "ready\n")
            with patch.object(translation, "check", side_effect=policy.Review("дубль")):
                self.assertEqual(translation.write_decision(), 0)
                self.assertEqual(output.read_text(), "дубль\n")
            with patch.object(translation, "check", side_effect=RuntimeError("secret")):
                self.assertEqual(translation.write_decision(), 1)
                self.assertNotIn("ready", output.read_text())
                self.assertNotIn("secret", output.read_text())

    def test_message(self):
        link = "https://a.yandex-team.ru/review/987"
        self.assertIn(link, translation.message("ready", "SUCCESS", link))
        self.assertIn("неполный", translation.message("ready", "FAIL", link))
        self.assertIn("ошибкой", translation.message("ready", "FAIL", ""))
        self.assertIn("не вернул", translation.message("ready", "SUCCESS", ""))
        self.assertIn("дубль", translation.message("дубль", "SKIP", ""))
        self.assertNotIn("bad.host", translation.message("ready", "SUCCESS", "https://bad.host"))

    def test_repeat_and_delivery_failure(self):
        env = dict(
            SOURCE_PR="5",
            FLOW_URL="https://a.yandex-team.ru/ci",
            JNS_TOKEN="fake",
            DECISION="ready",
            TRANSLATE_STATUS="SUCCESS",
            TRANSLATION_PR="https://a.yandex-team.ru/review/987",
        )
        with patch.dict(os.environ, env), patch.object(watch, "notification_history") as history, patch.object(
            watch, "fetch", return_value={"accepted": [{"resolved_target": watch.LOGIN}]}
        ) as send, patch.object(watch, "check_delivery") as delivery:
            history.return_value = {}, {}
            translation.report()
            payload = send.call_args.kwargs["payload"]
            self.assertEqual(
                payload["params"]["message"]["string_value"].splitlines(),
                [
                    "Проверьте перевод release notes YTsaurus",
                    f"Перевод и предпросмотр: {env['TRANSLATION_PR']}",
                    "Импорт оригинала: https://a.yandex-team.ru/review/5",
                    f"Ход перевода: {env['FLOW_URL']}",
                ],
            )
            previous = watch.digest(f"Проверьте русский перевод и предпросмотр: {env['TRANSLATION_PR']}")
            self.assertEqual(payload["labels"]["state"], previous)
            history.return_value = {"translation-5": payload}, {}
            translation.report()
            self.assertEqual(send.call_count, 1)
            os.environ["TRANSLATION_PR"] = "https://a.yandex-team.ru/review/988"
            delivery.side_effect = watch.ServiceError("Нет подтверждения")
            with self.assertRaises(watch.ServiceError):
                translation.report()
