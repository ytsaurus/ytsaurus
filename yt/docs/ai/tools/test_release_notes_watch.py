"""Локальные тесты без сетевых обращений."""

from copy import deepcopy
from unittest import TestCase
from unittest.mock import patch

import release_notes_policy as c
import release_notes_watch as watch


class PilotTests(TestCase):
    def setUp(self):
        self.pr = {
            "user": {"login": "ytsaurus-actions[bot]", "type": "Bot", "id": 194938735},
            "head": {"ref": c.BRANCH, "repo": {"full_name": c.REPO}, "sha": "a" * 40},
            "base": {"ref": "main", "repo": {"full_name": c.REPO}, "sha": "b" * 40},
            "labels": [{"name": "documentation"}, {"name": "release-notes"}],
            "state": "open",
            "draft": False,
            "changed_files": 1,
            "commits": 1,
            "comments": 0,
            "review_comments": 0,
        }
        self.release = {
            "tag_name": "java-sdk/1.2.18",
            "draft": False,
            "prerelease": False,
            "created_at": "2026-12-03T06:16:37Z",
            "published_at": "2026-12-03T08:50:16Z",
            "html_url": "https://github.com/ytsaurus/ytsaurus/releases/tag/java-sdk/1.2.18",
            "body": "### Fixes:\r\n- Fix a bug [" + "c" * 40 + "]\r\n",
        }
        self.block = c.expected_release(self.release, "1.2.18")
        previous = '{% cut "**1.2.17**" %}\n\n{% endcut %}\n'
        self.old = c.MARKER + previous
        self.base = c.blob(self.old)
        self.head = c.blob(c.MARKER + self.block + previous)
        self.file = {
            "filename": c.FILE,
            "status": "modified",
            "deletions": 0,
            "additions": self.block.count("\n"),
            "sha": self.head,
            "patch": "@@ -2,0 +3,15 @@\n" + "\n".join("+" + s for s in self.block.splitlines()),
        }
        self.raw = (
            f"diff --git a/{c.FILE} b/{c.FILE}\nindex {self.base}..{self.head} 100644\n"
            f"--- a/{c.FILE}\n+++ b/{c.FILE}\n" + self.file["patch"] + "\n"
        )

    def verify(self):
        return c.verify_files(self.old, "1.2.18", self.block, self.file, self.base, self.raw)

    def test_candidate(self):
        self.assertEqual(c.metadata(self.pr), "a" * 40)
        self.assertEqual(c.insertion([self.file]), ("1.2.18", self.block))
        self.assertEqual(self.verify(), "1.2.17")

    def test_complete_candidate_and_duplicate(self):
        self.pr.update(additions=self.file["additions"], deletions=0, updated_at="2026-12-03T08:50:16Z")
        run = {
            "app": {"slug": "github-actions"},
            "name": "build-docs",
            "head_sha": self.pr["head"]["sha"],
            "conclusion": "success",
        }
        responses = [
            self.pr,
            [self.file],
            self.release,
            {"sha": self.base},
            self.raw,
            {"total_count": 1, "check_runs": [run]},
            self.pr,
            self.release,
        ]
        choice = {"finish_reason": "stop", "message": {"content": '{"ok":true,"reason":"Текст совпадает"}'}}
        eliza = {"response": {"choices": [choice]}, "attempt_count": 1}
        with patch.object(watch, "gh", side_effect=responses), patch.object(
            watch, "arc", return_value=self.old
        ), patch.dict(watch.os.environ, ELIZA_TOKEN="fake"), patch.object(
            watch, "fetch", return_value=eliza
        ) as fetch, patch.object(
            watch, "reviews", return_value={}
        ):
            result = {}
            self.assertEqual(watch.inspect(1932, [], {}, "trunk", result), "кандидат на импорт")
            self.assertEqual(result["editorial"], {"ok": True, "reason": "Текст совпадает"})
            fetch.assert_called_once()
        with patch.object(watch, "gh", side_effect=responses[:5]), patch.object(
            watch, "arc", side_effect=[self.old, "+1.2.18"]
        ), patch.object(watch, "active", return_value=(123, "a", "b")), patch.object(watch, "editorial") as model:
            with self.assertRaisesRegex(c.Review, "дубль"):
                watch.inspect(1932, [], {1: {}}, "trunk", {})
            model.assert_not_called()

    def test_identity(self):
        for key, value in (("id", 1), ("type", "User"), ("login", "fake[bot]")):
            p = deepcopy(self.pr)
            p["user"][key] = value
            self.assertRaises(c.Review, c.metadata, p)
        self.pr["head"]["repo"]["full_name"] = "fork/ytsaurus"
        self.assertRaises(c.Review, c.metadata, self.pr)

    def test_revision_changed(self):
        for side in ["head", "base"]:
            final = deepcopy(self.pr)
            final[side]["sha"] = "d" * 40
            self.assertRaises(c.Review, c.unchanged, self.pr, final)

    def test_already_discussed(self):
        self.pr["comments"] = 1
        self.assertRaises(c.Review, c.metadata, self.pr)

    def test_extra_file_1908(self):
        extra = {"filename": "yt/yt/scripts/generate_documentation_release_notes/pyres_b5422f23ec559dcc.pyres"}
        self.assertRaises(c.Review, c.insertion, [self.file, extra])

    def test_scope_and_integrity(self):
        for delta in [
            {"filename": c.DIRECTORY + "/unknown.md"},
            {"status": "renamed"},
            {"deletions": 1},
            {"additions": 999},
            {"status": "added"},
        ]:
            self.assertRaises(c.Review, c.insertion, [self.file | delta])

    def test_mode_change(self):
        self.raw = self.raw.replace("100644", "100755")
        self.assertRaises(c.Review, self.verify)

    def test_tampering(self):
        self.block = self.block.replace("bug", "change")
        self.assertRaises(c.Review, self.verify)

    def test_duplicate_trunk(self):
        self.old += self.block
        with self.assertRaisesRegex(c.Review, "уже"):
            self.verify()

    def test_untrusted_markup(self):
        for s in ["{% include x %}", "{{secret}}", "<script>", "https://yandex-team.ru", "\u202e"]:
            r = self.release | {"body": self.release["body"].replace("bug", s)}
            self.assertRaises(c.Review, c.expected_release, r, "1.2.18")

    def test_release_status(self):
        for field in ("draft", "prerelease"):
            self.assertRaises(c.Review, c.expected_release, self.release | {field: True}, "1.2.18")


class ComponentTests(TestCase):
    def test_components_and_tags(self):
        for name, tag in {
            "ui": "ui-v1.2.3",
            "k8s": "v1.2.3",
            "spyt": "spyt/1.2.3",
            "python-sdk": "python/ytsaurus-client/1.2.3",
            "python-yson": "python/ytsaurus-yson/1.2.3",
            "yt-server": "docker/ytsaurus/1.2.3",
            "query-tracker": "docker/query-tracker/1.2.3",
            "java-sdk": "java-sdk/1.2.3",
            "chyt": "chyt/1.2.3",
            "flow": "flow/1.2.3",
            "strawberry": "yt/chyt/controller/v1.2.3",
            "cron": "docker/cron/1.2.3",
            "odin": "docker/odin/1.2.3",
            "excel-integration": "docker/excel/1.2.3",
            "tutorial": "docker/tutorial/1.2.3",
            "task-proxy": "release/1.2.3",
        }.items():
            with self.subTest(component=name):
                comp = c.FILES[f"{c.DIRECTORY}/{name}.md"]
                version = "v1.2.3" if name in ("k8s", "strawberry") else "1.2.3"
                self.assertEqual(comp.tag(version), tag)
                self.assertRaises(c.Review, comp.tag, version + "/extra")
        self.assertEqual(len(c.FILES), 16)

    def test_task_proxy(self):
        component = c.FILES[c.DIRECTORY + "/task-proxy.md"]
        url = "https://github.com/ytsaurus/ytsaurus-task-proxy/releases/tag/release/0.6.0"
        release = {
            "draft": False,
            "prerelease": False,
            "published_at": "2026-10-22T10:17:06Z",
            "created_at": "2026-10-13T14:31:24Z",
            "html_url": url,
            "tag_name": "release/0.6.0",
            "body": "## Changes\r\n- Fix",
        }
        chart = "https://github.com/orgs/ytsaurus/packages/container/task-proxy-chart/1421845780?tag=0.6.0"
        block = (
            '{% cut "**0.6.0**" %}\n\n**Release date:** 2026-10-13\n\n\n'
            f"**Release page:** [0.6.0]({url})\n\n\n**Helm chart:** [0.6.0]({chart})\n\n\n"
            "#### Changes\n- Fix\n\n{% endcut %}\n\n\n"
        )
        self.assertEqual(c.expected_release(release, "0.6.0", component, block), block)
        for bad in ["tag=0.6.1", "tag=0.6.0&x=y"]:
            self.assertRaises(
                c.Review, c.expected_release, release, "0.6.0", component, block.replace("tag=0.6.0", bad)
            )
        self.assertRaises(
            c.Review,
            c.expected_release,
            release | {"html_url": url.replace("task", "other")},
            "0.6.0",
            component,
            block,
        )
        self.assertRaises(
            c.Review, c.expected_release, release | {"body": "[test](https://example.org/)"}, "0.6.0", component, block
        )

    def test_flow_metadata(self):
        from release_notes_policy import description

        comp = c.FILES[c.DIRECTORY + "/flow.md"]
        fields = {"Release date": "**Release date:** 2026-09-26"}
        self.assertEqual(description("**Release date:** 2026-09-26\n\nText", comp, fields), "Text")
        self.assertRaises(c.Review, description, "**Release date:** 2026-09-28\n\nText", comp, fields)


class ImportTriggerTests(TestCase):
    def setUp(self):
        self.base = "a" * 40
        self.merge = "b" * 40
        self.iteration = (123, self.base, self.merge)
        self.env = {
            "WATCH_ACTION": "release-notes-import",
            "TARGET_REVISION": self.base,
            "ARCADIA_PATH": "/arcadia",
            "IMPORT_PR": "42",
            "IMPORT_DIFF_SET": "123",
            "IMPORT_MERGE": self.merge,
        }
        self.rows = {i: {"author": {"name": "robot-piglet"}} for i in [42, 43]}
        self.sources = {42: 1932, 43: 1765}

    def run_event(self, iterations):
        def details(number):
            return {"description": f"GitHub-Pr-Id: https://github.com/ytsaurus/ytsaurus/pull/{self.sources[number]}"}

        report = {"results": [], "errors": 0}
        with patch.dict(watch.os.environ, self.env), patch.object(
            watch, "arc", side_effect=["/arcadia", '{"hash":"' + self.base + '"}', ""]
        ), patch.object(watch, "reviews", return_value=self.rows), patch.object(
            watch, "active", side_effect=iterations
        ), patch.object(
            watch, "details", side_effect=details
        ), patch.object(
            watch, "gh"
        ) as github, patch.object(
            watch, "inspect", side_effect=c.Review("Проверьте CI")
        ) as inspect:
            watch.run(report)
            github.assert_not_called()
        return report, inspect

    def test_only_triggering_pair(self):
        report, inspect = self.run_event([self.iteration, self.iteration])
        inspect.assert_called_once_with(1932, [42], self.rows, self.base, report["results"][0])
        self.assertEqual((report["import_pr"], report["diff_set"]), (42, 123))
        self.assertEqual(report["results"][0]["decision"], "ручная проверка")

    def test_same_source_is_still_ambiguous(self):
        self.sources[43] = 1932
        report, inspect = self.run_event([self.iteration, self.iteration])
        inspect.assert_called_once_with(1932, [42, 43], self.rows, self.base, report["results"][0])

    def test_no_decision_for_wrong_author_or_closed_pr(self):
        self.rows[42]["author"]["name"] = "other"
        for _ in range(2):
            report, inspect = self.run_event([])
            inspect.assert_not_called()
            self.assertIn("skipped", report)
            self.rows.pop(42, None)

    def test_stale_iteration_before_or_during_check(self):
        newer = (124, self.base, "c" * 40)
        for iterations in ([newer], [(123, self.base, "c" * 40)], [self.iteration, newer]):
            report, inspect = self.run_event(iterations)
            self.assertEqual(inspect.call_count, len(iterations) - 1)
            self.assertIn("skipped", report)
            self.assertEqual(list(watch.notifications(report)), [])

    def test_invalid_context_never_falls_back_to_daily_scan(self):
        for key, value in [
            ("IMPORT_PR", ""),
            ("IMPORT_DIFF_SET", "0"),
            ("IMPORT_MERGE", self.base),
            ("WATCH_ACTION", "other"),
        ]:
            with patch.dict(watch.os.environ, self.env | {key: value}):
                self.assertRaises(watch.ServiceError, watch.import_context, self.base)
        with patch.dict(watch.os.environ, WATCH_ACTION="release-notes-watch"):
            self.assertIsNone(watch.import_context(self.base))


class TaskletTests(TestCase):
    def test_active_import_after_github_closed(self):
        rows = {42: {"author": {"name": "robot-piglet"}}}
        desc = "GitHub-Pr-Id: https://github.com/ytsaurus/ytsaurus/pull/1897"
        with patch.object(watch, "gh", return_value=[]), patch.object(
            watch, "details", return_value={"description": desc}
        ):
            self.assertEqual(watch.discover(rows), {1897: [42]})

    def test_snapshot(self):
        url = "https://github.com/ytsaurus/ytsaurus/pull/1897"
        sha = "a" * 40
        pr = {
            "id": 42,
            "status": "open",
            "auto_merge": "disabled",
            "author": {"name": "robot-piglet"},
            "vcs": {"to_branch": "trunk"},
            "description": f"GitHub-Pr-Id: {url}\nGitHub-Pr-Head-Sha: {sha}",
        }
        iteration = (123, "a" * 40, "b" * 40)
        with patch.object(watch, "details", return_value=pr), patch.object(
            watch, "active", return_value=iteration
        ), patch.object(watch, "api", return_value={"diff_sets": [{"id": 123, "status": "published"}]}) as api:
            self.assertEqual(watch.snapshot(42, url, sha), (iteration, "disabled"))
            self.assertRaises(c.Review, watch.snapshot, 42, url, "c" * 40)
            self.assertRaises(c.Review, watch.snapshot, 42, url + "1", sha)
            api.return_value["diff_sets"].append({"id": 124, "status": "draft"})
            self.assertRaises(c.Review, watch.snapshot, 42, url, sha)

    def test_extra_internal_file(self):
        with patch.object(watch, "arc", return_value=f"M {c.FILE}\nA yt/docs/a.yaml\n"):
            self.assertRaises(c.Review, watch.verify_import, 42, (1, "a", "b"), {"filename": c.FILE}, "", {})

    def test_no_write_to_repositories(self):
        for url in (watch.GITHUB, watch.ARCANUM):
            self.assertRaises(watch.ServiceError, watch.fetch, url, payload={})

    def test_invalid_editorial_response(self):
        reply = {"choices": [{"finish_reason": "stop", "message": {"content": '{"ok":"false","reason":"text"}'}}]}
        with patch.dict(watch.os.environ, ELIZA_TOKEN="fake"), patch.object(watch, "fetch", return_value=reply):
            self.assertRaises(watch.ServiceError, watch.editorial, "text", {"body": "text", "created_at": "date"})

    def test_incomplete_editorial_response(self):
        def answer(content):
            return {"choices": [{"finish_reason": "stop", "message": {"content": content}}]}

        release = {"body": "text", "created_at": "date"}
        missing = answer('{"ok":true}')
        valid = answer('{"ok":false,"reason":"Проверить термин"}')
        with patch.dict(watch.os.environ, ELIZA_TOKEN="fake"):
            with patch.object(watch, "fetch", side_effect=[missing, valid]) as fetch:
                self.assertFalse(watch.editorial("text", release)["ok"])
                self.assertEqual(fetch.call_count, 2)
            with patch.object(watch, "fetch", return_value=missing) as fetch:
                with self.assertRaisesRegex(watch.ServiceError, "ok и reason"):
                    watch.editorial("text", release)
                self.assertEqual(fetch.call_count, 2)
            with patch.object(watch, "fetch", side_effect=[{"response": missing}, {"response": valid}]) as fetch:
                self.assertFalse(watch.editorial("text", release)["ok"])
                self.assertEqual(fetch.call_count, 2)

    def test_eliza_invalid_envelope(self):
        choice = {"finish_reason": "stop", "message": {"content": '{"ok":true,"reason":"Текст совпадает"}'}}
        for reply in (
            {"error": "private"},
            {"response": None},
            {"response": {"choices": []}},
            {"response": {"error": "private"}, "choices": [choice]},
            {"error": "private", "response": {"choices": [choice]}},
            {"response": {"error": "private", "choices": [choice]}},
        ):
            with self.subTest(reply=reply), patch.dict(watch.os.environ, ELIZA_TOKEN="fake"), patch.object(
                watch, "fetch", return_value=reply
            ) as fetch:
                with self.assertRaises(watch.ServiceError) as error:
                    watch.editorial("text", {"body": "text", "created_at": "date"})
                self.assertNotIn("private", str(error.exception))
                fetch.assert_called_once()

    def test_safe_error_fields(self):
        self.assertIn("merge", watch.failure(KeyError("merge")))
        self.assertNotIn("sensitive", watch.failure(KeyError("sensitive")))

    def test_report_on_failure(self):
        import json
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as out, patch.dict(watch.os.environ, TASKLET_RESULT_PATH=out), patch.object(
            watch, "run", side_effect=RuntimeError("sensitive")
        ):
            self.assertEqual(watch.main(), 1)
            report = (Path(out) / "report.json").read_text()
            self.assertNotIn("sensitive", report)
            self.assertEqual(json.loads(report)["errors"], 1)


class NotificationTests(TestCase):
    def setUp(self):
        self.row = {
            "github": "https://github.com/ytsaurus/ytsaurus/pull/1932",
            "file": c.FILE,
            "version": "1.2.18",
            "decision": "кандидат на импорт",
        }
        self.report = {"results": [self.row], "errors": 0}
        self.history = []
        self.sent = []
        self.deliver = True
        self.entry = {"method": "yachats", "resolved_target": "ogorbacheva", "success": True, "done_at": 1}

    def fake_jns(self, url, *, token, payload=None):
        self.assertEqual(token, "fake")
        if url.startswith(watch.JNS + "history?"):
            return {"entries": self.history}
        if url.startswith(watch.JNS + "status?"):
            self.assertIn(self.sent[-1]["request_id"], url)
            return {"messages": [self.history[-1]]}
        self.assertEqual(url, "https://jns.yandex-team.ru/api/messages/send")
        self.sent.append(payload)
        self.history.append(
            dict(
                self.entry,
                labels=payload["labels"],
                request_id=payload["request_id"],
                done_at=len(self.sent),
                success=self.deliver,
            )
        )
        return {"accepted": [{"resolved_target": "ogorbacheva"}], "errors": []}

    def send(self):
        with patch.object(watch, "fetch", side_effect=self.fake_jns), patch.object(watch.time, "sleep"):
            watch.notify(self.report, "fake")

    def test_only_personal_and_on_change(self):
        self.send()
        first = self.sent[0]
        self.assertEqual(first["recipient"], {"yachats": {"internal": [{"login": "ogorbacheva"}]}})
        self.assertEqual((first["project"], first["template"]), ("yt_docs", "release_notes_watch"))
        self.assertIn(self.row["github"], first["params"]["message"]["string_value"])
        self.assertIn("1.2.18", first["params"]["message"]["string_value"])
        self.row.update(updated_last_day=True, editorial={"ok": True, "reason": "Другой текст"})
        self.send()
        self.assertEqual(len(self.sent), 1)
        self.row.update(
            decision="ручная проверка",
            reason="Есть редакторские замечания",
            editorial={"ok": False, "reason": "Ошибка @all https://example.org"},
        )
        self.send()
        comment = self.sent[-1]["params"]["message"]["string_value"]
        self.assertIn("Ошибка", comment)
        self.assertNotIn("@all", comment)
        self.assertNotIn("example.org", comment)
        self.row["editorial"]["reason"] = "Иная формулировка"
        self.send()
        self.assertEqual(len(self.sent), 2)
        self.row.update(decision="кандидат на импорт", reason="")
        self.send()
        self.assertEqual(len({p["request_id"] for p in self.sent}), 3)

    def test_failed_delivery_can_be_retried(self):
        self.deliver = False
        self.assertRaises(watch.ServiceError, self.send)
        self.deliver = True
        self.send()
        self.assertNotEqual(self.sent[0]["request_id"], self.sent[1]["request_id"])
        self.send()
        self.assertEqual(len(self.sent), 2)

    def test_history_pagination_and_test_message(self):
        self.report.update(results=[], error="Сбой проверки")
        self.history.append(dict(self.entry, labels={"source": "release_notes_test"}))
        self.send()
        self.send()
        self.assertEqual(len(self.sent), 1)
        pages = [{"entries": [], "has_more": True, "next_page_token": "second"}, {"entries": self.history}]
        with patch.object(watch, "fetch", side_effect=pages) as fetch:
            watch.notify(self.report, "fake")
            self.assertIn("page_token=second", fetch.call_args.args[0])

    def status_only(self, url, *, token, payload=None):
        if url.startswith(watch.JNS + "history?"):
            raise watch.HistoryDenied("JNS history HTTP 403")
        if url.startswith(watch.JNS + "status?"):
            return {"messages": [row for row in self.history if row["request_id"] in url]}
        return self.fake_jns(url, token=token, payload=payload)

    def test_status_only_delivery(self):
        with patch.object(watch, "fetch", side_effect=self.status_only), patch.object(watch.time, "sleep"):
            self.deliver = False
            self.assertRaises(watch.ServiceError, watch.notify, self.report, "fake")
            self.deliver = True
            watch.notify(self.report, "fake")
            self.assertEqual(len(self.report["notifications"]), 1)
            watch.notify(self.report, "fake")
            self.assertEqual(self.report["notification_mode"], "status_only")
            self.assertEqual(len(self.sent), 2)
            self.row["decision"] = "ручная проверка"
            watch.notify(self.report, "fake")
            self.assertEqual(len({p["request_id"] for p in self.sent}), 3)

    def test_no_send_without_status(self):
        for response in (
            {"messages": [dict(self.entry, done_at=0)]},
            {"messages": [dict(self.entry, method="email")]},
            {},
            watch.ServiceError("status HTTP 403"),
        ):
            with patch.object(watch, "fetch", side_effect=[watch.HistoryDenied(), response]) as fetch:
                self.assertRaises(watch.ServiceError, watch.notify, self.report, "fake")
                self.assertEqual(fetch.call_count, 2)
                for call in fetch.call_args_list:
                    self.assertNotIn("payload", call.kwargs)

    def test_history_denied_only_on_history_endpoint(self):
        for method, expected in (("history", watch.HistoryDenied), ("status", watch.ServiceError)):
            url = watch.JNS + method + "?project=yt_docs"
            with patch.object(watch.request, "build_opener") as opener:
                opener.return_value.open.side_effect = watch.error.HTTPError(url, 403, "private", {}, None)
                with self.assertRaises(expected) as ctx:
                    watch.fetch(url, token="fake")
                self.assertIs(type(ctx.exception), expected)
                self.assertNotIn("private", str(ctx.exception))

    def test_preserve_results_when_history_unavailable(self):
        import json
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as out, patch.dict(
            watch.os.environ, TASKLET_RESULT_PATH=out, JNS_TOKEN="sensitive"
        ), patch.object(watch, "run", side_effect=lambda r: r.update(self.report)), patch.object(
            watch, "fetch", side_effect=RuntimeError("sensitive")
        ) as fetch:
            self.assertEqual(watch.main(send_notifications=True), 1)
            fetch.assert_called_once()
            raw = (Path(out) / "report.json").read_text()
            self.assertNotIn("sensitive", raw)
            self.assertEqual(json.loads(raw)["results"], [self.row])
            self.assertEqual(json.loads(raw)["notification_error"], "RuntimeError")
