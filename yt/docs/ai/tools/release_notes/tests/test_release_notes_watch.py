"""Локальные тесты без сетевых обращений."""

import json
from pathlib import Path
import re
import tempfile
from copy import deepcopy
from unittest import TestCase
from unittest.mock import Mock, patch

from yt.docs.ai.tools.release_notes import release_notes_policy as c
from yt.docs.ai.tools.release_notes import release_notes_watch as watch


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
        return c.verify_file(self.old, [("1.2.18", self.block)], self.file, self.base, self.raw)

    def test_candidate(self):
        self.assertEqual(c.metadata(self.pr), "a" * 40)
        self.assertEqual(c.blocks(self.file), [("1.2.18", self.block)])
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
            self.raw,
            self.release,
            {"sha": self.base},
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
            watch, "arc", side_effect=[self.old, '+{% cut "**1.2.18**" %}']
        ), patch.object(watch, "active", return_value=(123, "a", "b")), patch.object(watch, "editorial") as model:
            with self.assertRaisesRegex(c.Review, "дубль"):
                watch.inspect(1932, [], {1: {}}, "trunk", {})
            model.assert_not_called()

    def batch(self):
        def note(version, name="java-sdk"):
            component = c.COMPONENTS[name]
            tag = component.tag(version)
            release = self.release | {
                "tag_name": tag,
                "html_url": f"https://github.com/ytsaurus/{component.repo}/releases/tag/{tag}",
            }
            self.releases["releases/tags/" + tag] = release
            return c.expected_release(release, version, component)

        self.releases = {}
        # Один номер у разных компонентов допустим.
        self.texts = {
            c.FILE: note("1.2.19") + note("1.2.18"),
            c.DIRECTORY + "/python-sdk.md": note("1.2.18", "python-sdk"),
        }
        self.files = []
        self.patches = {}
        self.final = {}
        for name, text in self.texts.items():
            self.final[name] = self.old.replace(c.MARKER, c.MARKER + text)
            sha = c.blob(self.final[name])
            count = text.count("\n")
            patch_text = f"@@ -2,0 +3,{count} @@\n" + "\n".join("+" + line for line in text.splitlines())
            self.files.append(self.file | {"filename": name, "patch": patch_text, "additions": count, "sha": sha})
            self.patches[name] = (
                f"diff --git a/{name} b/{name}\nindex {self.base}..{sha} 100644\n--- a/{name}\n+++ b/{name}\n{patch_text}\n"
            )
        self.pr.update(
            changed_files=2,
            additions=sum(f["additions"] for f in self.files),
            deletions=0,
            updated_at="2026-12-03T08:50:16Z",
        )

    def test_wait_for_access_then_confirm_published_iteration(self):
        self.batch()
        base, merge, trunk = "b" * 40, "c" * 40, "d" * 40
        iteration = (123, base, merge)
        updated = (124, trunk, "e" * 40)
        rows = {
            42: {"author": {"name": "robot-piglet"}, "updated_at": watch.datetime.now(watch.timezone.utc).isoformat()}
        }
        old = {name: self.old for name in self.texts}
        old[c.FILE] = self.old.replace(c.MARKER, c.MARKER + self.block)
        imported = {name: old[name].replace(c.MARKER, c.MARKER + text) for name, text in self.texts.items()}
        responses = [
            self.pr,
            self.files,
            "".join(self.patches.values()),
            *self.releases.values(),
            {"sha": self.base},
            {"sha": self.base},
        ]

        def arc(*args):
            if args[0] == "root":
                return "/arcadia"
            if args[0] == "info":
                return json.dumps({"hash": trunk})
            if args[0] == "status" or args == ("checkout", trunk):
                return ""
            if args[0] == "show":
                rev, name = args[1].split(":")
                return {trunk: old, base: old, merge: imported, updated[2]: self.final}[rev][name]
            if args[:2] == ("diff", "--name-status"):
                return "".join(f"M {name}\n" for name in old)
            if args[:2] == ("diff", "--git"):
                return "".join(
                    f"diff --git a/{name} b/{name}\n--- a/{name}\n+++ b/{name}\n@@ -1 +1 @@\n" for name in old
                )
            self.fail(args)

        env = dict(
            WATCH_ACTION="release-notes-import",
            IMPORT_PR="42",
            IMPORT_DIFF_SET="123",
            IMPORT_MERGE=merge,
            FIX_EXACT_DUPLICATES="true",
        )
        details = {
            "description": "GitHub-Pr-Id: https://github.com/ytsaurus/ytsaurus/pull/1951",
            "auto_merge": "disabled",
        }
        report = {"results": [], "errors": 0}
        with patch.dict(watch.os.environ, env), patch.object(watch, "details", return_value=details), patch.object(
            watch, "arc", side_effect=arc
        ), patch.object(watch, "active", return_value=iteration) as active, patch.object(
            watch, "gh", side_effect=responses
        ) as gh, patch.object(
            watch, "snapshot", return_value=(iteration, "disabled")
        ) as snapshot, patch.object(
            watch.repair, "publish", side_effect=watch.repair.WaitingForAccess("Нужен доступ")
        ) as publish:
            watch.check_pairs(report, rows, base, (42, iteration))
            waiting = report["results"][0]
            self.assertEqual(waiting["decision"], "ожидаю доступа")
            self.assertEqual(waiting["waiting_for_access"], watch.repair.ROBOT)
            self.assertIn("1.2.18", waiting["duplicate_patch"])
            self.assertIn("access-123", next(watch.notifications(report))[0])
            gh.side_effect = responses
            publish.side_effect = None
            publish.return_value = "f" * 40
            snapshot.side_effect = [(iteration, "disabled"), (updated, "disabled")]
            active.side_effect = [iteration, iteration, updated]
            with patch.dict(
                watch.os.environ,
                WATCH_ACTION="release-notes-retry",
                TARGET_REVISION=trunk,
                IMPORT_PR="",
                IMPORT_DIFF_SET="",
                IMPORT_MERGE=trunk,
                ARCADIA_PATH="/arcadia",
            ), patch.object(watch, "reviews", return_value=rows), patch.object(
                watch.repair, "target", return_value="shared"
            ):
                watch.run(report)
            fixed = report["results"][1]
            self.assertEqual(fixed["repaired_iteration"], 124)
            self.assertEqual(fixed["decision"], "точный дубль удалён")
            self.assertEqual(publish.call_args.args[6], {c.FILE: self.final[c.FILE]})
            self.assertEqual(publish.call_args.args[-1], trunk)

    def test_scheduled_import_waiting_for_ci_without_write_access(self):
        base, merge = "b" * 40, "c" * 40
        iteration = (123, base, merge)
        self.pr.update(additions=self.file["additions"], deletions=0, updated_at="2026-12-15T11:32:33Z")
        rows = {
            42: {"author": {"name": "robot-piglet"}, "updated_at": watch.datetime.now(watch.timezone.utc).isoformat()}
        }
        github = [
            self.pr,
            [self.file],
            self.raw,
            self.release,
            {"sha": self.base},
            {
                "total_count": 1,
                "check_runs": [
                    {
                        "name": "build-docs",
                        "app": {"slug": "github-actions"},
                        "head_sha": self.pr["head"]["sha"],
                        "conclusion": "success",
                    }
                ],
            },
            self.pr,
            self.release,
        ]

        def arc(*args):
            if args[0] == "root":
                return "/arcadia"
            if args[0] == "info":
                return json.dumps({"hash": base})
            if args[0] == "status":
                return ""
            if args[:2] == ("diff", "--name-status"):
                return f"M {c.FILE}\n"
            if args[:2] == ("diff", "--git"):
                return re.sub(r"^index .*\n", "", self.raw, flags=re.M)
            if args[0] == "show":
                return self.old if args[1].startswith(base) else self.old.replace(c.MARKER, c.MARKER + self.block)
            self.fail(args)

        details = {
            "description": "GitHub-Pr-Id: https://github.com/ytsaurus/ytsaurus/pull/1953",
            "auto_merge": "disabled",
        }
        pending = [
            {"type": "build", "required": True, "status": "unknown"},
            {"type": "services_configured", "required": True, "status": "pending"},
        ]
        state = {
            "active_diff_set": {"id": 123, "status": "published"},
            "ci_checks_button": {"status": "available", "last_launch": None},
        }
        env = dict(
            WATCH_ACTION="release-notes-retry",
            TARGET_REVISION=base,
            IMPORT_MERGE=base,
            IMPORT_PR="",
            IMPORT_DIFF_SET="",
            FIX_EXACT_DUPLICATES="true",
            ARCADIA_PATH="/arcadia",
        )
        with patch.dict(watch.os.environ, env), patch.object(watch, "reviews", return_value=rows), patch.object(
            watch, "details", return_value=details
        ), patch.object(watch, "active", return_value=iteration), patch.object(
            watch, "snapshot", return_value=(iteration, "disabled")
        ), patch.object(
            watch, "api"
        ) as api, patch.object(
            watch, "arc", side_effect=arc
        ), patch.object(
            watch, "gh"
        ) as gh, patch.object(
            watch.repair, "target"
        ) as target, patch.object(
            watch.repair, "publish"
        ) as publish, patch.object(
            watch, "editorial"
        ) as model:
            for checks, final, expected in [
                (pending, state, "нужно запустить CI"),
                (pending, state | {"ci_checks_button": {"status": "started"}}, "ручная проверка"),
                (pending, state | {"active_diff_set": {"id": 124, "status": "published"}}, "ручная проверка"),
                ([pending[0] | {"status": "skipped"}], state, "ручная проверка"),
                ([pending[0] | {"status": "failure"}], state, "ручная проверка"),
            ]:
                report = {"results": [], "errors": 0}
                api.side_effect = [checks, [], state, final]
                gh.side_effect = github
                watch.run(report)
                row = report["results"][0]
                self.assertEqual(row["decision"], expected)
                self.assertTrue(row["content_verified"])
                self.assertEqual("All" in next(watch.notifications(report))[2], expected == "нужно запустить CI")
            target.assert_not_called()
            publish.assert_not_called()
            model.assert_not_called()

    def test_batch_candidate(self):
        self.batch()
        run = {
            "app": {"slug": "github-actions"},
            "name": "build-docs",
            "head_sha": self.pr["head"]["sha"],
            "conclusion": "success",
        }

        def github(path, repo=c.REPO, diff=False):
            if diff:
                return "".join(reversed(list(self.patches.values())))
            if path == "pulls/1951":
                return self.pr
            if path.startswith("pulls/1951/files"):
                return self.files
            if path.startswith("contents/"):
                return {"sha": self.base}
            if path.startswith("commits/"):
                return {"total_count": 1, "check_runs": [run]}
            return self.releases[path]

        with patch.object(watch, "gh", side_effect=github), patch.object(
            watch, "reviews", return_value={}
        ), patch.object(watch, "arc", return_value=self.old), patch.object(
            watch, "editorial", return_value={"ok": True, "reason": "Проверено"}
        ) as model:
            result = {}
            self.assertEqual(watch.inspect(1951, [], {}, "trunk", result), "кандидат на импорт")
            self.assertEqual(len(result["releases"]), 3)
            self.assertEqual(model.call_count, 3)
            model.side_effect = [{"ok": True}, {"ok": False, "reason": "Ошибка"}, {"ok": True}]
            with self.assertRaisesRegex(c.Review, "редакторские"):
                watch.inspect(1951, [], {}, "trunk", {})
            self.files[1]["sha"] = "c" * 40
            with self.assertRaisesRegex(c.Review, "Итоговый файл"):
                watch.inspect(1951, [], {}, "trunk", {})

    def test_duplicate_and_invalid_release_in_one_report(self):
        self.batch()
        self.releases["releases/tags/python/ytsaurus-client/1.2.18"]["draft"] = True
        responses = [self.pr, self.files, "".join(self.patches.values()), *self.releases.values()]
        report = {}
        with patch.object(watch, "gh", side_effect=responses), patch.object(
            watch, "arc", side_effect=[self.old + self.block, self.old]
        ), patch.object(watch, "editorial") as model:
            with self.assertRaises(c.Review) as error:
                watch.inspect(1951, [], {}, "trunk", report)
            self.assertEqual(report["duplicates"], ["java-sdk 1.2.18 — trunk"])
            self.assertEqual(len(report["releases"]), 3)
            self.assertIn("java-sdk 1.2.18", str(error.exception))
            self.assertIn("python-sdk 1.2.18", str(error.exception))
            model.assert_not_called()

    def test_missing_repeated_or_unlisted_file(self):
        self.batch()
        for files in (self.files[:1], [self.file, self.file], [self.file, self.file | {"filename": "yt/docs/a.yaml"}]):
            self.assertRaises(c.Review, c.insertions, self.pr, files)
        for raw in (self.raw, self.raw * 2, self.raw + "".join(self.patches.values())):
            self.assertRaises(c.Review, c.split_diff, raw, self.texts)

    def test_repeated_reordered_or_partial_version(self):
        self.batch()
        f = self.files[0]
        for patch_text in (
            f["patch"].replace("1.2.18", "1.2.19"),
            f["patch"].replace("1.2.19", "1.2.16"),
            f["patch"].replace("{% endcut %}", "text", 1),
        ):
            self.assertRaises(c.Review, c.blocks, f | {"patch": patch_text})
        older = self.old.replace("1.2.17", "1.2.18")
        with self.assertRaisesRegex(c.Review, "1.2.18 уже"):
            c.verify_file(older, c.blocks(f), f, self.base, self.patches[c.FILE])

    def test_duplicate_in_other_import_is_component_specific(self):
        self.batch()
        entries = c.insertions(self.pr, self.files)
        report = {}
        originals = {name: self.old for name in entries}
        originals[c.FILE] += "Сравнить с 1.2.18"

        def diff(cmd, base, head, name):
            return '+{% cut "**1.2.18**" %}' if name == c.FILE else "+Сравнить 1.2.18"

        with patch.object(watch, "active", return_value=(123, "a", "b")) as active, patch.object(
            watch, "arc", side_effect=diff
        ):
            watch.check_duplicates(entries, originals, {42: {}, 43: {}}, [42], report)
            active.assert_called_once_with(43)
        self.assertEqual(report["duplicates"], ["java-sdk 1.2.18 — Arcanum #43"])

    def test_exact_import_and_duplicate_in_merge_result(self):
        self.batch()

        def arc(cmd, *args):
            if cmd == "show":
                rev, name = args[0].split(":")
                return self.old if rev == "base" else self.final[name]
            if args[0] == "--name-status":
                return "".join(f"M {name}\n" for name in reversed(self.final))
            return "".join(re.sub(r"^index .*\n", "", patch_text, flags=re.M) for patch_text in self.patches.values())

        originals = {name: self.old for name in self.final}
        result = {
            "releases": [
                {"file": name, "version": v}
                for name, blocks in c.insertions(self.pr, self.files).items()
                for v, _ in blocks
            ]
        }
        with patch.object(watch, "arc", side_effect=arc), patch.object(
            watch, "api", side_effect=[[{"required": True, "status": "success"}], []]
        ):
            watch.verify_import(42, (1, "base", "head"), self.files, originals, result)
            self.final[c.FILE] += self.block
            with self.assertRaisesRegex(c.Review, "1.2.18.*продублирована"):
                watch.verify_import(42, (1, "base", "head"), self.files, originals, result)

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
        self.assertRaises(c.Review, c.insertions, {"changed_files": 2}, [self.file, extra])

    def test_scope_and_integrity(self):
        for delta in [
            {"filename": c.DIRECTORY + "/unknown.md"},
            {"status": "renamed"},
            {"deletions": 1},
            {"additions": 999},
            {"status": "added"},
        ]:
            self.assertRaises(
                c.Review,
                c.insertions,
                self.pr | {"additions": self.file["additions"], "deletions": 0},
                [self.file | delta],
            )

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
        comp = c.FILES[c.DIRECTORY + "/flow.md"]
        fields = {"Release date": "**Release date:** 2026-09-26"}
        self.assertEqual(c.description("**Release date:** 2026-09-26\n\nText", comp, fields), "Text")
        self.assertRaises(c.Review, c.description, "**Release date:** 2026-09-28\n\nText", comp, fields)


class DuplicateRepairTests(TestCase):
    def setUp(self):
        self.base = "a" * 40
        self.merge = "b" * 40
        self.head = "c" * 40
        self.commit = "d" * 40
        self.it = (123, self.base, self.merge)
        self.branch = "users/robot-piglet/submit-87db4ca1-b15debcc-a7bc5cf4-e75cd344"
        self.meta = {
            "id": 42,
            "status": "open",
            "auto_merge": "disabled",
            "author": {"name": "robot-piglet"},
            "vcs": {"from_branch": self.branch, "to_branch": "trunk"},
            "shared_type": "for_some",
            "shared_users": [{"name": watch.repair.ROBOT}],
        }
        self.active = {"id": 123, "commit_ids": {"base": self.base, "merge": self.merge, "head": self.head}}
        self.block = '{% cut "**1.2.18**" %}\n\nSome text\n\n{% endcut %}\n\n\n'
        self.new = self.block.replace("1.2.18", "1.2.19")
        self.old = c.MARKER + self.block
        self.originals = {c.FILE: self.old}
        self.imported = {c.FILE: c.MARKER + self.new + self.block * 2}
        self.fixed = {c.FILE: c.MARKER + self.new + self.block}
        self.entries = {c.FILE: [("1.2.19", self.new), ("1.2.18", self.block)]}
        self.calls = []
        self.current = self.base

    def fake_arc(self, *args):
        self.calls.append(args)
        if args[0] == "user-info":
            return json.dumps({"effective_login": watch.repair.ROBOT})
        if args[0] == "info":
            return json.dumps({"hash": self.current})
        if args[0] == "checkout":
            self.current = args[-1]
        if args[0] == "commit":
            self.current = self.commit
        if args[0] == "merge-base":
            return self.head
        if args[0] == "show":
            rev, name = args[1].split(":")
            return {self.base: self.originals, self.merge: self.imported, self.commit: self.fixed}[rev][name]
        if args[:2] == ("diff", "--git"):
            return f"diff --git a/{c.FILE} b/{c.FILE}\n--- a/{c.FILE}\n+++ b/{c.FILE}\n@@ -1 +1 @@\n"
        if args[:3] == ("diff", "--name-status", self.base):
            return f"M {c.FILE}\n"
        if args[:2] == ("diff", "--cached"):
            return c.FILE
        return ""

    def test_exact_only_and_idempotent(self):
        base, repeated = c.separate_existing(self.old, self.entries[c.FILE])
        self.assertEqual((base, repeated), (c.MARKER, self.block))
        imported, fixed = watch.repair.prepare(self.fake_arc, self.it, self.originals, self.entries, {c.FILE: repeated})
        self.assertEqual(fixed, self.fixed)
        self.assertEqual(watch.repair.patch_text(imported, fixed).count("\n-"), self.block.count("\n"))
        self.assertIsNone(c.exact_correction(fixed[c.FILE], self.old, self.entries[c.FILE], repeated))
        for bad in (self.old.replace("Some text", "Edited"), self.old + self.block):
            self.assertRaises(c.Review, c.separate_existing, bad, self.entries[c.FILE])
        for bad in (imported[c.FILE] + "extra", imported[c.FILE].replace("Some text", "Edited", 1)):
            self.assertRaises(c.Review, c.exact_correction, bad, self.old, self.entries[c.FILE], repeated)

    def publish(self, api):
        with tempfile.TemporaryDirectory() as root, patch.dict(watch.os.environ, ARCADIA_PATH=root):
            path = Path(root) / c.FILE
            path.parent.mkdir(parents=True)
            path.write_text(self.imported[c.FILE])
            commit = watch.repair.publish(
                self.fake_arc,
                api,
                42,
                self.it,
                self.originals,
                self.imported,
                self.fixed,
                lambda: self.calls.append(("recheck",)),
                self.current,
            )
            self.assertEqual(path.read_text(), self.fixed[c.FILE])
            return commit

    def test_publication_requires_unchanged_shared_head(self):
        api = Mock(side_effect=[self.meta, self.active, self.meta, self.active])
        self.assertEqual(self.publish(api), self.commit)
        self.assertEqual(self.calls[-2:], [("recheck",), ("push", "--publish", "-u", self.branch)])
        self.assertEqual([x for x in self.calls if x[0] == "add"], [("add", c.FILE)])

    def test_no_access_auto_merge_or_wrong_branch(self):
        for delta in [
            {"shared_users": []},
            {"auto_merge": "on_satisfied_requirements"},
            {"vcs": {"from_branch": "users/other/pr", "to_branch": "trunk"}},
        ]:
            self.assertRaises(c.Review, self.publish, Mock(return_value=self.meta | delta))
        self.assertEqual(self.calls, [])

    def test_changed_iteration_no_push(self):
        self.assertRaises(
            c.Review, self.publish, Mock(side_effect=[self.meta, self.active, self.meta, self.active | {"id": 124}])
        )
        self.assertIn(("recheck",), self.calls)
        self.assertNotIn("push", [x[0] for x in self.calls])

    def test_access_does_not_limit_discovery_or_authorize_unrelated_writes(self):
        rows = {
            42: self.meta | {"updated_at": watch.datetime.now(watch.timezone.utc).isoformat()},
            99: {"author": {"name": "other"}},
        }
        with patch.object(watch, "active", return_value=self.it) as active:
            self.assertEqual(list(watch.scheduled_imports(rows)), [(42, self.it)])
            active.assert_called_once_with(42)
        for delta in [
            {"shared_users": []},
            {"shared_type": "for_all"},
            {"status": "merged"},
            {"auto_merge": "on_satisfied_requirements"},
        ]:
            self.assertRaises(c.Review, watch.repair.target, Mock(return_value=self.meta | delta), 42)
        self.assertTrue(watch.repair.has_new_duplicate(self.fake_arc, self.it))
        for text in [
            self.fixed[c.FILE],
            self.imported[c.FILE].replace("Some text", "Edited", 2),
            self.old + self.block,
        ]:
            self.imported[c.FILE] = text
            self.assertFalse(watch.repair.has_new_duplicate(self.fake_arc, self.it))

    def test_old_imports_only_retried_for_authorized_duplicates(self):
        rows = {42: self.meta | {"updated_at": "2025-01-01T00:00:00Z"}}
        with patch.object(watch, "active", return_value=self.it) as active, patch.object(
            watch, "api"
        ) as api, patch.object(watch, "arc", side_effect=self.fake_arc):
            api.return_value = self.meta | {"shared_users": []}
            self.assertEqual(list(watch.scheduled_imports(rows)), [])
            active.assert_not_called()
            api.return_value = self.meta
            self.assertEqual(list(watch.scheduled_imports(rows)), [(42, self.it)])
            self.imported = self.fixed
            self.assertEqual(list(watch.scheduled_imports(rows)), [])

    def test_new_trunk_and_revoked_access(self):
        self.current = "e" * 40
        original_arc = self.fake_arc

        def arc(*args):
            if args == ("merge-base", self.base, self.current) and self.current == "e" * 40:
                return self.base
            if args[:4] == ("diff", "--name-status", self.base, "e" * 40):
                return ""
            return original_arc(*args)

        with patch.object(self, "fake_arc", side_effect=arc):
            api = Mock(side_effect=[self.meta, self.active, self.meta | {"shared_users": []}])
            self.assertRaises(watch.repair.WaitingForAccess, self.publish, api)
        self.assertIn("commit", [x[0] for x in self.calls])
        self.assertNotIn("push", [x[0] for x in self.calls])

    def test_other_base_never_checked_out(self):
        self.current = "e" * 40
        self.assertRaisesRegex(c.Review, "База импорта", self.publish, Mock(side_effect=[self.meta, self.active]))
        self.assertNotIn("checkout", [x[0] for x in self.calls])

    def test_empty_change_not_published(self):
        self.fixed = self.originals
        self.assertRaises(c.Review, self.publish, Mock(side_effect=[self.meta, self.active]))
        self.assertNotIn("checkout", [x[0] for x in self.calls])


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

    def test_schedule_with_no_piglet_import_does_not_scan_github(self):
        env = self.env | {
            "WATCH_ACTION": "release-notes-retry",
            "IMPORT_PR": "",
            "IMPORT_DIFF_SET": "",
            "IMPORT_MERGE": self.base,
            "FIX_EXACT_DUPLICATES": "true",
        }
        report = {"results": [], "errors": 0}
        with patch.dict(watch.os.environ, env), patch.object(
            watch, "arc", side_effect=["/arcadia", json.dumps({"hash": self.base}), ""] * 3
        ), patch.object(watch, "reviews", return_value={42: {"author": {"name": "other"}}}), patch.object(
            watch, "gh"
        ) as github:
            watch.run(report)
            self.assertEqual(list(watch.notifications(report)), [])
            for bad in [{"IMPORT_PR": "42"}, {"FIX_EXACT_DUPLICATES": "false"}]:
                with patch.dict(watch.os.environ, bad):
                    self.assertRaises(watch.ServiceError, watch.run, report)
            github.assert_not_called()

    def test_only_triggering_pair(self):
        report, inspect = self.run_event([self.iteration, self.iteration])
        inspect.assert_called_once_with(1932, [42], self.rows, self.base, report["results"][0], retry=None)
        self.assertEqual((report["import_pr"], report["diff_set"]), (42, 123))
        self.assertEqual(report["results"][0]["decision"], "ручная проверка")

    def test_same_source_is_still_ambiguous(self):
        self.sources[43] = 1932
        report, inspect = self.run_event([self.iteration, self.iteration])
        inspect.assert_called_once_with(1932, [42, 43], self.rows, self.base, report["results"][0], retry=None)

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
            self.assertRaises(
                c.Review, watch.verify_import, 42, (1, "a", "b"), [{"filename": c.FILE}], {c.FILE: ""}, {}
            )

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

    def test_same_decision_after_import_is_a_new_notification(self):
        for fetch in (self.fake_jns, self.status_only):
            with self.subTest(fetch=fetch.__name__), patch.object(watch, "fetch", side_effect=fetch), patch.object(
                watch.time, "sleep"
            ):
                self.history.clear()
                self.sent.clear()
                self.row.update(decision="ручная проверка", reason="Проверьте CI", imports=[])
                for imports in ([], [], ["https://a.yandex-team.ru/review/42"], ["https://a.yandex-team.ru/review/42"]):
                    self.row["imports"] = imports
                    watch.notify(self.report, "fake")
                self.assertEqual(len(self.sent), 2)
                self.assertNotEqual(self.sent[0]["request_id"], self.sent[1]["request_id"])
                self.assertIn("GitHub PR #1932", self.sent[0]["params"]["message"]["string_value"])
                self.assertIn("Аркадия PR #42", self.sent[1]["params"]["message"]["string_value"])
                self.assertIn(self.row["imports"][0], self.sent[1]["params"]["message"]["string_value"])

    def test_ci_prompt_once_per_import_iteration(self):
        self.row.update(
            imports=["https://a.yandex-team.ru/review/42"],
            iteration=123,
            decision="нужно запустить CI",
            reason="All → Run now",
        )
        with patch.object(watch, "fetch", side_effect=self.status_only), patch.object(watch.time, "sleep"), patch.dict(
            watch.os.environ, JNS_TOKEN="fake"
        ):
            for _ in range(2):
                watch.notify(self.report, "fake")
            self.assertEqual(len(self.sent), 1)
            self.assertIn("Нужно запустить CI", self.sent[0]["params"]["message"]["string_value"])
            self.assertFalse(watch.editorial_notified(self.row))
            self.row.update(decision="импорт сверен, требуется preview", reason="")
            watch.notify(self.report, "fake")
            self.assertTrue(watch.editorial_notified(self.row))
            self.row.update(iteration=124, decision="нужно запустить CI", reason="All → Run now")
            self.assertFalse(watch.editorial_notified(self.row))
            watch.notify(self.report, "fake")
            self.assertEqual(len(self.sent), 3)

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
