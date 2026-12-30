"""Черновики и обязательные замечания. Arc, Arcanum, модель и сборка работают в памяти."""

import copy
import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from yt.docs.ai.tools.yql_sync_v2 import ci_step, discussion, publisher, queue_state, sandbox_state
from yt.docs.ai.tools.yql_sync_v2.agent import digest
from yt.docs.ai.tools.yql_sync_v2.discover import CHECKPOINT, SOURCE
from yt.docs.ai.tools.yql_sync_v2.example import SNAP, PAGE, ExampleRepository, ExampleAgent
from yt.docs.ai.tools.yql_sync_v2.pipeline import STAGES, run_stage, sha
from yt.docs.ai.tools.yql_sync_v2.repository import EN, TARGET, Repository, metadata


class DraftRobot(ExampleAgent):
    """Тестовые строки нужны для проверки адресации, включая общую страницу нескольких PR."""

    def __call__(self, stage, key, payload, identity):
        if stage != "edit":
            return super().__call__(stage, key, payload, identity)
        files, outcomes = {}, []
        for claim, row in zip(payload["claims"], payload["decisions"], strict=True):
            action = row["public"]["decision"]
            if action == "skip":
                outcomes.append(dict(id=claim["id"], action="skipped", reason="Пропуск по решению"))
                continue
            paths = [h["target"] for item in payload["changes"] for h in item["hunks"] if h["editable"]]
            ru = paths[0]
            en = EN + ru[len(TARGET) :]
            token = digest([claim["claim"], claim["commit"]])[:12]
            line = f"Условие {token}."
            for path, text in [(ru, line), (en, f"Condition {token}.")]:
                old = payload["pages"][path]["text"]
                f = files.setdefault(path, dict(path=path, before_sha256=sha(old), after=old or ""))
                f["after"] += ("- name: " if path.endswith(".yaml") else "") + text + "\n"
            outcomes.append(
                dict(
                    id=claim["id"],
                    action="proposed" if action == "manual" else "edited",
                    audience="public",
                    path=ru,
                    paths=[ru, en],
                    reason="Уточнение",
                    quote=line,
                )
            )
        return (
            dict(
                pr_title="Условия выполнения запросов",
                pr_summary="Уточнили условия.",
                outcomes=outcomes,
                files=list(files.values()),
            ),
            [],
        )


class Workspace(ExampleRepository):
    def __init__(self, path, batch):
        super().__init__()
        self.path = path.resolve()
        self.snapshot = self.head = batch["snapshot"]
        self.data[CHECKPOINT] = batch["merged_checkpoint"] + ";" + SOURCE + "\n"
        self.trees = {self.head: self.data}
        self.commits, self.prs, self.commands, self.staged = {}, {}, [], set()
        for name, value in self.data.items():
            dest = self.path / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(value)

    def imports(self, status="open"):
        return list(self.prs.values())

    stack = Repository.stack
    cursor = Repository.cursor

    def ancestor(self, old, new):
        return True

    def optional(self, rev, path):
        return self.trees.get(self.head if rev == "HEAD" else rev, self.data).get(path)

    def read(self, rev, path):
        return self.optional(rev, path) or "Тестовое подтверждение"

    def arc(self, *cmd):
        self.commands.append(cmd)
        if cmd[0] in ("fetch", "status", "checkout"):
            return b""
        if cmd[0] == "rev-parse":
            return {"HEAD": self.head, "HEAD~1": getattr(self, "base", None), "arcadia/trunk": self.snapshot}[
                cmd[1]
            ].encode()
        if cmd[0] == "add":
            self.staged.add(cmd[1])
            return b""
        if cmd[:2] == ("diff", "--cached") or "--base" in cmd:
            return "\n".join(sorted(self.staged)).encode()
        if cmd[0] == "commit":
            self.base = self.head
            self.head = digest([self.head, cmd])[:40]
            self.trees[self.head] = {**self.trees[self.base], **{p: (self.path / p).read_text() for p in self.staged}}
            self.commits[self.head] = dict(
                commit=self.head,
                parents=[self.base],
                author=discussion.ROBOT,
                message=Path(cmd[cmd.index("-F") + 1]).read_text(),
            )
            self.staged.clear()
            return b""
        if cmd[0] == "log":
            return json.dumps(self.commits[cmd[-1]]).encode()
        if cmd[:2] == ("pr", "create"):
            assert "--publish=disabled" in cmd and "--publish" not in cmd and "--wait" in cmd
            assert cmd.count("--reviewer") == 1 and cmd[cmd.index("--reviewer") + 1] == "ogorbacheva"
            pr = 500 + len(self.prs)
            text = Path(cmd[cmd.index("-F") + 1]).read_text().split("\n\n", 1)[1]
            record = dict(
                id=pr,
                status="open",
                author=discussion.ROBOT,
                to_branch="trunk",
                reviewers=["ogorbacheva"],
                from_branch=cmd[cmd.index("--push") + 1],
                from_id=self.head,
                description=text,
                url=f"https://a.yandex-team.ru/review/{pr}",
            )
            self.prs[pr] = record
            self.open_stack = self.stack(self.snapshot)[1]
            return record["url"].encode()
        if cmd[:2] == ("pr", "status"):
            return json.dumps(self.prs[int(cmd[-1])]).encode()
        raise AssertionError(cmd)


class Arcanum:
    def __init__(self, repo):
        self.repo, self.rows, self.posts = repo, {}, []
        self.failure = None
        self.diff_status = "draft"

    def __call__(self, path, data=None):
        pr = int(re.search(r"/(\d+)(?:/|\?)", path)[1])
        assert pr in self.repo.prs, "Обращение не к импортному PR"
        rows = self.rows.setdefault(pr, [])
        if "/pull-request/" in path:
            return rows
        if "/review-requests/" in path:
            return dict(diff_sets=[dict(id=pr, status=self.diff_status)])
        tree = self.repo.trees[self.repo.prs[pr]["from_id"]]
        if "/changelist" in path:
            return [dict(path=p, entry_id="entry:" + p) for p in tree]
        assert "/comment?" in path and data["is_issue"] and not data["is_draft"] and data["side"] == "new"
        name = data["entry_id"].removeprefix("entry:")
        assert tree[name].splitlines()[data["line"] - 1]
        if self.failure == len(self.posts):
            raise OSError("Arcanum недоступен")
        row = dict(
            id=1000 + len(self.posts),
            author=dict(name=discussion.ROBOT),
            content=data["content"],
            anchor=dict(destination_path=name, line=data["line"], side=data["side"]),
            is_draft=False,
            issue_status="open",
        )
        self.posts.append((pr, row))
        rows.append(row)
        return row


def verify_and_build(state, model, directory):
    batch = state["batch"]
    revision = batch["snapshot"]
    repo = Workspace(directory / "verify", batch)
    for stage in ("edit", "verify"):
        state = run_stage(stage, json.loads(json.dumps(state)), repo, model, directory / "work", revision)
    with patch.dict(os.environ, SYNC_BUILD_DOCS="yes", SYNC_STAGE="verify"), patch.object(
        ci_step, "build_docs"
    ) as builds:
        state["verification"]["build"] = ci_step.build_candidate(repo, state, directory)
    state = run_stage("publish", json.loads(json.dumps(state)), repo, model, directory / "work", revision)
    if state["proposal"]["status"] != "skipped":
        ci_step.require_built(state)
    return state, builds.call_count


class DraftTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)

    def prepare(self, counts, launch=None):
        repo, model = ExampleRepository(), DraftRobot()
        repo.rows = [
            dict(repo.rows[0], commit=str(i) * 40, revision=i, attributes={"pr.id": str(40 + i)})
            for i in range(3, 3 + len(counts))
        ]
        state = {}
        for stage in STAGES[:4]:
            state = run_stage(stage, state, repo, model, self.directory / "work", SNAP)
        claims, rows = [], []
        for n, c, d in zip(counts, state["claims"], state["decisions"], strict=True):
            for i in range(max(n, 1)):
                key = c["commit"] + ":" + str(i + 1)
                claims.append(dict(c, id=key, claim=f"Условие для функции {i}"))
                entry = copy.deepcopy(d)
                entry["id"] = key
                if n:
                    for side in ("public", "internal"):
                        entry[side] = dict(
                            decision="skip" if n < 0 else "manual", evidence=[], reason="Нужно уточнение"
                        )
                rows.append(entry)
        state.update(claims=claims, decisions=rows)
        if launch:
            state["batch"]["sync_launch"] = launch
        result, self.builds = verify_and_build(state, model, self.directory)
        self.repo = Workspace(self.directory / "publish", state["batch"])
        self.api = Arcanum(self.repo)
        fake = patch.object(discussion, "request", self.api)
        fake.start()
        self.addCleanup(fake.stop)
        return result

    def test_questions_across_seven_prs_and_repeat(self):
        counts = [2, 5, 1, 0, 6, 1, 1]
        state = self.prepare(counts)
        self.assertEqual(self.builds, 7)
        first = list(publisher.publish_imports(self.repo, state))
        self.assertEqual([len(p["questions"]) for p in first], counts)
        self.assertEqual([len(p["guards"]) for p in first], [0] + [1] * 6)
        self.assertEqual(len({q["marker"] for p in first for q in p["questions"]}), 16)
        self.assertEqual(len(self.api.posts), 22)
        self.assertEqual(len(self.repo.prs), 7)
        again = run_stage(
            "publish",
            {k: v for k, v in state.items() if k != "proposal"},
            self.repo,
            DraftRobot(),
            self.directory,
            SNAP,
        )
        second = list(publisher.publish_imports(self.repo, again))
        self.assertTrue(all(p["status"] == "existing" for p in second))
        self.assertEqual(len(self.api.posts), 22)
        self.assertEqual(len(self.repo.prs), 7)
        self.assertEqual(
            [q["comment_id"] for p in first for q in p["questions"]],
            [q["comment_id"] for p in second for q in p["questions"]],
        )

    def test_resume_partial_discussions_from_original_commit(self):
        state = self.prepare([3, 1])
        self.api.failure = 1
        with self.assertRaises(OSError):
            list(publisher.publish_imports(self.repo, state))
        self.api.failure = None
        node = self.repo.open_stack[0]
        self.assertEqual([b["status"] for b in discussion.resume(self.repo, node)], ["existing", "created", "created"])
        self.assertTrue(all(b["status"] == "existing" for b in discussion.resume(self.repo, node)))
        results = list(publisher.publish_imports(self.repo, state))
        self.assertEqual([p["status"] for p in results], ["existing", "created"])
        self.assertEqual(len(self.api.posts), 5)

    def test_retry_after_draft_creation_when_list_and_status_disagree(self):
        state = self.prepare([2])
        self.api.failure = 0
        with self.assertRaises(OSError):
            list(publisher.publish_imports(self.repo, state))
        self.api.failure = None
        pr = self.repo.prs[500]
        self.assertEqual(pr["status"], "open")
        # В запуске №29 arc pr list вернул draft, а arc pr status — open для того же PR.
        with patch.object(self.repo, "imports", return_value=[dict(pr, status="draft")]):
            (result,) = publisher.publish_imports(self.repo, state)
            self.assertEqual((result["pr"], result["status"]), (500, "existing"))
            self.assertEqual([q["status"] for q in result["questions"]], ["created", "created"])
            pr["status"] = "draft"
            resumed = discussion.resume(self.repo, self.repo.open_stack[0])
            self.assertEqual([q["status"] for q in resumed], ["existing", "existing"])
        self.assertEqual(len(self.api.posts), 2)
        self.assertEqual(sum(cmd[:2] == ("pr", "create") for cmd in self.repo.commands), 1)

    def test_draft_status_does_not_allow_issues_on_published_diff(self):
        state = self.prepare([1])
        self.api.diff_status = "published"
        with self.assertRaisesRegex(ValueError, "черновик"):
            list(publisher.publish_imports(self.repo, state))
        self.repo.prs[500]["status"] = "draft"
        with self.assertRaisesRegex(ValueError, "черновик"):
            discussion.resume(self.repo, self.repo.open_stack[0])
        self.assertFalse(self.api.posts)

    def test_incomplete_card_retries_only_the_first_read_after_creation(self):
        state = self.prepare([1])
        arc = self.repo.arc
        reads = []

        def delayed(*cmd):
            raw = arc(*cmd)
            if cmd[:2] == ("pr", "status") and not reads:
                reads.append(cmd)
                return json.dumps(dict(json.loads(raw), status="draft", from_id="")).encode()
            return raw

        with patch.object(self.repo, "arc", side_effect=delayed), patch.object(discussion.time, "sleep") as sleep:
            (result,) = publisher.publish_imports(self.repo, state)
            sleep.assert_called_once_with(1)
            self.repo.prs[500]["from_id"] = ""
            with self.assertRaisesRegex(ValueError, "from_id"):
                discussion.resume(self.repo, self.repo.open_stack[0])
            self.assertEqual(sleep.call_count, 1)
        self.assertEqual(result["status"], "created")
        self.assertEqual(len(self.api.posts), 1)
        self.assertEqual(sum(cmd[:2] == ("pr", "create") for cmd in self.repo.commands), 1)

    def test_draft_identity_mismatch_or_inactive_status_stops_before_writing(self):
        state = self.prepare([1])
        self.api.failure = 0
        with self.assertRaises(OSError):
            list(publisher.publish_imports(self.repo, state))
        self.api.failure = None
        node = self.repo.open_stack[0]
        original = dict(self.repo.prs[500], status="draft")
        for field, value in (("from_id", "a" * 40), ("author", "other"), ("status", "merged"), ("status", "unknown")):
            with self.subTest(field=field, value=value), patch.object(discussion.time, "sleep") as sleep:
                self.repo.prs[500] = {**original, field: value}
                with self.assertRaises(ValueError):
                    discussion.import_record(self.repo, 500, node["head"], node["end"], created=True)
                sleep.assert_not_called()
                with self.assertRaises(ValueError):
                    discussion.resume(self.repo, node)
        self.assertFalse(self.api.posts)

    def test_skipped_source_is_covered_without_separate_pr(self):
        state = self.prepare([-1, 1])
        (skip,) = queue_state.no_changes(state)
        self.assertEqual((skip["pr_id"], skip["outcome"]), ("43", "skipped"))
        results = list(publisher.publish_imports(self.repo, state))
        self.assertEqual(len(results), 1)
        self.assertEqual(self.builds, 1)
        self.assertEqual(
            json.loads(metadata(self.repo.prs[500]["description"], "YQL_DOC_SYNC_OUTCOMES")),
            {"43": "skipped", "44": "done"},
        )

    def test_only_skipped_source_requires_verification_but_no_draft(self):
        state = self.prepare([-1])
        (row,) = queue_state.no_changes(state)
        self.assertEqual(row["outcome"], "skipped")
        self.assertTrue(row["reasons"])
        self.assertFalse(list(publisher.publish_imports(self.repo, state)))
        self.assertFalse(self.repo.prs)
        self.assertFalse(self.api.posts)
        broken = copy.deepcopy(state)
        broken["verification"]["review"]["items"][0]["verdict"] = "reject"
        with self.assertRaisesRegex(ValueError, "пропуск"):
            queue_state.no_changes(broken)
        state["draft"]["outcomes"][0]["reason"] = "Изменено после проверки"
        with self.assertRaisesRegex(ValueError, "пропуск"):
            queue_state.no_changes(state)

    def test_previous_skip_is_accounted_for_in_next_real_import(self):
        state = self.prepare([1])
        source = state["batch"]["items"][0]["commit"]
        state["verified_resource"] = 12345
        state["batch"]["carried"] = [
            dict(pr_id=40, commits=["a" * 40], outcome="skipped", before=source),
            dict(pr_id=41, commits=["b" * 40], outcome="already", before=source),
            dict(pr_id=44, commits=["c" * 40], outcome="skipped"),
        ]
        (first,) = publisher.publish_imports(self.repo, state)
        (again,) = publisher.publish_imports(self.repo, state)
        description = self.repo.prs[first["pr"]]["description"]
        self.assertEqual(first["pr"], again["pr"])
        self.assertEqual(len(self.api.posts), 1)
        self.assertEqual(metadata(description, sandbox_state.FIELD), sandbox_state.link(12345))
        self.assertIn(sandbox_state.link(12345), description.partition("<!--")[2])
        self.assertEqual(
            json.loads(metadata(description, "YQL_DOC_SYNC_OUTCOMES")),
            {"40": "skipped", "41": "done", "43": "done"},
        )
        self.assertTrue(self.repo.read(first["head"], CHECKPOINT).startswith(source + ";"))

    def test_skip_only_publish_and_next_discover_without_running_the_model(self):
        state = self.prepare([-1], launch=31)
        state.pop("proposal")
        previous = dict(
            profile="live",
            stage="verify",
            revision=SNAP,
            state=state,
            config=dict(date_from="", date_to="", source_pr=None, backend=ci_step.Eliza.model),
        )
        archive = sandbox_state.Archive(31)
        with patch.dict(os.environ, SYNC_ALLOW_PUBLISH="yes"), patch.object(archive, "check_run"), patch.object(
            ci_step, "publish_imports"
        ) as create, patch("yt.docs.ai.tools.yql_sync_v2.labels.set_label", return_value=True) as label:
            result = ci_step.run_job(
                "publish",
                "live",
                self.repo,
                ci_step.Eliza(self.repo),
                SNAP,
                previous,
                self.directory,
                publish=True,
                archive=archive,
                verified_resource=123,
            )
            create.assert_not_called()
            label.assert_called_once_with(43, "yt/yql-sync-skipped")
        resource = dict(id=555, attributes=dict(yql_sync_verify="123"))
        repo = ExampleRepository()
        repo.rows[0]["attributes"]["pr.id"] = "43"
        daily = sandbox_state.Archive(32)
        with patch.dict(os.environ, SYNC_ALLOW_PUBLISH="yes"), patch.object(daily, "check_run"), patch.object(
            daily, "resources", return_value=[resource]
        ), patch.object(sandbox_state, "fetch", return_value=dict(result, status="passed")), patch.object(
            ci_step, "sync_labels", return_value={}
        ):
            agent = ExampleAgent()
            next_run = ci_step.run_job("discover", "live", repo, agent, SNAP, {}, self.directory, archive=daily)
        batch = next_run["state"]["batch"]
        self.assertEqual(batch["items"], [])
        self.assertEqual(batch["carried"][0]["resource"], 555)
        self.assertFalse(agent.calls)
        self.assertFalse(self.api.posts)

    def test_tampering_with_first_draft_or_question_is_rejected(self):
        state = self.prepare([1, 1])
        changed = copy.deepcopy(state)
        changed["proposal"]["imports"][0]["files"][0]["after"] += "Изменено"
        with self.assertRaisesRegex(ValueError, "сборки"):
            ci_step.require_built(changed)
        state["verification"]["parts"][0]["questions"][0]["text"] = "Другой вопрос"
        state.pop("proposal")
        with self.assertRaisesRegex(ValueError, "Вход проверки"):
            run_stage("publish", state, self.repo, DraftRobot(), self.directory, SNAP)
        self.assertFalse(self.repo.prs)

    def test_marker_collision_and_unconfirmed_anchors_stop_work(self):
        state = self.prepare([1])
        (result,) = publisher.publish_imports(self.repo, state)
        row = self.api.rows[result["pr"]][0]
        text = row["content"]
        row["content"] = "Другой смысл " + text
        with self.assertRaisesRegex(ValueError, "другим обсуждением"):
            list(publisher.publish_imports(self.repo, state))
        row["content"] = text
        row["anchor"]["line"] += 1
        with self.assertRaisesRegex(ValueError, "привязку"):
            list(publisher.publish_imports(self.repo, state))
        self.assertEqual(len(self.api.posts), 1)

    def test_ci_requires_build_then_shows_each_import_and_only_human_questions(self):
        from yt.docs.ai.tools.yql_sync_v2.summary import write_summary
        from yt.docs.ai.tools.yql_sync_v2.report import summarize

        state = self.prepare([1, 0])
        state.pop("proposal")
        backend = ci_step.Eliza(self.repo)
        job = dict(
            profile="live",
            stage="verify",
            revision=SNAP,
            state=state,
            config=dict(date_from="", date_to="", source_pr=None, backend=backend.model),
        )

        def execute():
            return ci_step.run_job("publish", "live", self.repo, backend, SNAP, job, self.directory, publish=True)

        with patch.object(ci_step, "share_import", return_value={}) as sharing, patch.object(
            ci_step, "sync_labels", return_value={}
        ) as labels:
            receipt = state["verification"].pop("build")
            with self.assertRaisesRegex(ValueError, "сборки"):
                execute()
            self.assertFalse(self.repo.prs)
            state["verification"]["build"] = receipt
            result = execute()["state"]
            self.assertEqual(sharing.call_count, 2)
            self.assertEqual(labels.call_count, 2)
        self.assertEqual(result["comment_ids"], [1000])
        self.assertEqual(len(result["publications"]), 2)
        with patch("builtins.print"):
            write_summary(self.directory, "publish", dict(status="passed"), result)
        links = {json.loads(line).get("url") for line in (self.directory / "badges.jsonl").read_text().splitlines()}
        self.assertTrue(all(r["url"] in links for r in result["publications"]))
        counters = summarize([result, result])
        self.assertEqual(counters["proposals"], {"needs_review": 1, "ready": 1})
        self.assertEqual(counters["distinct_questions"], 1)
        self.assertEqual(counters["pending_sources"], 1)

    def test_lost_response_after_post_is_not_another_question(self):
        state = self.prepare([1])

        def request(path, data=None):
            answer = self.api(path, data)
            if data:
                raise OSError("Потерян ответ")
            return answer

        with patch.object(discussion, "request", side_effect=request), self.assertRaisesRegex(OSError, "review/500"):
            list(publisher.publish_imports(self.repo, state))
        (result,) = publisher.publish_imports(self.repo, state)
        self.assertEqual(result["questions"][0]["status"], "existing")
        self.assertEqual(len(self.api.posts), 1)

    def test_plain_comment_cannot_replace_blocking_issue(self):
        state = self.prepare([1])

        def request(path, data=None):
            answer = self.api(path, data)
            if data:
                answer["issue_status"] = None
            return answer

        with patch.object(discussion, "request", side_effect=request), self.assertRaisesRegex(
            ValueError, "открытое замечание"
        ):
            list(publisher.publish_imports(self.repo, state))
        with self.assertRaisesRegex(ValueError, "другим обсуждением"):
            list(publisher.publish_imports(self.repo, state))
        self.assertEqual(len(self.api.posts), 1)

    def test_confirmed_change_still_creates_unpublished_draft(self):
        state = self.prepare([0])
        (result,) = publisher.publish_imports(self.repo, state)
        self.assertEqual(result["questions"], [])
        self.assertEqual(result["guards"], [])
        self.assertFalse(self.api.posts)
        self.assertEqual(self.repo.prs[500]["reviewers"], ["ogorbacheva"])

    def test_resume_rejects_changed_author_and_respects_closed_issue(self):
        state = self.prepare([1])
        (result,) = publisher.publish_imports(self.repo, state)
        row = self.api.rows[result["pr"]][0]
        row["issue_status"] = "resolved"
        node = self.repo.open_stack[0]
        (binding,) = discussion.resume(self.repo, node)
        self.assertEqual(binding["issue_status"], "resolved")
        self.repo.commits[node["head"]]["author"] = "another"
        with self.assertRaisesRegex(ValueError, "исходные вопросы"):
            discussion.resume(self.repo, node)
        self.assertEqual(len(self.api.posts), 1)

    def test_no_fallback_to_general_comment_when_file_is_missing(self):
        state = self.prepare([1])

        def request(path, data=None):
            if "/changelist" in path:
                return []
            return self.api(path, data)

        with patch.object(discussion, "request", side_effect=request), self.assertRaisesRegex(
            ValueError, "файл замечания"
        ):
            list(publisher.publish_imports(self.repo, state))
        self.assertFalse(self.api.posts)
        self.assertEqual(len(self.repo.prs), 1)

    def test_no_duplicate_when_ordinal_changes(self):
        q = dict(marker="a", claim_id="aaa:1", claim_key="feature")
        other = dict(marker="b", claim_id="aaa:2", claim_key="setting")
        self.assertEqual(
            discussion.manifest([q, other], []),
            discussion.manifest([dict(other, claim_id="aaa:1"), dict(q, claim_id="aaa:2")], []),
        )

    def test_question_identity_and_position(self):
        c = dict(id="old", claim="Ограничение", commit=SNAP, hunks=["part"])
        d = dict(public=dict(decision="manual"), internal=dict(decision="transfer"))
        key = discussion.claim_key(c, d)
        self.assertEqual(key, discussion.claim_key(dict(c, id="new"), d))
        self.assertNotEqual(key, discussion.claim_key(dict(c, claim="Другое ограничение"), d))
        with self.assertRaisesRegex(ValueError, "вне изменённых"):
            discussion.location(dict(path=PAGE, quote="Старое"), "Старое", "Старое\nНовое")
        with self.assertRaisesRegex(ValueError, "ровно в одной"):
            discussion.location(dict(path=PAGE, quote="Новое"), "", "Новое\nНовое")
        self.assertEqual(
            discussion.location(dict(path=PAGE, quote="Удалено", side="old"), "Текст\nУдалено", "Текст")["line"], 2
        )
