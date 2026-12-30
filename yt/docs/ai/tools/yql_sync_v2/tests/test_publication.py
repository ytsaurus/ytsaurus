import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from yt.docs.ai.tools.yql_sync_v2 import ci_step, publisher
from yt.docs.ai.tools.yql_sync_v2.example import SNAP, PAGE, EN_PAGE, ExampleRepository, ExampleAgent, AFTER, CHANGE
from yt.docs.ai.tools.yql_sync_v2.discover import CHECKPOINT
from yt.docs.ai.tools.yql_sync_v2.pipeline import STAGES, run_stage
from yt.docs.ai.tools.yql_sync_v2.publisher import publish_pr
from yt.docs.ai.tools.yql_sync_v2.repository import REMOTE_IMPORT_BRANCH, is_import, metadata


class PublisherRepo(ExampleRepository):
    def __init__(self, path):
        super().__init__()
        self.path = path.resolve()
        self.commands = []
        self.prs = []
        self.head = SNAP
        self.selected = []
        for name in (PAGE, EN_PAGE, CHECKPOINT):
            (path / name).parent.mkdir(parents=True, exist_ok=True)
            (path / name).write_text(self.data[name])

    def imports(self, status="open"):
        return self.prs

    def optional(self, revision, path):
        if revision == "HEAD":
            file = self.path / path
            return file.read_text() if file.exists() else None
        return super().optional(revision, path)

    def arc(self, *cmd):
        self.commands.append(cmd)
        if cmd[:2] == ("rev-parse", "arcadia/trunk"):
            return SNAP.encode()
        if cmd in (("rev-parse", "HEAD"), ("rev-parse", "HEAD~1")):
            return SNAP.encode()
        if cmd[0] in ("fetch", "status", "checkout", "commit"):
            return b""
        if cmd[0] == "add":
            self.selected.append(cmd[1])
            return b""
        if cmd[:2] == ("diff", "--cached") or "--base" in cmd:
            return "\n".join(self.selected).encode()
        if cmd[:2] == ("pr", "create"):
            self.message = Path(cmd[cmd.index("-F") + 1]).read_text()
            return b"https://a.yandex-team.ru/review/111"
        return super().arc(*cmd)


class PublicationTest(unittest.TestCase):
    def test_import_identity_is_independent_of_visible_title(self):
        source = "a" * 40
        record = dict(
            from_branch=REMOTE_IMPORT_BRANCH + source,
            description="YQL_DOC_SYNC_SOURCE_REVISION: " + source,
            summary="Ревьюер изменил заголовок",
        )
        self.assertTrue(is_import(record))
        self.assertTrue(is_import({"summary": "YQL_DOCS_YFM_TO_YT-v2-123"}))
        self.assertFalse(is_import({"summary": "[YQL → YT] Чужая правка"}))
        with self.assertRaisesRegex(ValueError, "ревизии YQL"):
            is_import(dict(record, from_branch=REMOTE_IMPORT_BRANCH + "b" * 40))

    def test_creates_exact_reviewed_commit_and_reuses_identical_pr(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = PublisherRepo(root)
            state = {}
            for stage in STAGES:
                state = run_stage(stage, state, repo, ExampleAgent(), root / "work", SNAP)
            prop = state["proposal"]
            result = publish_pr(repo, state["batch"], prop, state["decisions"])
            self.assertEqual(result["status"], "created")
            self.assertEqual((root / PAGE).read_text(), AFTER)
            self.assertEqual(set(repo.selected), {PAGE, EN_PAGE, CHECKPOINT})
            title, body = repo.message.split("\n\n", 1)
            self.assertEqual(title, prop["title"])
            self.assertEqual(title, "[YQL → YT] Функция X в YT")
            visible, fields = body.split("\n\n<!--\n")
            self.assertEqual(visible, prop["description"])
            self.assertTrue(fields.strip().endswith("-->"))
            self.assertNotIn("YQL_DOC_SYNC_", visible)
            self.assertNotIn("Подробности проверки", body)
            self.assertEqual(metadata(body, "YQL_DOC_SYNC_OUTCOMES"), '{"42":"done"}')
            self.assertEqual(metadata(body, "YQL_DOC_SYNC_PATCH"), prop["patch_sha256"])
            self.assertEqual(metadata(body, "YQL_DOC_SYNC_SOURCE_REVISION"), state["batch"]["items"][-1]["commit"])
            self.assertEqual(metadata(body, "YQL_DOC_SYNC_VALIDATION_BASE"), state["batch"]["target_revision"])
            repo.prs = [
                {
                    "summary": "Новое название после ревью",
                    "description": body,
                    "from_id": SNAP,
                    "status": "open",
                    "url": result["url"],
                }
            ]
            source = state["batch"]["items"][-1]["commit"]
            repo.prs.append(dict(repo.prs[0], summary=title, description=body.replace(source, "f" * 40)))
            self.assertEqual(publish_pr(repo, state["batch"], prop, state["decisions"])["status"], "existing")
            self.assertEqual(sum(cmd[:2] == ("pr", "create") for cmd in repo.commands), 1)


class SharingTest(unittest.TestCase):
    def setUp(self):
        self.record = dict(
            id=111,
            status="open",
            author=dict(name="robot-infradocs-exp"),
            vcs=dict(from_branch=REMOTE_IMPORT_BRANCH + CHANGE, to_branch="trunk"),
            shared_type="for_owner",
            shared_users=[],
        )
        self.shared = dict(self.record, shared_type="for_some", shared_users=[dict(name="ogorbacheva")])

    def test_only_adds_editor_and_confirms_access(self):
        for existing in ([], ["another-editor"]):
            before = self.record if not existing else dict(self.shared, shared_users=[dict(name=existing[0])])
            wanted = [*existing, "ogorbacheva"]
            after = dict(self.shared, shared_users=[dict(name=user) for user in wanted])
            with patch.object(publisher, "request", side_effect=[before, before, None, after, after]) as request:
                self.assertEqual(publisher.share_import(111, CHANGE)["status"], "granted")
                request.assert_any_call(
                    "/v2/pull-requests/111/shared", {"shared_type": "for_some", "users": wanted}, method="PUT"
                )
                self.assertEqual(publisher.share_import(111, CHANGE)["status"], "existing")
                self.assertEqual(request.call_count, 5)

    def test_share_draft_with_editor_and_confirm_open_record(self):
        draft = dict(self.record, status="draft")
        with patch.object(publisher, "request", side_effect=[draft, draft, None, self.shared]) as request:
            self.assertEqual(publisher.share_import(111, CHANGE)["status"], "granted")
            request.assert_any_call(
                "/v2/pull-requests/111/shared", {"shared_type": "for_some", "users": ["ogorbacheva"]}, method="PUT"
            )

    def test_does_not_replace_changed_or_unrelated_access(self):
        for record in (
            dict(self.record, status="merged"),
            dict(self.record, author=dict(name="other")),
            dict(self.record, vcs=dict(from_branch="users/someone/other", to_branch="trunk")),
            dict(self.record, shared_type="for_some"),
        ):
            with patch.object(publisher, "request", return_value=record) as request:
                self.assertEqual(publisher.share_import(111, CHANGE)["status"], "warning")
                self.assertEqual(request.call_count, 1)
        with patch.object(publisher, "request", side_effect=[self.record, self.shared]) as request:
            self.assertEqual(publisher.share_import(111, CHANGE)["status"], "warning")
            self.assertEqual(request.call_count, 2)
        with patch.object(publisher, "request", return_value=dict(self.record, shared_type="for_all")) as request:
            self.assertEqual(publisher.share_import(111, CHANGE)["status"], "existing")
            self.assertEqual(request.call_count, 1)

    def test_missing_confirmation_is_reported(self):
        for responses in ([self.record, self.record, None, self.record], [OSError("denied")]):
            with patch.object(publisher, "request", side_effect=responses):
                self.assertEqual(publisher.share_import(111, CHANGE)["status"], "warning")

    def test_open_import_rechecked_even_when_queue_empty(self):
        repo = ExampleRepository()
        repo.rows = []
        repo.open_stack = [dict(id=111, end=CHANGE, base=SNAP, head=SNAP)]
        repo.stack_conflicts = lambda *_: []
        with tempfile.TemporaryDirectory() as work, patch.dict(os.environ, SYNC_ALLOW_PUBLISH="yes"), patch.object(
            ci_step, "sync_labels", return_value={}
        ), patch.object(ci_step, "share_import", return_value=dict(pr=111, status="granted")) as share:
            for profile in ("example", "shadow", "live"):
                result = ci_step.run_job("discover", profile, repo, ExampleAgent(), SNAP, {}, Path(work))
                self.assertEqual(bool(result["sharing"]), profile == "live")
            share.assert_called_once_with(111, CHANGE)

    def test_share_only_after_successful_live_publication(self):
        repo = ExampleRepository()
        backend = ci_step.Eliza(repo)
        previous = dict(
            profile="live",
            stage="verify",
            revision=SNAP,
            config=dict(date_from="", date_to="", source_pr=None, backend=backend.model),
        )
        state = dict(
            proposal=dict(status="ready"), batch=dict(contiguous=True, items=[dict(commit=CHANGE)]), decisions=[]
        )
        publication = dict(
            url="https://a.yandex-team.ru/review/111", status="created", source=CHANGE, pr=111, questions=[]
        )
        with tempfile.TemporaryDirectory() as work, patch.object(
            ci_step, "run_stage", return_value=state
        ), patch.object(ci_step, "require_built"), patch.object(
            ci_step, "publish_imports", return_value=[publication]
        ), patch.object(
            ci_step, "sync_labels", return_value={}
        ), patch.object(
            ci_step, "share_import", return_value=dict(pr=111, status="warning")
        ) as share:
            result = ci_step.run_job("publish", "live", repo, backend, SNAP, previous, Path(work), publish=True)
            share.assert_called_once_with(111, CHANGE)
            self.assertEqual(result["state"]["publication"], publication)
            self.assertEqual(result["sharing"][0]["status"], "warning")


class ReportTest(unittest.TestCase):
    def test_retries_and_independent_sample(self):
        from yt.docs.ai.tools.yql_sync_v2.report import summarize

        a = {"attempt_id": "a", "usage": [{"prompt_tokens": 5, "cost_usd": 0.1}]}
        result = summarize(
            [{"attempts": [a]}, {"attempts": [a, {"attempt_id": "b", "usage": []}]}],
            [
                {
                    "commit": "aaa",
                    "sample": "independent",
                    "expected": ["missing", "covered"],
                    "first_draft": ["correct", "style_only", "meaning_error"],
                    "defect_ids": ["1"],
                }
            ],
        )
        self.assertEqual(result["unique_agent_attempts"], 2)
        self.assertEqual(result["accuracy"], {"reviewed": 3, "correct": 2})
        self.assertEqual(result["independent_coverage"], {"covered": 1, "missing": 1})
        self.assertEqual(result["known_cost_usd"], 0.1)
        self.assertEqual(result["attempts_with_full_cost"], 1)
