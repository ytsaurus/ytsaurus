"""Размеченный изолированный пример для сквозного теста кубиков CI без сети."""

import json

from .agent import WRITER_DIR, WRITER_REFERENCES
from .discover import CHECKPOINT, SOURCE
from .pipeline import RULES, sha
from .repository import TARGET, EN

BASE, SNAP, PARENT, CHANGE = (str(n) * 40 for n in (1, 9, 2, 3))
SOURCE_PAGE = SOURCE + "/feature.md"
PAGE = TARGET + "/feature.md"
EN_PAGE = EN + "/feature.md"
BEFORE = "# Feature\n\nЛокальная оговорка YT.\n"
AFTER = BEFORE + "\nДобавлена возможность X.\n"
CODE = {
    "yql": "yql/essentials/core/feature.cpp",
    "yt": "yt/yql/providers/yt/feature.cpp",
    "qt": "yt/yt/server/query_tracker/feature.cpp",
}


class ExampleRepository:
    def __init__(self):
        self.open_stack = []
        self.rows = [
            {
                "commit": CHANGE,
                "revision": 3,
                "parents": [PARENT],
                "attributes": {"pr.id": "42"},
                "date": "2026-09-10",
                "message": "Feature X",
            }
        ]
        self.data = {
            PAGE: BEFORE,
            EN_PAGE: "# Feature\n",
            SOURCE_PAGE: "# Источник\n",
            CHECKPOINT: BASE + ";" + SOURCE + "\n",
            **{WRITER_DIR + "/" + p: "Инструкция " + p for p in WRITER_REFERENCES},
            **{p: "Правила и карта." for p in RULES},
            **{p: "enable_x();" for p in CODE.values()},
        }
        self.patch = f"--- {SOURCE_PAGE}\t({PARENT})\n+++ {SOURCE_PAGE}\t({CHANGE})\n@@ -1 +1,2 @@\n # Источник\n+Добавлена возможность X.\n".encode()

    def arc(self, *cmd):
        if cmd[0] == "show":
            return self.data[cmd[1].split(":", 1)[1]].encode()
        if cmd[0] == "merge-base":
            return cmd[-1].encode()
        if cmd[0] == "log":
            return b"\n".join(json.dumps(r).encode() for r in self.rows)
        if cmd[0] == "diff" and "--name-status" in cmd:
            return b""
        if cmd[0] == "diff" and "--name-only" in cmd:
            return (SOURCE_PAGE + "\n").encode()
        if cmd[0] == "diff":
            return self.patch
        raise AssertionError(cmd)

    def stack(self, snap):
        return BASE, self.open_stack

    def optional(self, revision, path):
        return self.data.get(path)

    def read(self, revision, path):
        return self.data[path]


class ExampleAgent:
    model = "test-fixture"

    def __init__(self):
        self.calls = []
        self.bad = None

    def __call__(self, stage, key, payload, identity):
        self.calls.append(stage)
        if stage == "analyze":
            hunks = [] if self.bad == "coverage" else [h["id"] for h in payload["hunks"]]
            answer = {"claims": [{"kind": "product", "hunks": hunks, "claim": "Feature X"}]}
        elif stage == "plan":
            answer = dict(
                jobs=[
                    dict(ids=[c["id"]], goal=c["claim"], component="YQL", paths=[], level="simple")
                    for c in payload["claims"]
                ]
            )
        elif stage == "research":
            evidence = [{"component": k, "path": v, "line": 1, "quote": "enable_x();"} for k, v in CODE.items()]
            if self.bad == "quote":
                evidence[0]["quote"] = "missing();"
            answer = {
                k: {
                    "decision": "manual" if self.bad == "manual" else "transfer",
                    "reason": "Есть поддержка",
                    "evidence": evidence,
                }
                for k in ("public", "internal")
            }
        elif stage == "edit":
            answer = {
                "pr_title": "Функция X в YT",
                "pr_summary": "В статье о возможностях YT описали функцию X.",
                "files": [
                    {
                        "path": CHECKPOINT if self.bad == "metadata" else PAGE,
                        "before_sha256": sha(BEFORE),
                        "after": AFTER,
                    },
                    {"path": EN_PAGE, "before_sha256": sha("# Feature\n"), "after": "# Feature\n\nFeature X.\n"},
                ],
                "outcomes": [
                    {
                        "id": payload["claims"][0]["id"],
                        "path": PAGE,
                        "action": "edited",
                        "paths": [PAGE, EN_PAGE],
                        "audience": "public",
                        "reason": "Сохранили оговорку YT",
                    }
                ],
            }
            if any(payload["decisions"][0][a]["decision"] == "manual" for a in ("public", "internal")):
                answer["outcomes"][0].update(action="proposed", quote="Добавлена возможность X.")
        elif stage == "summarize":
            answer = dict(pr_title="Функции YQL", pr_summary="Уточнили описание функций.")
        elif stage == "question":
            answer = dict(
                change="Добавляется возможность X.",
                checked="Проверены тесты.",
                doubt="Неясно, какие версии её поддерживают.",
                suggestion="Предлагаю уточнить минимальную версию.",
                question="С какой версии доступна X?",
            )
        elif stage == "review_question":
            answer = dict(payload["draft"])
        elif stage == "verify":
            answer = {
                "verdict": "reject" if self.bad == "reject" else "accept",
                "issues": [],
                "items": [
                    {
                        "id": c["id"],
                        "verdict": "accept",
                        "reason": "Проверен итог и код",
                        "preliminary": any(q["claim_id"] == c["id"] for q in payload.get("questions", [])),
                    }
                    for c in payload["claims"]
                ],
            }
        else:
            raise AssertionError(stage)
        return answer, [{"total_tokens": 25}]
