"""Шесть последовательных кубиков, одинаковых для локального запуска и CI."""

import argparse
import difflib
import fcntl
import hashlib
import json
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory

from . import conflicts
from .agent import Calls, CODE_PREFIX, DOC_PREFIX, Eliza, Offline, code_file, digest, proof_format, write_json
from .doc_checks import (
    ReviewFormatError,
    check_links,
    changes_to_review,
    check_preservation,
    check_markup,
    product_wording,
)
from .discover import CHECKPOINT, HASH, SOURCE, discover
from .labels import outcome_field
from .repository import Repository, TARGET, EN, INTERNAL, editable, safe_path

STAGES = ("discover", "analyze", "research", "edit", "verify", "publish")
RULES = (
    "yt/docs/AGENTS.md",
    "yt/docs/ai/artifacts/reference/writing-rules.md",
    "yt/docs/ai/artifacts/reference/target-audience.md",
    "yt/docs/ai/artifacts/reference/glossary.md",
    "docs/yateam/infradocs/guide/words/general.md",
    "docs/yateam/infradocs/guide/code.md",
    "yt/docs/ai/artifacts/codebase/codebase-map.md",
)


def sha(text):
    return hashlib.sha256(text.encode()).hexdigest() if text is not None else None


def require(condition, message):
    if not condition:
        raise ValueError(message)


def indexed(rows, expected):
    require(isinstance(rows, list) and all(isinstance(r, dict) for r in rows), "Ожидается список решений")
    by_id = {r["id"]: r for r in rows}
    require(len(by_id) == len(rows) and set(by_id) == set(expected), "Пропущенные, лишние или повторные решения")
    return by_id


def project_path(source_path):
    require(source_path.startswith(SOURCE + "/"), "Путь вне источника")
    return safe_path(TARGET + source_path[len(SOURCE) :])


def fragments(repo, entry, raw):
    paths = repo.arc("diff", "--name-only", entry["first_parent"], entry["commit"], "--", SOURCE).decode().splitlines()
    result = []
    for path in paths:
        target = project_path(path)
        # Берём отдельный diff также для бинарного файла, переименования и удаления.
        diff = (
            raw
            if len(paths) == 1
            else repo.arc("diff", "--no-color", "--binary", entry["first_parent"], entry["commit"], "--", path)
        )
        require(diff, f"Arc вернул пустой diff для {path}")
        content = diff.decode("utf-8", errors="backslashreplace")
        slices = re.split(r"(?m)^(?=@@ -[0-9])", content)
        blocks = slices[1:] if len(slices) > 1 else [content]
        for n, block in enumerate(blocks):
            result.append(
                {
                    "id": digest([entry["commit"], path, n, block])[:24],
                    "path": path,
                    "target": target,
                    "diff": (
                        block
                        if editable(target) or len(block) < 2048
                        else "Файл вне текстовой области, SHA256 " + sha(block)
                    ),
                    "editable": editable(target),
                    "metadata": PurePosixPath(path).name.endswith(".base_rev"),
                }
            )
    require(result, "История содержит коммит без исходных фрагментов")
    return result


def gather(repo, revision, limit, source_pr, replay=None):
    require(HASH.fullmatch(revision), "Нужен закреплённый хеш trunk")
    merged, stack = repo.stack(revision)
    target = stack[-1]["head"] if stack else revision
    candidates = [repo.historical_import(revision, *replay)] if replay else stack
    for node in candidates:
        paths = repo.stack_conflicts(node["base"], node["head"])
        if paths:
            return dict(
                repair=node,
                historical=bool(replay),
                snapshot=revision,
                target_revision=node["head"],
                range_start=node["start"],
                items=[],
                stack=stack,
                merged_checkpoint=merged,
                parent_conflicts=paths,
                open_import_prs_checked=True,
                contiguous=False,
                source_pr=source_pr,
                limit=limit,
            )
    require(not replay, "В историческом импорте нет конфликтов")
    with TemporaryDirectory() as temp:
        dest = Path(temp) / "batch"
        batch = discover(repo.arc, revision, limit, dest, target_revision=target, source_pr=source_pr)
        for item in batch["items"]:
            patch = (dest / item.pop("patch_path")).read_bytes()
            item["hunks"] = fragments(repo, item, patch)
    batch["range_start"] = batch["merged_checkpoint"]
    batch.update(
        merged_checkpoint=merged,
        parent_conflicts=[],
        stack=stack,
        open_import_prs_checked=True,
        source_pr=source_pr,
        limit=limit,
    )
    return batch


def change_context(repo, item):
    paths = sorted({h["path"] for h in item["hunks"] if h["editable"]})
    return {
        p: {"before": repo.optional(item["first_parent"], p), "after": repo.optional(item["commit"], p)} for p in paths
    }


def needs_research(claim, hunks):
    """Проверяем риск изменения контракта, даже если поведение системы осталось прежним."""
    if claim["kind"] != "editorial":
        return claim["kind"] == "product"
    changes = [line[1:] for h in hunks for line in h["diff"].splitlines() if line.startswith(("+", "-"))]
    text = "\n".join(changes)
    return product_wording(text)


def analyze(repo, state, calls):
    def one(item):
        claims = []
        hunks = [h for h in item["hunks"] if h["editable"]]
        for h in item["hunks"]:
            if not h["editable"]:
                claims.append(
                    {
                        "hunks": [h["id"]],
                        "kind": "metadata" if h["metadata"] else "unsupported",
                        "claim": f"Изменён файл {h['path']}",
                    }
                )
        if hunks:
            expected = {h["id"] for h in hunks}

            def validate(answer):
                rows = answer["claims"]
                require(isinstance(rows, list) and rows, "Агент не разобрал изменение")
                covered = set()
                for row in rows:
                    require(row["kind"] in ("editorial", "product") and row["claim"].strip(), "Некорректный факт")
                    require(isinstance(row["hunks"], list) and row["hunks"], "Пункт без фрагмента")
                    covered.update(row["hunks"])
                require(covered == expected, "Неполный охват исходного diff")

            answer = calls.ask(
                "analyze",
                item["commit"],
                {
                    "pr": item["pr_id"],
                    "title": item["title"],
                    "hunks": hunks,
                    "pages": change_context(repo, item),
                    "yt_pages": {
                        p: repo.optional(state["batch"]["target_revision"], p)
                        for p in sorted(
                            {root + h["target"][len(TARGET) :] for h in hunks for root in (TARGET, INTERNAL)}
                        )
                    },
                },
                validate,
            )
            for row in answer["claims"]:
                relevant = [h for h in hunks if h["id"] in row["hunks"]]
                if needs_research(row, relevant):
                    row["kind"] = "product"
                claims.append(row)
        for n, claim in enumerate(claims):
            claim.update(id=f"{item['commit']}:{n+1}", commit=item["commit"], pr_id=item["pr_id"])
        return claims

    with ThreadPoolExecutor(max_workers=3) as pool:
        return [r for rows in pool.map(one, state["batch"]["items"]) for r in rows]


def check_evidence(repo, revision, evidence):
    path = safe_path(evidence["path"])
    require(
        code_file(repo, revision, path, evidence.get("included_by"))
        and "/docs" not in path
        and not path.startswith(DOC_PREFIX)
        and proof_format(path),
        "Доказательство должно ссылаться на исходный код или тест",
    )
    n, quote = evidence["line"], evidence["quote"]
    lines = repo.read(revision, path).splitlines()
    require(type(n) is int and isinstance(quote, str) and quote.strip(), "Нужны номер строки и непустая цитата")
    block = [s.strip() for s in quote.strip().splitlines()]

    def matches_at(i):
        return 1 <= i <= len(lines) - len(block) + 1 and all(
            lines[i - 1 + j].strip() == s for j, s in enumerate(block)
        )

    if len(quote.strip()) >= 16 and not matches_at(n):
        matches = [i for i, line in enumerate(lines, 1) if line.strip() == block[0] and matches_at(i)]
        if len(matches) == 1:
            evidence["line"] = n = matches[0]
    require(
        matches_at(n),
        f"Неверная ссылка или цитата {path}:{n}. Укажи только read_id и line для каждой прочитанной строки.",
    )


def research(repo, state, calls, feedback=None, selected=None):
    snap = state["batch"]["snapshot"]
    sources = {h["id"]: h for i in state["batch"]["items"] for h in i["hunks"]}

    previous = {r["id"]: r for r in state.get("decisions", [])}

    def one(group, retry=None):
        claim = group[0]
        if selected is not None and claim["id"] not in selected:
            return [previous[claim["id"]]]
        if claim["kind"] == "product" or selected is not None:

            def validate_row(answer):
                require(
                    "public" in answer and "internal" in answer,
                    "Верни полный результат с двумя ключами public и internal, даже если уточнялась одна аудитория",
                )
                for audience in ("public", "internal"):
                    r = answer[audience]
                    require(
                        r["decision"] in ("transfer", "skip", "manual") and bool(r["reason"].strip()), "Нет решения"
                    )
                    if r["decision"] == "manual":
                        r["evidence"] = []
                    for ev in r["evidence"]:
                        check_evidence(repo, snap, ev)
                    if r["decision"] != "manual":
                        require(r["evidence"], "Нужно доказательство применимости или причины пропуска")

            grouped = len(group) > 1

            def validate(answer):
                rows = indexed(answer["items"], [c["id"] for c in group]).values() if grouped else [answer]
                for row in rows:
                    validate_row(row)

            args = {
                "claims": group,
                "hunks": [sources[k] for k in claim["hunks"]],
                "code_revision": snap,
                "code_map": repo.read(snap, RULES[-1]),
            }
            if isinstance(repo, Repository):
                # Только навигация. Не подставляем поисковые совпадения как доказательства.
                identifiers = re.findall(
                    r"(?<![A-Za-z])(?:[A-Z][a-z]+){2,}[A-Za-z0-9_]*", " ".join(c["claim"] for c in group)
                )
                hints = {}
                for name in list(dict.fromkeys(identifiers))[:2]:
                    try:
                        hints[name] = repo.search(CODE_PREFIX, name)
                    except (subprocess.SubprocessError, OSError):
                        continue
                args["search_hints"] = hints
            if feedback:
                args["feedback"] = feedback
            args["replies"] = state["batch"].get("replies", {}).get(claim["commit"], [])
            if retry:
                args["feedback"] = retry
            for attempt in range(1 if selected is not None else (2 if retry else 3)):
                answer = calls.ask("research_group" if grouped else "research", claim["id"], args, validate)
                if grouped:
                    rows = {r["id"]: r for r in answer["items"]}
                    unresolved = {
                        key
                        for key, row in rows.items()
                        if any(row[a]["decision"] == "manual" for a in ("public", "internal"))
                    }
                    if unresolved and selected is None:
                        # Повторно исследуем спорные факты, сохраняя проверенные решения.
                        for c in group:
                            if c["id"] in unresolved:
                                rows[c["id"]] = one([c], rows[c["id"]])[0]
                    return [rows[c["id"]] for c in group]
                if all(answer[a]["decision"] != "manual" for a in ("public", "internal")):
                    break
                args = {
                    **args,
                    "feedback": {
                        "previous": answer,
                        "attempt": attempt + 1,
                        "request": "Проверь оставшийся вопрос другим способом. Не угадывай.",
                    },
                }
        else:
            decision, reason = {
                "metadata": ("skip", "Служебная ревизия источника"),
                "unsupported": ("manual", "Нужно проверить изменение файла вне текстовой документации"),
                "editorial": ("adapt", "Редакционное изменение, проверить наличие соответствующего текста YT"),
            }[claim["kind"]]
            answer = {a: {"decision": decision, "reason": reason, "evidence": []} for a in ("public", "internal")}
        return [{**answer, "id": claim["id"]}]

    groups = {}
    for c in state["claims"]:
        key = (c["commit"], tuple(sorted(c["hunks"]))) if c["kind"] == "product" and selected is None else c["id"]
        groups.setdefault(key, []).append(c)
    with ThreadPoolExecutor(max_workers=3) as pool:
        rows = {r["id"]: r for group in pool.map(one, groups.values()) for r in group}
    return [rows[c["id"]] for c in state["claims"]]


def patch_text(files):
    parts = []
    for f in sorted(files, key=lambda item: item["path"]):
        before, after, path = f["before"], f["after"], f["path"]
        lines = difflib.unified_diff(
            (before or "").splitlines(keepends=True),
            (after or "").splitlines(keepends=True),
            fromfile="a/" + path if before is not None else "/dev/null",
            tofile="b/" + path if after is not None else "/dev/null",
        )
        for line in lines:
            parts.append(line if line.endswith("\n") else line + "\n\\ No newline at end of file\n")
    return "".join(parts)


class UnresolvedDraft(ValueError):
    pass


def keep_checked_prefix(state):
    """Отложенный хвост сохраняется в артефакте. Правки никогда не перескакивают через пробел."""
    batch = state["batch"]
    blocked = {
        d["id"] for d in state["decisions"] if any(d[a]["decision"] == "manual" for a in ("public", "internal"))
    }
    if not blocked:
        return
    commits = {c["commit"] for c in state["claims"] if c["id"] in blocked}
    first = next(i for i, item in enumerate(batch["items"]) if item["commit"] in commits)
    if first == 0:
        return
    deferred = {"items": batch["items"][first:]}
    prior_tail = batch.get("deferred", {})
    ids = {c["id"] for c in state["claims"] if c["commit"] in {i["commit"] for i in deferred["items"]}}
    for field in ("claims", "decisions"):
        deferred[field] = [r for r in state[field] if r["id"] in ids]
        state[field] = [r for r in state[field] if r["id"] not in ids]
    for field in ("items", "claims", "decisions"):
        deferred[field].extend(prior_tail.get(field, []))
    state["batch"] = {
        **batch,
        "items": batch["items"][:first],
        "deferred": deferred,
        "remaining_source_changes": batch["total_source_changes"] - first,
    }


def unresolved_decisions(state, selected, issues):
    return [
        (
            dict(d, **{a: dict(d[a], decision="manual", reason=" ".join(issues)) for a in ("public", "internal")})
            if d["id"] in selected
            else d
        )
        for d in state["decisions"]
    ]


def edit(repo, state, calls, feedback=None):
    for attempt in range(3):
        try:
            return draft_once(repo, state, calls, feedback)
        except ReviewRejected as error:
            feedback = {**error.answer, "revision_attempt": attempt + 1}
            selected = set(feedback["research_again"])
            if attempt < 2:
                state["decisions"] = research(repo, state, calls, feedback, selected)
                continue
            state["decisions"] = unresolved_decisions(state, selected, feedback["issues"])
            return draft_once(repo, state, calls, feedback)


def draft_once(repo, state, calls, feedback):
    keep_checked_prefix(state)
    batch, claims, decisions = state["batch"], state["claims"], state["decisions"]
    base = batch["target_revision"]
    by_id = {r["id"]: r for r in decisions}

    def audience_results(r):
        return {r[a]["decision"] for a in ("public", "internal")}

    manual = [r["id"] for r in decisions if "manual" in audience_results(r)]
    if manual:
        return {"files": [], "outcomes": [], "pending": manual, "patch_sha256": sha("")}
    transfer = {r["id"] for r in decisions if audience_results(r) & {"transfer", "adapt"}}
    pages = {}
    for item in batch["items"]:
        for h in item["hunks"]:
            if h["editable"]:
                for root in (TARGET, EN, INTERNAL):
                    path = root + h["target"][len(TARGET) :]
                    if path not in pages:
                        before = repo.optional(base, path)
                        pages[path] = {"text": before, "sha256": sha(before)}

    def validate(answer):
        if answer.get("research_again"):
            require(
                set(answer["research_again"]) <= transfer and any(answer.get("issues", [])),
                "Для повторного исследования нужны точные id и причина",
            )
            raise ReviewRejected(answer)
        rows = indexed(answer["outcomes"], by_id)
        disputed = [
            key
            for key, row in rows.items()
            if row.get("audience") == "internal" and by_id[key]["public"]["decision"] == "transfer"
        ]
        if disputed:
            raise ReviewRejected(
                dict(
                    research_again=disputed,
                    issues=[
                        "Редактор нашёл основания только для Internal. Проверь доступность для Public по коду.",
                        *(rows[k]["reason"] for k in disputed),
                    ],
                )
            )
        files = set()
        for f in answer["files"]:
            p = f["path"]
            require(editable(p) and p not in files, "Повтор или запрещённый путь редактора")
            old = repo.optional(base, p)
            if f.get("replacements"):
                require(f.get("after") is None and old is not None, "Передай либо точечные замены, либо after")
                f["after"] = conflicts.apply_blocks(old, [], [], f.pop("replacements"))
            elif f.get("after") is None:
                require(f.get("delete") is True, "Для удаления файла нужно явное delete=true")
                f["after"] = None
            if isinstance(f["after"], str) and any(conflicts.MARK.fullmatch(line) for line in f["after"].splitlines()):
                raise UnresolvedDraft(f"Соедини варианты в {p} и верни итоговый текст без маркеров")
            require(
                old != f["after"]
                and (f["after"] is None or isinstance(f["after"], str))
                and sha(old) == f["before_sha256"],
                f"Устаревшая база или пустое изменение {p}",
            )
            files.add(p)
        referenced = set()
        final_text = {f["path"]: f["after"] for f in answer["files"]}

        def current(path, quote):
            return bool(
                quote.strip()
                and quote in (repo.optional(base, path) or "")
                and (path not in final_text or quote in (final_text[path] or ""))
            )

        for key, row in rows.items():
            action = row["action"]
            permitted = {"edited", "already"} if key in transfer else {"skipped"}
            if "adapt" in audience_results(by_id[key]) and "transfer" not in audience_results(by_id[key]):
                permitted.add("skipped")
            require(row["reason"].strip() and action in permitted, "Некорректный результат редактора")
            if action == "edited":
                paths = set(row.get("paths") or [row["path"]])
                ru = row["path"]
                if ru not in paths:
                    require(
                        row.get("audience") == "public"
                        and ru.startswith(TARGET + "/")
                        and EN + ru[len(TARGET) :] in paths
                        and ru not in files
                        and current(ru, row.get("quote", "")),
                        "Для обновления только EN нужна цитата из текущей RU",
                    )
                require(paths <= files, "У правки отсутствует итоговый файл")
                referenced.update(paths)
                public = by_id[key]["public"]["decision"]
                audience = row.get("audience")
                require(audience in ("public", "internal"), "Укажи аудиторию изменения")
                require(public != "transfer" or audience == "public", "Пропущена публичная версия")
                require(by_id[key][audience]["decision"] in ("transfer", "adapt"), "Запрет этой аудитории")
                if audience == "public":
                    require(row["path"].startswith(TARGET + "/"), "Нужна публичная RU страница")
                    for path in paths:
                        if path.startswith(EN + "/"):
                            require(TARGET + path[len(EN) :] in paths | {ru}, "Нет русской пары")
                        if path.startswith(TARGET + "/"):
                            en = EN + path[len(TARGET) :]
                            if en not in paths:
                                quote = row.get("en_quote", "")
                                require(
                                    en not in files and current(en, quote),
                                    f"Нужен перевод или точная цитата из {en}",
                                )
                else:
                    require(not any(p.startswith(EN + "/") for p in paths), "Лишний перевод Internal")
                    for path in paths:
                        if path.startswith(TARGET + "/") and path.endswith(".md"):
                            require(
                                repo.optional(base, path) is not None,
                                "Новую внутреннюю статью размести в ru/yandex-specific/yql",
                            )
            elif action == "already":
                path = row["path"]
                quote = row.get("quote", "")
                require(
                    editable(path) and not path.startswith(EN + "/") and current(path, quote),
                    "Нет точной цитаты для решения already",
                )
                if by_id[key]["public"]["decision"] in ("transfer", "adapt") and row.get("audience") != "internal":
                    require(
                        path.startswith(TARGET + "/") and current(EN + path[len(TARGET) :], row.get("en_quote", "")),
                        "Для уже описанной публичной правки нужны цитаты RU и EN",
                    )
                else:
                    require(by_id[key]["public"]["decision"] != "transfer", "Пропущена публичная версия")
        require(referenced == files, "Обнаружена правка без исходного утверждения")
        if files:
            title = answer.get("pr_title")
            require(
                isinstance(title, str)
                and 0 < len(title.strip()) <= 80
                and title.isprintable()
                and not re.search(r"https?://|YQL_DOC|\[YQL → YT\]|`|[0-9a-f]{12,}", title, re.I),
                "В pr_title нужна короткая тема правок без префикса, ссылок и хешей (до 80 знаков)",
            )
            summary = answer.get("pr_summary")
            require(
                isinstance(summary, str)
                and 0 < len(summary.strip()) <= 450
                and len(summary.splitlines()) == 1
                and not re.search(r"https?://|<!--|-->|YQL_DOC_SYNC_", summary, re.I),
                "В pr_summary нужен короткий абзац о сути правок без ссылок и служебных данных (до 450 знаков)",
            )

    if transfer:
        payload = {
            "changes": batch["items"],
            "claims": claims,
            "decisions": decisions,
            "pages": pages,
            "rules": {p: repo.read(batch["snapshot"], p) for p in RULES[:-1]},
        }
        if feedback:
            payload.update(feedback=feedback, previous_draft=state.get("draft"))
        try:
            answer = calls.ask("edit", "batch", payload, validate)
        except UnresolvedDraft as error:
            answer = calls.ask("edit", "batch", {**payload, "correction": str(error)}, validate)
    else:
        answer = {
            "files": [],
            "outcomes": [
                {
                    "id": r["id"],
                    "action": "skipped",
                    "path": None,
                    "reason": r["public"]["reason"] + " / " + r["internal"]["reason"],
                }
                for r in decisions
            ],
        }
        validate(answer)
    files = [{**f, "before": repo.optional(base, f["path"])} for f in answer["files"]]
    return {
        "files": files,
        "outcomes": answer["outcomes"],
        "pr_title": answer["pr_title"].strip() if files else "",
        "pr_summary": answer["pr_summary"].strip() if files else "",
        "patch_sha256": sha(patch_text(files)),
    }


class ReviewRejected(ValueError):
    def __init__(self, answer):
        self.answer = answer
        super().__init__("Независимая проверка отклонила результат: " + str(answer.get("issues")))


def verify(repo, state, calls, review_feedback=None):
    batch, draft = state["batch"], state["draft"]
    require(sha(patch_text(draft["files"])) == draft["patch_sha256"], "Патч изменился")
    for f in draft["files"]:
        require(
            editable(f["path"]) and repo.optional(batch["target_revision"], f["path"]) == f["before"],
            "Недопустимый путь или база",
        )
        require(not re.search(r"^(?:<{7}|={7}|>{7})(?: |$)", f["after"] or "", re.M), "В тексте остался конфликт")
    check_markup(draft["files"])
    changes = changes_to_review(draft["files"])
    link_report = check_links(repo, batch["target_revision"], draft["files"])

    def validate(a):
        rows = indexed(a["items"], [r["id"] for r in state["claims"]])
        if (
            a["verdict"] != "accept"
            or a["issues"]
            or a.get("research_again")
            or not all(r["verdict"] == "accept" and r["reason"].strip() for r in rows.values())
        ):
            raise ReviewRejected(a)
        check_preservation(changes, a, draft["files"], lambda ev: check_evidence(repo, batch["snapshot"], ev))

    if batch["items"]:
        reader = Calls(
            calls.work,
            calls.backend,
            {**calls.identity, "reviewed_pages": {f["path"]: f["after"] for f in draft["files"]}},
        )
        review = reader.ask(
            "verify",
            "batch",
            {
                "sources": batch["items"],
                "claims": state["claims"],
                "decisions": state["decisions"],
                "draft": {
                    "outcomes": draft["outcomes"],
                    "pr_title": draft["pr_title"],
                    "pr_summary": draft["pr_summary"],
                    "diff": patch_text(draft["files"]),
                },
                "link_check": link_report,
                "local_changes": changes,
                **({"correction": review_feedback} if review_feedback else {}),
                "rules": {p: repo.read(batch["snapshot"], p) for p in RULES[:-1]},
            },
            validate,
        )
    else:
        review = {"verdict": "accept", "items": [], "issues": []}
    return {
        "input_hash": digest([batch, state["claims"], state["decisions"], draft]),
        "patch_sha256": draft["patch_sha256"],
        "review": review,
        "links": link_report,
    }


def verified_state(repo, state, calls):
    from .discussion import questions

    history = []
    review_feedback = None
    for attempt in range(3):
        if state["draft"].get("pending"):
            return {"questions": questions(state, calls), "history": history}
        try:
            result = verify(repo, state, calls, review_feedback)
            if "deferred" in state["batch"]:
                tail = state["batch"]["deferred"]
                result["deferred_questions"] = questions(
                    {**tail, "batch": {**state["batch"], "items": tail["items"]}}, calls
                )
            return {**result, "history": history}
        except (ValueError, KeyError, TypeError) as error:
            if attempt == 2:
                if isinstance(error, ReviewRejected) and error.answer.get("research_again"):
                    selected = set(error.answer["research_again"])
                    require(selected <= {c["id"] for c in state["claims"]}, "Чужой id исследования")
                    pending = unresolved_decisions(state, selected, error.answer["issues"])
                    return {"questions": questions({**state, "decisions": pending}, calls), "history": history}
                raise
            feedback = error.answer if isinstance(error, ReviewRejected) else {"issues": [str(error)]}
            feedback = {**feedback, "revision_attempt": attempt + 1}
            history.append(feedback)
            if isinstance(error, ReviewFormatError):
                review_feedback = str(error)
                continue
            review_feedback = None
            if feedback.get("research_again"):
                selected = set(feedback["research_again"])
                require(selected <= {c["id"] for c in state["claims"]}, "Чужой id исследования")
                state["decisions"] = research(repo, state, calls, feedback, selected)
            state["draft"] = edit(repo, state, calls, feedback)


def pr_description(items, draft):
    summary = draft["pr_summary"] if draft["files"] else "Изменения YQL не требуют правок в статьях YT."
    sources = dict.fromkeys(
        (
            f"[PR {i['pr_id']}](https://a.yandex-team.ru/review/{i['pr_id']})"
            if i["pr_id"]
            else f"Коммит `{i['commit'][:12]}` без PR"
        )
        for i in items
    )
    return summary + "\n\n**Источники в YQL**\n\n" + ", ".join(sources)


def proposal(repo, state):
    batch, draft, review = state["batch"], state["draft"], state["verification"]
    if review.get("questions"):
        return dict(
            status="needs_review",
            files=[],
            patch="",
            patch_sha256=sha(""),
            description="\n\n".join(q["text"] for q in review["questions"]),
            questions=review["questions"],
        )
    require(
        review["input_hash"] == digest([batch, state["claims"], state["decisions"], draft]), "Вход проверки изменился"
    )
    require(
        review["review"]["verdict"] == "accept" and review["patch_sha256"] == sha(patch_text(draft["files"])),
        "Нет положительного вердикта",
    )
    merged, stack = repo.stack(batch["snapshot"])
    require(merged == batch["merged_checkpoint"] and stack == batch["stack"], "Стек изменился после подготовки")
    if not batch["items"]:
        return {"status": "empty", "files": [], "patch": "", "description": "Новых изменений нет."}
    last = batch["items"][-1]["commit"]
    metadata = [f"YQL_DOC_SYNC_SOURCE_REVISION: {last}", f"YQL_DOC_SYNC_VALIDATION_BASE: {batch['target_revision']}"]
    metadata.append(outcome_field(batch["items"], state["claims"], draft["outcomes"]))
    if stack:
        metadata.extend(
            [f"YQL_DOC_SYNC_PARENT_ID: {stack[-1]['id']}", f"YQL_DOC_SYNC_PARENT_HEAD: {stack[-1]['head']}"]
        )
    description = pr_description(batch["items"], draft)
    lines = [description, "", "## Подробности проверки"]
    claims = {r["id"]: r for r in state["claims"]}
    decisions = {r["id"]: r for r in state["decisions"]}
    actions = {"edited": "Обновлено", "already": "Уже описано", "skipped": "Пропущено"}
    for out in draft["outcomes"]:
        key = out["id"]
        audience = {"public": " · Public", "internal": " · Internal"}.get(out.get("audience"), "")
        lines.extend(["", f"**{actions[out['action']]}{audience}**. {claims[key]['claim']}", "", out["reason"]])
        refs = {}
        for audience in ("public", "internal"):
            r = decisions[key][audience]
            if (
                r["decision"] == "skip"
                and decisions[key]["public"]["decision"] != decisions[key]["internal"]["decision"]
            ):
                lines.append(f"Для {audience.title()} пропущено. {r['reason']}")
            for ev in r["evidence"]:
                refs.setdefault(ev["path"], ev["line"])
        if refs:
            lines.extend(
                [
                    "",
                    " · ".join(
                        f"[{PurePosixPath(p).name}, строка {line}](https://a.yandex-team.ru/arcadia/{p}?rev={batch['snapshot']}#L{line})"
                        for p, line in list(refs.items())[:3]
                    ),
                ]
            )
    local_review = review["review"].get("local_review", [])
    if local_review:
        fragments = {c["id"]: c for c in changes_to_review(draft["files"])}
        lines.extend(["", "Проверка изменённых фрагментов YT"])
        for row in local_review:
            fragment = fragments[row["id"]]
            lines.append(f"- {fragment['path']}:{fragment['line']} — {row['reason']}")
    files = list(draft["files"])
    if batch["contiguous"]:
        files.append(
            {
                "path": CHECKPOINT,
                "before": repo.read(batch["target_revision"], CHECKPOINT),
                "after": f"{last};{SOURCE}\n",
            }
        )
    if batch.get("parent_conflicts"):
        lines.extend(
            [
                "",
                "В родительском стеке остались конфликты. Перед публикацией требуется пересборка:",
                *batch["parent_conflicts"],
            ]
        )
    patch = patch_text(files)
    return {
        "status": (
            "research_only"
            if not batch["contiguous"]
            else "blocked_parent" if batch.get("parent_conflicts") else "ready"
        ),
        "title": "[YQL → YT] " + (draft["pr_title"] if draft["files"] else "Синхронизация без правок в статьях"),
        "patch": patch,
        "files": files,
        "description": description,
        "metadata": metadata,
        "report": "\n".join(lines) + "\n",
        "questions": review.get("deferred_questions", []),
        "review_evidence": [ev for row in local_review for ev in row.get("evidence", [])],
        "patch_sha256": sha(patch),
    }


OUTPUTS = {
    "discover": "batch",
    "analyze": "claims",
    "research": "decisions",
    "edit": "draft",
    "verify": "verification",
    "publish": "proposal",
}


def run_stage(stage, state, repo, backend, work, revision, limit=3, source_pr=None, replay=None):
    idx = STAGES.index(stage)
    require(set(state) == {OUTPUTS[s] for s in STAGES[:idx]}, "Нарушена последовательность кубиков")
    if stage == "discover":
        result = gather(repo, revision, limit, source_pr, replay)
    else:
        batch = state["batch"]
        require(batch["snapshot"] == revision, "Изменился закреплённый снимок")
        identity = {"snapshot": revision, "target_revision": batch["target_revision"]}
        if batch.get("repair"):
            identity["preimport"] = batch["repair"]["base"]
        calls = Calls(work, backend, identity)
        if batch.get("repair"):
            if stage == "analyze":
                result = conflicts.inspect_files(repo, batch)
            elif stage == "research":
                result = conflicts.solve(repo, state, calls, RULES, check_evidence)
            elif stage == "edit":
                result = conflicts.draft(repo, state)
            elif stage == "verify":
                result = conflicts.review(repo, state, calls, RULES, check_evidence)
            else:
                result = conflicts.proposal(repo, state, patch_text)
        elif stage == "publish":
            result = proposal(repo, state)
        else:
            state = dict(state)
            result = {"analyze": analyze, "research": research, "edit": edit, "verify": verified_state}[stage](
                repo, state, calls
            )
    return {**state, OUTPUTS[stage]: result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=(*STAGES, "all"))
    parser.add_argument("--arc-root", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--limit", type=int, default=3)
    parser.add_argument("--source-pr", type=int)
    parser.add_argument("--backend", choices=("offline", "eliza"), default="offline")
    parser.add_argument("--responses", type=Path, help="Закреплённые ответы для автономного теста")
    args = parser.parse_args()
    if args.responses and args.backend != "offline":
        parser.error("--responses применим только в режиме offline")
    args.work.mkdir(parents=True, exist_ok=True)
    with (args.work / ".lock").open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        return run_local(args)


def run_local(args):
    repo = Repository(args.arc_root)
    backend = Offline(args.responses) if args.backend == "offline" else Eliza(repo)
    for stage in STAGES if args.stage == "all" else (args.stage,):
        idx = STAGES.index(stage)
        started = time.time()
        try:
            state = {}
            for previous_stage in STAGES[:idx]:
                receipt = json.loads((args.work / "events" / (previous_stage + ".json")).read_bytes())
                output = json.loads((args.work / (previous_stage + ".json")).read_bytes())
                require(
                    receipt.get("status") == "passed"
                    and receipt.get("input_hash") == digest(state)
                    and receipt.get("output_hash") == digest(output),
                    "Устаревший результат: " + previous_stage,
                )
                state = output
            input_hash = digest(state)
            write_json(args.work / "events" / (stage + ".json"), {"stage": stage, "status": "running"})

            state = run_stage(stage, state, repo, backend, args.work, args.revision, args.limit, args.source_pr)
            write_json(args.work / (stage + ".json"), state)
            if stage == "publish":
                (args.work / "proposal.diff").write_text(state["proposal"]["patch"], encoding="utf-8")
                prop = state["proposal"]
                (args.work / "proposal.md").write_text(prop.get("report", prop["description"]), encoding="utf-8")
            event = {
                "stage": stage,
                "status": "passed",
                "input_hash": input_hash,
                "output_hash": digest(state),
                "duration_seconds": time.time() - started,
            }
        except Exception as error:
            reason = str(error)
            if isinstance(error, subprocess.CalledProcessError) and error.stderr:
                reason += " " + error.stderr.decode(errors="replace")[-500:]
            event = {"stage": stage, "status": "failed", "error": reason, "duration_seconds": time.time() - started}
        write_json(args.work / "events" / (stage + ".json"), event)
        print(json.dumps(event, ensure_ascii=False), flush=True)
        if event["status"] == "failed":
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
