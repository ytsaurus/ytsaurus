"""Последовательные кубики, одинаковые для локального запуска и CI."""

import argparse
import difflib
import fcntl
import hashlib
import json
import re
import subprocess
import sys
import time
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory

from . import conflicts, discussion, grouping, planning
from .agent import Calls, DOC_PREFIX, Eliza, Offline, code_file, digest, proof_format, write_json, writing_skill
from .doc_checks import (
    ReviewFormatError,
    YQL_STAND,
    check_links,
    changes_to_review,
    check_preservation,
    check_markup,
    product_wording,
)
from .discover import CHECKPOINT, HASH, SOURCE, discover
from .labels import import_fields
from .repository import Repository, TARGET, EN, INTERNAL, editable, safe_path

STAGES = ("discover", "analyze", "plan", "research", "edit", "verify", "publish")
SYNC_RULES = "yt/docs/ai/tools/yql_sync_v2/sync_rules.md"
RULES = (
    "yt/docs/AGENTS.md",
    SYNC_RULES,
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


def gather(repo, revision, limit, source_pr, replay=None, date_from="", date_to=""):
    require(HASH.fullmatch(revision), "Нужен закреплённый хеш trunk")
    if date_from or date_to:
        require(not source_pr and not replay and limit is None, "Нельзя совмещать период, source_pr и другие режимы")
    merged, stack = repo.stack(revision)
    target = stack[-1]["head"] if stack else revision
    candidates = [repo.historical_import(revision, *replay)] if replay else stack
    for node in candidates:
        paths = repo.stack_conflicts(node["base"], node["head"])
        if paths:
            require(not (date_from or date_to), "Сначала исправьте конфликт отдельным запуском без дат")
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
        batch = discover(
            repo.arc,
            revision,
            limit,
            dest,
            target_revision=target,
            source_pr=source_pr,
            date_from=date_from,
            date_to=date_to,
        )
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


def describe_repetitions(item, pages):
    """Распознаём только доказуемое удаление целых копий одной и той же страницы."""
    for h in item["hunks"]:
        h.pop("repetition", None)
    for path, versions in pages.items():
        before, after = versions["before"], versions["after"]
        if not after or not before or not after.endswith("\n") or len(before) <= len(after):
            continue
        copies, remainder = divmod(len(before), len(after))
        if remainder or before != after * copies:
            continue
        parts = [h for h in item["hunks"] if h["path"] == path]
        if len(parts) != 1 or not path.endswith(".md"):
            continue
        parts[0]["repetition"] = {
            "copies_before": copies,
            "copies_after": 1,
            "lines_per_copy": len(after.splitlines()),
            "before_sha256": sha(before),
            "after_sha256": sha(after),
        }


def model_fragment(hunk):
    # Полный diff остаётся в артефакте CI. Модели достаточно результата точного сравнения.
    if "repetition" not in hunk:
        return hunk
    return {**hunk, "diff": "Удалены дословные копии страницы. Одна копия сохранена без изменений."}


def model_sources(items):
    return [dict(item, hunks=[model_fragment(h) for h in item["hunks"]]) for item in items]


def preview(text, budget, ranges=()):
    """Номера строк для read. Сначала показываем заголовки разделов с правками и края diff."""
    if text is None:
        return None
    lines = text.splitlines()
    headings = [n for n, line in enumerate(lines, 1) if re.match(r"^#{1,6}\s", line)]
    nearby = set()
    edges = set()
    for start, count in ranges:
        end = start + max(1, count)
        nearby.add(next((n for n in reversed(headings) if n < end), 1))
        edges.update(range(max(1, start - 4), start))
        edges.update(range(end, end + 4))

    def excerpt(numbers, limit):
        result = []
        for n in numbers:
            if limit <= 0:
                break
            if 1 <= n <= len(lines):
                row = f"{n}: {lines[n-1][:300]}"[:limit]
                result.append(row)
                limit -= len(row) + 1
        return "\n".join(result)

    outline = excerpt(dict.fromkeys([*sorted(nearby), *headings]), budget // 2)
    context = excerpt(sorted(edges) if edges else range(1, 13), budget - len(outline))
    return {"lines": len(lines), "outline": outline, "context": context}


def analysis_context(repo, base, pages, hunks):
    # Делим бюджет выдержек между файлами. Текст самих правок остаётся целиком в hunks.
    budget = 16000 // (4 * len(pages))
    ranges = {p: {"before": [], "after": []} for p in pages}
    for h in hunks:
        match = re.match(r"@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", h["diff"])
        if match:
            old, removed, new, added = map(int, match.groups("1"))
            ranges[h["path"]]["before"].append((old, removed))
            ranges[h["path"]]["after"].append((new, added))
    source, target = {}, {}
    for path, versions in pages.items():
        source[path] = {k: preview(v, budget, ranges[path][k]) for k, v in versions.items()}
        for root in (TARGET, INTERNAL):
            p = root + path[len(SOURCE) :]
            target[p] = preview(repo.optional(base, p), budget)
    return {"pages": source, "yt_pages": target}


def separate_stand_links(hunks, claims):
    """Отделяем адреса от текста. Исходный diff остаётся для независимой проверки."""
    remaining = []
    for h in hunks:
        old, new = ([line[1:] for line in h["diff"].splitlines() if line.startswith(sign)] for sign in ("-", "+"))
        added = YQL_STAND.findall("\n".join(new))
        if not added or added == YQL_STAND.findall("\n".join(old)):
            remaining.append(h)
            continue
        claims.append(dict(kind="stand_link", hunks=[h["id"]], claim=f"Изменена ссылка на стенд YQL в {h['path']}."))
        # Не исключаем из анализа подпись, код примера, условия и другие правки на той же строке.
        masked = YQL_STAND.sub("YQL_STAND", h["diff"])
        # Учитываем и положение строк относительно неизменённого текста.
        before, after = ([s[1:] for s in masked.splitlines() if s.startswith((sign, " "))] for sign in ("-", "+"))
        if before != after:
            remaining.append({**h, "diff": masked})
    return remaining


def needs_research(claim, hunks, product_parts=()):
    """Оцениваем сам факт. Нельзя списать весь фрагмент с условием на редактуру."""
    if claim["kind"] != "editorial":
        return claim["kind"] == "product"
    if product_wording(claim.get("claim", "")):
        return True
    for h in hunks:
        changes = [line[1:] for line in h["diff"].splitlines() if line.startswith(("+", "-"))]
        if h.get("id") in product_parts:
            # В смешанном фрагменте соседнее условие уже исследуется отдельно.
            quotes = claim.get("quotes") or []
            if quotes and all(isinstance(q, str) and q.strip() and any(q in s for s in changes) for q in quotes):
                changes = quotes
        if product_wording("\n".join(changes)):
            return True
    return False


def source_start(items, index):
    """При сбое откладываем весь исходный PR, включая предыдущие коммиты этого PR."""
    pr = items[index].get("pr_id")
    while pr and index and items[index - 1].get("pr_id") == pr:
        index -= 1
    return index


def analyze(repo, state, calls):
    rules = repo.read(state["batch"]["snapshot"], SYNC_RULES)

    def one(item):
        item.pop("analysis_error", None)
        claims = []
        pages = change_context(repo, item)
        describe_repetitions(item, pages)
        hunks = [h for h in item["hunks"] if h["editable"] and "repetition" not in h]
        for h in item["hunks"]:
            if "repetition" in h:
                pages.pop(h["path"])
                copies = h["repetition"]["copies_before"]
                claims.append(
                    {
                        "hunks": [h["id"]],
                        "kind": "editorial",
                        "claim": f"В {h['path']} из {copies} одинаковых копий текста оставлена одна без изменений.",
                        "local_context": "Проверь, есть ли такой же повтор в документации YT.",
                    }
                )
            elif not h["editable"]:
                claims.append(
                    {
                        "hunks": [h["id"]],
                        "kind": "metadata" if h["metadata"] else "unsupported",
                        "claim": f"Изменён файл {h['path']}",
                    }
                )
        hunks = separate_stand_links(hunks, claims)
        if hunks:
            pages = {h["path"]: pages[h["path"]] for h in hunks}
            expected = {h["id"] for h in hunks}

            def validate(answer):
                rows = answer["claims"]
                require(isinstance(rows, list) and rows, "Агент не разобрал изменение")
                covered = set()
                for row in rows:
                    require(
                        row["kind"] in ("editorial", "product")
                        and isinstance(row["claim"], str)
                        and row["claim"].strip(),
                        "Некорректный факт",
                    )
                    require(isinstance(row["hunks"], list) and row["hunks"], "Пункт без фрагмента")
                    require(isinstance(row.get("quotes", []), list), "В quotes нужен список цитат")
                    covered.update(row["hunks"])
                require(covered == expected, "Неполный охват исходного diff")

            payload = {
                "sync_rules": rules,
                "pr": item["pr_id"],
                "title": item["title"],
                "hunks": hunks,
                "source_versions": {"source_before": item["first_parent"], "source_after": item["commit"]},
            }
            context = analysis_context(repo, state["batch"]["target_revision"], pages, hunks)
            replies = state["batch"].get("replies", {}).get(item["commit"])
            if replies:
                context["replies"] = replies[-2:]
            for extra in (context, {"yt_paths": list(context["yt_pages"])}):
                try:
                    answer = calls.ask("analyze", item["commit"], {**payload, **extra}, validate)
                    break
                except urllib.error.HTTPError as error:
                    if error.code not in (400, 413):
                        raise
                    reason = f"HTTP {error.code}"
                except (ValueError, KeyError, TypeError) as error:
                    # Только ошибки ответа Eliza. Ошибки чтения, конфигурации и локальных проверок не скрываем.
                    if not getattr(error, "usage", None):
                        raise
                    reason = "Ответ агента не прошёл проверку"
            else:
                item["analysis_error"] = reason
                return []
            product_parts = {k for r in answer["claims"] if r["kind"] == "product" for k in r["hunks"]}
            for row in answer["claims"]:
                relevant = [h for h in hunks if h["id"] in row["hunks"]]
                if needs_research(row, relevant, product_parts):
                    row["kind"] = "product"
                claims.append(row)
        for n, claim in enumerate(claims):
            claim.update(id=f"{item['commit']}:{n+1}", commit=item["commit"], pr_id=item["pr_id"])
        return claims

    batch = state["batch"]
    items = batch["items"]
    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(one, items))
    for i, item in enumerate(items):
        if item.get("analysis_error"):
            i = source_start(items, i)
            batch["deferred"] = {
                "items": items[i:],
                "claims": [],
                "decisions": [],
                "analyzed_claims": [c for rows in results[i:] for c in rows],
            }
            batch["items"] = items[:i]
            batch["remaining_source_changes"] = batch["total_source_changes"] - i
            results = results[:i]
            break
    return [c for rows in results for c in rows]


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
        return 1 <= i <= len(lines) - len(block) + 1 and all(lines[i - 1 + j].strip() == s for j, s in enumerate(block))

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
    rules = repo.read(snap, SYNC_RULES)
    sources = {h["id"]: h for i in state["batch"]["items"] for h in i["hunks"]}

    previous = {r["id"]: r for r in state.get("decisions", [])}
    assignments = {i: job for job in state["plan"] for i in job["ids"]}

    def make_decision(claim, action, reason):
        return dict(
            id=claim["id"], **{a: dict(decision=action, reason=reason, evidence=[]) for a in ("public", "internal")}
        )

    def reconsider(claim, request, product_parts):
        hunks = [sources[k] for k in claim["hunks"]]
        candidate = dict(claim, kind="editorial", quotes=request.get("quotes", []))
        if needs_research(candidate, hunks, product_parts):
            return None

        def validate(result):
            require(
                result["kind"] in ("editorial", "product")
                and isinstance(result.get("reason"), str)
                and result["reason"].strip(),
                "Обоснуй классификацию правки",
            )

        result = calls.ask(
            "reclassify",
            claim["id"],
            {
                "claim": claim,
                "hunks": hunks,
                "sync_rules": rules,
                "request": request["reclassify"],
            },
            validate,
        )
        if result["kind"] == "editorial":
            claim.update(kind="editorial", reclassification=result["reason"])
            return make_decision(claim, "adapt", result["reason"])

    def one(group, retry=None):
        try:
            return investigate(group, retry)
        except urllib.error.HTTPError as error:
            if error.code not in (400, 413):
                raise
            problem = f"HTTP {error.code}"
        except (ValueError, KeyError, TypeError) as error:
            if not getattr(error, "usage", None):
                raise
            problem = str(error)[:350]
        # После исчерпания исправлений в диалоге повторяем только спорную часть.
        if len(group) > 1:
            return [one([c], {"issues": [problem]})[0] for c in group]
        if not retry and selected is None:
            return one(group, {"issues": [problem]})
        row = make_decision(group[0], "manual", "Не удалось подтвердить применимость изменения к YT по коду и тестам.")
        return [dict(row, research_error=problem)]

    def investigate(group, retry):
        claim = group[0]
        if selected is not None and claim["id"] not in selected:
            return [previous[claim["id"]]]
        if claim["kind"] == "stand_link":
            return [make_decision(claim, "skip", "Ссылки на стенд YQL в документацию YT не переносим.")]
        if claim["kind"] == "product" or selected is not None:

            def validate_row(answer):
                if "reclassify" in answer:
                    require(
                        selected is None
                        and not retry
                        and isinstance(answer["reclassify"], str)
                        and answer["reclassify"].strip()
                        and isinstance(answer.get("quotes", []), list)
                        and "public" not in answer
                        and "internal" not in answer,
                        "Нужны решения по коду или manual. Повторный пересмотр классификации недоступен.",
                    )
                    return
                require(
                    "public" in answer and "internal" in answer,
                    "Верни полный результат с двумя ключами public и internal, даже если уточнялась одна аудитория",
                )
                for audience in ("public", "internal"):
                    r = answer[audience]
                    require(
                        r["decision"] in ("transfer", "skip", "manual")
                        and isinstance(r["reason"], str)
                        and bool(r["reason"].strip()),
                        "Нет решения",
                    )
                    if r["decision"] == "manual":
                        r["evidence"] = []
                    require(isinstance(r["evidence"], list), "Передай evidence списком")
                    for ev in r["evidence"]:
                        check_evidence(repo, snap, ev)
                    if r["decision"] != "manual":
                        require(r["evidence"], "Нужно доказательство применимости или причины пропуска")

            grouped = len(group) > 1

            def validate(answer):
                if grouped and answer.get("split") is True:
                    require(isinstance(answer.get("reason"), str) and answer["reason"].strip(), "Обоснуй разделение")
                    return
                rows = indexed(answer["items"], [c["id"] for c in group]).values() if grouped else [answer]
                for row in rows:
                    validate_row(row)

            job = assignments[claim["id"]]
            parts = dict.fromkeys(k for c in group for k in c["hunks"])
            args = {
                "claims": group,
                "sync_rules": rules,
                "hunks": [model_fragment(sources[k]) for k in parts],
                "code_revision": snap,
                "code_map": repo.read(snap, RULES[-1]),
            }
            if job["level"] in planning.BUDGETS:
                args["investigation"] = {k: job[k] for k in ("goal", "component", "paths")}
                args["budget"] = planning.BUDGETS[job["level"]]
            if feedback:
                args["feedback"] = feedback
            replies = state["batch"].get("replies", {})
            args["replies"] = {c["commit"]: replies[c["commit"]] for c in group if c["commit"] in replies}
            if retry:
                args["feedback"] = retry
            answer = calls.ask("research_group" if grouped else "research", claim["id"], args, validate)
            if grouped and answer.get("split") is True:
                return [one([c], {"issues": [answer["reason"]]})[0] for c in group]
            if grouped or "reclassify" in answer:
                rows = {r["id"]: r for r in answer["items"]} if grouped else {claim["id"]: answer}
                product_parts = {k for c in group if "reclassify" not in rows[c["id"]] for k in c["hunks"]}
                for c in group:
                    row = rows[c["id"]]
                    if "reclassify" in row:
                        revised = reconsider(c, row, product_parts)
                        rows[c["id"]] = (
                            revised or one([c], {"issues": ["Пересмотр не подтвердил редактуру. Проверь по коду."]})[0]
                        )
                return [rows[c["id"]] for c in group]
        else:
            decision, reason = {
                "metadata": ("skip", "Служебная ревизия источника"),
                "unsupported": ("manual", "Нужно проверить изменение файла вне текстовой документации"),
                "editorial": ("adapt", "Редакционное изменение, проверить наличие соответствующего текста YT"),
            }[claim["kind"]]
            return [make_decision(claim, decision, reason)]
        return [{**answer, "id": claim["id"]}]

    groups = {}
    for c in state["claims"]:
        key = c["id"]
        if c["kind"] == "product" and selected is None:
            key = tuple(assignments[key]["ids"])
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
    blocked = {d["id"] for d in state["decisions"] if d.get("technical_failure") or d.get("research_error")}
    if not blocked:
        return
    commits = {c["commit"] for c in state["claims"] if c["id"] in blocked}
    first = next(i for i, item in enumerate(batch["items"]) if item["commit"] in commits)
    first = source_start(batch["items"], first)
    prior_tail = batch.get("deferred", {})
    deferred = {**prior_tail, "items": batch["items"][first:]}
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
            draft = draft_once(repo, state, calls, feedback)
            break
        except ReviewRejected as error:
            feedback = {**error.answer, "revision_attempt": attempt + 1}
            selected = set(feedback["research_again"])
            if attempt < 2:
                state["decisions"] = research(repo, state, calls, feedback, selected)
                continue
            state["decisions"] = unresolved_decisions(state, selected, feedback["issues"])
            draft = draft_once(repo, state, calls, feedback)
            break
    topics = [{"title": g["title"], "summary": g["summary"]} for g in draft.get("groups", []) if g["paths"]]
    if len(topics) > 1:
        answer = calls.ask("summarize", "topics", {"topics": topics}, check_description)
        draft.update(pr_title=answer["pr_title"].strip(), pr_summary=answer["pr_summary"].strip())
    draft["files_hash"] = digest(draft["files"])
    if "reviewed_pages" in calls.identity:
        draft.update(source=state["batch"]["items"][-1]["commit"], base_hash=digest(calls.identity["reviewed_pages"]))
    return draft


def draft_once(repo, state, calls, feedback):
    if not state["claims"]:
        return draft_group(repo, state, calls, feedback)

    extra = []
    while True:
        groups, drafts = [], []
        for ids in grouping.group_ids(state, extra):
            part = grouping.subset(state, ids)
            affected = (feedback or {}).get("group_ids")
            draft = draft_group(
                repo, part, calls, feedback if not affected or set(ids).intersection(affected) else None
            )
            groups.append(grouping.describe(part, draft))
            drafts.append(draft)
        collisions = list(grouping.collisions(groups, drafts))
        if not collisions:
            break
        # Каждая итерация сокращает число групп. Незатронутые ответы берём из кэша.
        extra.extend(collisions)
    files = [f for d in drafts for f in d["files"]]
    outcomes = indexed([r for d in drafts for r in d["outcomes"]], [c["id"] for c in state["claims"]])
    return {
        "files": files,
        "outcomes": [outcomes[c["id"]] for c in state["claims"]],
        "groups": groups,
        "pr_title": " · ".join(d["pr_title"] for d in drafts if d["files"]),
        "pr_summary": " ".join(d["pr_summary"] for d in drafts if d["files"]),
        "patch_sha256": sha(patch_text(files)),
    }


def check_description(answer):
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


def draft_group(repo, state, calls, feedback):
    batch, claims, decisions = state["batch"], state["claims"], state["decisions"]
    base = batch["target_revision"]
    by_id = {r["id"]: r for r in decisions}

    def audience_results(r):
        return {r[a]["decision"] for a in ("public", "internal")}

    manual = {r["id"] for r in decisions if "manual" in audience_results(r)}
    transfer = {r["id"] for r in decisions if audience_results(r) & {"transfer", "adapt"}}
    paths = {
        root + h["target"][len(TARGET) :]
        for item in batch["items"]
        for h in item["hunks"]
        if h["editable"]
        for root in (TARGET, EN, INTERNAL)
    }
    budget = 32000 // max(1, len(paths))
    pages = {}
    for path in sorted(paths):
        before = repo.optional(base, path)
        if before and len(before) > budget:
            pages[path] = {"preview": preview(before, budget), "sha256": sha(before)}
        else:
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
            if row.get("audience") == "internal"
            and by_id[key]["public"]["decision"] == "transfer"
            and key not in manual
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
            if key in manual:
                permitted = {"proposed"}
            require(row["reason"].strip() and action in permitted, "Некорректный результат редактора")
            if action in ("edited", "proposed"):
                paths = set(row.get("paths") or [row["path"]])
                ru = row["path"]
                if action == "proposed":
                    require(
                        ru in paths and ru in files and not ru.startswith(EN + "/"), "Нужна правка в русской статье"
                    )
                    discussion.location(row, repo.optional(base, ru), final_text[ru])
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
                require(public not in ("transfer", "manual") or audience == "public", "Пропущена публичная версия")
                require(by_id[key][audience]["decision"] in ("transfer", "adapt", "manual"), "Запрет этой аудитории")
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
            check_description(answer)

    if transfer or manual:
        payload = {
            "changes": model_sources(batch["items"]),
            "claims": claims,
            "decisions": decisions,
            "pages": pages,
            "skill": writing_skill(repo, batch["snapshot"]),
            "rules": {p: repo.read(batch["snapshot"], p) for p in RULES[:-1]},
        }
        if feedback:
            previous = dict(state.get("draft") or {})
            previous["diff"] = patch_text(previous.pop("files", []))
            payload.update(feedback=feedback, previous_draft=previous)
        try:
            answer = calls.ask("edit", claims[0]["id"], payload, validate)
        except UnresolvedDraft as error:
            answer = calls.ask("edit", claims[0]["id"], {**payload, "correction": str(error)}, validate)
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

    questions = discussion.questions(state, calls)
    provisional = {r["id"] for r in draft["outcomes"] if r["action"] == "proposed"}
    indexed([{"id": q["claim_id"]} for q in questions], provisional)
    groups = draft.get("groups", [])
    require(
        sorted(k for g in groups for k in g["ids"]) == sorted(c["id"] for c in state["claims"])
        and sorted(p for g in groups for p in g["paths"]) == sorted(f["path"] for f in draft["files"]),
        "Не все решения и страницы распределены по группам ровно один раз",
    )
    reader = Calls(
        calls.work,
        calls.backend,
        {
            **calls.identity,
            "reviewed_pages": {
                **calls.identity.get("reviewed_pages", {}),
                **{f["path"]: f["after"] for f in draft["files"]},
            },
        },
    )
    review = {"verdict": "accept", "items": [], "issues": [], "local_review": [], "notes": []}
    rules = {p: repo.read(batch["snapshot"], p) for p in RULES[:-1]} if groups else {}
    for group in groups:
        part = grouping.subset(state, group["ids"])
        files = [f for f in draft["files"] if f["path"] in group["paths"]]
        local = [c for c in changes if c["path"] in group["paths"]]

        def validate(a):
            rows = indexed(a["items"], group["ids"])
            if (
                a["verdict"] != "accept"
                or a["issues"]
                or a.get("research_again")
                or not all(r["verdict"] == "accept" and r["reason"].strip() for r in rows.values())
            ):
                require(set(a.get("research_again", [])) <= set(group["ids"]), "Чужой id исследования")
                raise ReviewRejected(dict(a, group_ids=group["ids"]))
            require(
                all(r.get("preliminary", False) is (k in provisional) for k, r in rows.items()),
                "Проверяющий не отделил предварительные изменения от подтверждённых",
            )
            check_preservation(local, a, files, lambda ev: check_evidence(repo, batch["snapshot"], ev))

        answer = reader.ask(
            "verify",
            group["ids"][0],
            {
                "sources": model_sources(part["batch"]["items"]),
                "questions": [q for q in questions if q["claim_id"] in group["ids"]],
                "claims": part["claims"],
                "decisions": part["decisions"],
                "draft": {
                    "outcomes": [r for r in draft["outcomes"] if r["id"] in group["ids"]],
                    "pr_title": draft["pr_title"],
                    "pr_summary": draft["pr_summary"],
                    "other_topics": [g["summary"] for g in groups if g is not group and g["paths"]],
                    "diff": patch_text(files),
                },
                "link_check": {k: [r for r in rows if r["page"] in group["paths"]] for k, rows in link_report.items()},
                "local_changes": local,
                **({"correction": review_feedback} if review_feedback else {}),
                "rules": rules,
            },
            validate,
        )
        for field in ("items", "local_review", "notes"):
            review[field].extend(answer.get(field) or [])
    indexed(review["items"], [c["id"] for c in state["claims"]])
    return {
        "questions": questions,
        "input_hash": digest([batch, state["claims"], state["decisions"], draft, questions]),
        "patch_sha256": draft["patch_sha256"],
        "review": review,
        "links": link_report,
    }


def verified_state(repo, state, calls):
    history = []
    review_feedback = None
    for attempt in range(3):
        try:
            return {**verify(repo, state, calls, review_feedback), "history": history}
        except (ValueError, KeyError, TypeError) as error:
            if attempt == 2:
                if isinstance(error, ReviewRejected) and error.answer.get("research_again"):
                    selected = set(error.answer["research_again"])
                    require(selected <= {c["id"] for c in state["claims"]}, "Чужой id исследования")
                    state["decisions"] = unresolved_decisions(state, selected, error.answer["issues"])
                    state["draft"] = edit(repo, state, calls, error.answer)
                    return {**verify(repo, state, calls), "history": [*history, error.answer]}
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


def check_stack(repo, batch, proposals):
    merged, stack = repo.stack(batch["snapshot"])
    original = batch["stack"]
    extra = stack[len(original) :]
    # Повтор последнего кубика допускает только уже созданное начало той же последовательности.
    expected = [p["source"] for p in proposals if p["status"] in ("ready", "needs_review")]
    require(
        merged == batch["merged_checkpoint"]
        and stack[: len(original)] == original
        and [n.get("end") for n in extra] == expected[: len(extra)],
        "Стек изменился после подготовки",
    )


def proposal(repo, state, validate_stack=True):
    batch, draft, review = state["batch"], state["draft"], state["verification"]
    questions = review["questions"]
    require(
        review["input_hash"] == digest([batch, state["claims"], state["decisions"], draft, questions]),
        "Вход проверки изменился",
    )
    require(
        review["review"]["verdict"] == "accept" and review["patch_sha256"] == sha(patch_text(draft["files"])),
        "Нет положительного вердикта",
    )
    if not batch["items"]:
        if validate_stack:
            check_stack(repo, batch, [])
        failed = bool(batch.get("deferred"))
        return {
            "status": "incomplete" if failed else "empty",
            "files": [],
            "questions": [],
            "patch": "",
            "patch_sha256": sha(""),
            "description": "Нет проверенных исходных PR." if failed else "Новых изменений нет.",
        }
    last = batch["items"][-1]["commit"]
    metadata = import_fields(batch, state["claims"], draft["outcomes"])
    description = pr_description(batch["items"], draft)
    if questions:
        description += (
            f"\n\n**Предварительные правки. Вопросов — {len(questions)}.** "
            "До публикации проверьте, что у каждого вопроса есть замечание в diff. "
            "Перед вливанием проверьте ответы и закройте замечания."
        )
        for q in questions:
            description += f"\n- `{q['path']}`, строка {q['line']} ({q['audience']}) — {q['question']}"
    lines = [description, "", "## Подробности проверки"]
    claims = {r["id"]: r for r in state["claims"]}
    decisions = {r["id"]: r for r in state["decisions"]}
    actions = {
        "proposed": "Предварительная правка",
        "edited": "Обновлено",
        "already": "Уже описано",
        "skipped": "Пропущено",
    }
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
    if batch["contiguous"] and files:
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
    prepared = {
        "status": (
            "research_only"
            if not batch["contiguous"]
            else (
                "blocked_parent"
                if batch.get("parent_conflicts")
                else "needs_review" if questions else "ready" if files else "skipped"
            )
        ),
        "title": "[YQL → YT] " + (draft["pr_title"] if draft["files"] else "Синхронизация без правок в статьях"),
        "patch": patch,
        "files": files,
        "description": description,
        "metadata": metadata,
        "report": "\n".join(lines) + "\n",
        "questions": questions,
        "source": last,
        "source_pr": batch["items"][-1].get("pr_id"),
        "review_evidence": [ev for row in local_review for ev in row.get("evidence", [])],
        "patch_sha256": sha(patch),
    }
    if validate_stack:
        check_stack(repo, batch, [prepared])
    return prepared


OUTPUTS = {
    "discover": "batch",
    "analyze": "claims",
    "plan": "plan",
    "research": "decisions",
    "edit": "draft",
    "verify": "verification",
    "publish": "proposal",
}


def run_stage(
    stage, state, repo, backend, work, revision, limit=None, source_pr=None, replay=None, date_from="", date_to=""
):
    idx = STAGES.index(stage)
    require(set(state) == {OUTPUTS[s] for s in STAGES[:idx]}, "Нарушена последовательность кубиков")
    if stage == "discover":
        result = gather(repo, revision, limit, source_pr, replay, date_from, date_to)
    else:
        batch = state["batch"]
        require(batch["snapshot"] == revision, "Изменился закреплённый снимок")
        identity = {"snapshot": revision, "target_revision": batch["target_revision"]}
        if batch.get("repair"):
            identity["preimport"] = batch["repair"]["base"]
        calls = Calls(work, backend, identity)
        if stage == "verify":
            require(state["draft"]["files_hash"] == digest(state["draft"]["files"]), "Черновик изменился")
        if stage == "plan":
            needed = {h for c in state["claims"] if c.get("kind") == "product" for h in c["hunks"]}
            fragments = [model_fragment(h) for i in batch["items"] for h in i.get("hunks", []) if h["id"] in needed]
            result = planning.plan(repo, state, calls, SYNC_RULES, RULES[-1], fragments)
        elif batch.get("repair"):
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
        else:
            from . import series

            state = dict(state)
            if stage == "edit":
                keep_checked_prefix(state)
            if stage in ("edit", "verify", "publish") and len(state["batch"]["items"]) > 1:
                result = series.run(stage, repo, state, calls)
            elif stage == "publish":
                result = proposal(repo, state)
            else:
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
    parser.add_argument("--limit", type=int, help="Только для диагностики первых N изменений очереди")
    parser.add_argument("--date-from", default="")
    parser.add_argument("--date-to", default="")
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

            state = run_stage(
                stage,
                state,
                repo,
                backend,
                args.work,
                args.revision,
                args.limit,
                args.source_pr,
                date_from=args.date_from,
                date_to=args.date_to,
            )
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
