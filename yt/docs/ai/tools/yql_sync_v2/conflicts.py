"""Адресное разрешение конфликтов в открытом импорте. Строки вокруг конфликтов сохраняет исполнитель."""

import difflib
import hashlib
import json
import re
from concurrent.futures import ThreadPoolExecutor

from .agent import Calls, digest, writing_skill
from .discover import SOURCE
from .doc_checks import check_links, check_markup, changes_to_review, check_preservation
from .repository import TARGET, EN, ROOTS, editable

MARK = re.compile(r"^(<{7}|\|{7}|={7}|>{7})(?:[ \t].*)?$")
BOUNDARY = {"<<<<<<<": "start", "|||||||": "base", "=======": "split", ">>>>>>>": "end"}


def exact_repair(repo, node, head, files):
    return (
        re.fullmatch("[0-9a-f]{40}", head) is not None
        and head != node["head"]
        and repo.arc("rev-parse", head + "~1").decode().strip() == node["head"]
        and set(repo.arc("diff", "--name-only", node["head"], head).decode().splitlines())
        == {f["path"] for f in files}
        and all(repo.read(head, f["path"]) == f["after"] for f in files)
    )


def blocks(text):
    lines = text.splitlines(keepends=True)
    found, active, phase = [], None, None
    for i, line in enumerate(lines):
        match = MARK.fullmatch(line.rstrip("\r\n"))
        if not match:
            continue
        kind = BOUNDARY[match[1]]
        if kind == "start" and active is None:
            active, phase = {"first": i}, "left"
        elif kind == "base" and phase == "left":
            active["base"] = i
            phase = "base"
        elif kind == "split" and phase in ("left", "base"):
            active["split"] = i
            phase = "right"
        elif kind == "end" and phase == "right":
            first, split = active["first"], active["split"]
            found.append(
                dict(
                    id=len(found) + 1,
                    first=first,
                    stop=i + 1,
                    left="".join(lines[first + 1 : active.get("base", split)]),
                    ancestor="".join(lines[active["base"] + 1 : split]) if "base" in active else None,
                    right="".join(lines[split + 1 : i]),
                    before="".join(lines[max(0, first - 8) : first]),
                    after="".join(lines[i + 1 : i + 9]),
                )
            )
            active, phase = None, None
        else:
            raise ValueError(f"Повреждён конфликт в строке {i + 1}")
    if active or not found:
        raise ValueError("Конфликт не завершён или не найден")
    return found


def inspect_files(repo, batch):
    node = batch["repair"]
    cases = []
    for path in batch["parent_conflicts"]:
        if not editable(path):
            raise ValueError(f"Конфликт вне редактируемых страниц: {path}")
        marked = repo.read(node["head"], path)
        local = repo.optional(node["base"], path) or ""
        source = SOURCE + path[len(next(root for root in ROOTS if path.startswith(root + "/"))) :]
        old = repo.optional(node["start"], source) or ""
        new = repo.optional(node["end"], source) or ""
        parts = blocks(marked)
        for part in parts:
            part["matches_in_preimport_yt"] = [
                side for side in ("left", "right") if part[side].strip() and part[side] in local
            ]
        change = "".join(difflib.unified_diff(old.splitlines(True), new.splitlines(True), n=4))
        line_numbers = {}
        for n, line in enumerate(local.splitlines(), 1):
            line_numbers.setdefault(line.strip(), []).append(n)
        presence = []
        for line in change.splitlines():
            if line.startswith(("+", "-")) and not line.startswith(("+++", "---")) and len(line[1:].strip()) > 10:
                presence.append({"source_line": line, "preimport_yt_lines": line_numbers.get(line[1:].strip(), [])})
        # Коммит с изменённой документацией часто содержит реализацию и регрессионный тест.
        history = repo.arc("log", "--first-parent", "--json-lines", f"{node['start']}..{node['end']}", "--", source)
        nearby = set()
        for raw in history.splitlines()[:12]:
            entry = json.loads(raw)
            changed = repo.arc(
                "diff",
                "--name-only",
                entry["parents"][0],
                entry["commit"],
                "--",
                "yql/essentials",
                "yt/yql",
                "yt/yt/server/query_tracker",
                "ydb/library/yql",
            )
            nearby.update(
                p for p in changed.decode().splitlines() if p.endswith((".cpp", ".h", ".py", ".sql", ".yql"))
            )
        cases.append(
            dict(
                path=path,
                blocks=parts,
                upstream_diff=change,
                before_hash=digest(marked),
                preimport_matches=presence,
                related_code_paths=sorted(nearby)[:80],
            )
        )
    return cases


def apply_blocks(original, parts, choices, relocations=()):
    if len(choices) != len(parts) or [c["id"] for c in choices] != [p["id"] for p in parts]:
        raise ValueError("Нужен ответ для каждого конфликтного фрагмента по порядку")
    lines = original.splitlines(keepends=True)
    for part, c in reversed(list(zip(parts, choices))):
        take = c["take"]
        if take in ("left", "right"):
            value = part[take]
            if c.get("text") and c["text"].rstrip("\r\n") != value.rstrip("\r\n"):
                raise ValueError(
                    f"В блоке {part['id']} выбранная сторона {take} отличается от text. Для замены используй merge"
                )
        elif take == "merge" and isinstance(c.get("text"), str):
            value = c["text"]
        else:
            raise ValueError("Неизвестный вариант разрешения конфликта")
        if value and not value.endswith("\n") and part["stop"] < len(lines):
            value += "\r\n" if lines[part["first"]].endswith("\r\n") else "\n"
        if any(MARK.fullmatch(line) for line in value.splitlines()):
            raise ValueError("В предложенном тексте остались маркеры")
        lines[part["first"] : part["stop"]] = [value]
    result = "".join(lines)
    for edit in relocations:
        old, new = edit["before"], edit["after"]
        if not isinstance(old, str) or not old.strip() or not isinstance(new, str) or not edit["reason"].strip():
            raise ValueError("Для переноса нужны точная цитата и основание")
        if result.count(old) != 1 or old == new or any(MARK.fullmatch(line) for line in new.splitlines()):
            raise ValueError("Перенос должен менять один однозначный фрагмент той же страницы")
        result = result.replace(old, new, 1)
    return result


def english_path(path):
    if path.startswith(TARGET + "/"):
        return EN + path[len(TARGET) :]


def translation(repo, batch, path, answer):
    en = english_path(path)
    if not en or en in batch["parent_conflicts"]:
        if answer.get("translation"):
            raise ValueError("Перевод вне области исправления")
        return
    scope = answer.get("audience")
    if scope not in ("internal", "public", "unchanged"):
        raise ValueError("Укажи audience: public, internal или unchanged")
    if scope != "public":
        if answer.get("translation"):
            raise ValueError("Не меняй перевод при неизменном публичном смысле")
        return
    before = repo.optional(batch["target_revision"], en)
    change = answer.get("translation")
    if not change:
        quote = answer.get("en_quote", "")
        if not quote.strip() or quote not in (before or ""):
            raise ValueError("Укажи точную цитату или подготовь перевод")
        return
    after = change.get("after") if before is None else apply_blocks(before, [], [], change["replacements"])
    if (
        not isinstance(after, str)
        or not after.strip()
        or before == after
        or any(MARK.fullmatch(line) for line in after.splitlines())
    ):
        raise ValueError("Нужен проверяемый английский текст без маркеров")
    return dict(path=en, before=before, after=after)


def reviewed_paths(items):
    return {
        path for row in items if row["verdict"] == "accept" for path in [row["path"], *row.get("translations", [])]
    }


def solve(repo, state, calls, rules, check_proof, feedback=None):
    batch = state["batch"]
    style = {p: repo.read(batch["snapshot"], p) for p in rules}
    skill = writing_skill(repo, batch["snapshot"])

    def one(case):
        def validate(a):
            if a["status"] not in ("resolved", "manual") or not a["reason"].strip():
                raise ValueError("Нужно решение конфликта с объяснением")
            if a["status"] == "manual":
                a["evidence"] = []
                return
            apply_blocks(
                repo.read(batch["target_revision"], case["path"]),
                case["blocks"],
                a["choices"],
                a.get("relocations", []),
            )
            translation(repo, batch, case["path"], a)
            if type(a["product_change"]) is not bool or not isinstance(a["evidence"], list):
                raise ValueError("Нужна оценка продуктовых изменений")
            for ev in a["evidence"]:
                check_proof(repo, batch["snapshot"], ev)
            if a["product_change"] and not a["evidence"]:
                raise ValueError("Подтвердите продуктовую правку кодом или тестами")

        payload = {
            "case": case,
            "rules": style,
            "skill": skill,
            "versions": batch["repair"],
            "code_revision": batch["snapshot"],
        }
        payload["local_sides"] = {
            str(b["id"]): b["matches_in_preimport_yt"][0]
            for b in case["blocks"]
            if len(b["matches_in_preimport_yt"]) == 1
        }
        en = english_path(case["path"])
        if en and en not in batch["parent_conflicts"]:
            payload["english_path"] = en
        payload["replies"] = batch.get("replies", {}).get(case["path"], [])
        if feedback:
            payload["previous_review"] = feedback[case["path"]]
        try:
            answer = calls.ask("resolve_conflict", case["path"], payload, validate)
        except (ValueError, KeyError, TypeError) as error:
            answer = {"status": "invalid", "reason": f"Исполнитель отклонил решение: {error}"}
        return {**answer, "path": case["path"]}

    with ThreadPoolExecutor(max_workers=3) as pool:
        return list(pool.map(one, state["claims"]))


def draft(repo, state):
    batch = state["batch"]
    files = []
    for case, answer in zip(state["claims"], state["decisions"], strict=True):
        if answer["path"] != case["path"]:
            raise ValueError("Конфликт относится к другой странице")
        if answer["status"] == "resolved":
            before = repo.read(batch["target_revision"], case["path"])
            if digest(before) != case["before_hash"] or blocks(before) != [
                {k: v for k, v in p.items() if k != "matches_in_preimport_yt"} for p in case["blocks"]
            ]:
                raise ValueError("Изменились исходные фрагменты")
            after = apply_blocks(before, case["blocks"], answer["choices"], answer.get("relocations", []))
            files.append(dict(path=case["path"], before=before, after=after))
            translated = translation(repo, batch, case["path"], answer)
            if translated:
                files.append(translated)
    return {"files": files, "files_hash": digest(files)}


def review_files(repo, state, calls, rules, check_proof):
    batch = state["batch"]
    base, node = batch["target_revision"], batch["repair"]
    by_path = {f["path"]: f for f in state["draft"]["files"]}
    decisions = {d["path"]: d for d in state["decisions"]}
    style = {p: repo.read(batch["snapshot"], p) for p in rules}
    # Проверяем ссылки относительно версии YT до импорта. Текст с маркерами
    # содержит ссылки обеих сторон и скрыл бы добавленную битую ссылку.
    link_files = {p: dict(f, before=repo.optional(node["base"], p)) for p, f in by_path.items()}
    overlay = {p: f["after"] for p, f in link_files.items()}
    reader = Calls(calls.work, calls.backend, {**calls.identity, "reviewed_pages": overlay})

    def one(case):
        path = case["path"]
        if path not in by_path:
            return dict(
                path=path,
                verdict="manual" if decisions[path]["status"] == "manual" else "reject",
                reason=decisions[path]["reason"],
            )
        try:
            pair = [english_path(path)] if decisions[path].get("translation") else []
            pages = [link_files[p] for p in [path, *pair]]
            changes = changes_to_review(pages)
            check_markup(pages)
            link_result = check_links(repo, base, pages, overlay)
        except (ValueError, RuntimeError) as error:
            return dict(path=path, verdict="reject", reason=str(error))

        aliases = {"accept": "accept", "reject": "reject", "принять": "accept", "отклонить": "reject"}

        def validate(a):
            if a.get("verdict") not in aliases or not isinstance(a.get("reason"), str) or not a["reason"].strip():
                raise ValueError("Нет независимого вердикта accept или reject с обоснованием")

            if aliases[a["verdict"]] == "accept":
                check_preservation(
                    changes, a, list(by_path.values()), lambda ev: check_proof(repo, batch["snapshot"], ev)
                )

        payload = {
            "local_changes": changes,
            "case": case,
            "solution": decisions[path],
            "translations": pair,
            "rules": style,
            "versions": node,
            "links": link_result,
            "result_hash": digest(by_path[path]["after"]),
            "change_from_preimport_yt": "".join(
                difflib.unified_diff(
                    (link_files[path]["before"] or "").splitlines(True), by_path[path]["after"].splitlines(True), n=4
                )
            ),
        }
        try:
            verdict = reader.ask("review_conflict", path, payload, validate)
        except (ValueError, KeyError, TypeError) as error:
            return dict(path=path, links=link_result, verdict="reject", reason=str(error))
        return dict(
            path=path,
            links=link_result,
            verdict=aliases[verdict["verdict"]],
            reason=verdict["reason"],
            local_review=verdict.get("local_review", []),
            translations=pair,
        )

    with ThreadPoolExecutor(max_workers=3) as pool:
        rows = list(pool.map(one, state["claims"]))
    return {"files_hash": digest(state["draft"]["files"]), "items": rows}


def review(repo, state, calls, rules, check_proof):
    current = state
    history = []
    for attempt in range(3):
        result = review_files(repo, current, calls, rules, check_proof)
        previous = {r["path"]: r for r in current["decisions"]}
        feedback = {
            r["path"]: {"review": r, "solution": previous[r["path"]]}
            for r in result["items"]
            if r["verdict"] in ("reject", "manual")
        }
        if not feedback or attempt == 2:
            break
        history.append(result["items"])
        selected = [c for c in state["claims"] if c["path"] in feedback]
        corrected = solve(repo, {**current, "claims": selected}, calls, rules, check_proof, feedback)
        previous.update({r["path"]: r for r in corrected})
        current = {**current, "decisions": list(previous.values())}
        current["draft"] = draft(repo, current)
    if history:
        result.update(
            first_review=history[0],
            history=history,
            revised_files=current["draft"]["files"],
            revised_decisions=current["decisions"],
            original_draft_hash=digest(state["draft"]),
        )
    if any(r["verdict"] == "manual" for r in result["items"]):
        from .discussion import questions

        result["questions"] = questions(current, calls)
    return result


def public_page_blockers(repo, node, files):
    # Все добавленные статьи входят в экспорт дерева, в том числе скрытые в TOC.
    changes = repo.arc("diff", "--name-status", node["base"], node["head"], "--", TARGET, EN).decode().splitlines()
    edits = {f["path"]: f["after"] for f in files}
    blockers = []
    for row in changes:
        status, path = row.split(maxsplit=1)
        if status != "A" or not path.startswith((TARGET + "/", EN + "/")) or not path.endswith(".md"):
            continue
        text = edits[path] if path in edits else repo.read(node["head"], path)
        if re.search(r"(?i)\b(?:[\w-]+\.)*yandex-team\.ru\b", text or ""):
            blockers.append(f"Новая страница {path} в публичном дереве содержит внутренний адрес yandex-team.ru.")
    return blockers


def proposal(repo, state, patch_text):
    batch = state["batch"]
    node = batch["repair"]
    verification = state["verification"]
    if "original_draft_hash" in verification and verification["original_draft_hash"] != digest(state["draft"]):
        raise ValueError("Изменился исходный вариант до перепроверки")
    files = verification.get("revised_files", state["draft"]["files"])
    if digest(files) != verification["files_hash"]:
        raise ValueError("После независимой проверки изменилась версия исправления")
    approved = {i["path"] for i in verification["items"] if i["verdict"] == "accept"}
    complete = approved == set(batch["parent_conflicts"]) and reviewed_paths(verification["items"]) == {
        f["path"] for f in files
    }
    applied = False
    if not batch["historical"]:
        merged, stack = repo.stack(batch["snapshot"])
        if (merged, stack) != (batch["merged_checkpoint"], batch["stack"]):
            current = next((p for p in stack if p["id"] == node["id"]), None)
            applied = complete and current is not None and exact_repair(repo, node, current["head"], files)
            if not applied:
                raise ValueError("Импортный PR изменился во время проверки")
    has_children = not batch["historical"] and node != batch["stack"][-1]
    blockers = public_page_blockers(repo, node, files)
    description = [
        f"Исправление конфликтов в импортном PR в YT https://a.yandex-team.ru/review/{node['id']}",
        f"Проверенная версия: {node['head']}",
        "",
    ]
    for item in verification["items"]:
        description.append(f"- {item['path']} — {item['verdict']}. {item['reason']}")
    if has_children:
        description.append("От этой версии уже зависят другие открытые PR. Требуется перестроить их стек.")
    description.extend(blockers)
    description.extend(q["text"] for q in verification.get("questions", []))
    patch = patch_text(files)
    status = "repair_needs_review"
    if complete and not has_children and not blockers:
        status = "repair_replay" if batch["historical"] else "repair_ready"
    if applied:
        status = "repair_published"
    return dict(
        status=status,
        title=f"Разрешить конфликты в импортном PR {node['id']}",
        files=files,
        publication_blockers=blockers,
        questions=verification.get("questions", []),
        patch=patch,
        patch_sha256=hashlib.sha256(patch.encode()).hexdigest(),
        description="\n".join(description) + "\n",
    )
