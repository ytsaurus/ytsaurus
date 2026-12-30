"""Метки исходных PR. Основание для изменений — история Arc и проверенные решения CI."""

import http.client
import json
import re
import subprocess
from urllib.parse import quote

from .discover import HASH, SOURCE
from .discussion import ROBOT, request
from .repository import ACTIVE_PR_STATUSES, REMOTE_IMPORT_BRANCH, metadata

FIELD = "YQL_DOC_SYNC_OUTCOMES"
PENDING = "yt/yql-sync-pending"
DONE = "yt/yql-sync-done"
SKIPPED = "yt/yql-sync-skipped"
OWNED = {PENDING, DONE, SKIPPED}
ERRORS = (OSError, http.client.HTTPException, ValueError, TypeError, KeyError, subprocess.SubprocessError)


def outcome_field(items, claims, outcomes):
    """Фиксируем решение по каждому PR только из проверенной части пакета."""
    actions = {r["id"]: r["action"] for r in outcomes}
    covered = {c["commit"] for c in claims if actions[c["id"]] in ("edited", "proposed", "already")}
    results = {}
    for item in items:
        if item.get("pr_id"):
            pr = str(int(item["pr_id"]))
            results.setdefault(pr, "skipped")
            if item["commit"] in covered or item.get("prior_outcome") == "already":
                results[pr] = "done"
    return FIELD + ": " + json.dumps(results, sort_keys=True, separators=(",", ":"))


def import_fields(batch, claims, outcomes):
    items = batch["items"]
    fields = [
        f"YQL_DOC_SYNC_SOURCE_REVISION: {items[-1]['commit']}",
        f"YQL_DOC_SYNC_VALIDATION_BASE: {batch['target_revision']}",
        outcome_field(items, claims, outcomes),
    ]
    if batch["stack"]:
        parent = batch["stack"][-1]
        fields.extend([f"YQL_DOC_SYNC_PARENT_ID: {parent['id']}", f"YQL_DOC_SYNC_PARENT_HEAD: {parent['head']}"])
    return fields


def read_labels(pr):
    data = request(f"/v2/pull-requests/{pr}?fields=id,labels,status")
    if not isinstance(data, dict) or data.get("id") != pr or data.get("status") != "merged":
        raise ValueError(f"Не подтверждён влитый исходный PR {pr}")
    rows = data.get("labels")
    if not isinstance(rows, list) or not all(
        isinstance(r, dict) and isinstance(r.get("name"), str) and r["name"] for r in rows
    ):
        raise ValueError(f"Не удалось прочитать все метки PR {pr}")
    return {r["name"] for r in rows}


def set_label(pr, label):
    if label is not None and label not in OWNED:
        raise ValueError("Неизвестная метка автосинка")
    current = read_labels(pr)
    if label == PENDING and current & {DONE, SKIPPED}:
        raise ValueError(f"У PR {pr} уже есть итоговая метка")
    wanted = current - {PENDING} if label is None else (current - OWNED) | {label}
    if wanted == current:
        return False
    # PUT заменяет весь набор. Не перезаписываем изменения между чтениями.
    if current != read_labels(pr):
        raise ValueError(f"Метки PR {pr} изменились перед записью")
    request(f"/v1/review-requests/{pr}/labels", {"labels": sorted(wanted)}, method="PUT")
    if read_labels(pr) != wanted:
        raise ValueError(f"Arcanum не подтвердил набор меток PR {pr}")
    return True


def label_index():
    """Проверяем уже выставленные метки пачками, без запроса на каждый старый PR."""
    index = {}
    for name in sorted(OWNED):
        offset = 0
        while True:
            data = request(
                f"/v1/review-requests?limit=400&offset={offset}&fields=review_requests(id),total_count"
                f"&order=id&query={quote('label(' + name + ')', safe='')}"
            )
            rows = data["review_requests"]
            for row in rows:
                index.setdefault(row["id"], set()).add(name)
            offset += len(rows)
            if not rows or offset >= data["total_count"]:
                break
    return index


def label_plan(record):
    text = record["description"]
    raw = metadata(text, FIELD)
    if not raw:
        return {}
    end = metadata(text, "YQL_DOC_SYNC_SOURCE_REVISION")
    if (
        record["author"] != ROBOT
        or record["to_branch"] != "trunk"
        or not HASH.fullmatch(end or "")
        or record["from_branch"] != REMOTE_IMPORT_BRANCH + end
    ):
        raise ValueError("Не подтверждена ветка импорта")
    results = json.loads(raw)
    if not isinstance(results, dict) or any(
        not re.fullmatch("[1-9][0-9]*", key) or value not in ("done", "skipped") for key, value in results.items()
    ):
        raise ValueError("Не удалось определить результаты импорта")
    status = record["status"]
    if status == "merged":
        return {int(pr): DONE if action == "done" else SKIPPED for pr, action in results.items()}
    if status in ACTIVE_PR_STATUSES:
        return {int(pr): PENDING for pr in results}
    if status in ("discarded", "closed"):
        return {int(pr): None for pr in results}
    raise ValueError("Неизвестный статус импорта")


def check_sources(repo, record, snapshot, expected):
    """Номер из редактируемого описания не даёт права менять произвольный PR."""
    text = record["description"]
    base = metadata(text, "YQL_DOC_SYNC_VALIDATION_BASE")
    end = metadata(text, "YQL_DOC_SYNC_SOURCE_REVISION")
    if not HASH.fullmatch(base or "") or not HASH.fullmatch(record["from_id"]):
        raise ValueError("Некорректная ревизия импорта")
    start = repo.cursor(base)
    if repo.cursor(record["from_id"]) != end or not repo.ancestor(start, end) or not repo.ancestor(end, snapshot):
        raise ValueError("Не подтверждены границы импорта")
    if record["status"] == "merged" and not repo.ancestor(end, repo.cursor(snapshot)):
        raise ValueError("Слияние ещё не отразилось в курсоре trunk")
    history = repo.arc("log", "--first-parent", "--json-lines", f"{start}..{end}", SOURCE)
    actual = {int(pr) for line in history.splitlines() if (pr := json.loads(line).get("attributes", {}).get("pr.id"))}
    if actual != set(expected):
        raise ValueError("Источники импорта не совпадают с историей YQL")


def existing_source(repo, snapshot, source_pr):
    """Повтор точечного запуска для уже учтённого PR не должен создавать новый импорт."""
    for record in repo.imports("all"):
        if record["status"] not in ("merged", *ACTIVE_PR_STATUSES):
            continue
        plan = label_plan(record)
        if source_pr in plan:
            check_sources(repo, record, snapshot, plan)
            return dict(pr=record["id"], source_pr=source_pr, status=record["status"])
    return None


def update(result, pr, label):
    try:
        if set_label(pr, label):
            result["changed"][str(pr)] = label or "removed"
    except ERRORS as error:
        result["warnings"].append(f"Исходный PR {pr}: {error}")


def mark_skipped(rows):
    result = {"changed": {}, "warnings": []}
    for row in rows:
        if row["pr_id"] and row["outcome"] == "skipped":
            update(result, int(row["pr_id"]), SKIPPED)
    return result


def sync_labels(repo, snapshot, publication=None, *, batch=None, verified_skips=()):
    """Сбой Arcanum виден в CI. Следующий запуск повторит недостающие записи."""
    result = {"changed": {}, "warnings": []}
    try:
        if publication:
            pr = int(publication["url"].rstrip("/").split("/")[-1])
            records = [json.loads(repo.arc("pr", "status", "--json", str(pr)))]
            index = {}
        else:
            records = repo.imports("all")
            try:
                index = label_index() if batch is not None or any(FIELD in r["description"] for r in records) else {}
            except ERRORS as error:
                result["warnings"].append(f"Не удалось получить список меток: {error}")
                index = None
    except ERRORS as error:
        result["warnings"].append(f"Не удалось получить статусы PR для меток: {error}")
        return result

    # Открытый или влитый импорт имеет приоритет над закрытым без слияния.
    active, discarded = set(), {}
    selected = {int(i["pr_id"]) for i in (batch or {}).get("items", []) if i.get("pr_id")}
    for record in sorted(records, key=lambda r: r["status"] not in ("merged", *ACTIVE_PR_STATUSES)):
        try:
            plan = label_plan(record)
            changes = {}
            for pr, label in plan.items() if index is not None else ():
                known = index.get(pr, set())
                if label:
                    if label == PENDING and (SKIPPED in known or pr in verified_skips):
                        continue
                    if known != {label}:
                        changes[pr] = label
                elif pr not in active and PENDING in known:
                    changes[pr] = None
            if not plan or (
                not changes and not selected.intersection(plan) and record["status"] not in ACTIVE_PR_STATUSES
            ):
                continue
            check_sources(repo, record, snapshot, plan)
        except ERRORS as error:
            result["warnings"].append(f"Импортный PR {record['id']}: {error}")
            continue
        if record["status"] in ("discarded", "closed"):
            discarded.update({pr: record["id"] for pr in plan if pr not in active})
        else:
            active.update(plan)
        for pr, label in changes.items():
            update(result, pr, label)

    if batch is not None and batch["contiguous"] and not batch.get("repair"):
        # Один активный запуск на действие. Оставшаяся без импорта pending означает прерванную работу.
        queued = set()
        for i, item in enumerate(batch["items"]):
            if not item.get("pr_id"):
                continue
            pr = int(item["pr_id"])
            if pr in active or pr in discarded:
                reason = (
                    f"Импорт {discarded[pr]} закрыт, нужно решение редактора"
                    if pr in discarded
                    else "Уже есть открытый или влитый импорт"
                )
                batch["blocked_source"] = dict(pr=pr, reason=reason)
                batch["items"] = batch["items"][:i]
                batch["remaining_source_changes"] = batch["total_source_changes"] - i
                break
            if pr in queued:
                continue
            queued.add(pr)
            if index is not None and PENDING in index.get(pr, set()):
                batch.setdefault("retry_sources", []).append(pr)
            update(result, pr, PENDING)
        for row in batch.get("carried", []):
            if row["pr_id"] and row["outcome"] == "skipped":
                update(result, int(row["pr_id"]), SKIPPED)
    return result
