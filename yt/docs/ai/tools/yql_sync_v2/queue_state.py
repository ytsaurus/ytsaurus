"""Связь проверенных решений с непрерывной историей YQL. Метки сами по себе не закрывают интервал."""

from . import series
from .agent import digest
from .discover import complete_prefix, moscow_day


def source_key(items):
    return str(items[0].get("pr_id")), tuple(item["commit"] for item in items)


def no_changes(state):
    """Решения без черновика. Восстанавливаем их только из успешного результата publish."""
    batch = state["batch"]
    proposal = state["proposal"]
    if not batch["contiguous"] or proposal["status"] not in ("ready", "needs_review", "skipped"):
        return []
    proposals = proposal.get("imports", [proposal])
    results = []
    if not complete_prefix(batch["items"], batch["source_queue"]):
        raise ValueError("Нельзя учесть неполный исходный PR или перейти через разрыв в очереди")
    for i, (items, part) in enumerate(zip(series.sources(batch["items"]), proposals, strict=True)):
        if part["status"] != "skipped":
            continue
        commits = [item["commit"] for item in items]
        claims = [c for c in state["claims"] if c["commit"] in commits]
        ids = {c["id"] for c in claims}
        decisions = [d for d in state["decisions"] if d["id"] in ids]
        draft, verification = state["draft"], state["verification"]
        scope = batch
        if "imports" in proposal:
            scope = dict(batch, items=items)
            scope.pop("deferred", None)
            draft, verification = draft["parts"][i], verification["parts"][i]
        review = verification["review"]
        outcomes = draft["outcomes"]
        if (
            not claims
            or len(ids) != len(claims)
            or {c["commit"] for c in claims} != set(commits)
            or part["source"] != commits[-1]
            or part["source_pr"] != items[0].get("pr_id")
            or draft["files"]
            or part["files"]
            or part["questions"]
            or verification["questions"]
            or review["verdict"] != "accept"
            or review.get("issues")
            or verification["input_hash"] != digest([scope, claims, decisions, draft, []])
            or any(
                len(rows) != len(ids) or {r["id"] for r in rows} != ids
                for rows in (decisions, outcomes, review["items"])
            )
            or any(d.get("technical_failure") or d.get("research_error") for d in decisions)
            or any(r["verdict"] != "accept" or not r["reason"].strip() for r in review["items"])
            or any(o["action"] not in ("already", "skipped") or not o["reason"].strip() for o in outcomes)
        ):
            raise ValueError(f"Не подтверждён пропуск исходного изменения {commits[-1]}")
        results.append(
            dict(
                pr_id=items[0].get("pr_id"),
                commits=commits,
                outcome="already" if any(o["action"] == "already" for o in outcomes) else "skipped",
                reasons=list(dict.fromkeys(o["reason"] for o in outcomes)),
            )
        )
    return results


def restore(batch, saved):
    """Исключить проверенные группы из работы и передать их границы следующему импорту."""
    queue = batch["source_queue"]
    groups = series.sources(queue)
    closed = {}
    for row in saved:
        key = (str(row["pr_id"]), tuple(row["commits"]))
        if key in closed and closed[key]["outcome"] != row["outcome"]:
            raise ValueError(f"Разные решения по исходному PR {row['pr_id']} в Sandbox")
        closed[key] = row
    skipped, unresolved, waiting = [], [], []
    for items in groups:
        key = source_key(items)
        if key in closed:
            waiting.append(dict(closed[key]))
            continue
        for row in waiting:
            row["before"] = items[0]["commit"]
        skipped.extend(waiting)
        waiting = []
        unresolved.extend(items)
    skipped.extend(waiting)
    if not skipped:
        return
    batch["carried"] = skipped
    covered = {commit for row in skipped for commit in row["commits"]}
    selected = [item for item in batch["items"] if item["commit"] not in covered]
    batch.update(
        items=selected,
        source_queue=unresolved,
        total_source_changes=len(unresolved),
        remaining_source_changes=len(unresolved) - len(selected),
        contiguous=complete_prefix(selected, unresolved),
    )
    if period := batch.get("period"):
        period["earlier_changes"] = sum(
            moscow_day(i["landed_at"]).isoformat() < period["date_from"] for i in unresolved
        )


def preceding(batch, commit):
    """Проверенные пропуски входят в описание импорта, который впервые сдвинет за них курсор."""
    for row in batch.get("carried", []):
        if row.get("before") == commit:
            for revision in row["commits"]:
                yield dict(commit=revision, pr_id=row["pr_id"], prior_outcome=row["outcome"])
