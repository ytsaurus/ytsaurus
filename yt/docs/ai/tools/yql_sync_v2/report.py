"""Сводка по артефактам CI и результатам независимого человеческого аудита."""

import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from statistics import median


def summarize(artifacts, audits=(), as_of=None):
    as_of = as_of or datetime.now(timezone.utc)
    changes, attempts, proposals, defects = {}, {}, {}, set()
    errors = Counter()
    completed, blocked, question_ids = set(), set(), set()
    outcomes = {}
    manual = set()
    for artifact in artifacts:
        if artifact.get("status") == "failed":
            event = artifact.get("event", artifact)
            errors[(event["stage"], event.get("error", "не указано"))] += 1
        for a in artifact.get("attempts", []):
            attempts[a["attempt_id"]] = a
        state = artifact.get("state", artifact)
        batch = state.get("batch", {})
        tail = batch.get("deferred", {})
        for item in batch.get("items", []) + tail.get("items", []):
            changes[item["commit"]] = item["landed_at"]
        if "proposal" in state and state["proposal"]["status"] != "empty":
            prop = state["proposal"]
            batch = state["batch"]
            for row in state.get("draft", {}).get("outcomes", []):
                outcomes[row["id"]] = row["action"]
            for q in prop.get("questions", []):
                question_ids.add(q["marker"])
                manual.add(q["key"])
            blocked.update(i["commit"] for i in tail.get("items", []))
            for part in prop.get("imports", [prop]):
                commits = tuple(
                    i["commit"]
                    for i in batch["items"]
                    if "imports" not in prop
                    or i["commit"] == part["source"]
                    or (part.get("source_pr") and i.get("pr_id") == part["source_pr"])
                )
                if part["status"] == "needs_review":
                    blocked.update(commits)
                elif part["status"] in ("ready", "research_only", "skipped"):
                    completed.update(commits)
                proposals[
                    (batch["range_start"], batch.get("repair", {}).get("head"), commits, part["patch_sha256"])
                ] = part["status"]
    accuracy = Counter()
    coverage = Counter()
    opened, merged, reviewed_sources = {}, {}, set()
    for row in audits:
        key = row["commit"]
        if key in reviewed_sources:
            raise ValueError(f"Две итоговые разметки исходного изменения {key}")
        reviewed_sources.add(key)
        for label in row.get("first_draft", []):
            if label not in ("correct", "style_only", "meaning_error"):
                raise ValueError("Неизвестный результат проверки точности")
            accuracy[label] += 1
        if row.get("sample") == "independent":
            for label in row.get("expected", []):
                if label not in ("covered", "missing", "pending"):
                    raise ValueError("Неизвестный результат проверки полноты")
                coverage[label] += 1
        defects.update(row.get("defect_ids", []))
        for store, field in ((opened, "opened_at"), (merged, "accepted_at")):
            if row.get(field):
                store[key] = datetime.fromisoformat(row[field])
    known_cost = []
    cost_known_for = 0
    tokens = Counter()
    for attempt in attempts.values():
        usage = attempt.get("usage", [])
        costs = []
        for measurement in usage:
            for field in ("prompt_tokens", "completion_tokens", "total_tokens"):
                if isinstance(measurement.get(field), int):
                    tokens[field] += measurement[field]
            if isinstance(measurement.get("cost_usd"), (int, float)):
                costs.append(measurement["cost_usd"])
        if usage and len(costs) == len(usage):
            cost_known_for += 1
        known_cost.extend(costs)
    age, prepare, review = {}, [], []
    for key, date in changes.items():
        landed = datetime.fromisoformat(date)
        if landed.tzinfo is None:
            landed = landed.replace(tzinfo=timezone.utc)
        if key in opened:
            prepare.append((opened[key] - landed).total_seconds() / 3600)
        if key in opened and key in merged:
            review.append((merged[key] - opened[key]).total_seconds() / 3600)
        if key not in merged:
            age[key] = (as_of - landed).total_seconds() / 3600
    oldest = max(age, key=age.get) if age else None
    return {
        "source_changes_in_artifacts": len(changes),
        "proposals": dict(Counter(proposals.values())),
        "outcomes": dict(Counter(outcomes.values())),
        "distinct_questions": len(question_ids),
        "autonomous_sources": len(completed - manual),
        "finished_sources": len(completed),
        "pending_sources": len(blocked - completed),
        "accuracy": {"correct": accuracy["correct"] + accuracy["style_only"], "reviewed": accuracy.total()},
        "independent_coverage": dict(coverage),
        "escaped_defects": len(defects),
        "oldest_without_acceptance_receipt": oldest,
        "oldest_age_hours": age.get(oldest),
        "median_prepare_hours": median(prepare) if prepare else None,
        "median_review_hours": median(review) if review else None,
        "unique_agent_attempts": len(attempts),
        "tokens": dict(tokens),
        "known_cost_usd": sum(known_cost) if known_cost else None,
        "attempts_with_full_cost": cost_known_for,
        "errors": [{"stage": s, "reason": r, "count": n} for (s, r), n in errors.items()],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", nargs="+", type=Path)
    parser.add_argument("--audit", type=Path, help="Итоговые разметки исходных PR в JSON Lines")
    args = parser.parse_args()
    audits = [json.loads(line) for line in args.audit.read_text().splitlines() if line.strip()] if args.audit else []
    print(
        json.dumps(
            summarize([json.loads(p.read_bytes()) for p in args.artifacts], audits), ensure_ascii=False, indent=2
        )
    )


if __name__ == "__main__":
    main()
