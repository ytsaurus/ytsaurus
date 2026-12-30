"""Короткие результаты для вкладок Badges и Output в CI."""

import json
import os
import re
from collections import Counter
from datetime import date

from .discover import moscow_day

MONTHS = "января февраля марта апреля мая июня июля августа сентября октября ноября декабря".split()
ACTIONS = {"transfer": "перенести", "adapt": "адаптировать", "skip": "пропустить", "manual": "нужно уточнить"}
OUTCOMES = {
    "empty": "За выбранный период новых правок нет.",
    "ready": "Проверены правки для черновиков.",
    "skipped": "Правки в статьях YT не требуются.",
    "incomplete": "Проверенных изменений нет. Импорт отложен.",
    "research_only": "Только отчёт. Перед этим периодом остались необработанные правки.",
    "needs_review": "Нужно уточнить применимость к YT.",
    "blocked_parent": "Публикацию блокирует конфликт в предыдущем PR.",
    "repair_ready": "Исправление конфликта проверено.",
    "repair_published": "Исправление уже в PR.",
    "repair_replay": "Воспроизведено исправление конфликта.",
    "repair_needs_review": "Есть нерешённые конфликты.",
}


def brief(value, size=165):
    text = " ".join(str(value).split())
    for key in ("ARC_TOKEN", "ELIZA_TOKEN", "YT_TOKEN", "QT_TOKEN", "CI_TOKEN"):
        secret = os.environ.get(key)
        if secret:
            text = text.replace(secret, "***")
    text = re.sub(r"(?i)\b(OAuth|Bearer)\s+\S+", r"\1 ***", text)
    if len(text) <= size:
        return text
    prefix = text[: size - 1]
    return (prefix.rpartition(" ")[0] or prefix).rstrip(" ,.") + "…"


def source(item):
    if item.get("pr_id"):
        return f"PR {item['pr_id']}"
    return "Коммит " + (item.get("commit") or item["commits"][0])[:12]


def day_label(day, *, omit_year=False):
    label = f"{day.day} {MONTHS[day.month - 1]}"
    return label if omit_year else f"{label} {day.year} года"


def changes(count):
    if 11 <= count % 100 <= 14:
        return f"{count} изменений"
    if count % 10 == 1:
        return f"{count} изменение"
    if 2 <= count % 10 <= 4:
        return f"{count} изменения"
    return f"{count} изменений"


def period_lines(batch):
    period = batch["period"]
    start, end = date.fromisoformat(period["date_from"]), date.fromisoformat(period["date_to"])
    if start == end:
        when = f"За {day_label(end)}"
    else:
        first = day_label(start, omit_year=start.year == end.year)
        if (start.year, start.month) == (end.year, end.month):
            first = start.day
        when = f"С {first} по {day_label(end)}"

    earlier = period["earlier_changes"]
    automatic = period["automatic"]
    within = len(batch["items"]) - (earlier if automatic else 0)
    if within:
        yield f"{when} (МСК) флоу выбрал {changes(within)}."
    else:
        yield f"{when} (МСК) новых правок нет."
    if automatic and earlier:
        yield f"В этот запуск флоу включил {changes(earlier)} за предыдущие дни."

    outside = batch["remaining_source_changes"]
    if not outside:
        return
    if outside == 1:
        selected = {item["commit"] for item in batch["items"]}
        item = next(row for row in batch["source_queue"] if row["commit"] not in selected)
        day = moscow_day(item["landed_at"])
        landed = f"{source(item)} влили {day_label(day, omit_year=day.year == end.year)}"
        if automatic:
            yield f"{landed}. Он попадёт в следующий ежедневный запуск."
        else:
            boundary = "до начала" if day < start else "после окончания"
            yield f"{landed}, {boundary} выбранного периода."
    elif automatic:
        yield f"После {day_label(end)} внесли ещё {changes(outside)}. Они попадут в следующий ежедневный запуск."
    else:
        later = outside - earlier
        parts = []
        if earlier:
            parts.append(f"{changes(earlier)} до его начала")
        if later:
            parts.append(f"{changes(later)} после окончания")
        yield f"За пределами периода — {' и '.join(parts)}."


def short_fact(row):
    snippet = row.get("short")
    if isinstance(snippet, str) and snippet.strip() and len(snippet) <= 120:
        return snippet.strip()
    return brief(row["claim"], 200)


def stage_lines(stage, state):
    batch = state["batch"]
    items = batch["items"]
    deferred = batch.get("deferred", {})
    repair = batch.get("repair")
    if stage == "plan":
        yield f"Заданий для проверки — {len(state['plan'])}."
        for number, job in enumerate(state["plan"], 1):
            yield f"research-{number} · {job['goal']}"
        return
    if repair:
        yield f"Исправление конфликта в PR {repair['id']}. Файлов с конфликтами — {len(batch['parent_conflicts'])}."
        if stage in ("discover", "analyze"):
            yield from batch["parent_conflicts"]
        elif stage == "research":
            for row in state["decisions"]:
                yield f"{row['path']} — {row['reason']}"
    elif stage == "discover":
        if existing := batch.get("accounted"):
            yield f"PR YQL {existing['source_pr']} уже учтён в PR YT {existing['pr']}. Повторная обработка не нужна."
            return
        if blocked := batch.get("blocked_source"):
            yield f"Очередь остановлена перед PR {blocked['pr']}. {blocked['reason']}."
        if batch.get("retry_sources"):
            yield "Возобновляем обработку после прерывания для PR " + ", ".join(map(str, batch["retry_sources"]))
        for row in batch.get("carried", []):
            yield f"{source(row)} — учтено решение из Sandbox {row['resource']}. {row['reasons'][0]}"
        yield from batch.get("storage_warnings", [])
        for entry in batch.get("resumed", []):
            yield f"PR YT {entry['pr']} — восстановлено замечаний — {len(entry['issues'])}."
        if batch.get("period") and not blocked:
            yield from period_lines(batch)
        for item in items:
            yield f"{source(item)} — {brief(item['title'], 110)}"
        if not items:
            yield (
                "Остальные этапы пропущены."
                if blocked or batch.get("period") or batch.get("carried")
                else "Новых правок нет. Остальные этапы пропущены."
            )
        elif not batch["contiguous"]:
            yield "Остались более ранние правки или выбран только фрагмент PR. Флоу подготовит только отчёт, без PR и комментариев."
    elif stage == "analyze":
        claims = state["claims"] + deferred.get("analyzed_claims", [])
        if claims:
            yield "Изменения в документации YQL. План проверок смотрите в plan."
        for item in items + deferred.get("items", []):
            if item.get("analysis_error"):
                yield f"{source(item)} — не удалось разобрать. {item['analysis_error']}"
                continue
            rows = [c for c in claims if c["commit"] == item["commit"] and c["kind"] != "metadata"]
            if not rows:
                yield f"{source(item)} — только служебные правки."
            rows.sort(key=lambda c: c["kind"] != "product")
            for row in rows[:3]:
                yield f"{source(row)} — {short_fact(row)}"
            if len(rows) > 3:
                yield f"{source(item)} — ещё {len(rows) - 3} в полном разборе."
        if not items and not deferred:
            yield "Нет новых PR для разбора."
    elif stage == "research":
        decisions = {r["id"]: r for r in state["decisions"]}
        if state.get("plan"):
            yield state["plan"][0]["goal"]
            commits = {c["commit"] for c in state["claims"]}
            items = [i for i in items if i["commit"] in commits]
        if not items:
            yield "Нет утверждений для проверки."
        for item in items:
            facts = [c for c in state["claims"] if c["commit"] == item["commit"] and c["kind"] != "metadata"]
            if not facts:
                yield f"{source(item)} — служебные правки пропущены."
                continue
            audiences = []
            for audience in ("public", "internal"):
                counts = Counter(decisions[c["id"]][audience]["decision"] for c in facts)
                actions = ", ".join(ACTIONS[k] + (f" {v}" if len(facts) > 1 else "") for k, v in counts.items())
                audiences.append(audience.title() + " — " + actions)
            yield f"{source(item)} · " + " · ".join(audiences)
            blocked = [
                c for c in facts if any(decisions[c["id"]][a]["decision"] == "manual" for a in ("public", "internal"))
            ]
            for claim in blocked[:2]:
                row = decisions[claim["id"]]
                where = " и ".join(a.title() for a in ("public", "internal") if row[a]["decision"] == "manual")
                yield f"Нужно уточнить для {where} · {short_fact(claim)}"
            if len(blocked) > 2:
                yield f"Ещё вопросов в полном разборе — {len(blocked) - 2}."
    if stage == "edit":
        for row in deferred.get("decisions", []):
            if row.get("technical_failure"):
                yield row["research_error"]
        draft = state["draft"]
        yield f"Подготовлено файлов — {len(draft['files'])}."
        for group in draft.get("groups", []):
            pages = ", ".join(group["articles"]) or "служебные изменения"
            yield f"{pages} — {', '.join(group['sources'])}"
        counts = Counter(r["action"] for r in draft.get("outcomes", []))
        if counts:
            yield (
                f"Подтверждено — {counts['edited']}, предварительных правок — {counts['proposed']}, "
                f"уже описано — {counts['already']}, пропущено — {counts['skipped']}."
            )
        if draft.get("pending"):
            yield "Редактура отложена до уточнения фактов."
    elif stage == "verify":
        check = state["verification"]
        if check.get("questions"):
            if repair:
                yield "Остались вопросы по конфликту. Исправление отложено."
            else:
                yield f"Проверены предварительные правки. Вопросов к строкам — {len(check['questions'])}."
        elif repair:
            yield f"Принято исправлений — {sum(r['verdict'] == 'accept' for r in check['items'])} из {len(check['items'])}."
        elif items:
            yield f"Независимая проверка пройдена. Утверждений — {len(state['claims'])}. Доработок — {len(check['history'])}."
        else:
            yield "Нет изменений для проверки."
        if check.get("build"):
            yield "Успешная сборка " + check["build"]["target"]
    elif stage == "publish":
        proposal = state["proposal"]
        for row in state.get("no_changes", []):
            action = "Уже описано" if row["outcome"] == "already" else "Пропущено после проверки"
            yield f"{source(row)} — {action}. " + " ".join(row["reasons"])
        url = (state.get("publication") or {}).get("url")
        if state.get("publications"):
            for pr in state["publications"]:
                yield (
                    f"YQL {pr['source_pr'] or pr['source'][:12]} → черновик YT {pr['pr']}. "
                    f"Вопросов — {len(pr['questions'])}. {pr['url']}"
                )
        else:
            yield f"Импортный PR — {url}" if url else OUTCOMES[proposal["status"]]
        if proposal.get("questions"):
            yield f"Вопросов для уточнения — {len(proposal['questions'])}."
    if deferred.get("items"):
        yield f"Отложено изменений — {len(deferred['items'])}, начиная с {source(deferred['items'][0])}."


def write_summary(dest, stage, event, state):
    failed = event["status"] == "failed"
    if failed:
        lines = ["Ошибка. " + brief(event.get("error", "Не удалось выполнить этап."))]
    else:
        lines = [brief(line, 240) for line in stage_lines(stage, state)]
        if stage == "discover":
            for entry in event.get("label_sync", []):
                lines.extend(brief(warning) for warning in entry["warnings"])
    text = "\n".join(lines) + "\n"
    (dest / "summary.txt").write_text(text, encoding="utf-8")
    print(text, end="", flush=True)
    badges = [
        dict(
            id="yql-" + stage,
            module="DOCS",
            status="FAILED" if failed else "SUCCESSFUL",
            text=brief(" · ".join(lines), 200),
        )
    ]
    if not failed:
        if stage == "discover":
            seen = set()
            for item in state["batch"]["items"]:
                pr = str(item.get("pr_id"))
                if not pr.isdigit() or pr in seen:
                    continue
                seen.add(pr)
                if len(seen) > 5:
                    break
                badges.append(
                    dict(
                        id="source-" + pr,
                        module="ARCADIA",
                        status="SUCCESSFUL",
                        text=brief(f"PR {pr} — {item['title']}"),
                        url="https://a.yandex-team.ru/review/" + pr,
                    )
                )
        elif stage == "publish":
            for pr in state.get("publications") or [state.get("publication") or {}]:
                url = pr.get("url", "")
                if re.fullmatch(r"https://a\.yandex-team\.ru/review/\d+/?", url):
                    name = f"Черновик YT {pr['pr']}" if "pr" in pr else "Открыть PR в YT"
                    badges.append(
                        dict(
                            id="import-" + url.rstrip("/").split("/")[-1],
                            module="ARCADIA",
                            status="SUCCESSFUL",
                            url=url,
                            text=name,
                        )
                    )
    (dest / "badges.jsonl").write_text(
        "".join(json.dumps(badge, ensure_ascii=False) + "\n" for badge in badges), encoding="utf-8"
    )
