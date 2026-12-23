"""Обсуждения автосинка. Сетевые операции доступны только исполнителю CI."""

import json
import os
import re
import urllib.request

from .agent import NoRedirect, digest, encoded

ROBOT = "robot-infradocs-exp"
BASE = "https://a.yandex-team.ru/api"
FIELDS = ("change", "checked", "doubt", "suggestion", "question")


def targets(state):
    batch = state["batch"]
    if batch.get("repair"):
        return {r["path"]: batch["repair"]["id"] for r in state["claims"]}
    return {r["commit"]: r.get("pr_id") for r in batch["items"] + batch.get("deferred", {}).get("items", [])}


def marker(key):
    return "<!-- yql-sync-v2-" + digest(key)[:24] + " -->"


def questions(state, calls):
    batch = state["batch"]
    destinations = targets(state)
    result = []

    def validate(answer, source):
        for key in FIELDS:
            value = answer[key]
            if (
                not isinstance(value, str)
                or not re.search("[а-яА-ЯёЁ]", value)
                or re.search(r"@|https?://|\n|<[/!a-zА-Я]|\]\(|\b(manual|reject|transfer|merge)\b", value, re.I)
            ):
                raise ValueError(f"В поле {key} нужно одно русское предложение без разметки и статусов")
            for number in re.findall(r"\b\d+(?:[.,]\d+)?\b", value):
                if not re.search(rf"\b{re.escape(number)}\b", source):
                    raise ValueError(f"Убери число {number}, которого нет в исходных данных")
        question = answer["question"].strip()
        # В пояснениях встречаются обозначения опциональных типов, например Bool?.
        if (
            not question.endswith("?")
            or question.count("?") != 1
            or any(answer[k].strip().endswith("?") for k in FIELDS[:-1])
        ):
            raise ValueError("Нужен конкретный вопрос")

    for claim, row in zip(state["claims"], state["decisions"], strict=True):
        if row.get("technical_failure"):
            continue
        if batch.get("repair"):
            if row["status"] != "manual":
                continue
            key = row["path"]
            subject = {"page": key, "reason": row["reason"], "source_change": claim["upstream_diff"]}
            topic = [key, batch["repair"]["end"]]
        else:
            if not any(row[a]["decision"] == "manual" for a in ("public", "internal")):
                continue
            key = claim["commit"]
            subject = {"claim": claim, "research": {k: v for k, v in row.items() if k != "research_error"}}
            topic = [key, sorted(claim["hunks"]), claim["id"]]

        def check_draft(answer):
            if not all(isinstance(answer.get(k), str) and answer[k].strip() for k in FIELDS):
                raise ValueError("Нужны все пять полей вопроса")

        draft = calls.ask("question", str(topic), subject, check_draft)
        source = json.dumps(subject, ensure_ascii=False)
        answer = calls.ask(
            "review_question", str(topic), {"source": subject, "draft": draft}, lambda a: validate(a, source)
        )
        pr = destinations[key]
        body = ["**Вопрос по документации YQL over YT**", *(answer[k].strip() for k in FIELDS)]
        if batch.get("repair"):
            body.append(f"[Страница в YT](https://a.yandex-team.ru/arcadia/{key}?rev={batch['repair']['base']})")
        else:
            body.append(f"[Изменение YQL](https://a.yandex-team.ru/arcadia/commit/{key})")
            evidence = {
                f"[{ev['path']}:{ev['line']}](https://a.yandex-team.ru/arcadia/{ev['path']}?rev={batch['snapshot']}#L{ev['line']})"
                for a in ("public", "internal")
                for ev in row[a]["evidence"]
            }
            body.extend(sorted(evidence)[:3])
        body.append(marker(topic))
        item = dict(pr=pr, key=key, marker=marker(topic), text="\n\n".join(body))
        if batch.get("repair") and len(claim["blocks"]) == 1:
            item["line"] = claim["blocks"][0]["first"] + 1
        result.append(item)
    for item in batch.get("items", []):
        error = item.get("analysis_error")
        if not error:
            continue
        key = item["commit"]
        tag = marker(["analysis", key])
        reason = (
            "Сервис отклонил запрос на разбор правки."
            if error.startswith("HTTP")
            else "Не удалось подтвердить, что разбор охватывает все изменения."
        )
        text = (
            "**Вопрос по документации YQL over YT**\n\n"
            f"{reason} Повторная попытка с меньшим объёмом текста тоже не помогла. "
            "Правка остаётся в очереди. Следующие изменения подождут, чтобы сохранить порядок переноса.\n\n"
            "Какие изменения в этом PR важны для пользователей YT и в каком разделе их можно проверить?\n\n"
            f"[Изменение YQL](https://a.yandex-team.ru/arcadia/commit/{key})\n\n{tag}"
        )
        result.append(dict(pr=destinations[key], key=key, marker=tag, text=text))
        break
    return result


def request(path, data=None, *, method=None):
    req = urllib.request.Request(
        BASE + path,
        method=method,
        data=encoded(data) if data else None,
        headers={"Authorization": "OAuth " + os.environ["ARC_TOKEN"], "Content-Type": "application/json"},
    )
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=30) as resp:
        if method == "PUT":
            # Arcanum может вернуть пустой ответ. Запись проверяется отдельным GET.
            return
        return json.load(resp)["data"]


def comments(pr):
    return request(f"/v1/review-requests/{int(pr)}/comments?fields=id,user(name,login),content,reply_to_id,is_draft")


def author(comment):
    user = comment.get("user") or {}
    return user.get("login") or user.get("name")


def replies(state):
    result = {}
    for key, pr in targets(state).items():
        if not pr:
            continue
        rows = [r for r in comments(pr) if not r.get("is_draft") and r.get("content") and author(r)]
        roots = {r["id"]: r["content"] for r in rows if author(r) == ROBOT and "<!-- yql-sync-v2-" in r["content"]}
        for r in rows:
            if r.get("reply_to_id") in roots and author(r) != ROBOT:
                result.setdefault(key, []).append({"question": roots[r["reply_to_id"]], "answer": r["content"][:2000]})
    return result


def anchor(pr, question):
    if not question.get("line"):
        return
    diff = request(f"/v1/pull-requests/{pr}/active-diff?fields=id")
    diff_id = int(diff["id"])
    files = request(f"/v2/public/diff/{diff_id}/changelist?fields=path,entry_id")
    entries = [f["entry_id"] for f in files if f["path"] == question["key"]]
    if len(entries) == 1:
        return diff_id, dict(entry_id=entries[0], side="new", line=question["line"], size=1)


def publish_questions(state, repo=None):
    destinations = targets(state)
    posted = []
    for q in state["proposal"]["questions"]:
        if not q["pr"] and not destinations[q["key"]] and not state["batch"].get("repair"):
            continue  # У коммита без PR вопрос останется в отчёте CI.
        if not q["pr"] or q["pr"] != destinations[q["key"]]:
            raise ValueError("Нет связанного PR для вопроса")
        pr = int(q["pr"])
        if any(
            author(c) == ROBOT and q["marker"] in (c.get("content") or "") and not c.get("is_draft")
            for c in comments(pr)
        ):
            continue
        route = f"pull-request/{pr}"
        data = {"content": q["text"], "is_draft": False}
        node = state["batch"].get("repair")
        if node:
            if state["batch"].get("historical"):
                raise ValueError("Нельзя комментировать исторический PR")
            location = anchor(pr, q)
            if location:
                diff_id, position = location
                route = f"diff/{diff_id}"
                data.update(position)
            current = json.loads(repo.arc("pr", "status", "--json", str(pr)))
            if (
                current.get("from_id") != node["head"]
                or current.get("status") != "open"
                or current.get("author") != ROBOT
            ):
                raise ValueError("Версия импортного PR изменилась")
        item = request(f"/v2/public/{route}/comment?fields=id,is_draft", data)
        if item.get("is_draft") or not item.get("id"):
            raise ValueError("Нет подтверждения публикации вопроса")
        posted.append(item["id"])
    return posted
