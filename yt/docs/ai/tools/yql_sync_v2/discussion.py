"""Обсуждения автосинка. Сетевые операции доступны только исполнителю CI."""

import difflib
import json
import os
import re
import time
import urllib.request

from .agent import NoRedirect, digest, encoded
from .discover import CHECKPOINT, HASH
from .repository import ACTIVE_PR_STATUSES, REMOTE_IMPORT_BRANCH, editable, metadata

ROBOT = "robot-infradocs-exp"
BASE = "https://a.yandex-team.ru/api"
FIELDS = ("change", "checked", "doubt", "suggestion", "question")


def targets(state):
    batch = state["batch"]
    if batch.get("repair"):
        return {r["path"]: batch["repair"]["id"] for r in state["claims"]}
    return {}  # В исходных PR YQL нет обсуждений нового импорта.


def marker(key):
    return "<!-- yql-sync-v2-" + digest(key)[:24] + " -->"


def location(outcome, before, after):
    """Цитата обязана однозначно указывать на изменённую строку, а не на соседний контекст."""
    side = outcome.get("side", "new")
    quote = outcome.get("quote")
    if side not in ("new", "old") or not isinstance(quote, str) or not quote.strip() or len(quote.splitlines()) != 1:
        raise ValueError("Для proposed укажи уникальную цитату из одной изменённой строки")
    old, new = (before or "").splitlines(), (after or "").splitlines()
    lines = new if side == "new" else old
    matches = [i for i, line in enumerate(lines) if quote in line]
    if len(matches) != 1:
        raise ValueError(f"Цитата для вопроса в {outcome['path']} должна встречаться ровно в одной строке")
    pos = matches[0]
    for tag, a, b, c, d in difflib.SequenceMatcher(None, old, new, autojunk=False).get_opcodes():
        if tag != "equal" and (c <= pos < d if side == "new" else a <= pos < b):
            return dict(path=outcome["path"], line=pos + 1, side=side, quote=quote)
    raise ValueError("Цитата вопроса вне изменённых строк")


def claim_key(claim, decision):
    # Номер claim зависит от порядка ответа модели. Факт и область неопределённости — нет.
    return digest(
        [
            claim["commit"],
            sorted(claim["hunks"]),
            " ".join(claim["claim"].split()),
            [a for a in ("public", "internal") if decision[a]["decision"] == "manual"],
        ]
    )


def questions(state, calls):
    batch = state["batch"]
    destinations = targets(state)
    result = []
    outcomes = {r["id"]: r for r in state.get("draft", {}).get("outcomes", [])}
    files = {f["path"]: f for f in state.get("draft", {}).get("files", [])}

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

    decisions = state["decisions"]
    if not batch.get("repair"):
        by_id = {d["id"]: d for d in decisions}
        if len(by_id) != len(decisions) or set(by_id) != {c["id"] for c in state["claims"]}:
            raise ValueError("Для вопросов нужны решения по всем утверждениям")
        decisions = [by_id[c["id"]] for c in state["claims"]]
    for claim, row in zip(state["claims"], decisions, strict=True):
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
            outcome = outcomes[claim["id"]]
            file = files[outcome["path"]]
            fragment = location(outcome, file["before"], file["after"])
            subject = {
                "claim": claim,
                "research": {k: v for k, v in row.items() if k != "research_error"},
                "fragment": fragment,
            }
            topic = claim_key(claim, row)

        def check_draft(answer):
            if not all(isinstance(answer.get(k), str) and answer[k].strip() for k in FIELDS):
                raise ValueError("Нужны все пять полей вопроса")

        draft = calls.ask("question", str(topic), subject, check_draft)
        source = json.dumps(subject, ensure_ascii=False)
        answer = calls.ask(
            "review_question", str(topic), {"source": subject, "draft": draft}, lambda a: validate(a, source)
        )
        pr = destinations.get(key)
        body = ["**Вопрос по документации YQL over YT**", *(answer[k].strip() for k in FIELDS)]
        if batch.get("repair"):
            body.append(f"[Страница в YT](https://a.yandex-team.ru/arcadia/{key}?rev={batch['repair']['base']})")
        else:
            audience = " и ".join(a.title() for a in ("public", "internal") if row[a]["decision"] == "manual")
            body[0] += f" · {audience}"
            if claim.get("pr_id"):
                body.append(
                    f"[Исходный PR YQL {int(claim['pr_id'])}](https://a.yandex-team.ru/review/{int(claim['pr_id'])})"
                )
            body.append(f"[Изменение YQL](https://a.yandex-team.ru/arcadia/commit/{key})")
            evidence = {
                f"[{ev['path']}:{ev['line']}](https://a.yandex-team.ru/arcadia/{ev['path']}?rev={batch['snapshot']}#L{ev['line']})"
                for a in ("public", "internal")
                for ev in row[a]["evidence"]
            }
            body.extend(sorted(evidence)[:3])
        item = dict(key=key)
        if batch.get("repair"):
            item["pr"] = pr
        else:
            item.update(
                fragment,
                source_pr=claim.get("pr_id"),
                claim_id=claim["id"],
                claim_key=topic,
                audience=audience,
                import_revision=batch["items"][-1]["commit"],
            )
            topic = [topic, fragment["path"], fragment["side"], fragment["quote"], answer["question"].strip()]
        body.append(marker(topic))
        item.update(question=answer["question"].strip(), marker=marker(topic), text="\n\n".join(body))
        if batch.get("repair") and len(claim["blocks"]) == 1:
            item["line"] = claim["blocks"][0]["first"] + 1
        result.append(item)
    if len({q["marker"] for q in result}) != len(result):
        raise ValueError("Неоднозначная привязка обсуждений")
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
    user = comment.get("user") or comment.get("author") or {}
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


def draft_diff(pr):
    versions = request(f"/v1/review-requests/{pr}?fields=diff_sets(id,status)")["diff_sets"]
    if not versions or versions[-1]["status"] != "draft":
        raise ValueError(f"PR {pr} не подтверждён как черновик. Проверьте незаписанные замечания")
    return int(versions[-1]["id"])


def manifest(questions, stack):
    # Перестановка утверждений в ответе модели не должна менять состав вопросов при повторе.
    threads = [{k: v for k, v in q.items() if k != "claim_id"} for q in questions]
    threads.sort(key=lambda q: q["marker"])
    if stack:
        threads.append(parent_issue(stack[-1]))
    return threads


def import_record(repo, pr, head, source, *, created=False):
    if not HASH.fullmatch(head) or not HASH.fullmatch(source):
        raise ValueError(f"Некорректная ревизия импортного PR {pr}")
    expected = dict(
        id=pr, author=ROBOT, to_branch="trunk", from_branch=REMOTE_IMPORT_BRANCH + source, from_id=head, source=source
    )
    # Сразу после создания повторяем только чтение неполной карточки. При расхождении останавливаемся.
    for delay in ((0, 1, 2) if created else (0,)):
        if delay:
            time.sleep(delay)
        record = json.loads(repo.arc("pr", "status", "--json", str(pr)))
        if record.get("status") not in ACTIVE_PR_STATUSES:
            raise ValueError(f"Импортный PR {pr} не активен, статус {record.get('status')}")
        actual = dict(record, source=metadata(record.get("description") or "", "YQL_DOC_SYNC_SOURCE_REVISION"))
        mismatch = [key for key, value in expected.items() if actual.get(key) != value]
        if not mismatch:
            return record
        if any(actual.get(key) not in (None, "") for key in mismatch):
            break
    raise ValueError(f"Не подтверждена версия импортного PR {pr}. Проверьте поля {', '.join(mismatch)}")


def parent_issue(parent):
    tag = marker(["parent", parent["id"], parent["head"]])
    return dict(
        path=CHECKPOINT,
        side="new",
        line=1,
        marker=tag,
        parent=parent["id"],
        text=f"Сначала влейте [родительский импорт](https://a.yandex-team.ru/review/{parent['id']}). "
        f"Закройте это замечание после проверки порядка вливания.\n\n{tag}",
    )


def publish_questions(repo, pr, head, source, questions):
    """Пишем только в проверенный импорт YT. При ошибке привязки общего комментария не будет."""
    if not questions:
        return []
    if len({q["marker"] for q in questions}) != len(questions):
        raise ValueError("Повтор маркера замечания")
    import_record(repo, pr, head, source)
    current = request(
        f"/v2/public/pull-request/{pr}/comment?fields=id,author(name),content,is_draft,issue_status,anchor(destination_path,line,side)"
    )
    posted = []
    missing = []
    for q in questions:
        if not (editable(q["path"]) or (q["path"] == CHECKPOINT and q.get("parent"))):
            raise ValueError("Замечание за пределами импорта")
        if not q.get("parent") and (q["import_revision"] != source or str(q.get("source_pr")) == str(pr)):
            raise ValueError("Вопрос относится к другому источнику")
        existing = [c for c in current if author(c) == ROBOT and q["marker"] in (c.get("content") or "")]
        if not existing:
            missing.append(q)
            continue
        entry = existing[0]
        if (
            len(existing) != 1
            or entry["content"].strip() != q["text"].strip()
            or entry.get("is_draft") is not False
            or entry.get("issue_status") not in ("open", "resolved", "dropped")
        ):
            raise ValueError(f"Маркер вопроса в PR {pr} уже занят другим обсуждением")
        confirm_anchor(entry, q)
        posted.append(binding(q, entry, "existing"))
    if not missing:
        return posted
    diff_id = draft_diff(pr)
    files = request(f"/v2/public/diff/{diff_id}/changelist?fields=path,entry_id")
    entries = {}
    for q in missing:
        matches = [f["entry_id"] for f in files if f["path"] == q["path"]]
        if len(matches) != 1 or not matches[0]:
            raise ValueError(f"Не найден файл замечания в diff PR {pr}: {q['path']}")
        entries[q["path"]] = matches[0]
    for q in missing:
        import_record(repo, pr, head, source)
        data = dict(
            content=q["text"],
            entry_id=entries[q["path"]],
            side=q["side"],
            line=q["line"],
            size=1,
            is_draft=False,
            is_issue=True,
        )
        entry = request(
            f"/v2/public/diff/{diff_id}/comment?fields=id,content,is_draft,issue_status,anchor(destination_path,line,side)",
            data,
        )
        if entry.get("issue_status") != "open" or entry.get("is_draft") is not False:
            raise ValueError(f"Arcanum не подтвердил открытое замечание в PR {pr}")
        if (entry.get("content") or "").strip() != q["text"].strip():
            raise ValueError(f"Arcanum не подтвердил текст замечания в PR {pr}")
        confirm_anchor(entry, q)
        posted.append(binding(q, entry, "created"))
    return posted


def confirm_anchor(entry, q):
    a = entry.get("anchor") or {}
    if not entry.get("id") or (a.get("destination_path"), a.get("line"), a.get("side")) != (
        q["path"],
        q["line"],
        q["side"],
    ):
        raise ValueError("Arcanum не подтвердил привязку замечания к строке")


def binding(q, entry, status):
    return dict(
        marker=q["marker"],
        claim_key=q.get("claim_key"),
        comment_id=entry["id"],
        status=status,
        path=q["path"],
        line=q["line"],
        side=q["side"],
        issue_status=entry["issue_status"],
    )


def resume(repo, node):
    """После обрыва восстанавливаем только вопросы из проверенного коммита самого робота."""
    head, source = node["head"], node["end"]
    record = import_record(repo, node["id"], head, source)
    commit = json.loads(repo.arc("log", "-n", "1", "--json-lines", head))
    raw = metadata(commit["message"], "YQL_DOC_SYNC_THREADS")
    if not raw:
        # После ручных правок старые номера строк использовать нельзя.
        return []
    threads = json.loads(raw)
    if (
        commit.get("author") != ROBOT
        or commit.get("commit") != head
        or commit.get("parents") != [node["base"]]
        or digest(threads) != node["threads_hash"]
        or metadata(record["description"], "YQL_DOC_SYNC_THREADS_HASH") != node["threads_hash"]
        or metadata(commit["message"], "YQL_DOC_SYNC_SOURCE_REVISION") != source
    ):
        raise ValueError(f"Не подтверждены исходные вопросы PR {node['id']}")
    return publish_questions(repo, node["id"], head, source, threads)
