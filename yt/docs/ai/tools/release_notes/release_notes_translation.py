"""Проверка уже слитого импорта перед Neurotranslate и сообщение о результате."""

import json
import os
from pathlib import Path
import re
import sys
from urllib.parse import urlencode

if __package__:
    from . import release_notes_policy as policy
    from . import release_notes_watch as watch
else:
    import release_notes_policy as policy
    import release_notes_watch as watch


RU = "yt/docs/ru/_includes/releases"
READY = "ready"
require = policy.require


def imported_entries(commit, number):
    # Как и Neurotranslate, сравниваем ровно эту ревизию с первым родителем.
    (row,) = json.loads(watch.arc("log", "-n", "1", "--json", commit))
    require(
        row["commit"] == commit
        and row.get("revision")
        and row["author"] == "robot-piglet"
        and number.isdecimal()
        and int(number) > 0
        and str(row["attributes"]["pr.id"]) == number
        and len(row["parents"]) == 2,
        "Ожидается слитый PR robot-piglet",
    )
    ids = re.findall(r"^GitHub-Pr-Id: (.*)$", row["message"], re.M)
    heads = re.findall(r"^GitHub-Pr-Head-Sha: (.*)$", row["message"], re.M)
    require(
        len(ids) == 1 and re.fullmatch(r"https://github\.com/ytsaurus/ytsaurus/pull/[1-9][0-9]*", ids[0]),
        "Не подтверждён источник импорта",
    )
    path = "pulls/" + ids[0].rsplit("/", 1)[1]
    pr = watch.gh(path)
    require(heads == [policy.metadata(pr, imported=True)], "Ревизия GitHub не совпадает с импортом")
    files = watch.gh(path + "/files?per_page=100")
    entries = policy.insertions(pr, files)
    patches = policy.split_diff(watch.gh(path, diff=True), entries)

    policy.unchanged(pr, watch.gh(path), imported=True)
    base = watch.revision(row["parents"][0])
    github_base = watch.revision(pr["base"]["sha"])
    originals, final, added = {}, {}, {}
    for file in files:
        name = file["filename"]
        original = originals[name] = watch.arc("show", f"{base}:{name}")
        # В принятом PR могли убрать точные повторы из trunk. Восстанавливаем
        # исходную базу GitHub и проверяем весь файл, включая прежние записи.
        old, repeated = policy.separate_existing(original, entries[name])
        source = watch.gh(f"contents/{name}?ref={github_base}")
        policy.verify_file(old, entries[name], file, source["sha"], patches[name])
        prefix, previous = old.split(policy.MARKER)
        inserted = "".join(text for _, text in entries[name])
        final[name] = prefix + policy.MARKER + inserted + previous
        fresh = inserted.removesuffix(repeated)
        if fresh:
            added[name] = policy.parse_entries(name, fresh)
    watch.repair.verify_tree(watch.arc, base, commit, originals, final)
    return added


def open_translations():
    args = urlencode(
        {
            "query": f"open();path(/{RU});to_branch(trunk)",
            "limit": 100,
            "fields": "review_requests(id,active_diff_set(id)),total_count",
        }
    )
    response = watch.api("/v1/review-requests?" + args)
    rows = response["review_requests"]
    items = {int(row["id"]): int(row["active_diff_set"]["id"]) for row in rows}
    require(len(items) == len(rows) == response["total_count"] < 100, "Неполный список русских PR")
    return items


def check_russian(entries, revision):
    targets = {name.replace(policy.DIRECTORY, RU): blocks for name, blocks in entries.items()}
    rows = open_translations()
    for number, expected in rows.items():
        iteration, base, head = watch.active(number)
        require(iteration == expected, f"Обновился перевод в PR #{number}")
        for name, blocks in targets.items():
            diff = watch.arc("diff", base, head, name)
            added = "\n".join(line[1:] for line in diff.splitlines() if line.startswith("+"))
            counts = policy.version_counts(added)
            for version, _ in blocks:
                require(not counts[version.lstrip("v")], f"{Path(name).stem} {version} уже в PR #{number}")
    # При повторном запуске русский перевод мог уже попасть в trunk.
    watch.arc("fetch", "trunk")
    trunk = watch.revision(watch.arc("rev-parse", "arcadia/trunk").strip())
    require(watch.arc("merge-base", revision, trunk).strip() == revision, "Ревизия не в trunk")
    for name, blocks in targets.items():
        counts = policy.version_counts(watch.arc("show", f"{trunk}:{name}"))
        for version, _ in blocks:
            require(not counts[version.lstrip("v")], f"{Path(name).stem} {version} уже в русском trunk")
    require(rows == open_translations(), "Список русских PR изменился во время проверки")


def check():
    revision = watch.revision(os.environ["TARGET_REVISION"])
    entries = imported_entries(revision, os.environ["SOURCE_PR"])
    require(entries, "Нет новых версий для перевода")
    check_russian(entries, revision)


def write_decision():
    decision = READY
    failed = False
    try:
        check()
    except policy.Review as exc:
        decision = str(exc)
    except Exception as exc:
        # Не передаём в JNS содержимое API, команд или секретов.
        decision = "Не удалось завершить проверку: " + watch.failure(exc)
        failed = True
    print(decision)
    path = Path(os.environ["TASKLET_RESULT_PATH"]) / "decision.txt"
    path.write_text(decision + "\n", encoding="utf-8")
    return 1 if failed else 0


def valid_translation_url(url):
    return re.fullmatch(r"https://a\.yandex-team\.ru/review/[1-9][0-9]*(?:/details)?/?", url) is not None


def message(decision, status, url):
    if decision != READY:
        return "Перевод не запущен. " + (decision or "Не получен результат проверки импорта.")
    if not valid_translation_url(url):
        if status != "SUCCESS":
            return "Neurotranslate завершился с ошибкой. Проверьте отчёт CI."
        return "Neurotranslate не вернул ссылку на PR. Проверьте, остались ли непереведённые версии."
    if status != "SUCCESS":
        return f"Перевод требует проверки. Возможен неполный результат: {url}"
    return f"Проверьте русский перевод и предпросмотр: {url}"


def report():
    number = os.environ["SOURCE_PR"]
    require(number.isdecimal() and int(number) > 0, "Нет номера исходного PR")
    decision = os.environ.get("DECISION", "")
    status = os.environ.get("TRANSLATE_STATUS", "")
    url = os.environ.get("TRANSLATION_PR", "")
    # Сохраняем прежний текст для лога и проверки повторной отправки в JNS.
    result = message(decision, status, url)
    print(result)
    source = f"https://a.yandex-team.ru/review/{number}"
    if decision == READY and status == "SUCCESS" and valid_translation_url(url):
        text = (
            "Проверьте перевод release notes YTsaurus\n"
            f"Перевод и предпросмотр: {url}\n"
            f"Импорт оригинала: {source}"
        )
    else:
        text = f"Релизные заметки YTsaurus, импорт {source}\n{result}"
    text += f"\nХод перевода: {os.environ['FLOW_URL']}"
    item = f"translation-{number}"
    watch.notify_items({}, os.environ["JNS_TOKEN"], [(item, watch.digest(result), text)])


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        sys.exit(write_decision())
    elif sys.argv[1:] == ["report"]:
        report()
    else:
        sys.exit("Expected check or report")
