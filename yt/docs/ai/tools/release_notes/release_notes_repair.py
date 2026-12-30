"""Исправление точных повторов в выделенной рабочей копии CI."""

import difflib
import json
import os
from pathlib import Path
import re

if __package__:
    from . import release_notes_policy as policy
else:
    import release_notes_policy as policy


ROBOT = "robot-infradocs-exp"


def verify_tree(arc, base, head, originals, expected):
    names = sorted(name for name in originals if expected[name] != originals[name])
    policy.require(names, "После удаления дублей в PR не останется изменений")
    changed = arc("diff", "--name-status", base, head).splitlines()
    policy.require(
        sorted(line.split() for line in changed) == [["M", name] for name in names], "Состав импорта изменился"
    )
    patches = policy.split_diff(arc("diff", "--git", base, head), names)
    for name in names:
        policy.require(
            patches[name].startswith(f"diff --git a/{name} b/{name}\n--- a/{name}\n+++ b/{name}\n@@ ")
            and arc("show", f"{base}:{name}") == originals[name]
            and arc("show", f"{head}:{name}") == expected[name],
            f"Непроверенные изменения в {name}",
        )


def prepare(arc, iteration, originals, entries, repeated):
    _, base, merge = iteration
    imported = {name: arc("show", f"{merge}:{name}") for name in originals}
    fixed = {}
    for name, old in originals.items():
        correct = policy.exact_correction(imported[name], old, entries[name], repeated[name])
        if correct is not None:
            fixed[name] = correct
    verify_tree(arc, base, merge, originals, imported)
    return imported, fixed


def patch_text(imported, fixed):
    return "".join(
        line
        for name in sorted(fixed)
        for line in difflib.unified_diff(
            imported[name].splitlines(True), fixed[name].splitlines(True), "a/" + name, "b/" + name
        )
    )


class WaitingForAccess(policy.Review):
    pass


def target(api, number):
    pr = api(
        f"/v2/pull-requests/{number}?fields=id,status,author(name),auto_merge,vcs(from_branch,to_branch),shared_type,shared_users(name)"
    )
    branch = pr["vcs"]["from_branch"]
    policy.require(
        pr["id"] == number
        and pr["status"] == "open"
        and pr["author"]["name"] == "robot-piglet"
        and pr["vcs"]["to_branch"] == "trunk"
        and pr["auto_merge"] == "disabled"
        and re.fullmatch(r"users/robot-piglet/submit-[0-9a-f]{8}(?:-[0-9a-f]{8}){3}", branch),
        "Проверьте ветку, автора или автослияние импорта",
    )
    policy.require(pr["shared_type"] in ("for_some", "for_owner"), "Нужен персональный доступ робота к PR")
    if pr["shared_type"] == "for_owner" or not any(user["name"] == ROBOT for user in pr["shared_users"]):
        raise WaitingForAccess(
            f"Добавьте {ROBOT} к участникам с правом записи в этот PR, сохранив остальных. "
            "Проверяю доступ каждые 15 минут. Готовая правка в report.json"
        )
    return branch


def destination(api, number, iteration):
    branch = target(api, number)
    active = api(f"/v1/pull-requests/{number}/active-diff?fields=commit_ids(base,merge,head),id")
    ids = active["commit_ids"]
    policy.require(
        (int(active["id"]), ids["base"], ids["merge"]) == iteration and re.fullmatch("[a-f0-9]{40}", ids["head"]),
        "Сменилась итерация импорта",
    )
    return branch, ids["head"]


def has_new_duplicate(arc, iteration):
    """Проверить вставки по данным Arc перед запросами к GitHub."""
    _, base, merge = iteration
    changes = [line.split() for line in arc("diff", "--name-status", base, merge).splitlines()]
    if not changes or any(len(row) != 2 or row[0] != "M" or row[1] not in policy.FILES for row in changes):
        return False
    duplicate = remaining = False
    for _, name in changes:
        before = arc("show", f"{base}:{name}")
        after = arc("show", f"{merge}:{name}")
        if before.count(policy.MARKER) != 1 or after.count(policy.MARKER) != 1:
            return False
        prefix, previous = before.split(policy.MARKER)
        header, updated = after.split(policy.MARKER)
        if prefix != header or not previous or not updated.endswith(previous) or len(updated) <= len(previous):
            return False
        added = updated[: -len(previous)]
        try:
            entries = policy.parse_entries(name, added)
            if not entries:
                return False
            _, repeated = policy.separate_existing(before, entries)
        except policy.Review:
            return False
        duplicate |= bool(repeated)
        remaining |= added != repeated
    return duplicate and remaining


def publish(arc, api, number, iteration, originals, imported, fixed, recheck, trunk):
    """Только отдельный коммит поверх проверенной ветки. Без создания PR и force push."""
    _, base, merge = iteration
    policy.require(fixed and fixed.keys() <= originals.keys() <= policy.FILES.keys(), "Посторонние пути")
    policy.require(
        any(text != originals[name] for name, text in (imported | fixed).items()), "Весь импорт уже есть в trunk"
    )
    branch, head = destination(api, number, iteration)
    policy.require(json.loads(arc("user-info", "--json"))["effective_login"] == ROBOT, "Неизвестный пользователь Arc")
    if trunk != base:
        policy.require(
            arc("merge-base", base, trunk).strip() == base
            and not arc("diff", "--name-status", base, trunk, *sorted(originals)).strip(),
            "База импорта или файлы релизов в trunk изменились",
        )
    # Весь diff проверяем относительно базы импорта до переключения ветки.
    verify_tree(arc, base, merge, originals, imported)
    policy.require(not arc("diff", "--name-status", head, merge).strip(), "Ветка отличается от проверенного импорта")
    policy.require(
        json.loads(arc("info", "--json"))["hash"] == trunk and not arc("status", "--short").strip(),
        "Изменена рабочая копия",
    )
    arc("checkout", "--no-track", "-b", f"release-notes-{number}-{iteration[0]}", head)
    policy.require(json.loads(arc("info", "--json"))["hash"] == head, "Не совпадает ревизия ветки")
    for name, content in fixed.items():
        path = Path(os.environ["ARCADIA_PATH"]) / name
        policy.require(
            not path.is_symlink() and path.read_bytes() == imported[name].encode(), "Содержимое файла изменилось"
        )
        path.write_bytes(content.encode())
    arc("add", *sorted(fixed))
    policy.require(
        sorted(arc("diff", "--cached", "--name-only").splitlines()) == sorted(fixed), "Посторонние файлы в коммите"
    )
    arc("commit", "-m", "Убрать точные повторы версий из импорта релизных заметок")
    commit = json.loads(arc("info", "--json"))["hash"]
    verify_tree(arc, base, commit, originals, imported | fixed)
    policy.require(arc("merge-base", head, commit).strip() == head, "Неверная база коммита")
    recheck()
    policy.require(destination(api, number, iteration) == (branch, head), "Ветка изменилась")
    arc("push", "--publish", "-u", branch)
    return commit
