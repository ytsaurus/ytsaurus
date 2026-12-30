"""Подготовить артефакт первого кубика из опубликованной истории Arc."""

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

SOURCE = "yql/docs_yfm/main/ru"
CHECKPOINT = "yt/docs/ru/yql/yql_docs_yfm.base_rev"
HASH = re.compile(r"[0-9a-f]{40}")
MOSCOW = timezone(timedelta(hours=3))


def moscow_day(timestamp):
    stamp = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=MOSCOW)
    return stamp.astimezone(MOSCOW).date()


def select_period(entries, date_from="", date_to="", *, today=None):
    """Московские календарные даты включительно. Порядок всегда задаёт ревизия."""
    today = today or datetime.now(MOSCOW).date()
    automatic = not (date_from or date_to)
    if automatic:
        start = end = today - timedelta(days=1)
    else:
        try:
            start = date.fromisoformat(date_from or date_to)
            end = date.fromisoformat(date_to or date_from)
            if (date_from and date_from != start.isoformat()) or (date_to and date_to != end.isoformat()):
                raise ValueError
        except ValueError:
            raise ValueError("Для date_from и date_to нужны даты в формате ГГГГ-ММ-ДД") from None
        if start > end or end > today:
            raise ValueError("Начало периода не может быть позже конца, а конец — позже сегодняшней даты")

    selected = []
    older = 0
    for entry in entries:
        day = moscow_day(entry["date"])
        if day < start:
            older += 1
        if day <= end and (automatic or day >= start):
            selected.append(entry)
    return selected, dict(
        date_from=start.isoformat(), date_to=end.isoformat(), automatic=automatic, earlier_changes=older
    )


def complete_prefix(items, queue):
    """Курсор не должен разделять коммиты одного исходного PR."""
    end = len(items)
    if len(queue) < end or any(
        row["commit"] != original["commit"] or str(row.get("pr_id")) != str(original.get("pr_id"))
        for row, original in zip(items, queue)
    ):
        return False
    selected = {str(row["pr_id"]) for row in items if row.get("pr_id")}
    return not any(str(row.get("pr_id")) in selected for row in queue[end:])


def discover(arc, revision, limit, destination, *, target_revision=None, source_pr=None, date_from="", date_to=""):
    """Читает курсор в revision. Записывает результат в новый каталог целиком."""
    if not HASH.fullmatch(revision) or (limit is not None and limit < 1):
        raise ValueError("Нужны полный хеш ревизии и положительный размер пакета")
    if (date_from or date_to) and (limit is not None or source_pr is not None):
        raise ValueError("Период несовместим с source_pr и диагностическим лимитом")
    if destination.exists():
        raise FileExistsError(f"Каталог результата уже существует: {destination}")

    marker = arc("show", f"{target_revision or revision}:{CHECKPOINT}").decode().strip()
    base, _, source = marker.partition(";")
    if not HASH.fullmatch(base) or source != SOURCE:
        raise ValueError(f"Неизвестный формат или источник в {CHECKPOINT}: {marker!r}")
    if arc("merge-base", "--leftmost", revision, base).decode().strip() != base:
        raise ValueError(f"Курсор {base} вне основной истории ревизии {revision}")

    history = arc("log", "--first-parent", "--json-lines", f"{base}..{revision}", SOURCE)
    entries = [json.loads(line) for line in history.splitlines()]
    entries.sort(key=lambda entry: int(entry["revision"]))
    period = None
    if source_pr is not None:
        selected = [entry for entry in entries if str(entry.get("attributes", {}).get("pr.id")) == str(source_pr)]
        if not selected:
            raise ValueError(f"PR {source_pr} не найден в новом интервале")
    elif limit is not None:
        selected = entries[:limit]
    else:
        selected, period = select_period(entries, date_from, date_to)
    items = []
    with tempfile.TemporaryDirectory(dir=destination.parent) as temp:
        batch = Path(temp) / "batch"
        patches = batch / "patches"
        patches.mkdir(parents=True)
        for entry in selected:
            commit = entry["commit"]
            parent = entry["parents"][0]
            if not HASH.fullmatch(commit) or not HASH.fullmatch(parent):
                raise ValueError("В истории Arc отсутствует полный хеш коммита или его родителя")
            patch = arc("diff", "--no-color", "--binary", parent, commit, "--", SOURCE)
            if not patch:
                raise ValueError(f"В истории есть изменение {commit}, но его diff пуст")
            path = patches / f"{commit}.patch"
            path.write_bytes(patch)
            items.append(
                {
                    "commit": commit,
                    "first_parent": parent,
                    "revision": int(entry["revision"]),
                    "pr_id": entry.get("attributes", {}).get("pr.id"),
                    "landed_at": entry["date"],
                    "title": entry["message"].partition("\n")[0],
                    "patch_path": path.relative_to(batch).as_posix(),
                    "patch_sha256": hashlib.sha256(patch).hexdigest(),
                }
            )

        manifest = {
            "schema_version": 1,
            "source_path": SOURCE,
            "snapshot": revision,
            "period": period,
            "target_revision": target_revision or revision,
            "merged_checkpoint": base,
            "open_import_prs_checked": False,
            "source_queue": [
                {
                    "commit": entry["commit"],
                    "pr_id": entry.get("attributes", {}).get("pr.id"),
                    "landed_at": entry["date"],
                    "title": entry["message"].partition("\n")[0],
                }
                for entry in entries
            ],
            "total_source_changes": len(entries),
            "remaining_source_changes": len(entries) - len(items),
            "items": items,
        }
        manifest["contiguous"] = complete_prefix(items, manifest["source_queue"])
        serialized = json.dumps(manifest, ensure_ascii=False, indent=2)
        (batch / "manifest.json").write_text(serialized + "\n", encoding="utf-8")
        batch.rename(destination)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arc-root", required=True, type=Path, help="Доступная для чтения рабочая копия")
    parser.add_argument("--revision", required=True, help="Полный хеш закреплённой ревизии trunk")
    parser.add_argument("--date-from", default="", help="Первый день по Москве, ГГГГ-ММ-ДД")
    parser.add_argument("--date-to", default="", help="Последний день включительно")
    parser.add_argument("--limit", type=int, help="Только для диагностики первых N изменений очереди")
    parser.add_argument("--output", required=True, type=Path, help="Новый каталог в существующей папке")
    args = parser.parse_args()

    def arc(*command):
        result = subprocess.run(["arc", *command], cwd=args.arc_root, check=True, stdout=subprocess.PIPE)
        return result.stdout

    try:
        if Path(arc("root").decode().strip()).resolve() != args.arc_root.resolve():
            raise ValueError("--arc-root должен указывать на корень рабочей копии")
        manifest = discover(arc, args.revision, args.limit, args.output, date_from=args.date_from, date_to=args.date_to)
    except (OSError, ValueError, KeyError, IndexError, subprocess.CalledProcessError) as error:
        print(f"Ошибка подготовки пакета: {error}", file=sys.stderr)
        return 1
    print(
        f"В интервале изменений: {manifest['total_source_changes']}. "
        f"В пакете: {len(manifest['items'])}. Результат: {args.output / 'manifest.json'}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
