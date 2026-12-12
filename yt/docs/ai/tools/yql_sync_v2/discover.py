"""Подготовить артефакт первого кубика из опубликованной истории Arc."""

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

SOURCE = "yql/docs_yfm/main/ru"
CHECKPOINT = "yt/docs/ru/yql/yql_docs_yfm.base_rev"
HASH = re.compile(r"[0-9a-f]{40}")


def discover(arc, revision, limit, destination, *, target_revision=None, source_pr=None):
    """Читает курсор в revision. Записывает результат в новый каталог целиком."""
    if not HASH.fullmatch(revision) or limit < 1:
        raise ValueError("Нужны полный хеш ревизии и положительный размер пакета")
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
    selected = entries[:limit]
    if source_pr is not None:
        selected = [entry for entry in entries if str(entry.get("attributes", {}).get("pr.id")) == str(source_pr)]
        if len(selected) != 1:
            raise ValueError(f"PR {source_pr} не найден однозначно в новом интервале")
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
            "target_revision": target_revision or revision,
            "contiguous": selected == entries[: len(selected)],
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
        serialized = json.dumps(manifest, ensure_ascii=False, indent=2)
        (batch / "manifest.json").write_text(serialized + "\n", encoding="utf-8")
        batch.rename(destination)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arc-root", required=True, type=Path, help="Доступная для чтения рабочая копия")
    parser.add_argument("--revision", required=True, help="Полный хеш закреплённой ревизии trunk")
    parser.add_argument("--limit", type=int, default=3, help="Максимум исходных изменений в пакете")
    parser.add_argument("--output", required=True, type=Path, help="Новый каталог в существующей папке")
    args = parser.parse_args()

    def arc(*command):
        result = subprocess.run(["arc", *command], cwd=args.arc_root, check=True, stdout=subprocess.PIPE)
        return result.stdout

    try:
        if Path(arc("root").decode().strip()).resolve() != args.arc_root.resolve():
            raise ValueError("--arc-root должен указывать на корень рабочей копии")
        manifest = discover(arc, args.revision, args.limit, args.output)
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
