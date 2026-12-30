"""Чтение неизменяемых снимков Arc и проверка цепочки открытых импортов."""

import json
import re
import subprocess
from pathlib import Path, PurePosixPath

from .discover import HASH, SOURCE, CHECKPOINT

TARGET = "yt/docs/ru/yql"
EN = "yt/docs/en/yql"
INTERNAL = "yt/docs/ru/yandex-specific/yql"
ROOTS = (TARGET, EN, INTERNAL)
LEGACY_MARKER = "YQL_DOCS_YFM_TO_YT-"
IMPORT_BRANCH = "yql-docs-sync-v2-"
REMOTE_IMPORT_BRANCH = "users/robot-infradocs-exp/" + IMPORT_BRANCH
# Один черновик может иметь статус draft в arc pr list --status open и open в arc pr status.
ACTIVE_PR_STATUSES = ("open", "draft")


def is_import(record):
    branch = record.get("from_branch", "")
    if branch.startswith(REMOTE_IMPORT_BRANCH):
        source = branch[len(REMOTE_IMPORT_BRANCH) :]
        if not HASH.fullmatch(source) or metadata(record["description"], "YQL_DOC_SYNC_SOURCE_REVISION") != source:
            raise ValueError("Ветка импортного PR не соответствует ревизии YQL")
        return True
    return record.get("summary", "").startswith(LEGACY_MARKER)


def safe_path(value):
    if not isinstance(value, str) or not value or value.startswith(("/", "-")):
        raise ValueError(f"Недопустимый путь {value!r}")
    if any(part in ("", ".", "..") for part in value.split("/")) or any(c in value for c in "\\\n\r\t\0:"):
        raise ValueError(f"Недопустимый путь {value!r}")
    return value


def editable(path):
    safe_path(path)
    name = PurePosixPath(path).name
    return any(path.startswith(root + "/") for root in ROOTS) and (
        name.endswith(".md") or (name.startswith("toc") and name.endswith(".yaml"))
    )


def metadata(text, key):
    lines = [line for line in text.splitlines() if line.startswith(key + ":")]
    if len(lines) > 1:
        raise ValueError(f"Повтор поля {key}")
    return lines[0].partition(":")[2].strip() if lines else None


class Repository:
    def __init__(self, path):
        self.path = Path(path).resolve()
        if Path(self.arc("root").decode().strip()).resolve() != self.path:
            raise ValueError("Нужен точный корень Arc")

    def arc(self, *args):
        return subprocess.run(["arc", *args], cwd=self.path, capture_output=True, check=True, timeout=180).stdout

    def files(self, revision, path):
        return self.arc("ls-tree", "--name-only", revision, safe_path(path)).decode().splitlines()

    def search(self, path, text):
        """Индекс даёт пути для навигации. Все цитаты отдельно читаются из снимка."""
        if not isinstance(text, str) or not 2 <= len(text) <= 150 or any(c in text for c in "\n\r\x00"):
            raise ValueError("Для поиска нужен короткий литерал")
        roots = path if isinstance(path, tuple) else (path.rstrip("/") + "/",)
        pattern = "^(" + "|".join(re.escape(root) for root in roots) + ")"
        if isinstance(path, tuple):
            pattern += r".*\.(cpp|h|hpp|sql|yql|proto|go|rs|py)$"
        cmd = [
            str(self.path / "ya"),
            "tool",
            "cs",
            "-F",
            "-l",
            "-m",
            "20",
            "-f",
            pattern,
            "--",
            text,
        ]
        raw = subprocess.run(cmd, cwd=self.path, capture_output=True, check=True, timeout=60).stdout.decode()
        return [p for p in raw.splitlines() if p.startswith(roots)][:20]

    def read(self, revision, path):
        return self.arc("show", f"{revision}:{safe_path(path)}").decode()

    def optional(self, revision, path):
        # Отличаем отсутствие файла от отказа Arc или ошибки сети.
        if path not in self.files(revision, str(PurePosixPath(path).parent)):
            return None
        return self.read(revision, path)

    def ancestor(self, old, new):
        return self.arc("merge-base", "--leftmost", new, old).decode().strip() == old

    def cursor(self, revision):
        base, _, source = self.read(revision, CHECKPOINT).strip().partition(";")
        if not HASH.fullmatch(base) or source != SOURCE:
            raise ValueError("Некорректный курсор импорта")
        return base

    def imports(self, status="open"):
        raw = self.arc(
            "pr", "list", "--author", "robot-infradocs-exp", "--status", status, "--limit", "1000", "--json", TARGET
        )
        records = [json.loads(line) for line in raw.splitlines() if line.strip()]
        if len(records) >= 1000:
            raise ValueError("Список PR обрезан, однозначно определить родителя нельзя")
        return [r for r in records if is_import(r)]

    def stack_conflicts(self, snapshot, head):
        """Смотрим итоговую разницу стека, чтобы исправления верхнего PR учитывались."""
        raw = self.arc("diff", "--no-color", "--base", snapshot, head, "--", *ROOTS)
        paths = set()
        current = None
        for line in raw.decode(errors="replace").splitlines():
            if line.startswith("+++ "):
                current = line[4:].split("\t", 1)[0]
            elif current and re.match(r"^\+(?:<{7}|>{7}|={7})(?: |$)", line):
                paths.add(current)
        return sorted(paths)

    def historical_import(self, snapshot, pr_id, expected_head):
        record = json.loads(self.arc("pr", "status", "--json", str(pr_id)))
        if (
            record.get("id") != pr_id
            or record.get("author") != "robot-infradocs-exp"
            or not is_import(record)
            or record.get("to_branch") != "trunk"
            or not HASH.fullmatch(expected_head)
            or record.get("from_id") != expected_head
        ):
            raise ValueError("Неверная версия или владелец импортного PR для воспроизведения")
        base = metadata(record["description"], "YQL_DOC_SYNC_VALIDATION_BASE")
        end = metadata(record["description"], "YQL_DOC_SYNC_SOURCE_REVISION")
        if (
            not base
            or not HASH.fullmatch(base)
            or self.cursor(expected_head) != end
            or not self.ancestor(base, expected_head)
        ):
            raise ValueError("Некорректная база исторического импорта")
        start = self.cursor(base)
        if not self.ancestor(start, end) or not self.ancestor(end, snapshot):
            raise ValueError("Исторический импорт вне выбранного интервала")
        return dict(id=pr_id, base=base, head=expected_head, start=start, end=end)

    def stack(self, snapshot):
        """Сверяет головы, курсоры и связи. Слияние нижнего PR допускает squash."""
        records = self.imports()
        merged = self.cursor(snapshot)
        nodes = {}
        for record in records:
            head = record["from_id"]
            if not HASH.fullmatch(head):
                raise ValueError(f"Некорректная голова PR {record['id']}")
            text = record.get("description", "")
            base = metadata(text, "YQL_DOC_SYNC_VALIDATION_BASE")
            end = metadata(text, "YQL_DOC_SYNC_SOURCE_REVISION")
            parent = metadata(text, "YQL_DOC_SYNC_PARENT_ID")
            parent_head = metadata(text, "YQL_DOC_SYNC_PARENT_HEAD")
            if not base or not HASH.fullmatch(base) or self.cursor(head) != end:
                raise ValueError(f"Непроверенные границы импорта PR {record['id']}")
            if bool(parent) != bool(parent_head) or (parent_head and parent_head != base):
                raise ValueError("Повреждены сведения о родителе импортного PR")
            if not self.ancestor(base, head):
                raise ValueError("Ветка импортного PR потеряла базу")
            node = dict(
                id=int(record["id"]),
                base=base,
                head=head,
                start=self.cursor(base),
                end=end,
                parent_id=int(parent) if parent else None,
                parent_head=parent_head,
            )
            threads_hash = metadata(text, "YQL_DOC_SYNC_THREADS_HASH")
            if threads_hash:
                node["threads_hash"] = threads_hash
            if node["id"] in nodes or not self.ancestor(node["start"], end) or not self.ancestor(end, snapshot):
                raise ValueError("Некорректный диапазон открытого импорта")
            nodes[node["id"]] = node
        result = []
        cursor = merged
        while nodes:
            following = [node for node in nodes.values() if node["start"] == cursor]
            if len(following) != 1:
                raise ValueError("Открытые импорты не образуют непрерывную цепочку")
            node = following[0]
            if result:
                if (node["parent_id"], node["parent_head"]) != (result[-1]["id"], result[-1]["head"]):
                    raise ValueError("Голова родительского PR изменилась")
            elif node["parent_id"] is not None:
                # После squash должна совпасть опубликованная граница. Закрытый
                # без вливания PR не является доказательством приёмки родителя.
                info = json.loads(self.arc("pr", "status", "--json", str(node["parent_id"])))
                if info.get("status") != "merged" or info.get("from_id") != node["parent_head"]:
                    raise ValueError("Нижний родитель не подтверждён как влитый")
            result.append(node)
            del nodes[node["id"]]
            cursor = node["end"]
        return merged, result
