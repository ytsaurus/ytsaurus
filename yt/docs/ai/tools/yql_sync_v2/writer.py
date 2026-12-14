"""Чистовая редактура. У агента есть доступ только к точечным заменам в новой прозе."""

import difflib
import re

from .agent import Calls, WRITER_DIR, digest
from .repository import EN, TARGET

REFERENCES = ("SKILL.md", "references/style-guide.md", "references/content-design.md", "references/verification.md")
PROTECTED = re.compile(
    r"`+[^`\n]+`+|\{[%#].*?[}%]\}?|\{\{.*?\}\}|!?\[[^]\n]*\]\([^)\n]*\)|"
    r"<[^>\n]+>|https?://\S+|\d+(?:[.,]\d+)*|(?m:^[ \t]*(?:#{1,6}\s|#\||\|#|\|\|))"
)
FENCE = re.compile(r"^\s*(`{3,}|~{3,})")


def passages(file):
    """Адресуем изменённые строки относительно черновика, без кода и frontmatter."""
    if not file["path"].endswith(".md") or not file["after"]:
        return []
    old = (file["before"] or "").splitlines(keepends=True)
    lines = file["after"].splitlines(keepends=True)
    changed = set()
    for op, _, _, start, end in difflib.SequenceMatcher(None, old, lines, autojunk=False).get_opcodes():
        if op in ("insert", "replace"):
            changed.update(range(start, end))
    result = []
    fence = None
    front = lines[0].strip() == "---"
    for i, line in enumerate(lines):
        if front:
            if i and line.strip() in ("---", "..."):
                front = False
            continue
        match = FENCE.match(line)
        if fence:
            if match and match[1].startswith(fence) and not line[match.end() :].strip():
                fence = None
            continue
        if match:
            fence = match[1]
            continue
        if i not in changed or not PROTECTED.sub("", line).strip():
            continue
        if result and result[-1]["end"] == i:
            result[-1]["text"] += line
            result[-1]["end"] += 1
        else:
            result.append(dict(id=f"p{len(result)+1}", first=i + 1, end=i + 1, text=line))
    return result


def apply_prose(file, parts, answer):
    """Не доверяем модели выбор страниц, строк, ID и сохранность разметки."""
    if not isinstance(answer.get("summary"), str) or not answer["summary"].strip() or len(answer["summary"]) > 300:
        raise ValueError("Кратко опиши результат редактуры, до 300 знаков")
    if not isinstance(answer["replacements"], list):
        raise ValueError("Нужен список replacements")
    by_id = {p["id"]: p for p in parts}
    lines = file["after"].splitlines(keepends=True)
    edits = []
    for row in answer["replacements"]:
        part = by_id[row["id"]]
        old, new = row["before"], row["after"]
        if not (isinstance(old, str) and old.strip() and isinstance(new, str) and new.strip() and old != new):
            raise ValueError("Нужны непустые отличающиеся цитата и замена")
        if part["text"].count(old) != 1:
            raise ValueError("Цитата должна встречаться ровно один раз в выбранном фрагменте")
        if old.startswith("\n") != new.startswith("\n") or old.endswith("\n") != new.endswith("\n"):
            raise ValueError("Сохрани границы фрагмента")
        offset = sum(map(len, lines[: part["first"] - 1])) + part["text"].index(old)
        edits.append((offset, offset + len(old), new))
    text = file["after"]
    boundary = len(text)
    for start, stop, new in sorted(edits, reverse=True):
        if stop > boundary:
            raise ValueError("Замены пересекаются")
        text = text[:start] + new + text[stop:]
        boundary = start
    if (
        PROTECTED.findall(text) != PROTECTED.findall(file["after"])
        or any(FENCE.match(line) for _, _, new in edits for line in new.splitlines())
        or text == file["before"]
    ):
        raise ValueError("Сохрани код, числа, ссылки, разметку и смысл правки")
    return text


def evidence_for(state, path):
    if state["batch"].get("repair"):
        return [r for r in state["decisions"] if r["path"] == path or EN + r["path"][len(TARGET) :] == path]
    ids = {r["id"] for r in state["draft"]["outcomes"] if path in (r.get("paths") or [r.get("path")])}
    return [
        {"claim": c["claim"], "public": d["public"], "internal": d["internal"]}
        for c, d in zip(state["claims"], state["decisions"], strict=True)
        if c["id"] in ids
    ]


def polish(repo, state, calls, rule_paths):
    draft = state["draft"]
    files = [dict(f) for f in draft["files"]]
    result = {"pages": [], "input_hash": digest(files)}
    snap = state["batch"]["snapshot"]
    materials = None
    overlay = {f["path"]: f["after"] for f in files}
    for file in files:
        parts = passages(file)
        if not parts:
            continue
        if materials is None:
            skill = {p: repo.read(snap, WRITER_DIR + "/" + p) for p in REFERENCES}
            materials = {"skill": skill, "rules": {p: repo.read(snap, p) for p in rule_paths}}
            result.update(skill=WRITER_DIR, revision=snap, skill_hash=digest(skill))
        path = file["path"]
        page = file["after"]
        payload = dict(
            materials,
            path=path,
            passages=parts,
            facts=evidence_for(state, path),
            page=page if len(page) <= 16000 else "Дочитай контекст через read по first и end.",
        )
        reader = Calls(calls.work, calls.backend, dict(calls.identity, reviewed_pages=overlay))

        def validate(answer):
            revised = apply_prose(file, parts, answer)
            for row in draft.get("outcomes", []):
                if row["action"] != "already":
                    continue
                ru = row["path"]
                if path == ru and row["quote"] not in revised:
                    raise ValueError("Не меняй цитату, подтверждающую решение already")
                if path == EN + ru[len(TARGET) :] and row.get("en_quote") and row["en_quote"] not in revised:
                    raise ValueError("Сохрани английскую цитату для решения already")

        answer = reader.ask("writer", path, payload, validate)
        file["after"] = overlay[path] = apply_prose(file, parts, answer)
        result["pages"].append(
            dict(
                path=path,
                summary=answer["summary"],
                changes=len(answer["replacements"]),
                before_hash=digest(page),
                after_hash=digest(file["after"]),
            )
        )
    result["files_hash"] = digest(files)
    return dict(draft, files=files), result
