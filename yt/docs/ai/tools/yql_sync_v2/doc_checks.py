"""Проверки изменённых ссылок, якорей и разметки на подготовленном снимке."""

import posixpath
import re
from urllib.parse import unquote, urlsplit

from .repository import safe_path

# Сравниваем сами адреса, чтобы заметить и замену одной операции на другую.
YQL_STAND = re.compile(
    r"""(?i)(?<![\w.-])(?:https?:)?//yql\.yandex-team\.ru(?::\d+)?(?![\w.-])(?:[/?#][^\s<>"'()]*[^\s<>"'().,;])?"""
)


def prose(text):
    return re.sub(r"(?ms)^\s*(`{3,}|~{3,})[^\n]*\n.*?^\s*\1\s*$", "", text or "")


def links(path, text, internal_only=None):
    content = prose(text)
    if path.endswith(".yaml"):
        import yaml

        try:
            nodes = [(yaml.safe_load(text or ""), False)]
        except yaml.YAMLError as error:
            raise ValueError(f"Ошибка YAML в {path}: {error}") from error
        found, shared = set(), set()
        visited = set()
        while nodes:
            node, internal = nodes.pop()
            if (id(node), internal) in visited:
                continue
            visited.add((id(node), internal))
            if isinstance(node, dict):
                internal = internal or bool(
                    re.fullmatch(r"""\s*audience\s*==\s*(["'])internal\1\s*""", str(node.get("when", "")))
                )
                if isinstance(node.get("href"), str):
                    found.add(node["href"])
                    if not internal:
                        shared.add(node["href"])
                nodes.extend((child, internal) for child in node.values())
            elif isinstance(node, list):
                nodes.extend((child, internal) for child in node)
        if internal_only is not None:
            internal_only.update(found - shared)
        return found
    return set(re.findall(r"!?(?:\[[^\]\n]*\])\(([^\s)]+)(?:\s+[\"'][^\n]*?[\"'])?\)", content))


def anchors(text):
    content = prose(text)
    names = set(re.findall(r"\{#([^\s}]+)\}", content))
    names.update(re.findall(r"""<(?:a|span)\s+(?:name|id)=["']([^"']+)""", content))
    for title in re.findall(r"(?m)^#{1,6}\s+(.+)$", content):
        title = re.sub(r"\s*\{#.*?\}", "", title).strip().lower()
        names.add(re.sub(r"[^\w -]", "", title).replace(" ", "-"))
    return names


def check_links(repo, base, files, overlay=None):
    edits = overlay if overlay is not None else {f["path"]: f["after"] for f in files}
    checked, conditional = [], []
    for f in files:
        p = f["path"]
        if f["after"] is None:
            continue
        internal_before, internal_after = set(), set()
        old = links(p, f["before"], internal_before)
        new = links(p, f["after"], internal_after)
        for url in sorted((new - old) | (new & (internal_before - internal_after))):
            if any(marker in url for marker in ("{{", "{%", "$")):
                conditional.append({"page": p, "url": url})
                continue
            u = urlsplit(url.strip("<>"))
            if u.scheme or u.netloc or u.path.startswith("/"):
                conditional.append({"page": p, "url": url})
                continue
            private_root = "yt/docs/ru/yandex-specific/"
            public_root = "yt/docs/ru/"
            internal = p.startswith(private_root) or url in internal_after
            page = p.replace(private_root, public_root, 1)
            dest = posixpath.normpath(posixpath.join(posixpath.dirname(page), unquote(u.path))) if u.path else page
            safe_path(dest)
            if not dest.startswith("yt/docs/") or dest.startswith(private_root):
                raise ValueError(f"Ссылка за пределы проекта в {p}: {url}")
            # В итоговой внутренней сборке префикса yandex-specific нет.
            candidates = [dest]
            if internal and dest.startswith(public_root):
                candidates.insert(0, private_root + dest[len(public_root) :])
            for dest in candidates:
                if dest in edits:
                    exists = edits[dest] is not None
                else:
                    exists = dest in repo.files(base, posixpath.dirname(dest))
                if exists:
                    break
            else:
                raise ValueError(f"Цель ссылки отсутствует в {p}: {url}")
            if u.fragment and dest.endswith(".md"):
                text = edits[dest] if dest in edits else repo.read(base, dest)
                if unquote(u.fragment) not in anchors(text):
                    raise ValueError(f"Якорь отсутствует в {p}: {url}")
            checked.append({"page": p, "url": url})
    return {"checked_links": checked, "external_or_dynamic": conditional}


def product_wording(text):
    return bool(
        re.search(
            r"(?i)\b(?:долж\w*|требу\w*|огранич\w*|нельзя|только|необходимо|обязател\w*|"
            r"по умолчанию|поддерж\w*|возвращ\w*|доступ\w*|начиная с|можно|значени\w*|"
            r"true|false|null|must|requires?|default|only|cannot|supported|available|returns?|at least)\b",
            text,
        )
    )


def changes_to_review(files):
    """Отдельно проверяем судьбу старых утверждений, даже внутри одного абзаца."""
    from difflib import SequenceMatcher

    result = []
    for f in files:
        before = (f["before"] or "").splitlines()
        after = (f["after"] or "").splitlines()
        for op, i, j, _, _ in SequenceMatcher(None, before, after, autojunk=False).get_opcodes():
            if op not in ("delete", "replace"):
                continue
            for line, old in enumerate(before[i:j], i + 1):
                for part in re.split(r"(?<=[.!?])\s+(?=[А-ЯЁA-Z0-9`])", old.strip()):
                    if not part:
                        continue
                    result.append(
                        dict(
                            id=f"yt-{len(result)+1}",
                            path=f["path"],
                            line=line,
                            before=part,
                            proof_if_changed=product_wording(part),
                        )
                    )
    return result


class ReviewFormatError(ValueError):
    """Исправить нужно ответ проверяющего, а не текст статьи."""


def check_preservation(changes, answer, files, proof):
    by_id = {c["id"]: c for c in changes}
    rows = answer.get("local_review", [])
    if (
        not isinstance(rows, list)
        or len(rows) != len(by_id)
        or not all(isinstance(r, dict) and isinstance(r.get("id"), str) for r in rows)
        or {r["id"] for r in rows} != set(by_id)
    ):
        raise ReviewFormatError("Нет независимой оценки каждого изменённого фрагмента YT")
    invalid = []
    for row in rows:
        evidence = row.get("evidence", [])
        if (
            not isinstance(evidence, list)
            or any(not isinstance(ev, dict) for ev in evidence)
            or (row.get("result") == "obsolete" and not evidence)
        ):
            invalid.append(row["id"])
    if invalid:
        raise ReviewFormatError(
            f"local_review для {', '.join(invalid)}: неверный формат доказательств. "
            'Для obsolete нужны ссылки на прочитанный код в поле "evidence":[{"read_id":"r2","line":42}]. '
            "Текст в reason не заменяет evidence. Если подтверждения нет, отклони правку. "
            "Для дословно сохранённого условия достаточно quote без evidence."
        )
    results = {f["path"]: f["after"] or "" for f in files}
    for r in rows:
        kind = r["result"]
        if not r["reason"].strip() or kind not in ("retained", "editorial", "obsolete"):
            raise ValueError(f"Не объяснена потеря текста YT {r['id']}")
        old = by_id[r["id"]]
        path = r.get("path", old["path"])
        quote = r.get("quote", "")
        if kind == "retained":
            if not isinstance(quote, str) or not quote.strip():
                raise ReviewFormatError(f"{r['id']}: для retained нужна точная цитата в поле quote")
            if quote not in results.get(path, ""):
                raise ValueError(f"Нет указанной цитаты в результате {r['id']}")
        if old.get("proof_if_changed") and kind != "obsolete" and not r.get("evidence"):
            # Маркер списка бывает за пределами цитаты. Само условие сверяем дословно.
            condition = re.sub(r"^[-+*][ \t]+", "", old["before"])
            if not isinstance(quote, str) or condition not in quote or quote not in results.get(path, ""):
                raise ValueError(
                    f"{r['id']}: проверь старое условие YT. Если оно изменилось, нужны evidence из кода и верная оценка его судьбы"
                )
        for ev in r.get("evidence", []):
            proof(ev)


def check_markup(files):
    from collections import Counter
    from .repository import INTERNAL

    for f in files:
        path = f["path"]
        old, new = f["before"] or "", f["after"] or ""
        if Counter(YQL_STAND.findall(new)) - Counter(YQL_STAND.findall(old)):
            raise ValueError(f"В {path} добавлена ссылка на стенд YQL. Приведи пример прямо в статье.")
        if not path.startswith(INTERNAL + "/"):
            addresses = re.compile(r"(?i)\b(?:[\w-]+\.)*yandex-team\.ru\b")
            if Counter(addresses.findall(new)) - Counter(addresses.findall(old)):
                raise ValueError(f"В публичное дерево добавлен внутренний адрес в {path}")
        if path.endswith(".yaml"):
            links(path, new)
            continue

        def duplicates(text):
            ids = re.findall(r"\{#([^\s}]+)\}", prose(text))
            return Counter(ids) - Counter(set(ids))

        if duplicates(new) - duplicates(old):
            raise ValueError(f"Повтор якоря в {path}")
        levels = []
        for clause in re.findall(r"{%\s*(if|elsif|elif|else|endif)\b[^%]*%}", prose(new)):
            if clause == "if":
                levels.append(False)
            elif not levels:
                raise ValueError(f"Условие YFM {clause} без if в {path}")
            elif clause == "endif":
                levels.pop()
            elif levels[-1]:
                raise ValueError(f"Лишняя ветвь после else в {path}")
            elif clause == "else":
                levels[-1] = True
        if levels:
            raise ValueError(f"Незакрытый if в {path}")
