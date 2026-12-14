"""Группы связанных утверждений. Границу публикации определяет только очередь ревизий."""

import re

from .repository import EN, INTERNAL, TARGET


def article(path):
    for root in (TARGET, EN, INTERNAL):
        if path.startswith(root + "/"):
            return path[len(root) + 1 :]
    return path


def feature_key(claim, hunks):
    """Объединяем по конкретному названию, которое есть в изменённых строках."""
    name = claim.get("feature")
    if not isinstance(name, str) or not re.fullmatch(r"(?:PRAGMA )?[-A-Za-z_][-A-Za-z0-9_.:]{2,95}", name):
        return None
    name = name.removeprefix("PRAGMA ")
    if name.lower() in {"yql", "ytsaurus", "sql", "select", "pragma", "from", "where", "null", "true", "false"}:
        return None
    token = re.compile(r"(?<![\w.])" + re.escape(name) + r"(?!\w)", re.IGNORECASE)
    if any(token.search(line[1:]) for h in hunks for line in h["diff"].splitlines() if line.startswith(("+", "-"))):
        return name.casefold()
    return None


def group_ids(state, extra=()):
    """Связные компоненты по статьям и функциям в порядке вливания."""
    hunks = {h["id"]: h for i in state["batch"]["items"] for h in i["hunks"]}
    owners = {}
    parent = {c["id"]: c["id"] for c in state["claims"]}

    def root(key):
        while parent[key] != key:
            parent[key] = parent[parent[key]]
            key = parent[key]
        return key

    def join(key, tag):
        parent[root(key)] = root(owners.setdefault(tag, key))

    # Служебные файлы разных PR не связывают статьи друг с другом.
    by_commit = {}
    for c in state["claims"]:
        key = c["id"]
        parts = [hunks[k] for k in c["hunks"]]
        for h in parts:
            if h["editable"]:
                by_commit.setdefault(c["commit"], key)
                join(key, ("article", article(h["target"])))
        feature = feature_key(c, parts)
        if feature:
            join(key, ("feature", feature))
    for c in state["claims"]:
        if c["kind"] in ("metadata", "unsupported"):
            key = by_commit.setdefault(c["commit"], c["id"])
            parent[root(c["id"])] = root(key)
    for left, right in extra:
        parent[root(left)] = root(right)
    groups = {}
    for key in parent:
        groups.setdefault(root(key), []).append(key)
    return list(groups.values())


def subset(state, ids):
    keys = set(ids)
    claims = [c for c in state["claims"] if c["id"] in keys]
    parts = {k for c in claims for k in c["hunks"]}
    items = []
    for item in state["batch"]["items"]:
        hunks = [h for h in item["hunks"] if h["id"] in parts]
        if hunks:
            items.append(dict(item, hunks=hunks))
    if "draft" in state:
        # При доработке не передаём редактору предыдущие тексты по другим темам.
        draft = state["draft"]
        groups = [g for g in draft.get("groups", []) if keys.intersection(g["ids"])]
        paths = {path for g in groups for path in g["paths"]}
        state = dict(
            state,
            draft={
                "files": [f for f in draft["files"] if f["path"] in paths],
                "outcomes": [r for r in draft["outcomes"] if r["id"] in keys],
                "pr_title": draft.get("pr_title", ""),
                "pr_summary": draft.get("pr_summary", ""),
            },
        )
    return dict(
        state,
        batch=dict(state["batch"], items=items),
        claims=claims,
        decisions=[d for d in state["decisions"] if d["id"] in keys],
    )


def describe(part, draft):
    items = part["batch"]["items"]
    return dict(
        ids=[c["id"] for c in part["claims"]],
        sources=list(dict.fromkeys(f"PR {i['pr_id']}" if i["pr_id"] else i["commit"][:12] for i in items)),
        articles=sorted({article(h["target"]) for i in items for h in i["hunks"] if h["editable"]}),
        paths=[f["path"] for f in draft["files"]],
        title=draft["pr_title"],
        summary=draft["pr_summary"],
    )


def collisions(groups, drafts):
    """Если редакторы выбрали одну целевую страницу, им нужен общий контекст."""
    owners = {}
    for group, draft in zip(groups, drafts, strict=True):
        key = group["ids"][0]
        paths = {article(p) for p in group["paths"]}
        paths.update(article(r["path"]) for r in draft["outcomes"] if r.get("path"))
        for path in sorted(paths):
            other = owners.setdefault(path, key)
            if other != key:
                yield other, key
