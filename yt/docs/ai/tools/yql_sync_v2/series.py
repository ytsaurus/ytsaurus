"""Одна проверяемая правка на исходный PR. Родительские тексты пока существуют только в памяти."""

from .agent import Calls, digest
from .discover import CHECKPOINT, SOURCE


class Overlay:
    def __init__(self, repo, batch, pages):
        self.repo, self.batch, self.pages = repo, batch, pages

    def __getattr__(self, key):
        return getattr(self.repo, key)

    def optional(self, rev, path):
        if rev == self.batch["target_revision"] and path in self.pages:
            return self.pages[path]
        return self.repo.optional(rev, path)

    def read(self, rev, path):
        if rev == self.batch["target_revision"] and path in self.pages:
            if self.pages[path] is None:
                raise ValueError(f"Файл удалён предыдущим импортом: {path}")
            return self.pages[path]
        return self.repo.read(rev, path)

    def files(self, rev, folder):
        paths = set(self.repo.files(rev, folder))
        if rev == self.batch["target_revision"]:
            for path, text in self.pages.items():
                if path.startswith(folder + "/"):
                    (paths.discard if text is None else paths.add)(path)
        return sorted(paths)


def sources(items):
    groups, seen = [], set()
    for item in items:
        pr = item.get("pr_id")
        if pr and groups and groups[-1][-1].get("pr_id") == pr:
            groups[-1].append(item)
        else:
            if pr and pr in seen:
                raise ValueError(f"Несмежные коммиты PR {pr} нельзя разнести по разным импортам")
            groups.append([item])
            seen.add(pr)
    return groups


def combined(parts):
    """Итоговый diff для отчёта. Проверки и публикация используют только отдельные патчи."""
    files = {}
    for part in parts:
        for f in part["files"]:
            path = f["path"]
            if path in files:
                if files[path]["after"] != f["before"]:
                    raise ValueError(f"Разрыв между черновиками в {path}")
                files[path]["after"] = f["after"]
            else:
                files[path] = {k: f[k] for k in ("path", "before", "after")}
    return sorted((f for f in files.values() if f["before"] != f["after"]), key=lambda f: f["path"] == CHECKPOINT)


def package(drafts):
    files = combined(drafts)
    return dict(
        parts=drafts,
        files=files,
        files_hash=digest(files),
        outcomes=[o for d in drafts for o in d["outcomes"]],
        groups=[g for d in drafts for g in d["groups"]],
    )


def run(stage, repo, state, calls):
    from . import pipeline as flow

    batch = state["batch"]
    groups = sources(batch["items"])
    if stage != "edit":
        saved = state["draft"]["parts"]
        flow.require(len(saved) == len(groups) and package(saved) == state["draft"], "Состав черновиков изменился")
    if stage == "publish":
        flow.require(len(state["verification"]["parts"]) == len(groups), "Проверены не все импорты")

    pages, drafts, reviews, proposals, decisions = {}, [], [], [], {}
    for i, items in enumerate(groups):
        commits = {item["commit"] for item in items}
        claims = [c for c in state["claims"] if c["commit"] in commits]
        ids = {c["id"] for c in claims}
        part = dict(
            batch={**batch, "items": items},
            claims=claims,
            plan=state["plan"],
            decisions=[r for r in state["decisions"] if r["id"] in ids],
        )
        part["batch"].pop("deferred", None)
        source = items[-1]["commit"]
        view = Overlay(repo, batch, pages)
        reader = Calls(calls.work, calls.backend, {**calls.identity, "reviewed_pages": dict(pages)})
        base = digest(pages)
        if stage != "edit":
            part["draft"] = saved[i]
            flow.require(
                saved[i]["source"] == source and saved[i]["files_hash"] == digest(saved[i]["files"]),
                "Изменился исходный PR или его патч",
            )
        if stage == "edit" or (stage == "verify" and saved[i]["base_hash"] != base):
            # Проверяющий мог вернуть предыдущую статью на доработку.
            part.pop("draft", None)
            part["draft"] = flow.edit(view, part, reader)
        if stage == "verify":
            reviews.append(flow.verified_state(view, part, reader))
        draft = part["draft"]
        if stage == "publish":
            flow.require(draft["base_hash"] == base, "Поменялась база проверенного черновика")
            part["verification"] = state["verification"]["parts"][i]
            proposals.append(flow.proposal(view, part, validate_stack=False))
        drafts.append(draft)
        decisions.update({r["id"]: r for r in part["decisions"]})
        if draft["files"]:
            pages.update({f["path"]: f["after"] for f in draft["files"]})
            pages[CHECKPOINT] = f"{source};{SOURCE}\n"
    state["decisions"] = [decisions[r["id"]] for r in state["decisions"]]
    if stage == "edit":
        return package(drafts)
    if stage == "verify":
        state["draft"] = package(drafts)
        return dict(
            parts=reviews,
            questions=[q for r in reviews for q in r["questions"]],
            history=[h for r in reviews for h in r["history"]],
            review=dict(verdict="accept", items=[item for r in reviews for item in r["review"]["items"]]),
        )
    flow.check_stack(repo, batch, proposals)
    status = next(
        s
        for s in ("blocked_parent", "research_only", "needs_review", "ready", "skipped")
        if any(p["status"] == s for p in proposals)
    )
    files = combined(proposals)
    patch = flow.patch_text(files)
    return dict(
        status=status,
        imports=proposals,
        files=files,
        patch=patch,
        patch_sha256=flow.sha(patch),
        questions=[q for p in proposals for q in p["questions"]],
        description="\n\n".join(p["description"] for p in proposals),
        report="\n\n".join(p["report"] for p in proposals),
    )
