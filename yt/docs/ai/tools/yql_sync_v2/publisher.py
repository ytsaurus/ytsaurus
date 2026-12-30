"""Создание одного импортного PR из чистой одноразовой копии робота."""

import http.client
import json
import re
import tempfile
from pathlib import Path

from . import discussion, queue_state, sandbox_state, series
from .agent import digest
from .labels import import_fields
from .discover import CHECKPOINT, HASH
from .conflicts import exact_repair, reviewed_paths
from .discussion import ROBOT, request
from .repository import ACTIVE_PR_STATUSES, IMPORT_BRANCH, REMOTE_IMPORT_BRANCH, editable, is_import, metadata

IMPORT_EDITOR = "ogorbacheva"


def share_import(pr, source):
    """Выдать доступ только к проверенному открытому импорту робота, сохранив остальных редакторов."""
    path = f"/v2/pull-requests/{int(pr)}"

    def access():
        data = request(
            path + "?fields=id,status,author(name),vcs(from_branch,to_branch),shared_type,shared_users(name)"
        )
        if (
            data["id"] != int(pr)
            or data["status"] not in ACTIVE_PR_STATUSES
            or data["author"]["name"] != ROBOT
            or data["vcs"]["to_branch"] != "trunk"
            or not HASH.fullmatch(source)
            or data["vcs"]["from_branch"] != REMOTE_IMPORT_BRANCH + source
        ):
            raise ValueError("Не подтверждён открытый импортный PR робота")
        mode = data["shared_type"]
        if mode == "for_all":
            return None
        users = {u["name"] for u in data["shared_users"]}
        if mode not in ("for_owner", "for_some") or bool(users) != (mode == "for_some") or not all(users):
            raise ValueError("Не удалось определить текущих редакторов PR")
        return users

    try:
        users = access()
        if users is None or IMPORT_EDITOR in users:
            return {"pr": pr, "status": "existing"}
        # PUT заменяет список целиком. Не перезаписываем изменения между чтениями.
        if access() != users:
            raise ValueError("Список редакторов изменился во время проверки")
        wanted = users | {IMPORT_EDITOR}
        request(path + "/shared", {"shared_type": "for_some", "users": sorted(wanted)}, method="PUT")
        confirmed = access()
        if confirmed is not None and not wanted <= confirmed:
            raise ValueError("Arcanum не подтвердил доступ к PR")
        return {"pr": pr, "status": "granted"}
    except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError) as error:
        return {"pr": pr, "status": "warning", "reason": str(error)[:300]}


def proof_files(evidence):
    return {path for ev in evidence for path in (ev["path"], ev.get("included_by")) if path}


def stage_files(repo, files, expected=None):
    selected = {f["path"] for f in files}
    for f in files:
        p = repo.path / f["path"]
        if p.resolve() != p or (p.read_bytes().decode() if p.exists() else None) != f["before"]:
            raise ValueError(f"Содержимое или тип файла изменились: {p}")
        if f["after"] is None:
            repo.arc("rm", f["path"])
        else:
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(f["after"].encode())
            repo.arc("add", f["path"])
    if set(repo.arc("diff", "--cached", "--name-only").decode().splitlines()) != (
        selected if expected is None else expected
    ):
        raise ValueError("Состав коммита расходится с проверенным патчем")


def publish_pr(repo, batch, prepared, decisions):
    if (
        prepared["status"] not in ("ready", "needs_review")
        or not batch["contiguous"]
        or not batch["open_import_prs_checked"]
    ):
        raise ValueError("Для публикации нужен проверенный непрерывный интервал")
    title = prepared["title"]
    patch_hash = prepared["patch_sha256"]
    source = batch["items"][-1]["commit"]
    branch = IMPORT_BRANCH + source
    if not any(f["path"] != CHECKPOINT for f in prepared["files"]):
        raise ValueError("Для черновика нужна проверенная правка документации")
    if bool(prepared["questions"]) != (prepared["status"] == "needs_review"):
        raise ValueError("Статус черновика не соответствует списку вопросов")
    threads = discussion.manifest(prepared["questions"], batch["stack"])
    threads_hash = digest(threads) if threads else None

    def existing():
        records = [
            r for r in repo.imports("all") if metadata(r["description"], "YQL_DOC_SYNC_SOURCE_REVISION") == source
        ]
        if not records:
            return None
        if len(records) != 1 or metadata(records[0]["description"], "YQL_DOC_SYNC_PATCH") != patch_hash:
            raise ValueError("Обнаружен конкурирующий результат публикации")
        if records[0]["status"] in ("discarded", "closed"):
            raise ValueError("Импортный PR был закрыт, требуется решение человека")
        record = records[0]
        if record["status"] not in ACTIVE_PR_STATUSES:
            raise ValueError(f"Импорт {record['url']} нельзя продолжить со статусом {record['status']}")
        if metadata(record["description"], "YQL_DOC_SYNC_THREADS_HASH") != threads_hash:
            raise ValueError(f"Изменился состав вопросов импорта {record['url']}")
        if metadata(record["description"], "YQL_DOC_SYNC_VALIDATION_BASE") != batch["target_revision"]:
            raise ValueError(f"Изменилась базовая ревизия импорта {record['url']}")
        return {"status": "existing", "url": record["url"], "head": record["from_id"]}

    def fresh():
        repo.arc("fetch", "trunk")
        trunk = repo.arc("rev-parse", "arcadia/trunk").decode().strip()
        if repo.stack(trunk) != (batch["merged_checkpoint"], batch["stack"]):
            raise ValueError("Курсор или родитель изменились перед публикацией")
        # Даже при неизменном курсоре локальная правка YT или новый upstream коммит продукта
        # способны сделать старую проверку неприменимой.
        for f in prepared["files"]:
            p = f["path"]
            if repo.optional(trunk, p) != repo.optional(batch["snapshot"], p):
                raise ValueError(f"В trunk изменился целевой файл {p}")
        proof_paths = proof_files(e for row in decisions for a in ("public", "internal") for e in row[a]["evidence"])
        proof_paths.update(proof_files(prepared.get("review_evidence", [])))
        for p in proof_paths:
            if repo.read(trunk, p) != repo.read(batch["snapshot"], p):
                raise ValueError(f"Изменилась доказательная база {p}")

    duplicate = existing()
    if duplicate:
        return duplicate
    fresh()
    base = batch["target_revision"]
    if repo.arc("status", "--short").strip():
        raise ValueError("Копия издателя должна быть чистой")
    files = prepared["files"]
    selected = {f["path"] for f in files}
    if CHECKPOINT not in selected or any(p != CHECKPOINT and not editable(p) for p in selected):
        raise ValueError("Пути публикации вышли за область импорта")
    repo.arc("checkout", base)
    if repo.arc("rev-parse", "HEAD").decode().strip() != base:
        raise ValueError("Не удалось закрепить базу издателя")
    repo.arc("checkout", "-b", branch)
    stage_files(repo, files)
    with tempfile.TemporaryDirectory() as tmp:
        message = Path(tmp) / "pr.md"
        fields = "\n".join([f"YQL_DOC_SYNC_PATCH: {patch_hash}", *prepared["metadata"]])
        if threads:
            fields += f"\nYQL_DOC_SYNC_THREADS_HASH: {threads_hash}"
        message.write_text(f"{title}\n\n{prepared['description']}\n\n<!--\n{fields}\n-->\n")
        commit = Path(tmp) / "commit.txt"
        manifest = json.dumps(threads, ensure_ascii=False, separators=(",", ":"))
        commit.write_text(message.read_text() + ("\nYQL_DOC_SYNC_THREADS: " + manifest + "\n" if threads else ""))
        repo.arc("commit", "--no-edit", "-F", str(commit), "--", *sorted(selected))
        if repo.arc("rev-parse", "HEAD~1").decode().strip() != base:
            raise ValueError("Неожиданный родитель коммита")
        for f in files:
            if repo.optional("HEAD", f["path"]) != f["after"]:
                raise ValueError("Результат коммита отличается от проверенного текста")
        fresh()
        full = repo.arc("diff", "--name-only", "--base", "arcadia/trunk", "HEAD").decode().splitlines()
        if any(p != CHECKPOINT and not editable(p) for p in full):
            raise ValueError("В полном diff ветки есть изменения вне документации YQL")
        duplicate = existing()
        if duplicate:
            return duplicate
        result = repo.arc(
            "pr",
            "create",
            "--push",
            "users/robot-infradocs-exp/" + branch,
            "--publish=disabled",
            "--wait",
            "--code-review",
            "--reviewer",
            IMPORT_EDITOR,
            "--no-edit",
            "--no-commits",
            "--to",
            "trunk",
            "-F",
            str(message),
        ).decode()
    match = re.search(r"https://a\.yandex-team\.ru/review/\d+", result)
    if not match:
        duplicate = existing()
        if duplicate:
            return duplicate
        raise ValueError("Команда создания PR завершилась без подтверждённого URL")
    return {"status": "created", "url": match.group(), "head": repo.arc("rev-parse", "HEAD").decode().strip()}


def publish_repair(repo, state):
    batch, prepared = state["batch"], state["proposal"]
    node = batch["repair"]
    files = prepared["files"]
    paths = {f["path"] for f in files}
    reviewed = {r["path"] for r in state["verification"]["items"] if r["verdict"] == "accept"}
    if (
        batch["historical"]
        or prepared.get("publication_blockers")
        or prepared["status"] != "repair_ready"
        or node != batch["stack"][-1]
        or not paths
        or reviewed != set(batch["parent_conflicts"])
        or paths != reviewed_paths(state["verification"]["items"])
        or digest(files) != state["verification"]["files_hash"]
        or not all(editable(p) for p in paths)
    ):
        raise ValueError("Нет проверенного исправления точной версии импортного PR")

    def record():
        pr = json.loads(repo.arc("pr", "status", "--json", str(node["id"])))
        branch = pr.get("from_branch", "")
        if (
            pr.get("id") != node["id"]
            or pr.get("author") != "robot-infradocs-exp"
            or pr.get("to_branch") != "trunk"
            or not is_import(pr)
            or not re.fullmatch(r"users/robot-infradocs-exp/[A-Za-z0-9_][A-Za-z0-9_./-]*", branch)
            or ".." in branch
            or pr.get("status") not in ACTIVE_PR_STATUSES
        ):
            raise ValueError("Публикация требует открытого импортного PR робота в trunk")
        return pr

    pr = record()
    if pr["from_id"] != node["head"]:
        if exact_repair(repo, node, pr["from_id"], files):
            return {"status": "existing", "url": pr["url"]}
        raise ValueError("Во время исправления обновилась версия импортного PR")

    def fresh():
        repo.arc("fetch", "trunk")
        trunk = repo.arc("rev-parse", "arcadia/trunk").decode().strip()
        if repo.stack(trunk) != (batch["merged_checkpoint"], batch["stack"]):
            raise ValueError("Изменился стек импортных PR")
        decisions = state["verification"].get("revised_decisions", state["decisions"])
        evidence = proof_files(ev for d in decisions for ev in d.get("evidence", []))
        evidence.update(
            proof_files(
                ev
                for row in state["verification"]["items"]
                for check in row.get("local_review", [])
                for ev in check.get("evidence", [])
            )
        )
        for path in paths | evidence:
            if repo.optional(trunk, path) != repo.optional(batch["snapshot"], path):
                raise ValueError(f"Изменилась страница или доказательство {path}")
        current = record()
        if current["from_id"] != node["head"] or current["from_branch"] != pr["from_branch"]:
            raise ValueError("Изменилась версия импортного PR")

    fresh()
    if repo.arc("status", "--short").strip():
        raise ValueError("Копия издателя должна быть чистой")
    branch = "yql-repair-" + node["head"]
    repo.arc("checkout", "-b", branch, node["head"])
    if repo.arc("rev-parse", "HEAD").decode().strip() != node["head"]:
        raise ValueError("Не удалось закрепить исходную версию PR")
    stage_files(repo, files)
    repo.arc("commit", "-m", prepared["title"], "--", *sorted(paths))
    commit = repo.arc("rev-parse", "HEAD").decode().strip()
    if not exact_repair(repo, node, commit, files):
        raise ValueError("Коммит не соответствует проверенным правкам")
    if any(
        p != CHECKPOINT and not editable(p)
        for p in repo.arc("diff", "--name-only", "--base", "arcadia/trunk", commit).decode().splitlines()
    ):
        raise ValueError("В полном изменении ветки есть файлы вне документации YQL")
    fresh()
    repo.arc("push", "--wait", branch + ":" + pr["from_branch"])
    if record()["from_id"] != commit:
        raise ValueError("Arcanum не подтвердил новую версию импортного PR")
    return {"status": "updated", "url": pr["url"], "commit": commit}


def publish_imports(repo, state):
    """Назначаем фактическую базу ребёнка только после подтверждения родительского PR."""
    batch = state["batch"]
    proposals = state["proposal"].get("imports", [state["proposal"]])
    stack = list(batch["stack"])
    pending = []
    for items, prepared in zip(series.sources(batch["items"]), proposals, strict=True):
        source = items[-1]["commit"]
        if prepared["source"] != source:
            raise ValueError("Нарушен порядок проверенных импортов")
        pending.extend(queue_state.preceding(batch, items[0]["commit"]))
        pending.extend(items)
        if prepared["status"] == "skipped":
            continue
        base = stack[-1]["head"] if stack else batch["target_revision"]
        sources = {i["commit"] for i in pending}
        claims = [c for c in state["claims"] if c["commit"] in sources]
        ids = {c["id"] for c in claims}
        decisions = [d for d in state["decisions"] if d["id"] in ids]
        current = dict(batch, items=pending, stack=stack, target_revision=base)
        prepared["metadata"] = import_fields(current, claims, state["draft"]["outcomes"])
        if state.get("verified_resource"):
            prepared["metadata"].append(f"{sandbox_state.FIELD}: {sandbox_state.link(state['verified_resource'])}")
        result = publish_pr(repo, current, prepared, decisions)
        pr = int(result["url"].rstrip("/").split("/")[-1])
        head = result["head"]
        record = discussion.import_record(repo, pr, head, source, created=result["status"] == "created")
        threads = discussion.manifest(prepared["questions"], stack)
        if (
            not all(field in record["description"].splitlines() for field in prepared["metadata"])
            or metadata(record["description"], "YQL_DOC_SYNC_PATCH") != prepared["patch_sha256"]
            or metadata(record["description"], "YQL_DOC_SYNC_VALIDATION_BASE") != base
            or metadata(record["description"], "YQL_DOC_SYNC_THREADS_HASH") != (digest(threads) if threads else None)
            or any(repo.optional(head, f["path"]) != f["after"] for f in prepared["files"])
        ):
            raise ValueError(f"Содержимое или описание PR {pr} не совпало с проверенной правкой")
        try:
            bindings = discussion.publish_questions(repo, pr, head, source, threads)
        except (OSError, http.client.HTTPException) as error:
            raise OSError(f"Проверьте замечания в черновике {result['url']}. Повторите publish. {error}") from error
        if result["status"] == "created":
            if not threads:
                discussion.draft_diff(pr)
            if record.get("reviewers") != [IMPORT_EDITOR]:
                raise ValueError(f"В черновике {pr} не подтверждён единственный ревьюер {IMPORT_EDITOR}")
        yield dict(
            result,
            pr=pr,
            source=source,
            source_pr=prepared["source_pr"],
            questions=[b for b in bindings if b["claim_key"]],
            guards=[b for b in bindings if not b["claim_key"]],
        )
        node = dict(
            id=pr,
            base=base,
            head=head,
            start=stack[-1]["end"] if stack else batch["merged_checkpoint"],
            end=source,
            parent_id=stack[-1]["id"] if stack else None,
            parent_head=base if stack else None,
        )
        if threads:
            node["threads_hash"] = digest(threads)
        stack.append(node)
        pending = []
