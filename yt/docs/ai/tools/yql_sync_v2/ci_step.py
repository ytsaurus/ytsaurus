"""Один job CI. Передаёт следующему этапу только JSON с данными, без исполняемых файлов."""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from . import discussion, planning, queue_state, sandbox_state, series
from .agent import Eliza, Offline, write_json
from .labels import existing_source, mark_skipped, sync_labels
from .pipeline import STAGES, run_stage
from .publisher import IMPORT_EDITOR, publish_imports, publish_repair, share_import
from .repository import Repository
from .summary import write_summary


def build_candidate(repo, state, work):
    """Только одноразовый checkout задания verify. Сборка не получает токен модели."""
    from .agent import digest
    from .publisher import stage_files
    from .repository import INTERNAL, editable

    batch, review = state["batch"], state["verification"]
    files = review.get("revised_files", state["draft"]["files"])
    parts = [d["files"] for d in state["draft"].get("parts", [dict(files=files)])]
    if not any(parts):
        return None
    if batch.get("repair") and any(r["verdict"] != "accept" for r in review["items"]):
        return None
    if not all(editable(f["path"]) for part in parts for f in part):
        raise ValueError("Недопустимый путь сборки")
    if os.environ.get("SYNC_BUILD_DOCS") != "yes" or os.environ.get("SYNC_STAGE") != "verify":
        raise ValueError("Сборка требует отдельной копии CI для verify")
    if repo.arc("status", "--short").strip():
        raise ValueError("Для сборки нужна чистая копия")
    base = batch["target_revision"]
    repo.arc("checkout", base)
    if repo.arc("rev-parse", "HEAD").decode().strip() != base:
        raise ValueError("Не удалось закрепить базу сборки")
    staged, targets = [], []
    for i, part in enumerate(parts):
        if not part:
            continue
        staged.append(dict(files=part))
        expected = {f["path"] for f in series.combined(staged)}
        stage_files(repo, part, expected)
        target = "yt/docs/yandex-specific" if all(f["path"].startswith(INTERNAL + "/") for f in part) else "yt/docs"
        build_docs(repo, target, work / f"docs-{i}")
        targets.append(target)
    return dict(
        base=base,
        target=", ".join(dict.fromkeys(targets)),
        files_hash=digest(files),
        parts_hash=digest(parts),
        count=len(targets),
    )


def build_docs(repo, target, dest):
    env = {k: v for k, v in os.environ.items() if k not in ("ELIZA_TOKEN", "YT_TOKEN", "QT_TOKEN")}
    with tempfile.TemporaryFile() as log:
        proc = subprocess.run(
            [str(repo.path / "ya"), "make", target, "-o", str(dest)],
            cwd=repo.path,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            timeout=2400,
        )
        if proc.returncode:
            log.seek(0)
            lines = [
                line.decode(errors="replace").strip()
                for line in log
                if b"error" in line.lower() or b"fail" in line.lower()
            ]
            raise ValueError(f"Ошибка сборки {target} ({proc.returncode}): " + " ".join(lines[:3])[:1100])


def require_built(state):
    from .agent import digest
    from .discover import CHECKPOINT

    files = [f for f in state["proposal"]["files"] if f["path"] != CHECKPOINT]
    proposals = state["proposal"].get("imports", [state["proposal"]])
    parts = [[f for f in p["files"] if f["path"] != CHECKPOINT] for p in proposals]
    if not any(parts):
        raise ValueError("Нельзя создать импорт без изменений в документации")
    receipt = state["verification"].get("build") or {}
    if "imports" in state["proposal"] and receipt.get("parts_hash") != digest(parts):
        raise ValueError("Нет успешной сборки каждой версии документов")
    if receipt.get("base") != state["batch"]["target_revision"] or receipt.get("files_hash") != digest(files):
        raise ValueError("Нет успешной сборки точной версии документов")


def run_job(
    stage,
    profile,
    repo,
    backend,
    revision,
    previous,
    work,
    source_pr=None,
    publish=False,
    replay=None,
    date_from="",
    date_to="",
    archive=None,
    verified_resource=None,
):
    idx = STAGES.index(stage)
    if replay and (profile != "shadow" or publish):
        raise ValueError("Историческая проверка доступна только в теневом режиме")
    if idx and (
        previous.get("status") == "failed"
        or previous.get("stage") != STAGES[idx - 1]
        or previous.get("profile") != profile
        or previous.get("revision") != revision
    ):
        raise ValueError("Ресурс не соответствует предыдущему кубику, профилю или снимку")
    config = {"date_from": date_from, "date_to": date_to, "source_pr": source_pr, "backend": backend.model}
    if replay:
        config["replay"] = list(replay)
    if idx and previous["config"] != config:
        raise ValueError("Конфигурация пакета изменилась")
    live = profile == "live" and os.environ.get("SYNC_ALLOW_PUBLISH") == "yes"
    if archive and live and stage in ("discover", "publish"):
        archive.check_run(publishing=stage == "publish")
    accounted = None
    if stage == "discover" and live and archive and source_pr and not (date_from or date_to):
        accounted = existing_source(repo, revision, source_pr)
    if accounted:
        state = dict(batch=dict(items=[], snapshot=revision, accounted=accounted, stack=[], contiguous=False))
    else:
        state = run_stage(
            stage,
            previous.get("state", {}),
            repo,
            backend,
            work,
            revision,
            source_pr=source_pr,
            replay=replay,
            date_from=date_from,
            date_to=date_to,
        )
    updates = list(previous.get("label_sync", []))
    sharing = list(previous.get("sharing", []))
    batch = state["batch"]
    if stage == "discover" and live and archive and not accounted:
        batch["sync_launch"] = archive.launch
        if not batch.get("repair"):
            queue_state.restore(batch, archive.closed(batch["source_queue"]))
    if stage == "discover" and live and not (source_pr or date_from or date_to):
        updates.append(sync_labels(repo, revision, batch=batch))
        if archive:
            batch["storage_warnings"] = archive.maintain(repo, batch["stack"])
            batch["renewed"] = archive.renewed
        for node in batch["stack"]:
            if node.get("threads_hash"):
                resumed = discussion.resume(repo, node)
                batch.setdefault("bindings", {})[str(node["id"])] = resumed
                created = [b for b in resumed if b["status"] == "created"]
                if created:
                    batch.setdefault("resumed", []).append(dict(pr=node["id"], issues=created))
        sharing.extend(share_import(node["id"], node["end"]) for node in batch["stack"])
    if profile == "live" and source_pr and state["batch"].get("repair"):
        raise ValueError("Сначала разберите конфликт открытого импорта запуском без source_pr")
    if profile in ("live", "shadow") and stage == "verify":
        state["verification"]["build"] = build_candidate(repo, state, work)
    if profile == "live" and stage == "analyze" and state["batch"].get("repair"):
        state["batch"]["replies"] = discussion.replies(state)
    if publish:
        if stage != "publish" or profile != "live" or not isinstance(backend, Eliza):
            raise ValueError("Публикация доступна только в отдельном последнем задании live")
        if archive:
            if batch.get("sync_launch") != archive.launch:
                raise ValueError("Результат verify относится к другому запуску")
            state["verified_resource"] = sandbox_state.number(verified_resource)
            state["processed_answers"] = []
            state["no_changes"] = queue_state.no_changes(state)
        if state["proposal"]["status"] in ("ready", "needs_review") and state["batch"]["contiguous"]:
            require_built(state)
            state["publications"] = []
            state["comment_ids"] = []
            verified_skips = {
                int(row["pr_id"])
                for row in batch.get("carried", []) + state.get("no_changes", [])
                if row["pr_id"] and row["outcome"] == "skipped"
            }
            for result in publish_imports(repo, state):
                state["publications"].append(result)
                state["comment_ids"].extend(b["comment_id"] for b in result["questions"])
                sharing.append(share_import(result["pr"], result["source"]))
                updates.append(sync_labels(repo, revision, result, verified_skips=verified_skips))
            if len(state["publications"]) == 1:
                state["publication"] = state["publications"][0]
        elif state["proposal"]["status"] == "repair_ready":
            require_built(state)
            state["publication"] = publish_repair(repo, state)
        if state.get("no_changes"):
            updates.append(mark_skipped(state["no_changes"]))
    history = list(previous.get("attempts", []))
    history.extend(json.loads(f.read_bytes()) for f in sorted((work / "attempts").glob("*.json")))
    return {
        "stage": stage,
        "profile": profile,
        "revision": revision,
        "config": config,
        "state": state,
        "attempts": history,
        "label_sync": updates,
        "sharing": sharing,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=STAGES)
    args = parser.parse_args()
    stage = args.stage
    dest = Path(os.environ["TASKLET_RESULT_PATH"])
    dest.mkdir(parents=True, exist_ok=True)
    profile = os.environ.get("SYNC_PROFILE", "example")
    started = time.time()
    event = {"stage": stage, "profile": profile, "status": "failed", "started_at": started}
    attempts = []
    cached = {}
    rejected = []
    try:
        if profile not in ("example", "offline", "shadow", "live"):
            raise ValueError("Неизвестный профиль")
        if profile == "live" and os.environ.get("SYNC_ALLOW_PUBLISH") != "yes":
            raise ValueError("Это тестовое действие CI, издатель отключён")
        if profile == "live" and any(
            os.environ.get(k) for k in ("SYNC_REVISION", "SYNC_REPLAY_PR", "SYNC_REPLAY_HEAD")
        ):
            raise ValueError("В рабочем режиме доступен только непрерывный интервал trunk")
        previous_path = os.environ.get("SYNC_INPUT")
        previous = json.loads(Path(previous_path).read_bytes()) if previous_path else {}
        if stage == "research":
            number = int(os.environ["SYNC_JOB"])
            plan_id = planning.fingerprint(previous)
            previous = dict(previous, state=planning.select(previous["state"], number), attempts=[], stages=[])
            event["job"] = number
            print(f"research-{number} · {previous['state']['plan'][0]['goal'][:200]}", flush=True)
        if stage == "edit" and previous.get("stage") == "plan":
            parts = {
                int(k.removeprefix("SYNC_PART_")): json.loads(Path(v).read_bytes())
                for k, v in os.environ.items()
                if k.startswith("SYNC_PART_")
            }
            previous = planning.collect(previous, parts)
        if profile == "example":
            from .example import ExampleRepository, ExampleAgent, SNAP

            repo, backend, revision = ExampleRepository(), ExampleAgent(), SNAP
        else:
            repo = Repository(os.environ["ARCADIA_PATH"])
            revision = (
                previous.get("revision")
                or os.environ.get("SYNC_REVISION")
                or repo.arc("rev-parse", "arcadia/trunk").decode().strip()
            )
            backend = Offline() if profile == "offline" else Eliza(repo)
        source_pr = int(os.environ["SYNC_PR"]) if os.environ.get("SYNC_PR") else None
        replay = None
        if os.environ.get("SYNC_REPLAY_PR") or os.environ.get("SYNC_REPLAY_HEAD"):
            replay = (int(os.environ["SYNC_REPLAY_PR"]), os.environ["SYNC_REPLAY_HEAD"])
        with tempfile.TemporaryDirectory() as temp:
            work = Path(temp)
            try:
                result = run_job(
                    stage,
                    profile,
                    repo,
                    backend,
                    revision,
                    previous,
                    work,
                    source_pr=source_pr,
                    date_from=os.environ.get("SYNC_DATE_FROM", "").strip(),
                    date_to=os.environ.get("SYNC_DATE_TO", "").strip(),
                    publish=(profile == "live" and stage == "publish"),
                    replay=replay,
                    archive=(
                        sandbox_state.Archive(os.environ.get("SYNC_LAUNCH"))
                        if profile == "live" and stage in ("discover", "publish")
                        else None
                    ),
                    verified_resource=os.environ.get("SYNC_VERIFIED_RESOURCE"),
                )
            finally:
                attempts = [json.loads(p.read_bytes()) for p in (work / "attempts").glob("*.json")]
                cached = {p.stem: json.loads(p.read_bytes()) for p in (work / "answers").glob("*.json")}
                rejected = [json.loads(p.read_bytes()) for p in (work / "rejected").glob("*.json")]
                write_json(dest / "attempts.json", attempts)
        if stage in ("discover", "publish") and result["label_sync"]:
            event["label_sync"] = result["label_sync"]
        if stage in ("discover", "publish") and result["sharing"]:
            event["sharing"] = result["sharing"]
        tail = result["state"]["batch"].get("deferred", {}).get("items", [])
        failures = [
            {"pr": i["pr_id"], "commit": i["commit"], "reason": i["analysis_error"]}
            for i in tail
            if i.get("analysis_error")
        ]
        if failures:
            event["analysis_errors"] = failures
        state = result["state"]
        if stage == "plan":
            event["jobs"] = list(range(1, len(state["plan"]) + 1))
        if stage == "research":
            result.update(job=number, plan_id=plan_id)
            event["model_calls"] = sum(1 for a in attempts for u in a.get("usage", []) if "request_id" in u)
        if stage == "discover":
            batch = state["batch"]
            event["has_work"] = bool(batch["items"] or batch.get("repair"))
            for key in ("sync_launch", "retry_sources", "accounted", "blocked_source", "storage_warnings", "renewed"):
                if batch.get(key):
                    event[key] = batch[key]
            if not event["has_work"]:
                event["outcome"] = "blocked_source" if batch.get("blocked_source") else "empty"
        if stage == "verify":
            draft = state["draft"]
            event["no_edits"] = not state["batch"].get("repair") and any(
                not part["files"] for part in draft.get("parts", [draft])
            )
        research_errors = []
        for part in (state, state["batch"].get("deferred", {})):
            for claim, row in zip(part.get("claims", []), part.get("decisions", [])):
                if row.get("research_error"):
                    research_errors.append(
                        {
                            "pr": claim["pr_id"],
                            "claim": claim["id"],
                            "reason": row["research_error"],
                            "technical_failure": row.get("technical_failure", False),
                        }
                    )
        if research_errors:
            event["research_errors"] = research_errors
        if stage == "publish":
            prop = result["state"]["proposal"]
            (dest / "proposal.diff").write_text(prop["patch"])
            labels = {
                "needs_review": "Предварительные правки и вопросы для ревью",
                "ready": "Правки для черновиков проверены",
                "skipped": "Правки в статьях YT не требуются",
                "incomplete": "Не удалось проверить первый исходный PR",
                "repair_ready": "Проверено исправление конфликтов импортного PR",
                "repair_replay": "Историческая проверка разрешения конфликтов",
                "repair_published": "Проверенное исправление уже находится в импортном PR",
                "repair_needs_review": "Для части конфликтов требуется решение",
                "research_only": "Точечный разбор исходного PR вне очереди",
                "blocked_parent": "Публикацию блокируют конфликты в открытом импортном PR в YT",
                "empty": "Новых изменений документации YQL нет",
            }
            preview = "# " + labels[prop["status"]] + "\n\n" + prop.get("report", prop["description"])
            imports = state.get("publications", [])
            if imports:
                preview = (
                    "\n".join(
                        f"- YQL {r['source_pr'] or r['source'][:12]} → [черновик YT {r['pr']}]({r['url']})"
                        f" · вопросов — {len(r['questions'])}"
                        for r in imports
                    )
                    + "\n\n"
                    + preview
                )
            elif state.get("publication"):
                preview = f"[Открыть импортный PR]({state['publication']['url']})\n\n" + preview
            for entry in result["sharing"]:
                pr = entry["pr"]
                link = f"[PR {pr}](https://a.yandex-team.ru/review/{pr})"
                if entry["status"] == "warning":
                    preview += f"\n\nНе удалось подтвердить доступ {IMPORT_EDITOR} к {link}. {entry['reason']}\n"
                elif entry["status"] == "granted":
                    preview += f"\n\n{IMPORT_EDITOR} может редактировать {link}.\n"
            changes = []
            for update in result["label_sync"]:
                for pr, label in update["changed"].items():
                    action = "Снята метка ожидания" if label == "removed" else label
                    changes.append(f"- [PR {pr}](https://a.yandex-team.ru/review/{pr}) — {action}")
                changes.extend(f"- Предупреждение. {warning}" for warning in update["warnings"])
            if changes:
                preview += "\n\n## Метки исходных PR в YQL\n\n" + "\n".join(changes) + "\n"
            if failures:
                preview += "\n\n## Не удалось разобрать за две попытки\n\n"
                for failure in failures:
                    pr = failure["pr"]
                    link = f"[PR {pr}](https://a.yandex-team.ru/review/{pr})" if pr else failure["commit"]
                    preview += f"- {link} — {failure['reason']}\n"
            if research_errors:
                preview += "\n\n## Не удалось подтвердить факты по коду\n\n"
                for failure in research_errors:
                    pr = failure["pr"]
                    link = f"[PR {pr}](https://a.yandex-team.ru/review/{pr})" if pr else failure["claim"]
                    if failure.get("technical_failure"):
                        preview += f"- {link} — сбой задания исследования. Номер задания указан в `research_errors`.\n"
                        continue
                    preview += f"- {link} — проверка доказательств не прошла. Подробности в `research_errors` в `status.json`.\n"
            if prop.get("questions"):
                preview += "\n## Вопросы\n\n" + "\n\n".join(q["text"] for q in prop["questions"])
            if prop["patch"]:
                preview += "\n## Предложенные правки\n\n```diff\n" + prop["patch"] + "\n```\n"
            (dest / "proposal.md").write_text(preview)
            event["outcome"] = prop["status"]
            if state.get("no_changes"):
                event["no_changes"] = state["no_changes"]
            event["publications"] = [
                dict(
                    pr=r["pr"],
                    url=r["url"],
                    source_pr=r["source_pr"],
                    questions=len(r["questions"]),
                    guards=len(r["guards"]),
                )
                for r in imports
            ]
            event["publication"] = event["publications"][0] if len(imports) == 1 else state.get("publication")
            event["questions"] = len(prop.get("questions", []))
            event["comment_ids"] = result["state"].get("comment_ids", [])
            event["build"] = result["state"]["verification"].get("build")
            event["corrections"] = len(result["state"]["verification"].get("history", []))
        event["status"] = "passed"
    except Exception as error:
        event["error"] = str(error)[:1500]
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            event["error"] += " " + error.stderr.decode(errors="replace")[-400:]
    event["duration_seconds"] = round(time.time() - started, 3)
    if event["status"] == "passed":
        result["status"] = "passed"
        result["stages"] = [*previous.get("stages", []), event]
        if stage == "research":
            # Полный вход уже есть в плане. Не размножаем исходные diff и историю по всем веткам.
            result["state"] = {k: state[k] for k in ("claims", "decisions")}
        write_json(dest / "result.json", result)
    else:
        write_json(
            dest / "result.json",
            {
                "status": "failed",
                "event": event,
                "attempts": attempts,
                "completed_answers": cached,
                "rejected": rejected,
            },
        )
    write_summary(dest, stage, event, state if event["status"] == "passed" else {})
    write_json(dest / "status.json", event)
    print(json.dumps(event, ensure_ascii=False), flush=True)
    return 0 if event["status"] == "passed" else 1


def entrypoint():
    sys.exit(main())


if __name__ == "__main__":
    entrypoint()
