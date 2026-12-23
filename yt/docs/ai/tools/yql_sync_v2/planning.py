"""Задания исследователям. Решения по утверждениям остаются за исполнителями."""

from .agent import CODE_PREFIX, digest

# Мягкий бюджет диалога в обращениях к модели и секундах. Один резерв на продолжение.
BUDGETS = {"simple": (8, 300), "medium": (16, 900), "complex": (28, 1800)}
MAX_JOBS = 100


def validate_plan(jobs, expected):
    if not isinstance(jobs, list) or not 1 <= len(jobs) <= MAX_JOBS:
        raise ValueError(f"Допустимо от 1 до {MAX_JOBS} заданий")
    ids = []
    for job in jobs:
        if not isinstance(job, dict) or not isinstance(job.get("ids"), list) or not job["ids"]:
            raise ValueError("Укажи непустой список ids в каждом задании")
        if not all(isinstance(i, str) for i in job["ids"]):
            raise ValueError("Идентификаторы должны быть строками")
        ids.extend(job["ids"])
        if job.get("level") not in BUDGETS:
            raise ValueError("Укажи сложность simple, medium или complex")
        if not all(isinstance(job.get(k), str) and job[k].strip() for k in ("goal", "component")):
            raise ValueError("Нужны цель проверки и предполагаемый компонент")
        hints = job.get("paths")
        if (
            not isinstance(hints, list)
            or len(hints) > 10
            or not all(
                isinstance(path, str) and path.startswith(CODE_PREFIX) and ".." not in path.split("/") for path in hints
            )
        ):
            raise ValueError("Нужен список до 10 путей в разрешённых деревьях кода или []")
    if len(set(ids)) != len(ids) or len(ids) != len(expected) or set(ids) != set(expected):
        raise ValueError("Каждое продуктовое утверждение должно входить ровно в одно задание")


def plan(repo, state, calls, sync_rules, code_map, fragments):
    batch = state["batch"]
    if batch.get("repair"):
        return [dict(goal="Разобрать конфликты импортного PR", ids=[], level="repair")]
    products = [c for c in state["claims"] if c["kind"] == "product"]
    other = [c["id"] for c in state["claims"] if c["kind"] != "product"]
    jobs = []
    if products:

        def validate(answer):
            validate_plan(answer["jobs"], [c["id"] for c in products])
            if other and len(answer["jobs"]) == MAX_JOBS:
                raise ValueError("Оставь одно задание для непродуктовых изменений")

        snap = batch["snapshot"]
        payload = dict(
            claims=products,
            hunks=fragments,
            sync_rules=repo.read(snap, sync_rules),
            code_map=repo.read(snap, code_map),
            code_revision=snap,
        )
        result = calls.ask("plan", digest(products), payload, validate)
        jobs = [{k: job[k] for k in ("ids", "goal", "component", "paths", "level")} for job in result["jobs"]]
    if other or not jobs:
        jobs.append(dict(ids=other, level="local", goal="Обработать остальные изменения без исследования кода"))
    return jobs


def select(state, number):
    if not 1 <= number <= len(state["plan"]):
        raise ValueError("Нет такого задания в плане")
    job = state["plan"][number - 1]
    if state["batch"].get("repair"):
        return state
    ids = set(job["ids"])
    claims = [c for c in state["claims"] if c["id"] in ids]
    if len(claims) != len(job["ids"]):
        raise ValueError("Задание не соответствует исходным утверждениям")
    return dict(state, claims=claims, plan=[job])


def fingerprint(previous):
    return digest([previous[k] for k in ("revision", "profile", "config", "state")])


def collect(previous, parts):
    """Вход edit — исходный план и независимые результаты research-N, в любом порядке."""
    if previous.get("stage") != "plan" or previous.get("status") != "passed":
        raise ValueError("Нет успешного плана исследований")
    state = previous["state"]
    plan_id = fingerprint(previous)
    jobs = state["plan"]
    if set(parts) - set(range(1, len(jobs) + 1)):
        raise ValueError("Результат вне плана")
    repair = state["batch"].get("repair")
    key = "path" if repair else "id"
    claims = {c[key]: c for c in state["claims"]}
    rows = {}
    attempts = list(previous["attempts"])
    events = list(previous["stages"])
    for number, job in enumerate(jobs, 1):
        ids = list(claims) if repair else job["ids"]
        part = parts.get(number)
        if part is None or part.get("status") == "failed":
            reason = f"Нет результата research-{number}. Перезапустите это задание."
            if part:
                reason += " " + str(part.get("event", {}).get("error", ""))[:250]
            if repair or not ids:
                raise ValueError(reason)
            for i in ids:
                rows[i] = dict(
                    id=i,
                    technical_failure=True,
                    research_error=reason,
                    **{a: dict(decision="manual", reason=reason, evidence=[]) for a in ("public", "internal")},
                )
            events.append(dict(stage="research", job=number, status="failed", error=reason))
            continue
        if (
            part.get("status") != "passed"
            or part.get("stage") != "research"
            or part.get("plan_id") != plan_id
            or part.get("job") != number
            or any(part[k] != previous[k] for k in ("config", "revision", "profile"))
        ):
            raise ValueError(f"Чужой результат research-{number}")
        result = part["state"]
        expected = set(ids)
        for field in ("claims", "decisions"):
            actual = [r[key] for r in result[field]]
            if len(actual) != len(expected) or set(actual) != expected:
                raise ValueError(f"Неполный или повторный результат research-{number}")
        for c in result["claims"]:
            original = claims[c[key]]
            if c != original and not (
                not repair
                and original["kind"] == "product"
                and c.get("reclassification")
                and c == dict(original, kind="editorial", reclassification=c["reclassification"])
            ):
                raise ValueError("Изменилось исходное утверждение")
            claims[c[key]] = c
        rows.update((r[key], r) for r in result["decisions"])
        attempts.extend(part["attempts"])
        events.append(part["stages"][-1])
    if set(rows) != set(claims) or len(claims) != len(state["claims"]):
        raise ValueError("Нарушено покрытие исходных утверждений")
    if not repair and any(
        rows[i].get("technical_failure") and c["commit"] == state["batch"]["items"][0]["commit"]
        for i, c in claims.items()
    ):
        raise ValueError(
            " ".join(dict.fromkeys(r["research_error"] for r in rows.values() if r.get("technical_failure")))
        )
    merged = dict(state, claims=list(claims.values()), decisions=[rows[i] for i in claims])
    return dict(previous, state=merged, stage="research", attempts=attempts, stages=events)
