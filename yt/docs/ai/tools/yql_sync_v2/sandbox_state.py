"""Результаты флоу в Sandbox. Создание ресурсов выполняет run_command, здесь только GET."""

import http.client
import json
import re
import subprocess
import urllib.request
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

from . import queue_state
from .discussion import ROBOT, import_record
from .repository import metadata

API = "https://sandbox.yandex-team.ru/api/v1.0/"
PROXY = "https://proxy.sandbox.yandex-team.ru/"
OWNER = "INFRADOCS"
FIELD = "YQL_DOC_SYNC_STATE"


def fetch(url):
    with urllib.request.urlopen(url, timeout=30) as response:
        return json.load(response)


def number(value):
    if not re.fullmatch(r"[1-9][0-9]*", str(value)):
        raise ValueError("Нужен числовой идентификатор запуска или ресурса Sandbox")
    return int(value)


def link(resource):
    return PROXY + str(number(resource))


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class Archive:
    def __init__(self, launch, *, now=None):
        self.launch = number(launch)
        self.now = now or datetime.now(timezone.utc)
        self.tasks = {}
        self.renewed = []

    def trusted(self, resource, kind):
        if (
            resource.get("state") != "READY"
            or resource.get("type") != "OTHER_RESOURCE"
            or resource.get("owner") != OWNER
            or resource.get("attributes", {}).get("yql_sync_v2") != kind
        ):
            return False
        task = number(resource["task"]["id"])
        if task not in self.tasks:
            self.tasks[task] = fetch(API + f"task/{task}")
        details = self.tasks[task]
        return (
            details["type"] == "TASKLET"
            and details["author"] == ROBOT
            and details["owner"] == OWNER
            and details["status"] == "SUCCESS"
        )

    def resources(self, kind, *, since=None, **attrs):
        attrs["yql_sync_v2"] = kind
        params = dict(
            type="OTHER_RESOURCE", owner=OWNER, state="READY", attrs=json.dumps(attrs), order="-id", limit=100
        )
        if since:
            params["created"] = since + ".." + self.now.strftime("%Y-%m-%dT%H:%M:%SZ")
        offset = 0
        while True:
            page = fetch(API + "resource?" + urlencode(dict(params, offset=offset)))
            for item in page["items"]:
                if all(item["attributes"].get(k) == v for k, v in attrs.items()) and self.trusted(item, kind):
                    yield item
            offset += len(page["items"])
            if offset >= page["total"]:
                return
            if not page["items"]:
                raise ValueError("Sandbox вернул неполный список результатов")

    def check_run(self, *, publishing=False):
        # max-active: 1 сериализует флоу. Дополнительно отсекаем запоздалый повтор старого кубика.
        for item in self.resources("discover"):
            latest = number(item["attributes"]["yql_sync_run"])
            if latest > self.launch:
                raise ValueError(f"Очередь уже отобрана более новым запуском №{latest}")
            if not publishing or latest == self.launch:
                return
        if publishing:
            raise ValueError(f"Не найден успешный discover запуска №{self.launch}")

    def closed(self, queue):
        if not queue:
            return []
        since = min(timestamp(item["landed_at"]) for item in queue).astimezone(timezone.utc)
        start = since.strftime("%Y-%m-%dT%H:%M:%SZ")
        records = []
        for resource in self.resources("publish", since=start, yql_sync_no_edits="true"):
            data = fetch(link(resource["id"]))
            if data.get("status") != "passed" or data.get("profile") != "live" or data.get("stage") != "publish":
                continue
            state = data["state"]
            if str(state.get("verified_resource")) != resource["attributes"].get("yql_sync_verify"):
                raise ValueError("Результат publish не соответствует ресурсу verify")
            for row in queue_state.no_changes(state):
                records.append(dict(row, resource=number(resource["id"])))
        return records

    def refresh(self, resource):
        resource_id = number(resource["id"])
        expiry = timestamp(resource["time"]["expires"])
        if expiry - self.now >= timedelta(days=7):
            return
        # Sandbox отсчитывает TTL от последнего скачивания через прокси.
        with urllib.request.urlopen(link(resource_id), timeout=30) as response:
            while response.read(1024 * 1024):
                pass
        check = fetch(API + f"resource/{resource_id}")
        if timestamp(check["time"]["expires"]) <= expiry:
            raise ValueError(f"Sandbox не подтвердил продление ресурса {resource_id}")
        self.renewed.append(resource_id)

    def maintain(self, repo, stack):
        warnings, seen = [], set()
        for node in stack:
            try:
                record = import_record(repo, node["id"], node["head"], node["end"])
                reference = metadata(record["description"], FIELD)
                if not reference or reference in seen:
                    continue
                if not reference.startswith(PROXY):
                    raise ValueError("Неизвестный адрес ресурса состояния")
                rid = number(reference.removeprefix(PROXY))
                resource = fetch(API + f"resource/{rid}")
                if not self.trusted(resource, "verify") or resource["id"] != rid:
                    raise ValueError(f"Не подтверждён ресурс verify {rid}")
                self.refresh(resource)
                for published in self.resources("publish", yql_sync_verify=str(rid)):
                    self.refresh(published)
                seen.add(reference)
            except (
                OSError,
                http.client.HTTPException,
                subprocess.SubprocessError,
                ValueError,
                TypeError,
                KeyError,
            ) as error:
                warnings.append(f"PR {node['id']}. Не удалось продлить состояние. {error}")
        return warnings
