"""Закрытый список источников и форматов generate_documentation_release_notes."""

from __future__ import annotations

from collections import Counter
import hashlib
from dataclasses import dataclass
import re
import unicodedata


class Review(Exception):
    """Проверка остановлена до решения человека."""


def require(condition, reason):
    if not condition:
        raise Review(reason)


DIRECTORY = "yt/docs/en/_includes/releases"
VERSION = r"(?:0|[1-9][0-9]{0,5})(?:\.(?:0|[1-9][0-9]{0,5})){2}"
MAVEN = "https://central.sonatype.com/artifact/tech.ytsaurus/"
PYPI = "https://pypi.org/project/"
PACKAGES = "https://github.com/orgs/ytsaurus/packages/container/"


@dataclass(frozen=True)
class Artifact:
    label: str
    target: str
    kind: str = "url"
    stable: bool = False

    def validate(self, line, version, strip_v):
        prefix = f"**{self.label}:** "
        if self.kind == "url":
            require(line == prefix + f"[{version}]({self.target.format(v=version)})", f"Отличается ссылка {self.label}")
            return
        versions = {version}
        if strip_v:
            versions.add(version.lstrip("v"))
        if self.stable:
            versions |= {"stable-" + v for v in versions}
        for tag in versions:
            name = f"ghcr.io/ytsaurus/{self.target}:{tag}" if self.kind == "image" else tag
            start = prefix + f"[{name}]({PACKAGES}{self.target}/"
            if re.fullmatch(re.escape(start) + r"[1-9]\d*" + re.escape("?tag=" + tag + ")"), line):
                return
        raise Review(f"Не совпадают пакет, имя или тег {self.label}")


def image(name, stable=False, label="Docker image"):
    return Artifact(label, name, "image", stable)


def chart(name, label="Helm chart"):
    return Artifact(label, name, "chart")


@dataclass(frozen=True)
class Component:
    prefix: str
    artifacts: tuple[Artifact, ...]
    repo: str = "ytsaurus"
    with_v: bool = False

    def tag(self, version):
        require(re.fullmatch(("v" if self.with_v else "") + VERSION, version), "Неизвестный формат версии компонента")
        return self.prefix + version


COMPONENTS = {
    "java-sdk": Component("java-sdk/", (Artifact("Maven Central", MAVEN + "ytsaurus-client/{v}"),)),
    "python-sdk": Component("python/ytsaurus-client/", (Artifact("PyPI package", PYPI + "ytsaurus-client/{v}/"),)),
    "python-yson": Component("python/ytsaurus-yson/", (Artifact("PyPI package", PYPI + "ytsaurus-yson/{v}/"),)),
    "yt-server": Component("docker/ytsaurus/", (image("ytsaurus", True),)),
    "query-tracker": Component("docker/query-tracker/", (image("query-tracker", True),)),
    "chyt": Component("chyt/", (image("chyt", True),)),
    "flow": Component(
        "flow/",
        (
            image("flow"),
            image("flow-java", label="Docker image with JRE 17"),
            image("flow-python", label="Docker image with Python 3"),
            Artifact("Java SDK in Maven Central", MAVEN + "flow-core/{v}"),
            Artifact("Python SDK in PyPI", PYPI + "ytsaurus-flow-companion/{v}/"),
            Artifact("yt_sync_mini in PyPI", PYPI + "ytsaurus-flow-yt-sync-mini/{v}/"),
            Artifact("Go SDK module", "https://pkg.go.dev/go.ytsaurus.tech/yt/go/flow@v{v}"),
        ),
    ),
    "strawberry": Component("yt/chyt/controller/", (image("strawberry", True),), with_v=True),
    "k8s": Component("", (chart("ytop-chart"),), "ytsaurus-k8s-operator", True),
    "ui": Component("ui-v", (image("ui", True),), "ytsaurus-ui"),
    "spyt": Component("spyt/", (image("spyt"),), "ytsaurus-spyt"),
    "cron": Component("docker/cron/", (chart("cron-chart"),)),
    "odin": Component("docker/odin/", (chart("odin-chart", "Docker image"),)),
    "excel-integration": Component("docker/excel/", (chart("ytsaurus-excel-chart"),), "ytsaurus-excel-integration"),
    "tutorial": Component(
        "docker/tutorial/", (Artifact("Docker image", PACKAGES + "tutorial-chart/784041843?tag={v}"),)
    ),
    "task-proxy": Component("release/", (chart("task-proxy-chart"),), "ytsaurus-task-proxy"),
}
FILES = {f"{DIRECTORY}/{name}.md": component for name, component in COMPONENTS.items()}


def validate_text(text, component):
    require(text.strip() and text.strip() != "No description", "Нет описания релиза")
    require(all(ch == "\n" or unicodedata.category(ch)[0] != "C" for ch in text), "Управляющие или невидимые символы")
    require(
        not re.search(r"[{}\\]|yandex-team|yandex\.net|```|~~~|!\[", text, re.I),
        "Внутренние ссылки или нестандартная разметка",
    )
    for line in text.splitlines():
        plain = re.sub(r"`[^`]+`", "", line)
        # Только ссылки на документацию и объекты исходного репозитория.
        allowed = (
            r"https://(?:ytsaurus\.tech/docs/|github\.com/ytsaurus/"
            + re.escape(component.repo)
            + r"/(?:pull|commit|compare|issues|releases/tag)/)(?:[\w./#-]|%2[Ff])+"
        )
        plain = re.sub(allowed, "URL", plain)
        require(
            not re.search(r"[`<>]|://|//|\]\((?!URL\))|\]:\s|(?:javascript|data|mailto):|&#", plain, re.I),
            "Непроверенная ссылка, HTML или разметка",
        )
        if component == COMPONENTS["java-sdk"] and line and line not in ("#### Features:", "#### Fixes:"):
            require(re.fullmatch(r"- .+ \[[a-f0-9]{40}\]", line), "Неизвестный формат записи Java SDK")


def description(body, component, fields):
    lines = body.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    output = []
    intro = True
    skip_blank = False
    seen = set()
    for line in lines:
        if skip_blank and not line:
            skip_blank = False
            continue
        skip_blank = False
        heading = re.match(r"^ {0,3}(#{1,6})(?: +|$)", line)
        if heading:
            intro = False
            if len(heading[1]) <= 4:
                line = ("#####" if len(heading[1]) == 4 else "####") + " " + line[heading.end() :]
        field = re.match(r"^\*\*(.+?):\*\* ", line)
        if intro and field and field[1] in fields:
            label = field[1]
            require(label not in seen and line == fields[label], f"Расхождение метаданных {label}")
            seen.add(label)
            skip_blank = True
            continue
        output.append(line)
    result = "\n".join(output)
    validate_text(result, component)
    return result


def expected_release(r, version, component=COMPONENTS["java-sdk"], block=None):
    tag = component.tag(version)
    url = f"https://github.com/ytsaurus/{component.repo}/releases/tag/{tag}"
    require(
        r["draft"] is False
        and r["prerelease"] is False
        and r["published_at"]
        and r["tag_name"] == tag
        and r["html_url"] == url,
        "Релиз не опубликован или тег отличается",
    )
    fields = {
        "Release date": "**Release date:** " + r["created_at"][:10],
        "Release page": f"**Release page:** [{version}]({url})",
    }
    for artifact in component.artifacts:
        if block is None and artifact.kind == "url":
            line = f"**{artifact.label}:** [{version}]({artifact.target.format(v=version)})"
        else:
            matches = [s for s in (block or "").splitlines() if s.startswith(f"**{artifact.label}:** ")]
            require(len(matches) == 1, f"Нужна ровно одна строка {artifact.label}")
            line = matches[0]
        artifact.validate(line, version, component.with_v)
        fields[artifact.label] = line
    body = description(r["body"] or "", component, fields)
    metadata = "\n\n\n".join(fields.values())
    return f'{{% cut "**{version}**" %}}\n\n' + metadata + "\n\n\n" + body + "\n\n{% endcut %}\n\n\n"


REPO = "ytsaurus/ytsaurus"
BRANCH = "ci/update-documentation-release-notes/daily"
FILE = DIRECTORY + "/java-sdk.md"
MARKER = "**Releases:**\n\n"


def blob(text):
    data = text.encode()
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


def metadata(p, imported=False):
    require((imported or p["state"] == "open") and p["draft"] is False, "PR закрыт или ещё в черновике")
    author = p["user"]
    require(
        (author["login"], author["id"], author["type"]) == ("ytsaurus-actions[bot]", 194938735, "Bot"),
        "Неизвестный автор PR",
    )
    for side, branch in (("head", BRANCH), ("base", "main")):
        require(p[side]["repo"]["full_name"] == REPO and p[side]["ref"] == branch, "Другой репозиторий или ветка")
    require(
        {"documentation", "release-notes"} <= {x["name"] for x in p["labels"]},
        "Отсутствуют метки документации или release notes",
    )
    require(1 <= p["changed_files"] <= len(FILES), "Неверное число файлов release notes")
    require(p["commits"] == 1, "Несколько коммитов нужно проверить вручную")
    require(imported or p["comments"] == p["review_comments"] == 0, "Есть обсуждение или следы импорта")
    sha = p["head"]["sha"]
    require(re.fullmatch("[0-9a-f]{40}", sha), "Не удалось определить SHA")
    return sha


def split_diff(raw, names):
    """Каждому разрешённому файлу соответствует ровно одна секция полного diff."""
    parts = re.split(r"(?m)(?=^diff --git )", raw)
    require(not parts[0] and len(parts) == len(names) + 1, "Неполный или лишний diff")
    patches = {}
    for part in parts[1:]:
        header = re.match(r"diff --git a/(\S+) b/\1\n", part)
        require(header and header[1] in names and header[1] not in patches, "Состав diff отличается")
        patches[header[1]] = part
    return patches


def numeric(version):
    return tuple(map(int, version.lstrip("v").split(".")))


def insertions(pr, files):
    names = {f["filename"] for f in files}
    require(len(names) == len(files) == pr["changed_files"] and names, "Список файлов неполный или содержит повторы")
    require(names <= FILES.keys(), "Файл вне списка разрешённых release notes")
    require(
        pr["deletions"] == 0 and pr["additions"] == sum(f["additions"] for f in files),
        "Статистика PR расходится с diff",
    )
    return {f["filename"]: blocks(f) for f in files}


def blocks(f):
    name = f["filename"]
    require(f["status"] == "modified" and "previous_filename" not in f, "Переименование, создание или удаление файла")
    require(f["deletions"] == 0 and f["additions"] > 0, "Есть удаления или отсутствуют добавления")
    lines = f["patch"].split("\n")
    plus = [i for i, line in enumerate(lines) if line.startswith("+")]
    require(
        len(plus) == f["additions"]
        and plus[-1] - plus[0] + 1 == len(plus)
        and sum(line.startswith("@@") for line in lines) == 1
        and not any(line.startswith("-") for line in lines),
        "Ожидается одна полная вставка",
    )
    return parse_entries(name, "".join(lines[i][1:] + "\n" for i in plus))


def parse_entries(name, text):
    component = FILES[name]
    result = []
    seen = set()
    for block in re.split(r"(?m)(?=^{% cut )", text):
        if not block:
            continue
        match = re.match(r'{% cut "\*\*(v?' + VERSION + r')\*\*" %}\n', block)
        require(
            match and block.count("{%") == 2 and block.endswith("{% endcut %}\n\n\n"),
            f"{name}: неполный блок версии или посторонний текст",
        )
        version = match[1]
        component.tag(version)
        require(version not in seen, f"{name}: дубль версии {version} в PR")
        seen.add(version)
        result.append((version, block))
    require(all(numeric(a[0]) > numeric(b[0]) for a, b in zip(result, result[1:])), f"{name}: версии не по убыванию")
    return result


def version_counts(text):
    # Упоминание номера в ссылке сравнения или описании не создаёт вторую запись.
    headings = re.findall(r'(?m)^[ \t]*{%[ \t]+cut[ \t]+"\*\*(v?' + VERSION + r')\*\*"[ \t]*%}', text)
    return Counter(version.lstrip("v") for version in headings)


def separate_existing(old, entries):
    """Восстановить базу GitHub, если начало trunk уже содержит часть вставки."""
    counts = version_counts(old)
    existing = [(v, text) for v, text in entries if counts[v.lstrip("v")]]
    if not existing:
        return old, ""
    require(old.count(MARKER) == 1, "Неизвестный шаблон файла")
    before, previous = old.split(MARKER)
    repeated = "".join(text for _, text in existing)
    require(
        all(counts[v.lstrip("v")] == 1 for v, _ in existing)
        and entries[-len(existing) :] == existing
        and previous.startswith(repeated),
        "Версия есть в trunk, но блоки различаются, повторяются или идут в другом порядке",
    )
    return before + MARKER + previous[len(repeated) :], repeated


def exact_correction(imported, original, entries, repeated):
    """Разрешён только переход от двух соседних копий блока к одной."""
    prefix, previous = original.split(MARKER)
    added = "".join(text for _, text in entries)
    correct = prefix + MARKER + added + previous[len(repeated) :]
    if imported == correct:
        return None
    require(repeated and imported == prefix + MARKER + added + previous, "Импорт расходится с ожидаемой вставкой")
    return correct


def verify_file(old, entries, file, base_sha, raw):
    filename = file["filename"]
    require(filename in FILES, "Неизвестный компонент")
    counts = version_counts(old)
    for version, _ in entries:
        require(not counts[version.lstrip("v")], f"{filename}: версия {version} уже есть в trunk")
    require(old.count(MARKER) == 1, "Неизвестный шаблон файла")
    before, previous = old.split(MARKER)
    first = re.match(r'{% cut "\*\*(v?' + VERSION + r')\*\*" %}', previous)
    require(
        first and numeric(entries[-1][0]) > numeric(first[1]),
        "Версия не новее первой записи в trunk или изменился формат",
    )
    block = "".join(text for _, text in entries)
    require(blob(old) == base_sha, "Файл в GitHub main расходится с trunk")
    new_sha = blob(before + MARKER + block + previous)
    require(new_sha == file["sha"], "Итоговый файл отличается от ожидаемого")
    header = raw.split("\n", 4)
    require(
        len(header) == 5
        and header[0] == f"diff --git a/{filename} b/{filename}"
        and header[2:4] == [f"--- a/{filename}", f"+++ b/{filename}"]
        and (header[4][:-1] if header[4].endswith("\n") else header[4]) == file["patch"],
        "Различаются два представления diff",
    )
    index = re.fullmatch(r"index ([0-9a-f]{7,40})\.\.([0-9a-f]{7,40}) 100644", header[1])
    require(
        index and base_sha.startswith(index[1]) and new_sha.startswith(index[2]),
        "Изменился режим файла или контрольная сумма",
    )
    return first[1]


def unchanged(pr, final, imported=False):
    require(
        metadata(final, imported) == pr["head"]["sha"] and final["base"]["sha"] == pr["base"]["sha"],
        "За время проверки изменилась ревизия PR или main",
    )
