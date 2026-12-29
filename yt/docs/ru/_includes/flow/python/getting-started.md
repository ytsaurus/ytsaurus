# Быстрый старт в {{product-name}} Flow (Python)

Поддержка вычислений на Python во Flow реализуется через механизм [компаньонов](../../../flow/concepts/glossary.md#companion). Python-код выполняется в отдельном gRPC-процессе, который взаимодействует с C++ [воркером](../../../flow/concepts/glossary.md#worker).

[Исходный код Python SDK для Flow]({{source-root}}/yt/yt/flow/library/python/companion)

[Примеры]({{source-root}}/yt/yt/flow/examples/python)

Объекты, общие для джобов одного процесса Python, описаны в статье [Ресурсы companion](../../../flow/python/resources.md). Обработчикам также доступны [общие HTTP-клиенты](../../../flow/python/http-client.md).

## Архитектура приложения {#architecture}

Любой [пайплайн](../../../flow/concepts/glossary.md#pipeline) Flow состоит из трёх составных частей:
- `Runner` — запускает пайплайн и устанавливает новую версию [спеки](../../../flow/concepts/glossary.md#spec-and-dynamic-spec).
- `Controller` — управляет работой пайплайна.
- `Worker` — выполняет непосредственно обработку данных.

## Pipeline API {#pipeline-api}

Класс `Pipeline` регистрирует [компьютейшены](../../../flow/concepts/glossary.md#stream-and-computation) и запускает Python-компаньон. В примере [Word Count](../../../flow/python/examples/wordcount.md) обработчик и точка входа находятся в одном файле.

{% code '/yt/yt/flow/examples/python/word_count/__main__.py' lang='python' %}

Декоратор регистрирует функцию под идентификатором `"mapper"`. Он совпадает с ключом компьютейшена в статической [спеке](../../../flow/concepts/glossary.md#spec-and-dynamic-spec). Обработчик получает YSON-словарь по ключу сообщения и увеличивает `count` на месте. SDK сохраняет изменённый словарь в конце батча. Проверка `__name__` позволяет [юнит-тесту](../../../flow/python/testing.md#word-count-harness) импортировать обработчик без запуска пайплайна.

## Computation и SourceComputation {#computation-and-source}

Для Transform или Swift Map используйте `@pipeline.computation(id)`. Для упорядоченного источника передайте декоратору `source=True`. Выберите соответствующий класс воркера в спеке. Классы перечислены в разделе [SourceComputation](../../../flow/python/computation.md#sourcecomputation), а обработчик источника показан в примере [Shuffle](../../../flow/python/examples/shuffle.md).

## Process Function {#process-function}

Используйте синхронную функцию для обработки одного сообщения или батча сообщений. Если вам также нужны таймеры, используйте класс с соответствующими методами для сообщений и таймеров. Оба варианта описаны в разделе [Process Function](../../../flow/python/computation.md#process-function).

## Фильтрация сообщений {#message-filtering}

В компьютейшене-источнике передайте `distribute=False` в `output.emit(...)`. Сообщение не попадёт в следующие компьютейшены, но будет учтено при расчёте вотермарка. Подробнее в разделе [Флаг distribute](../../../flow/python/distribute.md).

## Node companion {#node-companion}

Точка входа вызывает `pipeline.run()`. Поведение зависит от того, как запущен процесс.

- При запуске с хоста без переменных `YT_FLOW_MODE` и `YT_FLOW_COMPANION_CONFIG` вызов обогащает спеку и передаёт управление `flow_server`. См. [Запуск пайплайна](#launch).
- В джобе воркера или контроллера `flow_server` задаёт обе переменные, а `pipeline.run()` запускает gRPC-сервер компаньона.

Один бинарь запускает пайплайн и работает компаньоном в джобе.

## CPU-параллелизм компаньона {#companion-process-count}

Python-компаньон умеет масштабироваться на несколько ядер CPU: при старте он форкается на `N` процессов-интерпретаторов, которые слушают **один и тот же** gRPC-порт с опцией `SO_REUSEPORT`. Ядро Linux раскидывает входящие RPC между ними, и каждый процесс обрабатывает свои батчи под собственным GIL — это даёт почти линейный прирост производительности на N ядрах. По умолчанию (`companion_process_count = 0`) фан-аут включается только при наличии конечной CPU-квоты cgroup; без явного лимита (`unlimited`/нечитаемо — типичная ситуация в dev/CI-контейнере) компаньон остаётся однопроцессным.

`N` берётся из `companion_process_count` в конфиге компаньона:

- `0` (по умолчанию) — автоматический подбор по CPU-квоте cgroup: `ceil(quota)`, ограниченный сверху 16. Без конечной квоты — `1` (без форков).
- `>0` — явное значение (также ограничивается сверху 16). `1` возвращает однопроцессное поведение (без форков, без `SO_REUSEPORT`).

{% note warning %}

Потребление памяти может вырасти пропорционально количеству интерпретаторов: каждый процесс держит собственную копию загруженного пайплайна и любых используемых в нём объектов. При увеличении `companion_process_count` соответствующим образом увеличьте `memory_limit` компаньона.

{% endnote %}

## Сборка с ya make {#build}

Проект с Python-компаньоном собирается через `ya make`. В `ya.make` файле необходимо указать зависимости на Python SDK:

```
PEERDIR(
    yt/yt/flow/library/python/companion
)
```

{% if audience == "internal" %}

Полный `__main__.py` рабочего пайплайна [`python_vanilla_shuffle`]({{source-root}}/yt/yt/flow/yandex/dev/pipelines/python_vanilla_shuffle) выглядит так:

{% code '/yt/yt/flow/yandex/dev/pipelines/python_vanilla_shuffle/__main__.py' lang='python' %}

{% endif %}

## Запуск пайплайна {#launch}

Для запуска своего пайплайна подготовьте его таблицы и очереди на кластере и укажите параметры окружения в конфиге. В Word Count тест заполняет настройки кластера и пайплайна и подставляет пути к очереди и консьюмеру в `examples/python/word_count/test/pipeline.yson`. Для ручного запуска укажите эти значения и подготовьте входную очередь и консьюмер.

Подставьте в команду пути к своему бинарю и конфигу.

```bash
./my_pipeline --config /path/to/pipeline.yson --flow-bin /path/to/flow_server
```

Здесь происходит следующее:

- Python-бинарь (он линкует `library/python/companion`) читает `pipeline.yson`, обогащает спеку — прописывает в неё *самого себя* как Python-компаньон, который `flow_server` доставит в джобу, — и записывает расширенный конфиг.
- После этого он через `execv` передаёт управление указанному `flow_server` (`flow_server --config <расширенный конфиг>`).

`flow_server` не встроен в Python-бинарь: так пайплайн остаётся лёгким, а версию `flow_server` выбирает тот, кто запускает пайплайн. Без `--flow-bin` раннер берёт путь из переменной окружения `YT_FLOW_BIN`. Чтобы собрать Word Count и `flow_server`, выполните команду из корня Аркадии.

```bash
cd yt/yt/flow
ya make examples/python/word_count bin/flow_server
```

Чтобы запустить [юнит-тест Word Count](../../../flow/python/testing.md#word-count-harness), выполните `ya make -t unittests` из `yt/yt/flow/examples/python/word_count`. Тест проверяет обработчик локально без кластера.

Весь запуск выполняет именно `flow_server`: он валидирует спеку, при необходимости создаёт vanilla-операцию, **устанавливает спеку пайплайна** (`set-pipeline-specs`) и стартует пайплайн. Python-сторона только *строит* и обогащает спеку и никогда не устанавливает её напрямую.

### Блок `vanilla` {#vanilla}

Если в `pipeline.yson` задан блок `vanilla` с `enable = %true`, `flow_server` запускает пайплайн как одну YT vanilla-операцию (контроллер + воркеры) и доставляет Python-бинарь в джобу как компаньон. Это запуск «одной кнопкой» — отдельно поднятый `flow_server` не нужен.

```yson
{
    "cluster_url" = "{{flow-example-cluster}}";
    "path" = "//home/flow-dev/python-vanilla-shuffle/pipeline";
    "spec" = { ... };
    "vanilla" = {
        "enable" = %true;
        "pool" = "yt-dev";
        "controller" = {
            "count" = 1;
            "cpu_limit" = 4;
            "memory_limit" = 12884901888;
        };
        "worker" = {
            "count" = 5;
            "cpu_limit" = 4;
            "memory_limit" = 12884901888;
        };
    };
}
```

Обязательные параметры: `pool` и `worker.count`. Для остальных полей (`cpu_limit`, `memory_limit`, число контроллеров и т. д.) есть разумные значения по умолчанию — полный список полей и их описание см. в [TVanillaConfig](../../../flow/generated_docs/all_yson_structs.md#NYT_NFlow_TVanillaConfig) и [TVanillaTaskConfig](../../../flow/generated_docs/all_yson_structs.md#NYT_NFlow_TVanillaTaskConfig).

### Обновление спеки запущенного пайплайна {#release}

`flow_server` — единственный компонент, который устанавливает спеку пайплайна; Python-сторона спеку только строит. Поэтому процесс выкатки изменений в уже запущенный пайплайн такой:

1. Пересобрать Python-бинарь (`ya make ...`).
2. Снова запустить `./my_pipeline --config pipeline.yson --flow-bin <flow_server>`.

`flow_server` заново установит спеку и стартует пайплайн. Для vanilla-запуска используется стратегия make-before-break: новая операция подготавливается (бинарь загружается в YT-кэш), пока старая операция продолжает работать, после чего происходит переключение — старая операция завершается, и стартует уже подготовленная новая. Способом завершения старой операции управляет переменная окружения `YT_FLOW_GRACEFUL_UPDATE`: `1` (по умолчанию) — пайплайн останавливается (`stop`), `0` — ставится на паузу (`pause`).

## См. также

- [Computation (Python)](../../../flow/python/computation.md)
- [Работа со стейтами (Python)](../../../flow/python/state.md)
- [Примеры](../../../flow/python/examples/wordcount.md)
- [Companion](../../../flow/concepts/companion.md)
