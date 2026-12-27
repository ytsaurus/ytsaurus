## См. также

- [Быстрый старт (C++)](../../../../flow/cpp/getting-started.md)
- [Таймеры](../../../../flow/concepts/timers.md)
- [Stateful processing](../../../../flow/concepts/stateful.md)

Все эти объекты необходимо создать в {{product-name}}, перед тем как [запускать работу пайплайна](../../../../flow/devops/index.md#launch-flow).

{% if audience == "internal" %}

Для создания объектов можно воспользоваться библиотекой [YtSync](../../../../pando/index.md). Она позволяет лаконично описать объекты и их отличия между разными [окружениями](../../../../flow/concepts/glossary.md#environment) и выполнять операции создания, обновления, [миграции](../../../../flow/concepts/glossary.md#migration) (в ряде случаев).

В данном примере продемонстрировано использование режима easy mode, подробную документацию по которому можно найти [здесь](../../../../pando/yt_sync/stages_specification.md).

Исходники примера с использованием `YtSync` лежат в [tools/yt_sync]({{source-root}}/yt/yt/flow/examples/cpp/wait_click_join/tools/yt_sync):

- [queues.py]({{source-root}}/yt/yt/flow/examples/cpp/wait_click_join/tools/yt_sync/queues.py) &mdash; описание очередей, консьюмеров и продюсеров.
- [tables.py]({{source-root}}/yt/yt/flow/examples/cpp/wait_click_join/tools/yt_sync/tables.py) &mdash; описание таблицы профилей `state`.
- [pipelines.py]({{source-root}}/yt/yt/flow/examples/cpp/wait_click_join/tools/yt_sync/pipelines.py) &mdash; описание пайплайна.
- [stages.py]({{source-root}}/yt/yt/flow/examples/cpp/wait_click_join/tools/yt_sync/stages.py) &mdash; глобальные настройки для окружений.
- [\_\_main\_\_.py]({{source-root}}/yt/yt/flow/examples/cpp/wait_click_join/tools/yt_sync/__main__.py) &mdash; main программы, сводящийся к вызову одной библиотечной функции.

{% endif %}
