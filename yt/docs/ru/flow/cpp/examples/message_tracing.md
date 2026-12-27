# Трейсинг сообщений в {{product-name}} Flow (C++)

Пример показывает, как продолжить внешний трейс при обработке сообщения в {{product-name}} Flow. Python-продюсер отправляет три строки в очередь. C++-функция обработки убирает пробелы по краям текста и записывает результат в выходную очередь. [Исходный код]({{source-root}}/yt/yt/flow/examples/cpp/message_tracing)

## Как передаётся контекст {#trace-context}

Продюсер создаёт два спана `PublishMessage` с разными идентификаторами трейсов. Для каждого спана он сериализует W3C-контекст в строку `traceparent` и записывает её в колонку входной очереди. В третьей строке продюсер пропускает эту колонку. [Код продюсера]({{source-root}}/yt/yt/flow/examples/cpp/message_tracing/producer.py)

`TMessageTracingProcessFunction` передаёт входящий `traceparent` в `TryCreateMessageTraceContextGuard()`. Если входящий контекст семплирован, `NormalizeMessage` продолжает его трейс. Существующий `NTracing::TChildTraceContextGuard` создаёт вложенный спан `TrimText`. Оба гарда устанавливают и завершают свои спаны в пределах своей области видимости. Третья строка обрабатывается без спанов сообщения. Runtime начинает обработку с выключенным трейсингом, поэтому дочернему гарду не нужно условие: без семплированного контекста сообщения он не создаёт спан, даже если трейс эпохи семплирован. [API process function](../process-functions.md)

```text
PublishMessage
└── NormalizeMessage
    └── TrimText
```

В [pipeline.yson]({{source-root}}/yt/yt/flow/examples/cpp/message_tracing/pipeline.yson) адаптер `TProcessFunctionTransformOrderedSourceComputation` читает входную очередь через `TQueueSource`. `TSyncQueueSink` записывает стрим `normalized` в выходную очередь. Параметр `tracer.trace_probability = 0` выключает семплирование трейсов эпох. Для спанов сообщений действует флаг семплирования из `traceparent`.

## Запустите пример {#run-example}

Подготовьте корневой узел пайплайна, две смонтированные упорядоченные динамические таблицы с одним таблетом и консьюмера для входной очереди. Входная очередь содержит `id` типа `int64`, `text` типа `string` и необязательную строку `traceparent`. Выходная очередь содержит `id` и `text`. Обе очереди используют системные колонки `$timestamp` и `$cumulative_data_weight`. Полная схема и регистрация консьюмера показаны в [конфигурации yt-sync для теста]({{source-root}}/yt/yt/flow/examples/cpp/message_tracing/test/yt_sync.py).

Укажите в копии `pipeline.yson` параметры `cluster_url`, `proxy_role`, `path` и пути к очередям и консьюмеру. Для [запуска в Vanilla-операции](../../devops/vanilla/initial-deploy.md#enable) добавьте следующий блок. Используйте Jaeger gRPC-адрес того же бэкенда трейсинга, куда продюсер будет отправлять спаны по OTLP gRPC.

```yson
"vanilla" = {
    "enable" = %true;
    "pool" = "<pool>";
    "worker" = {"count" = 1;};
    "node_config" = {
        "jaeger" = {
            "service_name" = "message-tracing-worker";
            "collector_channel_config" = {"address" = "<jaeger_grpc_address>";};
        };
    };
};
```

Соберите и запустите пример из корня репозитория.

```bash
example=yt/yt/flow/examples/cpp/message_tracing
ya make -r "$example"
YT_FLOW_WAIT=0 "$example/message_tracing" --config /path/to/configured/pipeline.yson
```

Установите зависимости продюсера в окружении Python и отправьте сообщения во входную очередь.

```bash
python3 -m pip install ytsaurus-client opentelemetry-sdk opentelemetry-exporter-otlp-proto-grpc
python3 "$example/producer.py" \
    --proxy '<yt_http_proxy>' \
    --input-queue //path/to/input_queue \
    --otlp-endpoint '<otlp_grpc_endpoint>'
```

Продюсер выведет два идентификатора трейсов. По каждому из них бэкенд трейсинга покажет цепочку `PublishMessage → NormalizeMessage → TrimText`. В выходной очереди появятся строки `(1, "alpha")`, `(2, "beta")` и `(3, "gamma")`.

## Тесты {#tests}

Интеграционный тест запускает пайплайн на локальном кластере и проверяет три записи в выходной очереди. Модульный тест с записывающим экспортёром проверяет идентификаторы трейсов и связи четырёх спанов Flow.

```bash
ya test yt/yt/flow/examples/cpp/message_tracing
```

## Реализация функции обработки {#process-function}

{% code '/yt/yt/flow/examples/cpp/message_tracing/lib/message_tracing_process_function.cpp' lang='cpp' %}
