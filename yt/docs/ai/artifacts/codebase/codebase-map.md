# Навигатор по кодовой базе YT для автора документации

Карта помогает найти исходники по теме, имени команды или компоненту.
Можно начать с любого раздела, изменённого файла в PR, примера из статьи,
сообщения об ошибке или теста. Какие источники понадобятся и в каком
порядке их смотреть, зависит от вопроса.

- [Команды, прокси и C++ API](#команды-и-прокси)
- [Хранение и доступ к данным](#хранение-и-доступ-к-данным)
- [Вычисления, очереди и запросы](#вычисления-очереди-и-запросы)
- [Общие библиотеки и архитектура](#общие-библиотеки-и-архитектура)
- [Конфигурация и значения по умолчанию](#конфигурация-и-значения-по-умолчанию)
- [Клиенты и SDK](#клиенты-и-sdk)
- [CHYT, SPYT и YQL](#chyt-spyt-и-yql)
- [FLYT](#flyt)
- [Flow](#flow)
- [Развёртывание и другие интеграции](#развёртывание-и-другие-интеграции)
- [Поиск по коду](#поиск-по-коду)
- [Область применимости источников](#область-применимости-источников)

Пути с префиксом `yt/` указаны от корня Arcadia. Короткие имена файлов относятся к
каталогу в той же строке. Карта охватывает лишь часть кодовой базы.
Сведения о поведении продукта относятся к конкретной версии кода и тестов.

## Основная карта

### Команды и прокси

| Тема | Где находится код | Что ещё связано с темой |
| --- | --- | --- |
| Команды драйвера | Имена команд, версии API и типы входных и выходных данных зарегистрированы в `yt/yt/client/driver/driver.cpp` | В `yt/yt/client/driver/` файлы `*_commands.cpp` содержат обработчики команд. В `DoExecute` виден вызов клиента. В `yt/yt/ytlib/driver/` описана конфигурация нативного драйвера |
| HTTP-запросы | В `yt/yt/server/http_proxy/` файлы `api.cpp` и `context.cpp` отвечают за обработку запросов | Тесты прокси в `yt/yt/tests/integration/proxies/` |
| RPC-запросы | Контракт в `yt/yt_proto/yt/client/api/rpc_proxy/proto/api_service.proto`, клиент в `yt/yt/client/api/rpc_proxy/` | Регистрация сервиса в `yt/yt/server/rpc_proxy/`, обработчики методов в `yt/yt/server/lib/api_service/` |
| C++ API кластера | `yt/yt/client/api/client.h` и тематические интерфейсы в `yt/yt/client/api/` | Нативная реализация в `yt/yt/ytlib/api/native/`, реализация RPC в `yt/yt/client/api/rpc_proxy/`. Тесты для обоих вариантов в `yt/yt/tests/cpp/test_api/` |
| Кластерные сценарии | Интеграционные тесты в `yt/yt/tests/integration/` | Формирование команд в `yt/yt/tests/library/yt_commands.py`, настройка окружения в `yt/yt/tests/library/yt_env_setup.py` |

### Хранение и доступ к данным

| Тема | Контракт и реализация | Связанные исходники и тесты |
| --- | --- | --- |
| Кипарис, пути и атрибуты | `yt/yt/client/api/cypress_client.h`, `yt/yt/server/master/cypress_server/` | Тесты в `yt/yt/tests/integration/cypress/`. Для Sequoia — `yt/yt/server/cypress_proxy/` и `yt/yt/tests/integration/sequoia/` |
| Права доступа | `yt/yt/client/api/security_client.h` и `yt/yt/server/master/security_server/` | Проверка прав на узлы в `yt/yt/tests/integration/cypress/test_cypress_acls.py` |
| Аккаунты и квоты | Атрибуты аккаунта в `yt/yt/server/master/security_server/account_proxy.cpp`, перенос ресурсов в `yt/yt/client/api/accounting_client.h` | `yt/yt/tests/integration/master/test_accounts.py` |
| Схема, типы и чтение статических таблиц | `yt/yt/client/api/table_client.h`, `yt/yt/client/table_client/` и `yt/yt/ytlib/api/native/client_static_tables_impl.cpp` | Проверки схемы в `yt/yt/client/unittests/`, сценарии в `yt/yt/tests/integration/misc/test_schema.py` и `yt/yt/tests/integration/misc/test_tables.py` |
| Чанки | Метаданные в `yt/yt/server/master/chunk_server/`, хранение на узле в `yt/yt/server/node/data_node/` | `yt/yt/tests/integration/master/` и `yt/yt/tests/integration/node/` |
| Динамические таблицы | `yt/yt/client/api/dynamic_table_client.h` и `yt/yt/ytlib/api/native/client_dynamic_tables_impl.cpp` | Управление таблетами в `yt/yt/server/master/tablet_server/`, работа на узле в `yt/yt/server/node/tablet_node/`, тесты в `yt/yt/tests/integration/dynamic_tables/` |
| Запросы `select_rows` | Команда в `yt/yt/client/driver/table_commands.cpp`, выполнение в `yt/yt/library/query/` и `yt/yt/server/node/query_agent/` | `yt/yt/tests/integration/dynamic_tables/test_query.py`. Обработчик в Query Tracker зависит от выбранного [движка](#вычисления-очереди-и-запросы) |
| Транзакции | `yt/yt/client/api/transaction_client.h` и `yt/yt/ytlib/api/native/client_transactions_impl.cpp`. Файл `transaction_manager.cpp` есть и в `yt/yt/server/master/transaction_server/`, и в `yt/yt/server/node/tablet_node/` | Мастер-транзакции — `yt/yt/tests/integration/master/test_master_transactions.py`, таблетные транзакции — `yt/yt/tests/integration/dynamic_tables/test_tablet_transactions.py` |

### Вычисления, очереди и запросы

| Тема | Контракт и реализация | Связанные исходники и тесты |
| --- | --- | --- |
| Спецификация операции, параметры пула | `yt/yt/client/api/operation_client.h`, структуры в `yt/yt/ytlib/scheduler/config.h`, регистрация полей в `yt/yt/ytlib/scheduler/config.cpp` | Обработка в `yt/yt/server/scheduler/` и `yt/yt/server/controller_agent/`. Настройки самого планировщика в `yt/yt/server/lib/scheduler/config.h` |
| Планирование и выполнение операции | Распределение ресурсов в `yt/yt/server/scheduler/strategy/`, логика конкретного типа операции в `yt/yt/server/controller_agent/controllers/` | `yt/yt/tests/integration/scheduler/` и `yt/yt/tests/integration/controller/` соответственно |
| Запуск джоба | Подготовка окружения в `yt/yt/server/node/exec_node/`, работа с пользовательским процессом и потоками данных в `yt/yt/server/job_proxy/` | `yt/yt/tests/integration/node/test_job_proxy.py` и тест соответствующей операции |
| Очереди, потребители и продюсеры | `yt/yt/client/api/queue_client.h`, `yt/yt/client/queue_client/`. Автоматическая обрезка и экспорт очередей в `yt/yt/server/queue_agent/` | В `yt/yt/tests/integration/queues/` файл `test_api.py` охватывает API, а `test_queue_agent.py` — фоновую обработку |
| Kafka-прокси | `yt/yt/server/kafka_proxy/` | `yt/yt/tests/integration/kafka/` |
| Query Tracker | `yt/yt/client/api/query_tracker_client.h` и `yt/yt/ytlib/api/native/client_queries_impl.cpp` | Адаптеры в `yt/yt/server/query_tracker/` — `ql_engine.cpp`, `yql_engine.cpp`, `chyt_engine.cpp` и `spyt_engine.cpp`. Тесты QL и тестового движка в `yt/yt/tests/integration/queries/`, другие примеры — в [интеграциях](#chyt-spyt-и-yql) |

### Общие библиотеки и архитектура

| Область | Содержимое |
| --- | --- |
| `yt/yt/core/` | Общие примитивы C++, включая RPC, YSON, YPath, логирование и средства конкурентного выполнения |
| `yt/yt/library/<feature>/` | Прикладные библиотеки и их тесты |
| `yt/yt/client/<subsystem>/` и `yt/yt/ytlib/` | Клиентские типы и внутренние библиотеки соответственно. Связь между одноимёнными каталогами видна по вызовам и зависимостям |
| `yt/yt/server/<component>/` и `yt/yt/server/lib/` | Серверные компоненты и общие для них библиотеки |
| `yt/yt_proto/` и файлы `.proto` рядом с компонентами | Схемы сообщений и описания RPC |
| `yt/architecture/ya.make` | Перечень отдельных обзоров. Файлы `ARCHITECTURE.md` лежат рядом с реализацией, например `yt/yt/server/scheduler/ARCHITECTURE.md` |
| `yt/design-docs/` | Проектные предложения. Часть из них может быть ещё не реализована |

### Конфигурация и значения по умолчанию

| Вопрос | Полезные источники |
| --- | --- |
| Какие значения допускает параметр? | Тип поля, его регистрация и проверки допустимых значений. В C++ они обычно находятся в `config.h` и `config.cpp` |
| Что происходит, если параметр пропущен? | Значение по умолчанию в схеме и тесты для отсутствующего поля. Явно переданные `0`, пустая строка и `false` могут давать другой результат |
| Какое значение действует в конкретном окружении? | Код, который объединяет настройки SDK, параметры вызова и конфигурацию окружения. Для динамических настроек важна логика применения обновлений в работающем компоненте |
| Где заданы внутренние настройки? | В `yt/cfg/` находятся Freya, мониторинги и настройки развёртывания. Они могут переопределять значения из Open Source |

## Клиенты и SDK

### Python и CLI

| Тема | Где находится код |
| --- | --- |
| Команда `yt` и её аргументы | Регистрация подкоманд и связь с обработчиками в `yt/python/yt/cli/yt_binary.py`. Дополнительные обработчики в `yt/python/yt/wrapper/cli_impl.py` |
| Публичная функция и метод `YtClient` | В `yt/python/yt/wrapper/` за экспорт функций отвечает `client_api.py`, за выбор реализации — `client.py`. Условия сборки `client_impl.py` и `client_impl_yandex.py` заданы в `yt/python/yt/wrapper/ya.make` |
| Выбор транспорта | `yt/python/yt/wrapper/driver.py` направляет запросы `http` в `http_driver.py`, а `native` и `rpc` — в `native_driver.py`. Связь с C++ обеспечивают модули в `yt/yt/python/yt_driver_bindings/` и `yt/yt/python/yt_driver_rpc_bindings/` |
| Настройки клиента | `yt/python/yt/wrapper/default_config.py`, `yt/python/yt/wrapper/config.py` и `client_state.py`. На итоговые значения могут влиять переменные окружения, конфигурация экземпляра клиента и параметры вызова |
| Повторные попытки, транзакции, потоки данных | В `yt/python/yt/wrapper/` этим темам соответствуют `retries.py`, `transaction.py`, `transaction_commands.py`, `stream.py` и `response_stream.py` |
| Тесты и примеры | В `yt/python/yt/wrapper/tests/` есть тематические тесты, `test_driver.py` и `test_yt_cli.py`. Примеры в `yt/python/examples/` и `yt/python/yandex_examples/` |

### C++ и MapReduce

По заголовочным файлам примера можно отличить [C++ API кластера](#команды-и-прокси)
в `yt/yt/client/api/` от API клиента `yt/cpp/mapreduce/`. Тесты первого
находятся в `yt/yt/client/api/unittests/`. Таблица описывает клиент MapReduce.

| Тема | Путь |
| --- | --- |
| Сигнатуры, параметры операций и конфигурация | `yt/cpp/mapreduce/interface/` |
| Реализация вызовов | Общий код в `yt/cpp/mapreduce/client/`, реализации транспорта в `yt/cpp/mapreduce/http_client/` и `yt/cpp/mapreduce/rpc_client/` |
| Примеры и тесты | `yt/cpp/mapreduce/examples/tutorial/` и `yt/cpp/mapreduce/tests/`. Состав тестов для разных режимов сборки задан в `ya.make` |

### Java

| Тема | Путь |
| --- | --- |
| Публичный RPC-клиент | Интерфейс `ApiServiceClient` и реализация `ApiServiceClientImpl` в `yt/java/ytsaurus-client/`, общие типы в `yt/java/ytsaurus-client-core/` |
| Тесты и примеры | В модуле клиента есть `src/test`, `src/test-integration` и `src/test-multicell`. Вспомогательный код в `yt/java/ytsaurus-testlib/`, примеры в `yt/java/ytsaurus-client-examples/` |
| Старый клиент | `yt/java/ytclient/` и `yt/java/ytclient-core/`. В `yt/java/ytclient/ya.make` указано `NO_BUILD_IF(OPENSOURCE)` |
| JDBC | Параметры подключения и преобразования запросов на стороне драйвера в `yt/java/jdbc/` |

### Go

| Тема | Путь |
| --- | --- |
| Контракт клиента | `yt/go/yt/interface.go` и тематические файлы в `yt/go/yt/` |
| HTTP | Создание клиента в `yt/go/yt/ythttp/`, реализация в `yt/go/yt/internal/httpclient/` |
| RPC | Создание клиента в `yt/go/yt/ytrpc/`, реализация в `yt/go/yt/internal/rpcclient/` |
| MapReduce, схемы и сериализация | `yt/go/mapreduce/`, `yt/go/schema/`, `yt/go/ypath/`, `yt/go/yson/` |
| Тесты и примеры | `yt/go/yt/clienttest/` создаёт клиенты для тестов. Сценарии в `yt/go/yt/integration/` и соседних `*_test.go`, примеры в `yt/go/examples/` и `example_test.go` |

Общий интерфейс может включать методы, у которых для одного из транспортов
есть только заглушка. В тесте важен тип созданного клиента.

## Отдельные компоненты и интеграции

### CHYT, SPYT и YQL

| Сценарий | Реализация | Тесты и дополнительные источники |
| --- | --- | --- |
| CHYT, выполнение запроса | Сервер в `yt/chyt/server/`. Python API `ChytClient` и `execute` в `yt/python/yt/clickhouse/`. В `yt/chyt/client/` находятся протокол и прокси сервиса запросов | `yt/chyt/tests/server/`, включая `test_query_tracker.py`, и `yt/chyt/server/unittests/` |
| CHYT, запуск и управление кликой | Функция `start_clique` в `clickhouse.py` в `yt/python/yt/clickhouse/`. Общий API контроллера в `yt/chyt/controller/internal/api/`, логика клики в `yt/chyt/controller/internal/chyt/` | Обзор в `yt/chyt/controller/ARCHITECTURE.md`, тесты в `yt/python/yt/clickhouse/tests/` и `yt/chyt/controller/test/` |
| SPYT, запуск приложения и работа с таблицами | Модули в `yt/spark/spark-over-yt/` включают `spark-submit/`, `spark-cluster/`, `resource-manager/`, `data-source/` и `spyt-connect/`. Состав проекта задан в `yt/spark/spark-over-yt/settings.gradle.kts` | Тесты модулей в `src/test/`. Сквозные сценарии в `yt/spark/spark-over-yt/e2e-test/tests/`, включая `test_direct_submit.py` и `test_spyt_connect.py`. В `yt/spark/e2e/` находится отдельный проект |
| SPYT, Python API | В `yt/spark/spark-over-yt/spyt-package/src/main/python/spyt/` экспорт функций описан в `__init__.py`, подключение в `client.py`, прямой запуск в `direct_submit.py`, расширения в `extensions.py` | Примеры в `yt/spark/spark-over-yt/examples/` |
| YQL поверх YT | Планирование и доступ к данным в `yt/yql/providers/yt/`. За интеграцию с Query Tracker отвечает `yt/yt/server/query_tracker/yql_engine.cpp`. Код YQL-агента в `yt/yql/agent/`, плагина в `yt/yql/plugin/` | `yt/yql/tests/agent/` и `yt/yql/tests/sql/suites/` |

### FLYT

[FLYT](../../../ru/_includes/user-guide/data-processing/flyt/overview.md) — интеграция Apache Flink с YTsaurus.
Код и тесты находятся в отдельном репозитории
[ytsaurus/ytsaurus-flyt](https://github.com/ytsaurus/ytsaurus-flyt). Ссылки ведут в ветку `main`.
Набор параметров и возможностей в конкретном выпуске может отличаться.

| Тема | Реализация | Тесты и примеры |
| --- | --- | --- |
| [Коннектор для динамических таблиц](../../../ru/_includes/user-guide/data-processing/flyt/flink-connector-ytsaurus.md) | В [flink-connector-ytsaurus](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/flink-connector-ytsaurus/src/main/java/tech/ytsaurus/flyt/connectors/ytsaurus) параметры заданы в `common/YtConnectorOptions.java`. За чтение и поиск по ключу (lookup) отвечает `consumer/YtDynamicTableSource.java`, за запись — `producer/YtDynamicTableSink.java` | [YTsaurusDynamicTableFactoryTest](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/flink-connector-ytsaurus/src/test/java/tech/ytsaurus/flyt/connectors/ytsaurus/YTsaurusDynamicTableFactoryTest.java) проверяет настройку порядка записи. Тесты записи в таблицы собраны в [producer/](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/flink-connector-ytsaurus/src/test/java/tech/ytsaurus/flyt/connectors/ytsaurus/producer) |
| Очереди YT | [YTsaurusQueueDynamicTableFactory](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/flink-connector-ytsaurus/src/main/java/tech/ytsaurus/flyt/connectors/ytsaurus/YTsaurusQueueDynamicTableFactory.java) создаёт источник и приёмник для `ytsaurus-queue`. Реализация чтения в `consumer/queue/`, записи в `producer/queue/` | [Параметры чтения](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/flink-connector-ytsaurus/src/test/java/tech/ytsaurus/flyt/connectors/ytsaurus/YTsaurusQueueDynamicTableFactoryTest.java) и [параметры записи](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/flink-connector-ytsaurus/src/test/java/tech/ytsaurus/flyt/connectors/ytsaurus/YTsaurusQueueSinkFactoryTest.java) |
| [Формат YSON во Flink](../../../ru/_includes/user-guide/data-processing/flyt/flink-yson.md) | В [flink-yson](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/flink-yson/src/main/java/tech/ytsaurus/flyt/formats/yson) класс `YsonFormatFactory` создаёт кодировщик и декодировщик. Преобразования между `RowData` и YSON описаны в `RowDataToYsonConverters` и `YsonToRowDataConverters` | [YsonFormatDiscoveryTest](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/flink-yson/src/test/java/tech/ytsaurus/flyt/formats/yson/YsonFormatDiscoveryTest.java) проверяет, что Flink находит формат по имени `yson` |
| Запуск заданий PyFlink в операции Vanilla | Функция `launch_vanilla_job` в [launcher.py](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/python/src/ytsaurus_flyt/launcher.py). Режимы запуска описаны в [python/README.md](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/python/README.md) | [test_launcher.py](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/python/tests/test_launcher.py) и [примеры заданий](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/python/examples) |

### Flow

Правила проекта собраны в `yt/yt/flow/AGENTS.md`, инженерные договорённости —
в `yt/yt/flow/contracts/CONTRACTS.md`. Статус `Desired` обозначает целевое
поведение, которое может отличаться от текущего.

| Тема | Источники |
| --- | --- |
| Спецификация и выполнение пайплайна | В `yt/yt/flow/library/cpp/` спецификации описаны в `common/spec.h` и `common/dynamic_spec.h`, логика выполнения в `controller/` и `worker/`. Сценарии в `yt/yt/flow/tests/`, примеры в `yt/yt/flow/examples/` |
| Пользовательские вычисления | `yt/java/flow/`, `yt/go/flow/`, `yt/yt/flow/library/python/companion/`. Обмен с процессом вычисления описан в `yt/yt/flow/library/cpp/companion/proto/companion_service.proto` |
| Управление через API | Обёртка Python в `yt/python/yt/wrapper/flow_commands.py`, команды драйвера в `yt/yt/client/driver/flow_commands.cpp`, интерфейс C++ в `yt/yt/client/api/flow_client.h`, обработчики RPC в `yt/yt/server/lib/api_service/api_service_impl_flow.cpp` |
| YQL | `yt/yql/providers/ytflow/`, `yt/yql/tests/agent/test_ytflow.py` и `yt/yql/tests/sql/ytflow/` |
| Генерируемый справочник конфигурации | `yt/yt/flow/yandex/tools/generate_yson_struct_doc/README.md`. Источник типов и значений по умолчанию — C++, текстов — описания на русском и английском языках |

#### Пример удаления части спецификации Flow

В драйвере есть команда `remove_pipeline_spec`. Одноимённый метод Python
вызывает `flow_execute` с аргументом `flow_command="remove-pipeline-spec"`.

| Вопрос | Источник |
| --- | --- |
| Как изменится спецификация на кластере? | В `yt/yt/flow/tests/flow_execute/lib/flow_execute_test_base.py` тест `test_basics` проверяет ошибки и повторно читает спецификацию после удаления. Условия запуска для сборки из исходников заданы в `yt/yt/flow/tests/flow_execute/trunk/ya.make` |
| Какие аргументы передаёт Python? | В `yt/python/yt/wrapper/tests/test_flow_commands.py` тест `test_static_spec_remove_uses_flow_execute` подменяет отправку запроса и проверяет его аргументы |
| Где учитываются версия спецификации и состояние пайплайна? | Обработчик `remove-pipeline-spec` в `yt/yt/flow/library/cpp/controller/flow_executor.cpp`, тесты в `yt/yt/flow/library/cpp/controller/unittests/flow_executor_ut.cpp` |
| Какие компоненты участвуют в передаче команды? | `TFlowExecuteCommand` в `flow_commands.cpp`, метод `DoFlowExecute` в `yt/yt/ytlib/api/native/client_flow_impl.cpp` и обработчик RPC в `yt/yt/flow/library/cpp/controller/controller_service.cpp` |

### Развёртывание и другие интеграции

| Тема | Реализация | Связанные исходники и тесты |
| --- | --- | --- |
| Оператор Kubernetes | Описание ресурсов в `yt/k8s/operator/api/v1/`, контроллеры в `yt/k8s/operator/controllers/`, компоненты в `yt/k8s/operator/pkg/components/` | `yt/k8s/operator/test/` и соседние `*_test.go` |
| Провайдер Terraform | Регистрация в `yt/terraform-provider-ytsaurus/internal/provider/provider.go`, схемы и операции ресурсов в `yt/terraform-provider-ytsaurus/internal/resource/` | Приёмочные тесты в `yt/terraform-provider-ytsaurus/internal/acc/`, примеры в `yt/terraform-provider-ytsaurus/examples/` |
| Провайдер Airflow | `yt/airflow-provider/ytsaurus_airflow_provider/`. Операторы в `operators/`, подключение в `hooks/` | `yt/airflow-provider/tests/operators/` и `yt/airflow-provider/tests/integration/` |
| MCP-сервер | Группы инструментов в `yt/python/yt/mcp/lib/server.py`, реализация в `yt/python/yt/mcp/lib/tools/` | Выбор групп и фильтрация по режиму запуска в `yt/python/yt/mcp/bin/mcp_yt_server.py`. Тесты находятся в `yt/python/yt/mcp/lib/tests/` |

## Поиск по коду

Примеры команд рассчитаны на запуск из `yt/`. В аргументах `ast-index`
пути отсчитываются от каталога запуска.
Например, путь в строке «Структура файла» соответствует файлу
`yt/yt/server/http_proxy/config.h` от корня Arcadia.

### Структурный поиск

В известном проекте `ast-index` позволяет искать файлы, символы,
реализации и вызовы по локальному индексу.

| Что известно или нужно найти | Команда |
| --- | --- |
| Фрагмент имени | `../ya tool ast-index search PipelineSpec` |
| Точное имя файла | `../ya tool ast-index file --exact '<file-name>'` |
| Структура файла | `../ya tool ast-index outline yt/server/http_proxy/config.h` |
| Класс | `../ya tool ast-index class TApiDynamicConfig` |
| Функция | `../ya tool ast-index symbol get_pipeline_spec` |
| Определения и ссылки | `../ya tool ast-index refs GetPipelineSpec` |
| Использования символа | `../ya tool ast-index usages '<ExactSymbol>'` |
| Вызывающие функции | `../ya tool ast-index callers '<ExactFunction>'` |
| Реализации интерфейса | `../ya tool ast-index implementations '<InterfaceOrType>'` |

Для работы с индексом действуют ограничения `yt/docs/AGENTS.md`.
Индексация всего корня Arcadia запрещена.

| Состояние индекса | Служебные команды |
| --- | --- |
| Проверка версии и состояния в начале сессии | `../ya tool ast-index --force-update version` и `../ya tool ast-index stats` |
| Обновление существующего индекса, в том числе после смены ревизии или правок кода | `../ya tool ast-index update` |
| Создание отсутствующего индекса для нескольких проектов в `yt/` | `../ya tool ast-index rebuild -j 32 --sub-projects`. Для одного проекта флаг `--sub-projects` не нужен |

### Поиск по тексту

Fast Code Search подходит для строковых ключей, сообщений об ошибках и
поиска за пределами одного проекта. Пример запроса по имени команды Flow
в серверном индексе — `../ya tool cs 'remove-pipeline-spec' -m50`.

В известном файле или небольшом каталоге `rg` с явным путём учитывает
и локальные изменения, которых нет в серверной выдаче. Рекурсивный обход
от корня Arcadia запрещён.

## Область применимости источников

- **Версия.** Код в `trunk`, конкретной итерации PR и выпуске может
  различаться. Ревизия позволяет понять, к какому варианту относится вывод.
- **Сборка.** Для Public важны условия `OPENSOURCE` в `ya.make` и правила
  экспорта из `yt/docs/AGENTS.md`. Материалы для экспорта находятся
  в `yt/opensource/`. Внутренние настройки могут отличаться от публичных.
- **Клиент и транспорт.** Текст ошибки и значения параметров могут меняться
  в SDK или прокси. Версия Spark или ClickHouse тоже может влиять на результат.
- **Тесты.** Подмена серверного ответа позволяет проверить поведение клиента.
  Интеграционный тест описывает сценарий для заданного окружения. Факт
  прохождения теста подтверждают результаты запуска с учётом условий пропуска.
- **Противоречия.** Если источники расходятся, спорный фрагмент и ссылки на
  них можно вынести в вопрос автору компонента. Неподтверждённые утверждения
  и пометки `TODO: уточнить` в статью не попадают.

## Поддержание актуальности карты

В `yt/docs/a.yaml` действие `codebase-map-after-merge` проверяет пути и список
каталогов после изменений в `trunk`, попавших под фильтр. В него входят
`ya.make` внутри `yt/`, сам конфиг, карта, инвентарь, валидатор и его тест.
Перенос файла без изменения этих путей может пройти мимо проверки.
Валидатор не проверяет внешние ссылки на GitHub.
Раз в неделю `codebase-map-weekly` дополнительно проверяет, что после
содержательной ревизии прошло не больше 90 дней.

### Как указать путь

- Каждый проверяемый путь от корня Arcadia помести в отдельную пару обратных
  кавычек на одной строке. Для каталога добавь завершающий `/`.
  Корень `yt/` сам по себе не учитывается.
- Шаблоны с `<component>`, `[name]`, `{one,two}`, `*` или `?`
  проходят проверку синтаксиса. Их существование валидатор не проверяет.
  Закрывай скобки и не добавляй пробелы в шаблон.
- Блоки кода служат примерами команд. Путь внутри блока не попадает в число
  точных путей. Аргументы `ast-index outline` и `ast-index file` проверяются
  отдельно относительно `yt/`, в том числе в блоках кода.
  Избегай многострочного кода в обратных кавычках и вложенных блоков кода.

### Обновление инвентаря и проверка карты

Команды ниже предназначены для сопровождающих карты и выполняются из
корня чистой копии Arcadia на проверенной ревизии. Опция `--refresh-inventory`
обновляет список каталогов верхнего уровня `yt/` по `HEAD`. Если каталог
появился или исчез, при ревизии важны его назначение и затронутые разделы
карты.

```bash
./ya tool python3 yt/docs/ai/tools/check_codebase_map.py \
  --repo-root . --refresh-inventory
```

Дата `reviewed_on` в `yt/docs/ai/artifacts/codebase/codebase-map-inventory.json`
фиксирует полную содержательную ревизию. Механическое обновление списка
каталогов дату не меняет. Формат даты — `YYYY-MM-DD`. Опции `--reviewed-on`
и `--refresh-inventory` совместимы.

```bash
./ya tool python3 yt/docs/ai/tools/check_codebase_map.py \
  --repo-root . --reviewed-on YYYY-MM-DD
```

В `yt/docs/ai/tools/test_check_codebase_map.py` зафиксированы общее число
путей, число точных путей и отдельные примеры. При изменении состава карты
может потребоваться правка теста. Команды для локальной проверки совпадают
с командами еженедельного задания.

```bash
./ya tool python3 -m unittest discover \
  -s yt/docs/ai/tools -p 'test_check_codebase_map.py'
./ya tool python3 yt/docs/ai/tools/check_codebase_map.py \
  --repo-root . --max-review-age-days 90
```
