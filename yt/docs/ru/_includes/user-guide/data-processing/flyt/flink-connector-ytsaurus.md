# Apache Flink Connector {{product-name}}

Apache Flink Connector {{product-name}} — это коннектор для потоковой и пакетной обработки данных на Apache Flink. Поддерживает запись, чтение ограниченных потоков и Lookup-операции для [сортированных динамических таблиц](../../../../user-guide/dynamic-tables/sorted-dynamic-tables.md), а также непрерывное чтение и запись в [очереди](../../../../user-guide/dynamic-tables/queues.md) {{product-name}}.

Исходный код коннектора доступен на [GitHub](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/flink-connector-ytsaurus).

Документация коннектора состоит из статей:

- [Обзор](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md) — возможности коннектора, установка и принципы работы;
- [Быстрый старт](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md) — пошаговый запуск первой джобы, которая записывает данные в динамическую таблицу;
- [Примеры](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md) — конфигурации для записи в таблицы, Lookup-операций и работы с очередями;
- [Справочник](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md) — параметры коннекторов `ytsaurus` и `ytsaurus-queue`, формат схемы и способы аутентификации.

## Возможности {#features}

- запись в динамические таблицы {{product-name}} — поддержка потоковой записи данных; базовый сценарий приведён в разделе [Быстрый старт](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md);
- чтение и запись в очереди {{product-name}}, в том числе чтение через зарегистрированного консьюмера. Подробнее см. в разделе [Работа с очередями](#queues);
- автоматическое создание таблиц — таблицы создаются автоматически перед записью, если они не существуют;
- предварительное решардирование таблиц — настраиваемые стратегии решардирования таблиц для оптимальной производительности. Подробнее см. в разделе [Решардирование таблиц](#table-resharding);
- партиционирование данных — поддержка партиционирования различной гранулярности: час, день, неделя, месяц, год. Подробнее см. в разделе [Партиционирование данных](#data-partitioning);
- синхронные и асинхронные Lookup-операции — поддержка обоих режимов выполнения Lookup-операций из динамических таблиц {{product-name}}. Подробнее см. в разделе [Lookup-операции](#lookup-operations);
- кеширование Lookup-запросов — поддержка стратегий кеширования `FULL` и `PARTIAL` для оптимизации производительности. Подробнее см. в разделе [Lookup-операции](#lookup-operations);
- поддержка Lookup из нескольких кластеров — возможность выполнять Lookup из нескольких кластеров {{product-name}} в зависимости от доступности. Пример см. в разделе [Конфигурация с Lookup из нескольких кластеров](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#example-multicluster-lookup);
- отслеживаемые поля — возможность отслеживать значения полей через метрики.

## Установка {#installation}

{% note info %}

Коннектор требует Java 11 и выше и выпускается в двух версиях:
- 1.x — для Apache Flink {{flink-version}};
- 2.x — для Apache Flink {{flink-2-version}}.

{% endnote %}

Замените `connectorVersion` на актуальную версию со страницы [Maven Central](https://central.sonatype.com/artifact/tech.ytsaurus.flyt.connectors.ytsaurus/flink-connector-ytsaurus).

{% list tabs %}

- Maven

  ```xml
  <dependency>
      <groupId>tech.ytsaurus.flyt.connectors.ytsaurus</groupId>
      <artifactId>flink-connector-ytsaurus</artifactId>
      <version>${connectorVersion}</version>
      <classifier>all</classifier>
  </dependency>
  ```

- Gradle

  ```kotlin
  implementation("tech.ytsaurus.flyt.connectors.ytsaurus:flink-connector-ytsaurus:$connectorVersion:all")
  ```

{% endlist %}

## Партиционирование данных {#data-partitioning}

Коннектор поддерживает автоматическое партиционирование данных на основе полей с временными метками.

Чтобы настроить партиционирование, укажите столбец с датой или временем в параметре `partition-key` и выберите нужную гранулярность в параметре `partition-scale`. Коннектор будет автоматически вычислять значение партиции по значению указанного поля. Поддерживаемые значения `partition-scale` перечислены в [справочнике](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md#supported-partition-scales). Рабочую конфигурацию см. в разделе [Партиционирование](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#partitioning-example).

## Решардирование таблиц {#table-resharding}

Коннектор поддерживает автоматическое решардирование таблиц при их создании. Решардирование позволяет задать количество таблетов заранее — фиксированно или на основе статистики уже существующих партиций. Это помогает равномерно распределить нагрузку на запись с самого начала. Пример настроек см. в разделе [Решардирование](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#resharding-example).

### Стратегии решардирования {#resharding-strategies}

- **`NONE`** — отключить решардирование
- **`FIXED`** — решардирование с фиксированным количеством таблетов
- **`LAST_PARTITIONS`** — решардирование на основе среднего количества таблетов в последних N партициях

## Lookup-операции {#lookup-operations}

Коннектор поддерживает как синхронные, так и асинхронные Lookup-операции с возможностью кеширования. Lookup-операции используются для обогащения потока данными из внешней таблицы по ключу. В терминах SQL это соответствует сценарию `Lookup Join`. Подробнее о lookup join см. в разделе [{#T}](../../../../user-guide/dynamic-tables/dyn-query-language.md#joins).

Этот раздел относится к сценарию обогащения потока данными из {{product-name}}. Если вам нужен базовый сценарий записи данных, достаточно выполнить шаги из раздела [Быстрый старт](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md). Пример обогащения потока см. в разделе [Lookup Join](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#lookup-example).

### Методы Lookup {#lookup-methods}

- **`LOOKUP`** — стандартная Lookup-операция
- **`SELECT`** — Lookup-операция на основе SELECT запроса

### Типы кеша {#lookup-cache-types}

- **`NONE`** — без кеширования
- **`PARTIAL`** — частичное кеширование с настраиваемым размером и TTL
- **`FULL`** — полное кеширование таблицы с периодической или плановой перезагрузкой

## Работа с очередями — упорядоченными динамическими таблицами {#queues}

Чтобы непрерывно читать сообщения из очереди {{product-name}} и записывать их в неё, укажите `'connector' = 'ytsaurus-queue'`.

[Очередь](../../../../user-guide/dynamic-tables/queues.md#data_model) — это упорядоченная динамическая таблица. Она состоит из партиций, каждая партиция — отдельный таблет. Позицию чтения хранит консьюмер: для каждой партиции он запоминает оффсет — номер первой непрочитанной строки.

Примеры записи в очередь и чтения через консьюмер см. в разделе [Работа с очередями](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#queues), параметры — в разделе [Параметры очередей](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md#queue-options).

### Форматы сообщений {#queue-formats}

Режим чтения задаётся параметром `scan.read-mode`, режим записи — `sink.write-mode`:

- `ROW` — режим по умолчанию, используется с `format = 'yson'`. Поля и типы Flink задаются в `CREATE TABLE`. Имена полей должны совпадать с именами столбцов очереди, а типы — быть совместимы. При записи коннектор получает схему из атрибута `@schema` существующей очереди.
- `COLUMN` — сообщение хранится целиком в одном строковом столбце очереди. Поля Flink-таблицы описывают содержимое сообщения. Столбец задаётся через `scan.value-column` или `sink.value-column`. Можно использовать, например, `json`, `csv` или `avro`.

В режиме `COLUMN` источник может распаковывать сообщения по значению столбца `scan.codec-column`. Поддерживаются `none` и `zstd_1`–`zstd_21`. Без этого параметра декомпрессия отключена. Приёмник записывает несжатые сообщения.

### Распределение записей по партициям {#queue-partitioning}

По умолчанию партицию для записи выбирает {{product-name}}. Чтобы распределять сообщения по ключу, укажите `DISTRIBUTED BY HASH (id)` или сокращённую форму `DISTRIBUTED BY (id)` в `CREATE TABLE` между списком столбцов и `WITH`. Ключ может состоять из нескольких полей, например `DISTRIBUTED BY HASH (id, message)`.

В ключ можно включить физические поля Flink-таблицы типов `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `BOOLEAN`, `CHAR` и `VARCHAR`, включая `STRING`. Распределение по ключу работает в режимах `ROW` и `COLUMN`.

При запуске приёмник считывает число таблетов очереди и использует его как число партиций. Секция `INTO n BUCKETS` не поддерживается. Сообщения с одинаковым ключом направляются в одну партицию независимо от `sink.parallelism`.

### Оффсеты и восстановление {#queue-offsets}

С параметром `consumer-path` первое чтение начинается с оффсетов, сохранённых в консьюмере. Это правило действует и для новых партиций. Если для партиции нет оффсета, чтение начинается с первой доступной строки. Консьюмер должен быть заранее зарегистрирован для очереди в том же кластере. Коннектор не создаёт и не регистрирует его, а также не меняет настройку `vital`.

Без `consumer-path` коннектор читает очередь напрямую. Начальная позиция задаётся через `scan.startup.mode`: `EARLIEST` — первая доступная строка, `LATEST` — текущий конец партиции, `SPECIFIC` — заданные оффсеты. Эти параметры нельзя указывать вместе с `consumer-path`.

При восстановлении из checkpoint или savepoint используются оффсеты из состояния Flink. Они имеют приоритет над текущими оффсетами консьюмера и настройками начальной позиции. Если нужные строки уже удалены, `scan.trimmed-offset-policy = 'FAIL'` останавливает чтение. Значение `SKIP` позволяет продолжить с первой доступной строки с пропуском удалённых данных.

После успешного checkpoint каждый reader асинхронно сохраняет свои оффсеты в консьюмере. Ошибки RPC записываются в лог и увеличивают счётчик `commitsFailed`, но не останавливают источник. Неудачная попытка не повторяется; следующий завершённый checkpoint позволяет сохранить более свежие оффсеты. Успешные сохранения учитываются в `commitsSucceeded`.

## Что дальше {#whats-next}

- [Быстрый старт](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md) — пошаговый запуск первой джобы, которая записывает данные в динамическую таблицу;
- [Сортированные динамические таблицы](../../../../user-guide/dynamic-tables/sorted-dynamic-tables.md) — подробнее об устройстве таблиц, с которыми работает коннектор;
- [Очереди {{product-name}}](../../../../user-guide/dynamic-tables/queues.md) — консьюмеры, оффсеты и автоматическая очистка очередей;
- [YSON-форматтер для Flink](../../../../user-guide/data-processing/flyt/flink-yson.md) — если нужна работа с YSON напрямую в задачах Flink;
- {% if audience == "public" %}[Java-клиент {{product-name}}](../../../../api/java/examples.md){% else %}[Java-клиент {{product-name}}](https://ytsaurus.tech/docs/ru/api/java/examples){% endif %} — низкоуровневый API, на котором построен коннектор.
