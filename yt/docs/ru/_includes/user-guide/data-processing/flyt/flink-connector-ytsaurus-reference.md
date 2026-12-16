# Справочник Apache Flink Connector {{product-name}}

В статье описаны параметры коннекторов `ytsaurus` и `ytsaurus-queue`, формат схемы таблицы и способы аутентификации. Принципы работы коннектора описаны в [обзоре](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md), готовые конфигурации — в [примерах](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md).

## Параметры конфигурации {#configuration-options}

<!--Коннектор {{product-name}} поддерживает широкий набор параметров конфигурации для настройки его поведения.

Ниже параметры сгруппированы по назначению. Для большинства сценариев записи и Lookup требуется указать путь к таблице через `path`. В конфигурациях с несколькими кластерами вместо `path` используется `path-map`.

В разделе описаны:-->

- [Общие параметры подключения и аутентификации](#auth-options);
- [Общие параметры записи](#transaction-performance-options);
- [Параметры коннектора `ytsaurus`](#ytsaurus-options);
- [Параметры `ytsaurus-queue`](#queue-options).

### Общие параметры подключения и аутентификации {#auth-options}

| Параметр | Тип | По умолчанию | Описание |
|----------|-----|--------------|----------|
| `proxy` | String | — | Адрес прокси {{product-name}} |
| `path` | String | — | Путь к таблице или очереди {{product-name}} |
| `credentials-source` | String | — | Метод аутентификации (`options`, `env`, `your-custom-provider`) |
| `username` | String | — | Имя пользователя (при использовании источника учётных данных `options`) |
| `token` | String | — | Токен (при использовании источника учётных данных `options`) |
| `use-tls` | Boolean | `false` | Использовать HTTPS для обнаружения RPC-прокси |

При записи и работе с очередями укажите `proxy` и `path`. Для Lookup задайте либо `proxy` и `path`, либо `path-map`.

### Общие параметры записи {#transaction-performance-options}

| Параметр | Тип | По умолчанию | Описание |
|----------|-----|--------------|----------|
| `rows-in-modification-limit` | Integer | `1000` | Максимальное количество строк в одной модификации |
| `rows-in-transaction-limit` | Integer | `99000` | Максимальное количество строк в транзакции |
| `flush-modification-period` | Duration | `1 s` | Интервал отправки модификации |
| `commit-transaction-period` | Duration | `10 s` | Период фиксации транзакций |
| `transaction-timeout` | Duration | `5 min` | Таймаут транзакции |
| `preserve-write-order` | Boolean | `true` | Нумеровать модификации в транзакции, чтобы {{product-name}} применял их в порядке отправки. При `false` модификации отправляются без номеров, и RPC-прокси применяет их в порядке поступления |
| `retry-strategy` | Enum | `EXPONENTIAL` | Стратегия попыток записи (`EXPONENTIAL`, `NO_RETRY`) |

### Параметры коннектора ytsaurus {#ytsaurus-options}

#### Обязательные параметры {#required-options}

| Параметр | Тип | Описание |
|----------|-----|----------|
| `schema` | String | Определение схемы в формате YSON для таблицы {{product-name}}. См. [Определение схемы](#schema-definition) |

#### Конфигурация пути {#path-configuration}

| Параметр | Тип | По умолчанию | Описание                                                                   |
|----------|-----|--------------|----------------------------------------------------------------------------|
| `path-map` | Map<String, String> | - | Map соответствия кластер–путь к таблице для Lookup из нескольких кластеров |

#### Конфигурация таблицы {#table-configuration}

| Параметр | Тип | По умолчанию | Описание                                         |
|----------|-----|--------------|--------------------------------------------------|
| `optimize-for` | Enum | - | Режим оптимизации таблицы (`LOOKUP`, `SCAN`)     |
| `primary-medium` | Enum | - | primary-medium таблицы (`DEFAULT`, `SSD_BLOBS`)  |
| `tablet-cell-bundle` | String | - | Название бандла                                  |
| `enable-dynamic-store-read` | Boolean | `true` | Атрибут чтения из динамического хранилища        |
| `custom-attributes` | String | - | Пользовательские атрибуты таблицы в формате YSON |

#### Параметры партиционирования {#partitioning-options}

| Параметр | Тип | По умолчанию | Описание                                                                                                        |
|----------|-----|--------------|-----------------------------------------------------------------------------------------------------------------|
| `partition-key` | String | - | Имя столбца, по которому будет выполняться партиционирование                                                    |
| `partition-scale` | Enum | - | Гранулярность партиционирования (`HOUR`, `HOUR_T`, `DAY`, `WEEK`, `MONTH`, `SHORT_MONTH`, `YEAR`, `SHORT_YEAR`) |
| `partition-ttl-day-cnt` | Integer | - | Количество дней хранения партиции                                                                               |
| `partition-ttl-in-days-from-creation` | Integer | - | TTL в днях с момента создания партиции                                                                          |
| `min-partition-ttl` | Integer | `20` | Минимальный TTL партиции в днях                                                                                 |

#### Поддерживаемые масштабы партиций {#supported-partition-scales}

- `HOUR` — почасовые партиции (формат: `YYYY-MM-DD HH:00:00`)
- `HOUR_T` — почасовые партиции с разделителем T (формат: `YYYY-MM-DDTHH:00:00`)
- `DAY` — ежедневные партиции (формат: `YYYY-MM-DD`)
- `WEEK` — еженедельные партиции (формат: `YYYY-MM-DD` с датой понедельника)
- `MONTH` — ежемесячные партиции (формат: `YYYY-MM-01`)
- `SHORT_MONTH` — короткие ежемесячные партиции (формат: `YYYY-MM`)
- `YEAR` — ежегодные партиции (формат: `YYYY-01-01`, то есть первый день года)
- `SHORT_YEAR` — короткие ежегодные партиции (формат: `YYYY`)

#### Параметры решардирования {#resharding-options}

| Параметр | Тип | По умолчанию | Описание                                                      |
|----------|-----|--------------|---------------------------------------------------------------|
| `reshard.strategy` | Enum | `NONE` | Стратегия решардирования (`NONE`, `FIXED`, `LAST_PARTITIONS`) |
| `reshard.tablet-count` | Integer | - | Количество таблетов при решардировании                        |
| `reshard.uniform` | Boolean | `false` | Использовать ли uniform при партиционировании                 |
| `reshard.last-partitions-count` | Integer | `7` | Количество партиций для анализа в стратегии `LAST_PARTITIONS` |

#### Параметры транзакций {#table-transaction-options}

| Параметр | Тип | По умолчанию | Описание                                             |
|----------|-----|--------------|------------------------------------------------------|
| `transaction-atomicity` | Enum | - | Уровень атомарности транзакции                       |

#### Параметры Lookup-операции {#lookup-options}

| Параметр | Тип | По умолчанию | Описание                                                                                                                                                                                               |
|----------|-----|--------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `lookup.async` | Boolean | `false` | Включить асинхронный Lookup                                                                                                                                                                            |
| `lookup-method` | Enum | `LOOKUP` | Метод Lookup (`LOOKUP`, `SELECT`). Метод `LOOKUP` работает только с ключевыми столбцами, но обеспечивает лучшую производительность. Метод `SELECT` работает с любыми столбцами, но работает медленнее. |
| `cluster-pick-strategy` | String | `FirstAvailableClusterPickStrategy` | Стратегия выбора кластера в конфигурации с несколькими кластерами. Можно указать собственную реализацию стратегии.                                                                                     |

#### Параметры кеша для Lookup-операции {#lookup-cache-options}

| Параметр | Тип | По умолчанию | Описание                                               |
|----------|-----|--------------|--------------------------------------------------------|
| `lookup.cache` | Enum | `NONE` | Тип кеша (`NONE`, `PARTIAL`, `FULL`)                   |
| `lookup.partial-cache.max-rows` | Long | - | Максимальное количество строк в partial кеше           |
| `lookup.partial-cache.expire-after-write` | Duration | - | Время жизни кеша после записи                          |
| `lookup.partial-cache.expire-after-access` | Duration | - | Время жизни кеша после обращения                       |
| `lookup.partial-cache.cache-missing-key` | Boolean | - | Кешировать отсутствующие ключи                         |
| `lookup.full-cache.reload-strategy` | Enum | - | Стратегия перезагрузки full кеша (`PERIODIC`, `TIMED`) |
| `lookup.full-cache.periodic-reload-interval` | Duration | - | Интервал периодического обновления full кеша           |
| `lookup.full-cache.timed-reload-iso-time` | String | - | Время перезагрузки по расписанию в формате ISO         |

#### Прочие параметры {#other-options}

| Параметр | Тип | По умолчанию | Описание                                          |
|----------|-----|--------------|---------------------------------------------------|
| `trackable-field` | String | - | Имя поля для отслеживания его значений в метриках |
| `proxy-role` | String | - | Прокси роль                                       |

Параметр `trackable-field` полезен в сценариях, где важно наблюдать за значениями одного из полей через метрики коннектора.

### Параметры очередей {#queue-options}

- [Общие параметры подключения и аутентификации](#auth-options);
- [Общие параметры записи](#transaction-performance-options);
- [Распределение записей по партициям](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md#queue-partitioning).

#### Общие параметры очереди {#queue-common-options}

#|
|| **Параметр** | **Тип** | **По умолчанию** | **Описание** ||
|| `format` | String | — | Обязательный формат сообщений. Для `ROW` — `yson` ||
|#

#### Параметры чтения {#queue-source-options}

#|
|| **Параметр** | **Тип** | **По умолчанию** | **Описание** ||
|| `consumer-path` | String | — | Путь к зарегистрированному консьюмеру. Без параметра используется прямое чтение ||
|| `scan.startup.mode` | Enum | `EARLIEST` | Начальная позиция при прямом чтении: `EARLIEST`, `LATEST`, `SPECIFIC`. Нельзя задавать вместе с `consumer-path` ||
|| `scan.startup.specific-offsets` | Список Long | — | Оффсеты для `SPECIFIC`, разделённые `;`. Позиция в списке соответствует индексу партиции. Для каждой обнаруженной партиции должно быть значение ||
|| `scan.trimmed-offset-policy` | Enum | `FAIL` | Действие при удалении нужных строк: `FAIL` — остановить чтение, `SKIP` — пропустить удалённые строки ||
|| `scan.read-mode` | Enum | `ROW` | Способ чтения: `ROW` или `COLUMN` ||
|| `scan.value-column` | String | `value` | Столбец с сообщением в режиме `COLUMN` ||
|| `scan.codec-column` | String | — | Столбец с кодеком сжатия в режиме `COLUMN` ||
|| `scan.ignore-decompression-errors` | Boolean | `false` | В режиме `COLUMN` пропускать сообщения с ошибками декомпрессии с продвижением оффсета. Ошибки формата и схемы не скрываются ||
|| `scan.max-row-count` | Integer | `1000` | Максимальное количество строк в одном запросе ||
|| `scan.max-data-weight` | MemorySize | `16 mb` | Максимальный вес данных в одном запросе ||
|| `scan.poll-backoff` | Duration | `250 ms` | Пауза после пустого ответа ||
|| `scan.async.worker-count` | Integer | `1` | Максимальное количество фоновых потоков чтения на reader ||
|| `scan.async.buffer-capacity` | Integer | `2` | Вместимость очереди предварительно прочитанных пакетов; измеряется в пакетах, не в строках ||
|| `scan.partition-discovery.interval` | Duration | `60 s` | Интервал обнаружения новых партиций ||
|| `scan.parallelism` | Integer | — | Параллелизм источника. По умолчанию используется параллелизм Flink ||
|#

#### Параметры записи {#queue-sink-options}

#|
|| **Параметр** | **Тип** | **По умолчанию** | **Описание** ||
|| `sink.write-mode` | Enum | `ROW` | Способ записи: `ROW` или `COLUMN` ||
|| `sink.value-column` | String | `value` | Строковый столбец для сообщения в режиме `COLUMN` ||
|| `sink.parallelism` | Integer | — | Параллелизм приёмника. По умолчанию используется параллелизм Flink ||
|#

## Определение схемы {#schema-definition}

Таблицы {{product-name}} требуют определения схемы в формате YSON. Схема должна быть предоставлена в виде YSON-списка с описанием столбцов.

Формат схемы:

```yson
[
    {"name"="column_name";"type"="data_type";"required"=%false;"sort_order"="ascending"};
    {"name"="another_column";"type"="string";"required"=%false}
]
```

Подробнее о схемах {{product-name}} см. в [документации](../../../../user-guide/storage/static-schema.md).

## Аутентификация {#authentication}

Коннектор поддерживает несколько методов аутентификации:

- [Аутентификация через параметры](#auth-via-options);
- [Аутентификация через переменные окружения](#auth-via-env);
- [Пользовательская аутентификация](#custom-auth).

### Аутентификация через параметры {#auth-via-options}

Учётные данные передаются непосредственно в конфигурации таблицы:

```sql
'credentials-source' = 'options',
'username' = 'your-username',
'token' = 'your-token'
```

### Аутентификация через переменные окружения {#auth-via-env}

Учётные данные считываются из переменных окружения:

```sql
'credentials-source' = 'env'
```

Задайте следующие переменные окружения:
- `YT_USERNAME` — имя пользователя
- `YT_TOKEN` — токен

### Пользовательская аутентификация {#custom-auth}

Чтобы создать собственный метод аутентификации, реализуйте интерфейс [`CredentialsProvider`](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/flink-connector-ytsaurus/src/main/java/tech/ytsaurus/flyt/connectors/ytsaurus/common/credentials/CredentialsProvider.java).
