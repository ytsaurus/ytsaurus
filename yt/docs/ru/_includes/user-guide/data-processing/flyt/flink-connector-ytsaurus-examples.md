# Примеры использования Apache Flink Connector {{product-name}}

Кластеры {{product-name}} и Apache Flink с установленным коннектором для примеров можно подготовить по шагам из раздела [Быстрый старт](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md). Описание параметров приведено в [справочнике](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md), принципы работы коннектора — в [обзоре](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md).

## Запись в динамические таблицы {#tables}

### Минимальная конфигурация {#example-minimal-config}

```sql
CREATE TABLE ytsaurus_sink (
    user_id BIGINT,
    username STRING,
    email STRING,
    created_at TIMESTAMP(3),
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path' = '//home/your-user/users_table',
    'credentials-source' = 'options',
    'username' = 'your-username',
    'token' = 'your-token',
    'schema' = '[
        {"name"="user_id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="username";"type"="string";"required"=%false};
        {"name"="email";"type"="string";"required"=%false};
        {"name"="created_at";"type"="string";"required"=%false}
    ]'
);
```

### Партиционирование {#partitioning-example}

```sql
CREATE TABLE partitioned_data_source (
id BIGINT,
data STRING,
event_time TIMESTAMP(3)
) WITH (
'connector' = 'datagen',
'rows-per-second' = '50',
'number-of-rows' = '1000',
'fields.id.kind' = 'sequence',
'fields.id.start' = '1',
'fields.id.end' = '100000',
'fields.data.length' = '20',
'fields.event_time.max-past' = '7d'
);
```

```sql
CREATE TABLE partitioned_table (
    id BIGINT,
    data STRING,
    event_time TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'credentials-source' = 'options',
    'username' = 'admin',
    'token' = 'password',
    'path' = '//tmp/partitioned_table',
    'partition-key' = 'event_time',
    'partition-scale' = 'DAY',
    'partition-ttl-day-cnt' = '30',
    'schema' = '[
        {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="data";"type"="string";"required"=%false};
        {"name"="event_time";"type"="string";"required"=%false}
    ]'
);
```

```sql
INSERT INTO partitioned_table
SELECT *
FROM partitioned_data_source;
```

Результат:

![](../../../../../_images/flyt-connector-partitioned-table-result-ui.png)

### Решардирование {#resharding-example}

```sql
'reshard.strategy' = 'FIXED',
'reshard.tablet-count' = '10',
'reshard.uniform' = 'true'
```

### Партиционированная таблица с решардированием {#example-partitioned-resharding}

```sql
CREATE TABLE events_table (
    event_id BIGINT,
    user_id BIGINT,
    event_type STRING,
    event_data STRING,
    event_time TIMESTAMP(3),
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path' = '//home/your-user/events',
    'credentials-source' = 'options',
    'username' = 'your-username',
    'token' = 'your-token',
    'partition-key' = 'event_time',
    'partition-scale' = 'DAY',
    'partition-ttl-day-cnt' = '90',
    'reshard.strategy' = 'LAST_PARTITIONS',
    'reshard.tablet-count' = '20',
    'reshard.last-partitions-count' = '7',
    'reshard.uniform' = 'true',
    'optimize-for' = 'SCAN',
    'schema' = '[
        {"name"="event_id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="user_id";"type"="int64";"required"=%false};
        {"name"="event_type";"type"="string";"required"=%false};
        {"name"="event_data";"type"="string";"required"=%false};
        {"name"="event_time";"type"="string";"required"=%false}
    ]'
);
```

## Lookup-операции {#lookup}

### Lookup Join {#lookup-example}

Для Lookup-коннектора требуется YSON-форматтер. Соберите или загрузите форматтер YSON согласно [документации](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/flink-yson) и поместите его в `$FLINK_ROOT/lib`.

Подготовьте данные для Lookup-операции.

```sql
CREATE TABLE users_datagen (
    id BIGINT,
    name STRING,
    age INT,
    created_at TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '50',
    'number-of-rows' = '1000',
    'fields.id.kind' = 'sequence',
    'fields.id.start' = '1',
    'fields.id.end' = '1000'
);
```

```sql
CREATE TABLE lookup_table_sink (
    id BIGINT,
    name STRING,
    age INT,
    created_at TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path' = '//tmp/lookup_table',
    'credentials-source' = 'options',
    'username' = 'admin',
    'token' = 'password',
    'schema' = '[
        {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="name";"type"="string";"required"=%false};
        {"name"="age";"type"="int64";"required"=%false};
        {"name"="created_at";"type"="string";"required"=%false}
    ]'
);
```

```sql
INSERT INTO lookup_table_sink
SELECT
    id,
    name,
    age,
    created_at
FROM users_datagen;
```

Объедините данные заказов с данными пользователей.

```sql
CREATE TABLE orders_datagen (
    order_id BIGINT,
    user_id BIGINT,
    total_price INT,
    created_at TIMESTAMP(3),
    proc_time AS PROCTIME()
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '1',
    'number-of-rows' = '100',
    'fields.user_id.min' = '1',
    'fields.user_id.max' = '1000',
    'fields.total_price.min' = '1',
    'fields.total_price.max' = '10000'
);
```

```sql
CREATE TABLE lookup_table (
    id BIGINT,
    name STRING,
    age INT,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'format' = 'yson',
    'proxy' = 'localhost:8081',
    'credentials-source' = 'options',
    'username' = 'admin',
    'token' = 'password',
    'path' = '//tmp/lookup_table',
    'lookup.async' = 'true',
    'lookup.cache' = 'PARTIAL',
    'lookup.partial-cache.max-rows' = '10000',
    'lookup.partial-cache.expire-after-access' = '1h',
    'lookup-method' = 'LOOKUP',
    'schema' = '[
        {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="name";"type"="string";"required"=%false}
    ]'
);
```

```sql
SELECT
    o.order_id,
    o.total_price,
    o.created_at,
    l.id as user_id,
    l.name,
    l.age
FROM orders_datagen o
LEFT JOIN lookup_table FOR SYSTEM_TIME AS OF o.proc_time AS l
ON o.user_id = l.id;
```

Проверьте интерфейс Apache Flink по адресу [localhost:8083](http://localhost:8083).

![](../../../../../_images/flyt-connector-lookup-join-job-ui.png)

Flink SQL Client отобразит результаты операции Lookup Join в режиме реального времени.

![](../../../../../_images/flyt-connector-lookup-join-flink-sql-result.png)

### Lookup-таблица с FULL кешем {#example-lookup-full-cache}

```sql
CREATE TABLE user_lookup (
    user_id BIGINT,
    username STRING,
    email STRING,
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path' = '//home/your-user/users',
    'credentials-source' = 'options',
    'username' = 'your-username',
    'token' = 'your-token',
    'lookup.cache' = 'FULL',
    'lookup.full-cache.reload-strategy' = 'PERIODIC',
    'lookup.full-cache.periodic-reload-interval' = '1h',
    'optimize-for' = 'LOOKUP',
    'schema' = '[
        {"name"="user_id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="username";"type"="string";"required"=%false};
        {"name"="email";"type"="string";"required"=%false}
    ]'
);
```

### Конфигурация с Lookup из нескольких кластеров {#example-multicluster-lookup}

```sql
CREATE TABLE multi_cluster_table (
    id BIGINT,
    data STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path-map' = 'cluster1://tmp/table1,cluster2://tmp/table2',
    'cluster-pick-strategy' = 'FirstAvailableClusterPickStrategy',
    'credentials-source' = 'options',
    'username' = 'your-username',
    'token' = 'your-token',
    'schema' = '[
        {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="data";"type"="string";"required"=%false}
    ]'
);
```

## Работа с очередями {#queues}

Устройство очередей и поведение коннектора `ytsaurus-queue` описаны в разделе [Работа с очередями](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md#queues) обзора коннектора.

### Запись в очередь {#queue-sink-example}

Источник `datagen` генерирует 100 сообщений, которые Flink записывает в очередь. Для примеров настройте [аутентификацию через переменные окружения](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md#auth-via-env).

1. В [CLI {{product-name}}](../../../../api/cli/cli.md) создайте очередь:

   ```bash
   yt --proxy '<http_proxy>' create table //tmp/flink_queue_output \
     --attributes '{dynamic=%true;schema=[{name=id;type=int64};{name=message;type=string}]}'
   ```

1. Смонтируйте очередь:

   ```bash
   yt --proxy '<http_proxy>' mount-table //tmp/flink_queue_output --sync
   ```

1. В Flink SQL Client запустите запись:

   ```sql
   SET 'execution.runtime-mode' = 'streaming';
   SET 'execution.checkpointing.interval' = '10 s';

   CREATE TABLE queue_datagen (
       id BIGINT,
       message STRING
   ) WITH (
       'connector' = 'datagen',
       'rows-per-second' = '5',
       'number-of-rows' = '100',
       'fields.id.kind' = 'sequence',
       'fields.id.start' = '1',
       'fields.id.end' = '100',
       'fields.message.length' = '12'
   );

   CREATE TABLE queue_output (
       id BIGINT,
       message STRING
   ) WITH (
       'connector' = 'ytsaurus-queue',
       'proxy' = '<proxy>',
       'path' = '//tmp/flink_queue_output',
       'credentials-source' = 'env',
       'format' = 'yson'
   );

   INSERT INTO queue_output
   SELECT id, message
   FROM queue_datagen;
   ```

   После завершения джобы в очереди `//tmp/flink_queue_output` появятся 100 сообщений. При включённом checkpointing запись имеет семантику at-least-once: после сбоев возможны дубли.

   ![Завершённая запись в очередь во Flink](../../../../../_images/flyt-connector-queue-sink-job-ui.png)

   ![Сообщения, записанные в очередь](../../../../../_images/flyt-connector-queue-sink-result-ui.png)

### Чтение через консьюмер {#queue-source-example}

После завершения [джобы записи](#queue-sink-example) прочитайте 100 сообщений из `//tmp/flink_queue_output` через консьюмера и передайте их в `print`.

Для каждой Flink-джобы нужен отдельный консьюмер. Подзадачи одной джобы могут использовать общего консьюмера.

1. Создайте консьюмера:

   ```bash
   yt --proxy '<http_proxy>' create queue_consumer //tmp/flink_queue_consumer
   ```

1. Смонтируйте консьюмера:

   ```bash
   yt --proxy '<http_proxy>' mount-table //tmp/flink_queue_consumer --sync
   ```

1. Зарегистрируйте консьюмера для очереди `//tmp/flink_queue_output`:

   ```bash
   yt --proxy '<http_proxy>' register-queue-consumer \
     //tmp/flink_queue_output //tmp/flink_queue_consumer --non-vital
   ```

   С параметром `--non-vital` консьюмер не влияет на [границу автоматического тримминга](../../../../user-guide/dynamic-tables/queues.md#automatic_trimming).

1. В Flink SQL Client включите checkpointing и запустите чтение:

   ```sql
   SET 'execution.runtime-mode' = 'streaming';
   SET 'execution.checkpointing.interval' = '10 s';

   CREATE TABLE queue_input (
       id BIGINT,
       message STRING
   ) WITH (
       'connector' = 'ytsaurus-queue',
       'proxy' = '<proxy>',
       'path' = '//tmp/flink_queue_output',
       'consumer-path' = '//tmp/flink_queue_consumer',
       'credentials-source' = 'env',
       'format' = 'yson'
   );

   CREATE TABLE queue_print (
       id BIGINT,
       message STRING
   ) WITH (
       'connector' = 'print'
   );

   INSERT INTO queue_print
   SELECT id, message
   FROM queue_input;
   ```

   В стандартном выводе TaskManager появятся 100 сообщений из очереди. Джоба продолжит ждать новые сообщения.

   ![Чтение очереди во Flink](../../../../../_images/flyt-connector-queue-source-job-ui.png)

   ![Сообщения очереди в стандартном выводе TaskManager](../../../../../_images/flyt-connector-queue-source-result-ui.png)
