# Apache Flink Connector {{product-name}} Examples

To prepare {{product-name}} and Apache Flink clusters with the connector installed for these examples, follow the steps in [Quick Start](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md). For option descriptions, see the [reference](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md). For how the connector works, see the [overview](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md).

## Writing to Dynamic Tables {#tables}

### Basic Sink Example {#example-basic-sink}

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

### Partitioning {#partitioning-example}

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

Result:

![](../../../../../_images/flyt-connector-partitioned-table-result-ui.png)

### Resharding {#resharding-example}

```sql
'reshard.strategy' = 'FIXED',
'reshard.tablet-count' = '10',
'reshard.uniform' = 'true'
```

### Partitioned Table with Resharding {#example-partitioned-resharding}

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

## Lookup Operations {#lookup}

### Lookup Join {#lookup-example}

The Lookup connector requires a YSON formatter. Build or download the YSON formatter according to the [documentation](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/flink-yson) and place it in `$FLINK_ROOT/lib`.

Prepare data for the Lookup operation.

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

Join order data with user data.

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

Open the Apache Flink UI at [localhost:8083](http://localhost:8083).

![](../../../../../_images/flyt-connector-lookup-join-job-ui.png)

Flink SQL Client displays the results of the Lookup Join operation in real time.

![](../../../../../_images/flyt-connector-lookup-join-flink-sql-result.png)

### Lookup Table with Full Cache {#example-lookup-full-cache}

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

### Multi-cluster Configuration {#example-multicluster-lookup}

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

## Working with Queues {#queues}

For how queues work and how the `ytsaurus-queue` connector behaves, see [Working with Queues](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md#queues) in the connector overview.

### Writing to a Queue {#queue-sink-example}

The `datagen` source generates 100 messages that Flink writes to a queue. Configure [environment-based authentication](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md#auth-via-env) for the examples.

1. In the [{{product-name}} CLI](../../../../api/cli/cli.md), create the queue:

   ```bash
   yt --proxy '<http_proxy>' create table //tmp/flink_queue_output \
     --attributes '{dynamic=%true;schema=[{name=id;type=int64};{name=message;type=string}]}'
   ```

1. Mount the queue:

   ```bash
   yt --proxy '<http_proxy>' mount-table //tmp/flink_queue_output --sync
   ```

1. In Flink SQL Client, start writing:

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

   When the job completes, the `//tmp/flink_queue_output` queue will contain 100 messages. With checkpointing enabled, writes provide at-least-once semantics: failures may result in duplicates.

   ![Completed queue writing job in Flink](../../../../../_images/flyt-connector-queue-sink-job-ui.png)

   ![Messages written to the queue](../../../../../_images/flyt-connector-queue-sink-result-ui.png)

### Reading Through a Consumer {#queue-source-example}

After the [writing job](#queue-sink-example) finishes, read the 100 messages from `//tmp/flink_queue_output` through a registered consumer and send them to the `print` connector.

Each Flink job needs its own consumer; parallel subtasks of that job can share it.

1. Create a consumer:

   ```bash
   yt --proxy '<http_proxy>' create queue_consumer //tmp/flink_queue_consumer
   ```

1. Mount the consumer:

   ```bash
   yt --proxy '<http_proxy>' mount-table //tmp/flink_queue_consumer --sync
   ```

1. Register the consumer for the `//tmp/flink_queue_output` queue:

   ```bash
   yt --proxy '<http_proxy>' register-queue-consumer \
     //tmp/flink_queue_output //tmp/flink_queue_consumer --non-vital
   ```

   With `--non-vital`, the consumer does not affect the [automatic trimming boundary](../../../../user-guide/dynamic-tables/queues.md#automatic_trimming).

1. In Flink SQL Client, enable checkpointing and start reading:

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

   The 100 messages from the queue will appear in the TaskManager's standard output. The job will continue waiting for new messages.

   ![Queue reading job in Flink](../../../../../_images/flyt-connector-queue-source-job-ui.png)

   ![Queue messages in TaskManager standard output](../../../../../_images/flyt-connector-queue-source-result-ui.png)
