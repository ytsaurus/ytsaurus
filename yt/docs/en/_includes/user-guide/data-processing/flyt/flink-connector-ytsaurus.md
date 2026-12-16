# Apache Flink Connector {{product-name}}

Apache Flink Connector {{product-name}} is a connector for streaming and batch data processing on Apache Flink. It supports writes, reading bounded streams, and Lookup operations for [sorted dynamic tables](../../../../user-guide/dynamic-tables/sorted-dynamic-tables.md), as well as continuous reading from and writing to {{product-name}} [queues](../../../../user-guide/dynamic-tables/queues.md).

The connector source code is available on [GitHub](https://github.com/ytsaurus/ytsaurus-flyt/tree/main/flink-connector-ytsaurus).

The connector documentation consists of the following articles:

- [Overview](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md) — connector features, installation, and how the connector works;
- [Quick Start](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md) — a step-by-step guide to running your first job that writes data to a dynamic table;
- [Examples](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md) — configurations for writing to tables, Lookup operations, and working with queues;
- [Reference](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md) — `ytsaurus` and `ytsaurus-queue` connector options, the schema format, and authentication methods.

## Features {#features}

- writing to {{product-name}} dynamic tables — supports streaming writes; the basic scenario is covered in [Quick Start](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md);
- reading from and writing to {{product-name}} queues, including reading through a registered consumer. For details, see [Working with Queues](#queues);
- automatic table creation — creates tables automatically before writing if they do not exist;
- advanced table resharding — provides configurable resharding strategies for optimal performance. For details, see [Table Resharding](#table-resharding);
- data partitioning — supports multiple partitioning granularities: hour, day, week, month, year. For details, see [Data Partitioning](#data-partitioning);
- synchronous and asynchronous Lookup operations — supports both execution modes for Lookup operations on {{product-name}} dynamic tables. For details, see [Lookup Operations](#lookup-operations);
- Lookup caching — supports `FULL` and `PARTIAL` cache strategies to optimize performance. For details, see [Lookup Operations](#lookup-operations);
- multi-cluster Lookup support — lets you run Lookup operations against multiple {{product-name}} clusters depending on availability. See an example in [Multi-cluster Configuration](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#example-multicluster-lookup);
- trackable fields — lets you track field values through metrics.

## Installation {#installation}

{% note info %}

The connector requires Java 11 or later and is released in two version lines:
- 1.x for Apache Flink {{flink-version}};
- 2.x for Apache Flink {{flink-2-version}}.

{% endnote %}

Replace `connectorVersion` with the latest version from [Maven Central](https://central.sonatype.com/artifact/tech.ytsaurus.flyt.connectors.ytsaurus/flink-connector-ytsaurus).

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

## Data Partitioning {#data-partitioning}

The connector supports automatic data partitioning based on timestamp fields.

To configure partitioning, specify the date or time column in `partition-key` and choose the required granularity in `partition-scale`. The connector automatically calculates the partition value from the selected field. The supported `partition-scale` values are listed in the [reference](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md#supported-partition-scales). For a working configuration, see [Partitioning](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#partitioning-example).

## Table Resharding {#table-resharding}

The connector supports automatic table resharding at table creation time. Resharding lets you set the number of tablets upfront — either as a fixed value or based on statistics from existing partitions. This helps distribute write load evenly from the start. For example settings, see [Resharding](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#resharding-example).

### Resharding Strategies {#resharding-strategies}

- **`NONE`** - Disable resharding
- **`FIXED`** - Resharding with a fixed number of tablets
- **`LAST_PARTITIONS`** - Resharding based on the average number of tablets in the last N partitions

## Lookup Operations {#lookup-operations}

The connector supports both synchronous and asynchronous Lookup operations with caching.

Lookup operations enrich a stream with data from an external table by key. In SQL terms, this corresponds to the `Lookup Join` scenario. For more information about lookup joins, see [{#T}](../../../../user-guide/dynamic-tables/dyn-query-language.md#joins).

This section covers stream enrichment with data from {{product-name}}. If you only need the basic write scenario, the steps in [Quick Start](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md) are sufficient. For a stream enrichment example, see [Lookup Join](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#lookup-example).

### Lookup Methods {#lookup-methods}

- **`LOOKUP`** - standard Lookup operation
- **`SELECT`** - Lookup operation based on a `SELECT` query

### Cache Types {#lookup-cache-types}

- **`NONE`** - No caching
- **`PARTIAL`** - Partial caching with configurable size and TTL
- **`FULL`** - Full table caching with periodic or timed reload

## Working with Queues — Ordered Dynamic Tables {#queues}

To continuously read messages from a {{product-name}} queue and write messages to it, set `'connector' = 'ytsaurus-queue'`.

A [queue](../../../../user-guide/dynamic-tables/queues.md#data_model) is an ordered dynamic table. It consists of partitions, and each partition is a separate tablet. A consumer keeps the read position: for each partition, it stores an offset, the index of the first unread row.

For examples of writing to a queue and reading through a consumer, see [Working with Queues](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md#queues). For options, see [Queue Options](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-reference.md#queue-options).

### Message Formats {#queue-formats}

The `scan.read-mode` option selects the read mode, and `sink.write-mode` selects the write mode:

- `ROW` is the default mode and uses `format = 'yson'`. Flink fields and types are declared in `CREATE TABLE`. Field names must match the queue columns, and types must be compatible. When writing, the connector reads the existing queue's schema from its `@schema` attribute.
- `COLUMN` stores the entire message in a single string column of the queue. Flink table fields describe the message contents. Set the column with `scan.value-column` or `sink.value-column`. You can use formats such as `json`, `csv`, or `avro`.

In `COLUMN` mode, the source can decompress messages according to the value in the `scan.codec-column` column. Supported codecs are `none` and `zstd_1`–`zstd_21`. Without this option, decompression is disabled. The sink writes uncompressed messages.

### Distributing Records Across Partitions {#queue-partitioning}

By default, {{product-name}} selects the target partition. To distribute messages by key, add `DISTRIBUTED BY HASH (id)` or its shorthand `DISTRIBUTED BY (id)` to `CREATE TABLE`, between the column list and `WITH`. The key can contain multiple fields, for example, `DISTRIBUTED BY HASH (id, message)`.

The key can include physical Flink table fields of types `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `BOOLEAN`, `CHAR`, and `VARCHAR`, including `STRING`. Both `ROW` and `COLUMN` modes support distribution by key.

At startup, the sink reads the queue's tablet count and uses it as the number of partitions. The `INTO n BUCKETS` clause is not supported. Messages with the same key are sent to the same partition regardless of `sink.parallelism`.

### Offsets and Recovery {#queue-offsets}

With `consumer-path`, the initial read starts at the offsets stored in the consumer. This also applies to newly discovered partitions. If a partition has no stored offset, reading starts at the first available row. The consumer must already be registered for the queue in the same cluster. The connector does not create or register it, or change its `vital` setting.

Without `consumer-path`, the connector reads the queue directly. The `scan.startup.mode` option selects the initial position: `EARLIEST` for the first available row, `LATEST` for the current partition tail, or `SPECIFIC` for specified offsets. These options cannot be set together with `consumer-path`.

When restoring from a checkpoint or savepoint, Flink uses the offsets in its state. They take precedence over the current consumer offsets and startup options. If the required rows have already been trimmed, `scan.trimmed-offset-policy = 'FAIL'` stops reading. Setting it to `SKIP` resumes reading at the first available row, skipping the trimmed data.

After a successful checkpoint, each reader asynchronously commits its offsets to the consumer. RPC errors are logged and increment the `commitsFailed` counter, but do not stop the source. Failed attempts are not retried; the next completed checkpoint allows more recent offsets to be committed. Successful commits increment `commitsSucceeded`.

## What's Next {#whats-next}

- [Quick Start](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-quickstart.md) — a step-by-step guide to running your first job that writes data to a dynamic table;
- [Sorted dynamic tables](../../../../user-guide/dynamic-tables/sorted-dynamic-tables.md) — learn more about the tables the connector works with;
- [{{product-name}} queues](../../../../user-guide/dynamic-tables/queues.md) — consumers, offsets, and automatic queue trimming;
- [YSON formatter for Flink](../../../../user-guide/data-processing/flyt/flink-yson.md) — if you need to work with YSON directly in Flink jobs;
- {% if audience == "public" %}[{{product-name}} Java client](../../../../api/java/examples.md){% else %}[{{product-name}} Java client](https://ytsaurus.tech/docs/ru/api/java/examples){% endif %} — the low-level API the connector is built on.
