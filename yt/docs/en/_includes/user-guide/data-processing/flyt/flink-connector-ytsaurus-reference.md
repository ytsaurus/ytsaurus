# Apache Flink Connector {{product-name}} Reference

This article describes the `ytsaurus` and `ytsaurus-queue` connector options, the table schema format, and authentication methods. For how the connector works, see the [overview](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md). For ready-made configurations, see the [examples](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus-examples.md).

## Configuration Options {#configuration-options}

The {{product-name}} connector supports a wide range of configuration options.

The options below are grouped by purpose. For most write and Lookup scenarios, specify the table path by using `path`. In multi-cluster configurations, use `path-map` instead of `path`.

This section describes:

- [Common Connection and Authentication Options](#auth-options);
- [Common Sink Options](#transaction-performance-options);
- [`ytsaurus` Connector Options](#ytsaurus-options);
- [Queue Options](#queue-options).

### Common Connection and Authentication Options {#auth-options}

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `proxy` | String | — | {{product-name}} proxy address |
| `path` | String | — | Path to a {{product-name}} table or queue |
| `credentials-source` | String | — | Authentication method (`options`, `env`, `your-custom-provider`) |
| `username` | String | — | {{product-name}} username (when using `options` credentials source) |
| `token` | String | — | {{product-name}} token (when using `options` credentials source) |
| `use-tls` | Boolean | `false` | Use HTTPS for RPC proxy discovery |

For writing and queue operations, specify both `proxy` and `path`. For Lookup, specify either `proxy` and `path` or `path-map`.

### Common Sink Options {#transaction-performance-options}

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `rows-in-modification-limit` | Integer | `1000` | Maximum rows per modification |
| `rows-in-transaction-limit` | Integer | `99000` | Maximum rows per transaction |
| `flush-modification-period` | Duration | `1 s` | Modification flush interval |
| `commit-transaction-period` | Duration | `10 s` | Period for committing transactions |
| `transaction-timeout` | Duration | `5 min` | Transaction timeout |
| `preserve-write-order` | Boolean | `true` | Number the modifications of a transaction so that {{product-name}} applies them in the order they were sent. With `false`, modifications are sent unnumbered and the RPC proxy applies them in arrival order |
| `retry-strategy` | Enum | `EXPONENTIAL` | Retry strategy (`EXPONENTIAL`, `NO_RETRY`) |

### ytsaurus Connector Options {#ytsaurus-options}

#### Required Options {#required-options}

| Option | Type | Description|
|--------|------|------------|
| `schema` | String | YSON schema definition for the {{product-name}} table. See [Schema Definition](#schema-definition) |

#### Path Configuration {#path-configuration}

| Option | Type | Default | Description|
|--------|------|---------|------------|
| `path-map` | Map<String, String> | - | Mapping from cluster to table path for multi-cluster lookups |

#### Table Configuration {#table-configuration}

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `optimize-for` | Enum | - | Table optimization mode (`LOOKUP`, `SCAN`) |
| `primary-medium` | Enum | - | Primary storage medium (`DEFAULT`, `SSD_BLOBS`) |
| `tablet-cell-bundle` | String | - | Tablet cell bundle name |
| `enable-dynamic-store-read` | Boolean | `true` | Enable dynamic store read attribute |
| `custom-attributes` | String | - | Custom table attributes in YSON format |

#### Partitioning Options {#partitioning-options}

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `partition-key` | String | - | Column name to use for partitioning |
| `partition-scale` | Enum | - | Partitioning granularity (`HOUR`, `HOUR_T`, `DAY`, `WEEK`, `MONTH`, `SHORT_MONTH`, `YEAR`, `SHORT_YEAR`) |
| `partition-ttl-day-cnt` | Integer | - | Number of days to keep partitions |
| `partition-ttl-in-days-from-creation` | Integer | - | TTL in days from partition creation |
| `min-partition-ttl` | Integer | `20` | Minimum partition TTL in days |

#### Supported Partition Scales {#supported-partition-scales}

- `HOUR` - Hourly partitions (format: `YYYY-MM-DD HH:00:00`)
- `HOUR_T` - Hourly partitions with T separator (format: `YYYY-MM-DDTHH:00:00`)
- `DAY` - Daily partitions (format: `YYYY-MM-DD`)
- `WEEK` - Weekly partitions (format: `YYYY-MM-DD`, where the date is the Monday of the corresponding week)
- `MONTH` - Monthly partitions (format: `YYYY-MM-01`)
- `SHORT_MONTH` - Short monthly partitions (format: `YYYY-MM`)
- `YEAR` - Yearly partitions (format: `YYYY-01-01`, that is, the first day of the year)
- `SHORT_YEAR` - Short yearly partitions (format: `YYYY`)

#### Resharding Options {#resharding-options}

| Option | Type | Default | Description|
|--------|------|---------|------------|
| `reshard.strategy` | Enum | `NONE` | Resharding strategy (`NONE`, `FIXED`, `LAST_PARTITIONS`) |
| `reshard.tablet-count` | Integer | - | Number of tablets for resharding|
| `reshard.uniform` | Boolean | `false` | Use uniform partitioning|
| `reshard.last-partitions-count` | Integer | `7` | Number of partitions to consider in `LAST_PARTITIONS` strategy |

#### Transaction Options {#table-transaction-options}

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `transaction-atomicity` | Enum | - | Transaction atomicity level |

#### Lookup Options {#lookup-options}

| Option | Type | Default | Description                                                                                                                                                           |
|--------|------|---------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `lookup.async` | Boolean | `false` | Enable asynchronous lookup                                                                                                                                            |
| `lookup-method` | Enum | `LOOKUP` | Lookup method (`LOOKUP`, `SELECT`). `LOOKUP` method works only with key columns, but has better performance. `SELECT` method works with any columns, but works slowly. |
| `cluster-pick-strategy` | String | `FirstAvailableClusterPickStrategy` | Strategy for picking clusters in multi-cluster setup. You can choose your own implementation of the strategy.                                                         |

#### Cache Options for Lookup Operations {#lookup-cache-options}

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `lookup.cache` | Enum | `NONE` | Cache type (`NONE`, `PARTIAL`, `FULL`) |
| `lookup.partial-cache.max-rows` | Long | - | Maximum rows in partial cache |
| `lookup.partial-cache.expire-after-write` | Duration | - | Cache expiration after write |
| `lookup.partial-cache.expire-after-access` | Duration | - | Cache expiration after access |
| `lookup.partial-cache.cache-missing-key` | Boolean | - | Cache missing keys |
| `lookup.full-cache.reload-strategy` | Enum | - | Full cache reload strategy (`PERIODIC`, `TIMED`) |
| `lookup.full-cache.periodic-reload-interval` | Duration | - | Periodic reload interval |
| `lookup.full-cache.timed-reload-iso-time` | String | - | Timed reload ISO time |

#### Other Options {#other-options}

| Option | Type | Default | Description                  |
|--------|------|---------|------------------------------|
| `trackable-field` | String | - | Field name to track |
| `proxy-role` | String | - | Proxy role |

The `trackable-field` parameter is useful when you need to observe the values of a specific field through connector metrics.

### Queue Options {#queue-options}

- [Common Connection and Authentication Options](#auth-options);
- [Common Sink Options](#transaction-performance-options);
- [Distributing Records Across Partitions](../../../../user-guide/data-processing/flyt/flink-connector-ytsaurus.md#queue-partitioning).

#### General Queue Options {#queue-common-options}

#|
|| **Option** | **Type** | **Default** | **Description** ||
|| `format` | String | — | Required message format. Use `yson` for `ROW` ||
|#

#### Source Options {#queue-source-options}

#|
|| **Option** | **Type** | **Default** | **Description** ||
|| `consumer-path` | String | — | Path to a registered consumer. Without this option, the source uses direct mode ||
|| `scan.startup.mode` | Enum | `EARLIEST` | Initial position in direct mode: `EARLIEST`, `LATEST`, or `SPECIFIC`. Cannot be set together with `consumer-path` ||
|| `scan.startup.specific-offsets` | List of Long | — | Offsets for `SPECIFIC`, separated by `;`. The list position corresponds to the partition index. A value must be provided for each discovered partition ||
|| `scan.trimmed-offset-policy` | Enum | `FAIL` | Action when required rows have been trimmed: `FAIL` stops reading, `SKIP` skips the trimmed rows ||
|| `scan.read-mode` | Enum | `ROW` | Read mode: `ROW` or `COLUMN` ||
|| `scan.value-column` | String | `value` | Message column in `COLUMN` mode ||
|| `scan.codec-column` | String | — | Compression codec column in `COLUMN` mode ||
|| `scan.ignore-decompression-errors` | Boolean | `false` | In `COLUMN` mode, skip messages with decompression errors and advance the offset. Format and schema errors are not suppressed ||
|| `scan.max-row-count` | Integer | `1000` | Maximum number of rows per request ||
|| `scan.max-data-weight` | MemorySize | `16 mb` | Maximum data weight per request ||
|| `scan.poll-backoff` | Duration | `250 ms` | Delay after an empty response ||
|| `scan.async.worker-count` | Integer | `1` | Maximum number of background read threads per reader ||
|| `scan.async.buffer-capacity` | Integer | `2` | Capacity of the prefetched batch queue, measured in batches rather than rows ||
|| `scan.partition-discovery.interval` | Duration | `60 s` | Interval for discovering new partitions ||
|| `scan.parallelism` | Integer | — | Source parallelism. Defaults to Flink parallelism ||
|#

#### Sink Options {#queue-sink-options}

#|
|| **Option** | **Type** | **Default** | **Description** ||
|| `sink.write-mode` | Enum | `ROW` | Write mode: `ROW` or `COLUMN` ||
|| `sink.value-column` | String | `value` | String column for the message in `COLUMN` mode ||
|| `sink.parallelism` | Integer | — | Sink parallelism. Defaults to Flink parallelism ||
|#

## Schema Definition {#schema-definition}

{{product-name}} tables require a YSON schema definition. Provide the schema as a YSON list of column definitions.

Schema format:

```yson
[
    {"name"="column_name";"type"="data_type";"required"=%false;"sort_order"="ascending"};
    {"name"="another_column";"type"="string";"required"=%false}
]
```

For more information about {{product-name}} schemas, see the [official documentation](../../../../user-guide/storage/static-schema.md).

## Authentication {#authentication}

The connector supports multiple authentication methods:

This section describes:

- [Options-based Authentication](#auth-via-options);
- [Environment-based Authentication](#auth-via-env);
- [Custom Authentication](#custom-auth).

### Options-based Authentication {#auth-via-options}

Provide credentials directly in the table configuration:

```sql
'credentials-source' = 'options',
'username' = 'your-username',
'token' = 'your-token'
```

### Environment-based Authentication {#auth-via-env}

Read credentials from environment variables:

```sql
'credentials-source' = 'env'
```

Set the following environment variables:
- `YT_USERNAME` - {{product-name}} username
- `YT_TOKEN` - {{product-name}} token

### Custom Authentication {#custom-auth}

To create your own authentication method, implement the [`CredentialsProvider`](https://github.com/ytsaurus/ytsaurus-flyt/blob/main/flink-connector-ytsaurus/src/main/java/tech/ytsaurus/flyt/connectors/ytsaurus/common/credentials/CredentialsProvider.java) interface.
