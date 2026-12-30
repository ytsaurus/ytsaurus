# Configuration parameters for running Spark tasks

This section contains a list of configuration parameters that can be passed when launching Spark tasks. This is done by specifying additional parameters via the `--conf` option of basic Spark commands, such as `spark-submit` and `spark-shell`, as well as {{product-name}} wrappers for them, such as `spark-submit-yt` and `spark-shell-yt`.

[Configuration sources and priority](../../../../../user-guide/data-processing/spyt/direct-submit/desc.md#config-sources) are described in the direct submit section.

## Basic options { #main }

Most of the options are available starting with version 1.23.0, unless otherwise specified.

| **Parameter** | **Default value** | **Description** | **Starting with version** |
| ------------------- | --------------- | ---------------------------|------------------------------ |
| `spark.yt.write.batchSize` | `500000` | Size of data sent in a single `WriteTable` operation. | - |
| `spark.yt.write.miniBatchSize` | `1000` | Size of a data block sent in `WriteTable`. | - |
| `spark.yt.write.timeout` | `120 seconds` | Write timeout limit for a single data block. | - |
| `spark.yt.write.dynBatchSize` | `50000` | Maximum number of rows in a single write operation to a dynamic table. Used in [Structured Streaming](../../../../../user-guide/data-processing/spyt/structured-streaming/index.md) | 2.6.5 |
| `spark.yt.write.typeV3.enabled` (`spark.yt.write.writingTypeV3.enabled` before 1.75.2) | `true` | Writing of tables with a schema in [type_v3](../../../../../user-guide/storage/data-types.md) format instead of `type_v1`. | 1.75.3 |
| `spark.yt.read.vectorized.capacity` | `1000` | Maximum number of rows in a batch for reading via the `wire` protocol. | - |
| `spark.yt.read.arrow.enabled` | `true` | Use the `arrow` format to read data (if possible). | - |
| `spark.yt.read.ysonAsVariant.enabled` | `false` | Starting with Spark 4.0, read top-level YSON columns without a schema hint as Spark Variant. | 2.12.0 |
| `spark.hadoop.yt.timeout` | `30 seconds` | Timeout on reads from {{product-name}}. | - |
| `spark.hadoop.yt.httpConnectProxy` | - | HTTP proxy address in `host:port` format. The client uses it for RPC proxy discovery and tunnels TCP connections using HTTP CONNECT. Local job-proxy Unix sockets connect directly. | 2.12.0 |
| `spark.yt.read.typeV3.enabled` (`spark.yt.read.parsingTypeV3.enabled` before 1.75.2) | `true` | Reading of tables with a schema in [type_v3](../../../../../user-guide/storage/data-types.md) format instead of `type_v1`. | 1.75.3 |
| `spark.yt.read.keyColumnsFilterPushdown.enabled` | `true` | Use Spark query filters to selectively read from {{product-name}}. | - |
| `spark.yt.read.keyColumnsFilterPushdown.union.enabled` | `false` | Combine all filters into a continuous range for selective reading. | - |
| `spark.yt.read.keyColumnsFilterPushdown.unionBroadcastPruning.enabled` | `false` | Read ranges from static {{product-name}} tables in `UNION ALL` branches using the keys Spark broadcasts for an inner join. Available in Spark 4.2 and later. Both `spark.yt.read.keyColumnsFilterPushdown.enabled=true` and `spark.sql.optimizer.dynamicPartitionPruning.enabled=true` must be enabled | 2.12.0 |
| `spark.yt.read.keyColumnsFilterPushdown.directBroadcastPruning.enabled` | `false` | Restrict a static {{product-name}} table read to keys Spark broadcasts for an inner join. Applies in Spark 4.2 and later when the broadcast side of the plan contains a runtime Bloom filter. Both `spark.yt.read.keyColumnsFilterPushdown.enabled=true` and `spark.sql.optimizer.dynamicPartitionPruning.enabled=true` must be enabled | 2.12.0 |
| `spark.yt.read.earlyAggregateReuse.enabled` | `false` | Combine compatible aggregates over the same {{product-name}} data before passing filter conditions to the data source. Available in Spark 4.2 and later | 2.12.0 |
| `spark.yt.read.sharedAggregateCte.enabled` | `false` | Reuse the result of a `WITH` subquery that joins tables and computes aggregates when it is referenced more than once and at least one aggregate without a `GROUP BY` uses all its rows. Available in Spark 4.2 and later with `spark.sql.exchange.reuse=true` | 2.12.0 |
| `spark.yt.read.keyOnlyBroadcastMaxBytes` | `0` | Set the maximum estimated size in bytes for broadcasting a join input that contains only one `BIGINT` key column. To extend the normal threshold, set the value above `spark.sql.autoBroadcastJoinThreshold`. Requires a nonnegative threshold and a fixed executor count. `0` disables this rule | 2.12.0 |
| `spark.yt.read.compositeBroadcastMaxBytes` | `0` | Set the maximum estimated size in bytes for broadcasting the filtered side of an inner join on multiple integer keys. Set the value above a nonnegative `spark.sql.autoBroadcastJoinThreshold` and use a fixed executor count. Both inputs must have row-count estimates, which Spark can obtain with `spark.sql.cbo.enabled=true`. `0` disables this rule | 2.12.0 |
| `spark.yt.read.keyColumnsFilterPushdown.mergeAdjacent.enabled` | `false` | Merge ranges over consecutive integer key values into a single range. | 2.12.0 |
| `spark.yt.read.keyColumnsFilterPushdown.ytPathCount.limit` | `100` | Maximum number of table ranges for selective reading. | - |
| `spark.yt.read.hashBucketing.enabled` | `false` | Recognize static hash-bucketed tables read through the `ytsaurus` catalog. | 2.12.0 |
| `spark.yt.read.hashBucketing.maxBuckets` | `4096` | Maximum supported bucket count; ordinary reading is used above this limit. | 2.12.0 |
| `spark.yt.read.hashBucketing.clipRangesByStatistics` | `true` | Use key-column statistics to optimize read ranges. | 2.12.0 |
| `spark.yt.transaction.timeout` | `5 minutes` | Write operation transaction timeout. | - |
| `spark.yt.transaction.pingInterval` | `30 seconds` | Pinging interval of a write operation transaction. | - |
| `spark.yt.globalTransaction.enabled` | `false` | Use a [global transaction](../../../../../user-guide/data-processing/spyt/read-transaction.md). | - |
| `spark.yt.globalTransaction.id` | `None` | Global transaction ID. | - |
| `spark.yt.globalTransaction.timeout` | `5 minutes` | Global transaction timeout. | - |
| `spark.yt.streaming.transactional` | `false` | Enable [streaming transactional mode](../../../../../user-guide/data-processing/spyt/structured-streaming/exactly-once/transactional-mode.md) to guarantee `exactly‑once`. Requires `spark.ytsaurus.rpc.job.proxy.enabled = false` as well. | 2.10 |
| `spark.hadoop.yt.user` | - | {{product-name}} user name. | - |
| `spark.hadoop.yt.token` | - | {{product-name}} user token. | - |
| `spark.hadoop.yt.clientAuthProvider` | - | Fully qualified name of a class implementing `tech.ytsaurus.spyt.wrapper.client.YtClientAuthProvider`. Supply its JAR with `--jars`. The class must be stateless and have a public no-argument constructor. The provider obtains credentials in the driver or executor JVM and returns a `YTsaurusClientAuth` | 2.12.0 |
| `spark.hadoop.yt.clientAuthProviderConfig` | Empty string | Non-secret profile passed to the provider along with the client settings. Use one profile per {{product-name}} cluster within a Spark application | 2.12.0 |
| `spark.yt.read.ytPartitioning.enabled` | `true` | Use table partitioning by {{product-name}}. | 1.72.0 |
| `spark.yt.read.ytPartitioning.compressedSize.enabled` | `false` | Enable data partitioning when reading by the compressed size of the table. | 2.9.1 |
| `spark.yt.read.planOptimization.enabled` | `false` | Optimize aggregations and joins on sorted input data. | - |
| `spark.yt.read.countOptimization.enabled` | `true` | Use metadata for count() operations. | - |
| `spark.yt.read.keyPartitioningSortedTables.enabled` | `true` | Use sorted table partitioning by key, required to optimize plans. | - |
| `spark.yt.read.keyPartitioningSortedTables.unionLimit` | `1` | Maximum number of partition joins when switching from reading by index to reading by key. | - |
| `spark.yt.read.transactional` | `true` | Use snapshot lock for reading if transaction is not specified. It is recommended to turn this option off when reading immutable data to improve reading performance. | 2.6.0 |
| `spark.yt.read.listParentDirectories` | `true` | Batch read of attributes from parent directories when reading by a list of tables. Helps when reading a large number of tables from a single parent directory. | 2.7.5 |
| `spark.yt.read.ytDistributedReading.enabled` | `true` | Use distributed API for reading data from {{product-name}}. Enabled by default since SPYT 2.12.0. This method reduces the number of requests to the {{product-name}} master when reading data, but is not yet compatible with the `spark.yt.read.planOptimization.enabled` option. Does not apply to ordered dynamic tables: they are read in the regular way. | 2.8.0 |
| `spark.yt.write.distributed.enabled` | `false` | Use distributed API for writing data to {{product-name}}. This method reduces the number of requests to the {{product-name}} master when writing data, but is only applicable to working with static tables. | 2.8.0 |
| `spark.yt.read.ytOmitInaccessibleRows.enabled` | `true` | Skip inaccessible rows instead of throwing an error. | 2.9.0 |
| `spark.yt.read.ytOmitInaccessibleColumns.enabled` | `true` | Skip inaccessible columns instead of throwing an error. | 2.9.0 |
| `spark.ytsaurus.throttling.maxConcurrency` | `100` | Maximum number of concurrent operations in {{product-name}}. A value of `0` removes the limit. | 2.11.0 |
| `spark.hadoop.ytsaurus.retry.requests.enabled` | `true` | Retry requests rejected by an overloaded proxy. Applies to clients with a fixed proxy address, including job proxy: clients with proxy discovery retry requests even without this option. Retries responses with the `RequestQueueSizeLimitExceeded`, `RpcRequestQueueSizeLimitExceeded` and `TooManyRequests` codes, as well as network timeouts and connection drops (the latter are retried without a pause). Only unary requests are retried: data reading and writing are stream‑based and are not retried. | 2.11.0 |
| `spark.hadoop.ytsaurus.retry.additionalErrorCodes` | Empty list | Additional {{product-name}} error codes, comma separated, for retrying failed requests when `retry.requests.enabled` is enabled. A match in a nested error also retries the whole request. | 2.12.0 |
| `spark.hadoop.ytsaurus.retry.maxRetries` | `3` | Number of times a request is retried after the first failed attempt. | 2.11.0 |
| `spark.hadoop.ytsaurus.retry.initialBackoff` | `3 seconds` | Pause before the first retry. | 2.11.0 |
| `spark.hadoop.ytsaurus.retry.maxBackoff` | `30 seconds` | Upper limit of the pause, which doubles after each retry. Applies only to the `RequestQueueSizeLimitExceeded` code; other cases are retried using `initialBackoff`. | 2.11.0 |

{wide-content title="Basic options"}

## Options for launching tasks directly { #direct-submit }

| **Parameter** | **Default value** | **Description** | **Starting with version** |
| ------------ | ------------------------- | ------------ | ------------------ |
| `spark.ytsaurus.config.global.path` | `//home/spark/conf/global` | Path to the document with a global Spark and SPYT configuration on the cluster. | 1.76.0 |
| `spark.ytsaurus.config.releases.path` | `//home/spark/conf/releases` for release versions, `//home/spark/conf/pre-releases` for pre‑release versions. | Path to the SPYT release configuration. | 1.76.0 |
| `spark.ytsaurus.distributives.path` | `//home/spark/distrib` | Path to the directory with Spark distributions. Within this directory, the structure looks like `a/b/c/spark-a.b.c-bin-hadoop3.tgz`. | 2.0.0 |
| `spark.ytsaurus.config.launch.file` | `spark-launch-conf` | The name of the document with the release configuration located within the directory `spark.ytsaurus.config.releases.path`. | 1.76.0 |
| `spark.ytsaurus.spyt.version` | Matches the SPYT version on the client. | The SPYT version to be used on the cluster when launching a Spark application. | 1.76.0 |
| `spark.ytsaurus.driver.maxFailures` | 5 | Maximum allowable number of driver failures before the operation is considered failed. | 1.76.0 |
| `spark.ytsaurus.executor.maxFailures` | 10 | Maximum allowable number of executor failures before the operation is considered failed. | 1.76.0 |
| `spark.ytsaurus.executor.operation.shutdown.delay` | 10000 | Maximum allowable time in milliseconds to wait for executors to finish when stopping the application before aborting the operation with executors. | 1.76.0 |
| `spark.ytsaurus.executor.appIdCheck.enabled` | `true` | When set to `true`, the driver registers an executor only if the `appId` it sends matches the ID of the current Spark application[*](*executor-app-id). | 2.12.0 |
| `spark.ytsaurus.pool` | - | The scheduler pool where driver and executor operations should be run. | 1.78.0 |
| `spark.ytsaurus.python.binary.entry.point` | - | The function used as an entry point when using compiled Python tasks. | 2.4.0 |
| `spark.ytsaurus.python.executable` | - | Path to the Python interpreter used in the driver and executors. | 1.78.0 |
| `spark.ytsaurus.tcp.proxy.enabled` | false | Whether a TCP proxy is used to access the operation. | 2.1.0 |
| `spark.ytsaurus.tcp.proxy.range.start` | 30000 | Minimum port number for a TCP proxy. | 2.1.0 |
| `spark.ytsaurus.tcp.proxy.range.size` | 1000 | Size of the range of ports that can be allocated for a TCP proxy. | 2.1.0 |
| `spark.ytsaurus.cuda.version` | - | CUDA version used for Spark applications. Makes sense if the computations consume GPU. | 2.1.0 |
| `spark.ytsaurus.redirect.stdout.to.stderr` | false | Redirect user script output from stdout to stderr. | 2.1.0 |
| `spark.ytsaurus.remote.temp.files.directory` | `//tmp/yt_wrapper/file_storage` | Path to cache on Cypress to load local scripts. | 2.4.0 |
| `spark.ytsaurus.annotations` | - | Annotations for driver and executor operations. | 2.2.0 |
| `spark.ytsaurus.driver.annotations` | - | Annotations for a driver operation. | 2.2.0 |
| `spark.ytsaurus.executors.annotations` | - | Annotations for an executor operation. | 2.2.0 |
| `spark.ytsaurus.driver.operation.parameters` | - | Additional parameters of the driver operation with YSON format. | 2.6.0 |
| `spark.ytsaurus.driver.operation.alias` | - | Alias for the driver operation. The alias must start with the `*` character. | 2.9.0 |
| `spark.ytsaurus.driver.task.parameters` | - | Additional parameters of the task within the driver operation with YSON format. | 2.6.0 |
| `spark.ytsaurus.executor.operation.parameters` | - | Additional parameters of the executor operation with YSON format. | 2.6.0 |
| `spark.ytsaurus.executor.task.parameters` | - | Additional parameters of the YTsaurus executor task with YSON format. | 2.6.0 |
| `spark.ytsaurus.driver.watch` | true | Flag for monitoring a driver operation executed in cluster mode. | 2.4.2 |
| `spark.ytsaurus.network.project` | - | Name of the network project where a Spark application is launched. | 2.4.3 |
| `spark.hadoop.yt.mtn.enabled` | false | Flag for enabling MTN support. | 2.4.3 |
| `spark.ytsaurus.squashfs.enabled` | false | Use squashFS layers instead of porto layers in a {{product-name}} job. | 2.6.0 |
| `spark.ytsaurus.client.rpc.timeout` | - | Timeout used in an RPC client to start {{product-name}} operations. | 2.6.0 |
| `spark.ytsaurus.rpc.job.proxy.enabled` | true | Flag of using an RPC proxy embedded in a job proxy. | 2.6.0 |
| `spark.ytsaurus.java.home` | `/opt/jdk[11,17]` | Path to the JDK home directory used in cluster containers. Depends on the JDK used on the client side. Allowed versions: JDK11 and JDK17. | 2.6.0 |
| `spark.ytsaurus.shuffle.enabled` | false | Use the [{{product-name}} Shuffle service](../../../../../user-guide/data-processing/spyt/shuffle.md). | 2.7.2 |
| `spark.ytsaurus.executor.state.poll.interval` | 20s | The period for checking the state of the operation with executors. If the operation is in a final status, the driver will be stopped. | 2.8.0 |

{wide-content title="Options for launching tasks directly"}

## Proxy roles { #proxy-roles }

The parameters specify string names of [RPC proxy roles](../../../../../admin-guide/cluster-access-proxy/index.md#proxy-role) for clients that use discovery. They do not apply to data clients using the local RPC proxy built into the job proxy.

| **Parameter** | **Default value** | **Description** |
| ------------ | ------------------------- | ------------ |
| `spark.hadoop.yt.proxyRole` | Not set | The RPC proxy role of the application submission client. Also used inside the cluster if `spark.hadoop.yt.clusterProxyRole` is not set. |
| `spark.hadoop.yt.clusterProxyRole` | Not set | The RPC proxy role of the driver and executors inside the {{product-name}} cluster. [Applicability restrictions](../../../../../user-guide/data-processing/spyt/direct-submit/desc.md#cluster-proxy-role). |

If the role is not set in any of the [configuration sources](../../../../../user-guide/data-processing/spyt/direct-submit/desc.md#config-sources), discovery requests the `default` role.

For more details, see [how roles are used](../../../../../user-guide/data-processing/spyt/direct-submit/desc.md#proxy-roles), [configuration examples](../../../../../user-guide/data-processing/spyt/launch.md#proxy-roles-examples), and [diagnosing `Cannot get rpc proxies`](../../../../../user-guide/data-processing/spyt/problems.md#cannot-get-rpc-proxies).

## Configuration options for the {{product-name}} Shuffle service { #shuffle }
| **Parameter** | **Default value** | **Description** | **Starting with version** |
| ------------ | ------------------------- | ------------ | ------------------ |
| `spark.ytsaurus.shuffle.transaction.timeout` | 5m | Timeout for the transaction processing shuffle chunk writes. In regular operation mode, the transaction is periodically pinged by the driver, and the timeout sets the time between the last ping and transaction rollback with chunk deletion. | 2.7.0 |
| `spark.ytsaurus.shuffle.account` | intermediate | [Account](../../../../../user-guide/storage/accounts.md) used for writing shuffle chunks. | 2.7.0 |
| `spark.ytsaurus.shuffle.medium` | - | [Medium](../../../../../user-guide/storage/media.md) used for writing shuffle chunks. Defaults to the system‑wide setting. | 2.7.0 |
| `spark.ytsaurus.shuffle.replication.factor` | - | Shuffle chunk replication factor. Defaults to the system‑wide setting. | 2.7.0 |
| `spark.ytsaurus.shuffle.partition.column` | partition | The name of the chunk column used to store the target partition index. | 2.7.0 |
| `spark.ytsaurus.shuffle.write.row.size` | 8m | The maximum size of a single row in a chunk containing shuffle data. This value is not directly related to the size of shuffle data rows but serves to partition serialized shuffle data into chunk rows. Reducing this value increases the number of rows in the chunk, while raising the value may result in exceeding the maximum allowed chunk row size. | 2.7.0 |
| `spark.ytsaurus.shuffle.write.buffer.size` | 10 | Shuffle data write buffer size (in rows) in {{product-name}}. Set this parameter together with `spark.ytsaurus.shuffle.write.row.size` to avoid RAM overflow. | 2.7.0 |
| `spark.ytsaurus.shuffle.config` | - | Shuffle configuration in [YSON](../../../../../user-guide/storage/yson.md) format. It is passed once when a shuffle is started and is shared by all writers and readers of that shuffle. May contain only the section of the used shuffle mode (other top-level keys fail shuffle registration): `{pull={reader=...;writer=...}}` when push-based shuffle is disabled (matches the [TableReader](../../../../../user-guide/storage/io-configuration.md#table_reader) and [TableWriter](../../../../../user-guide/storage/io-configuration.md#table_writer) configurations) or `{push={writer=...;reader=...;journal_writer=...;session_pool=...}}` when push-based shuffle is enabled | 2.12.0 |
| `spark.ytsaurus.shuffle.write.config` | - | Deprecated since 2.12.0 and has no effect. Use `spark.ytsaurus.shuffle.config` with `{pull={writer=...}}` instead. | 2.7.0 |
| `spark.ytsaurus.shuffle.read.config` | - | Deprecated since 2.12.0 and has no effect. Use `spark.ytsaurus.shuffle.config` with `{pull={reader=...}}` instead. | 2.7.0 |
| `spark.ytsaurus.shuffle.push.config` | - | Deprecated since 2.12.0 and has no effect. Use `spark.ytsaurus.shuffle.config` with the `{push={...}}` section. | 2.12.0 |

{wide-content title="Configuration options for the {{product-name}} Shuffle service"}

## Options for configuring the Spark Connect server { #spyt-connect }
| **Parameter** | **Default value** | **Description** | **Starting with version** |
| ------------ | ------------------------- | ------------ | ------------------ |
| `spark.ytsaurus.connect.idle.timeout` | 10m | Waiting time since the last request is completed till the Spark Connect server is shut down. | 2.8.0 |
| `spark.ytsaurus.connect.token.refresh.period` | - | Pinging interval of the temporary token used to execute requests via Spark Connect. Used only together with Query Tracker. | 2.8.0 |

{wide-content title="Options for configuring the Spark Connect server"}

## Options for running tasks in an internal cluster { #spark-submit-yt-conf }

To run tasks in an internal cluster, use the `spark-submit-yt` wrapper. Its parameters match those of the `spark-submit` command from the Spark distribution, with the following exception:
- Instead of `--master`, you should use the parameters `--proxy` and `--discovery-path`. They determine which {{product-name}} cluster will be used to run computations and which internal Spark cluster on that {{product-name}} cluster the task will be sent to, respectively.

[*executor-app-id]: After a failure, {{product-name}} may restart the driver on the same host and port. The new Spark application has a different `appId`. If an executor from the previous run contacts the same address with its old `appId`, the driver rejects its registration.
