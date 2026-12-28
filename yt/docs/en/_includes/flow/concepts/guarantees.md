# Processing guarantees in {{product-name}} Flow

## Overview {#overview}

Flow provides **exactly-once semantics** for event processing by default. This means:

- Consumers get the result of processing each input message exactly once, with no losses or duplicates.
- The [state](../../../flow/concepts/stateful.md) is updated atomically along with message processing.

If needed, you can relax the semantics to [**at-least-once**](#at-least-once) or [**at-most-once**](#at-most-once) — for example, to reduce latency or lower the pipeline’s resource consumption.

## Exactly-once semantics {#exactly-once}

### How it works {#how-it-works}

Exactly-once is ensured by three mechanisms that work together.

#### 1. Lease transaction {#lease}

A `Lease` is a controller-owned master transaction that the controller creates for each [job](../../../flow/concepts/glossary.md#job). Users do not create the Lease or control its lifetime. The controller keeps the Lease active with periodic pings and checks the state of all Leases on every scheduling cycle.

Every ordinary transaction in which a job commits [epoch](../../../flow/concepts/glossary.md#epoch) data lists that job’s Lease as a prerequisite in `prerequisite_transaction_ids`. The Lease must remain active for the commit to succeed. A Lease ends in one of two ways. The controller aborts it whenever it removes the job: during partition rebalancing, after a job failure or a lost worker, or when the pipeline stops, pauses, or completes. A Lease also expires on its own if the controller stops keeping it alive with pings. Both routes activate the same barrier.

After the Lease is aborted or expires, commits guarded by that prerequisite are rejected, so a zombie job cannot write data after the controller no longer considers it the owner of its [partition](../../../flow/concepts/glossary.md#partition). Even when it has no data, a job periodically commits a nearly empty transaction with the same prerequisite to detect that its Lease has been lost.

When a Lease expires, the controller notices it on the next scheduling cycle and removes the job it belonged to. While the pipeline remains active and scheduling continues, after a Lease is aborted or expires the controller removes the old job if it is still present, schedules the necessary replacement jobs for the affected current partitions, and creates a new Lease for each replacement job. Each replacement restores state from the last committed epoch, resumes processing the affected current partitions, and may reprocess only uncommitted work. When the pipeline completes, stops, or pauses, the controller instead removes jobs, terminates their Leases, and schedules no replacements.

Lease is a commit-time ownership barrier. By itself, it does not perform [input message deduplication](#input-dedup), provide [output data atomicity](#output-atomicity) or [state atomicity](#automatic-guarantees), or cover [arbitrary external side effects](#side-effects).

#### 2. Input message deduplication {#input-dedup}

- **Internal streams** (`input`). In the default `input_messages` mode, Flow checks each message’s key and `message_id` in `input_messages` or `compact_input_messages`. The compact variant is selected automatically when `experimental_enable_non_uint_key` is disabled (partitioning is done exclusively by a `uint64` hash column); you can override this behavior with the `use_compact_input_messages` parameter. Older `message_id` values are removed from this table using [SystemWatermark](../../../flow/concepts/glossary.md#timestamps-and-watermarks).
- **Frontier deduplication**. In `frontier` mode, each transform partition stores its own progress for its input streams and sources. After repartitioning, it saves references to predecessor rows and loads the relevant frontiers from them at startup. This mode automatically applies to every eligible input stream of this computation, regardless of the `message_id` suffix. All producers must be Swift ordered sources, stable batch sources, transforms, or transform ordered sources. Otherwise, Flow uses `input_messages` for the entire stream. Frontiers reduce the number of keys Flow looks up in `input_messages`. If a batch includes messages from streams that do not qualify, Flow may still need to query the table.

  Before switching to `frontier`, set the consumer’s [`input_deduplication`](../../../flow/generated_docs/all_yson_structs.md#NYT_NFlow_TComputationSpec) to `frontier_shadow`. In this mode, `input_messages` still decides which messages to process, and the worker compares its decisions with the frontiers. Check that the worker log lists the intended streams in `FrontierStreamIds`. Run a representative workload that includes restarts and repartitioning. `input_store/frontier_deduplication/missing_source`, `input_store/frontier_deduplication/order_violations`, and `input_store/frontier_deduplication/shadow_would_lose` should stay at zero. For both transitions, change modes when the pipeline is `Stopped` after a successful [drain](../../../flow/concepts/glossary.md#start-stop-pause-pipeline).

  If a key or the set of outputs changes on replay, a frontier can [discard every variant of a message](../../../flow/concepts/swift.md#determinism). If any eligible stream requires processing at least one variant, select `input_messages` for the whole computation.

  Before upgrading, drain the pipeline to `Stopped`. Remove `disable_frontier_deduplication` from every computation in the static spec, including those with the default value. Strict validation rejects this parameter. Before restarting, check which streams now use frontiers.

  **If a frontier row grows too large.** If either the compressed state or the list of references exceeds 16 MiB, YT rejects the write and the epoch cannot commit. To recover from `frontier` mode, pause the pipeline and wait for `Paused`. In the affected consumer’s static spec, change only `input_deduplication` to `frontier_fallback`. Apply the change with `set_pipeline_spec` and `force=True`, then start the pipeline. The installed Flow version must already support this mode.

  Flow skips duplicates recorded in either the saved frontiers or the `input_messages` table (or `compact_input_messages`). It writes new markers only to that table. Preserve both histories and drain the pipeline successfully to `Stopped` before changing modes again.

- **Sources** (`source`): deduplication by offsets — consumer offsets advance only after a successful [epoch](../../../flow/concepts/glossary.md#epoch) commit.
- **[Timers](../../../flow/concepts/glossary.md#timer)**: the result of timer processing is committed in the same transaction as the timer’s deletion.

#### 3. Output data atomicity {#output-atomicity}

The way output messages are delivered depends on the [sink](../../../flow/concepts/glossary.md#sink) type:

- **Synchronous sinks** (for example, `TSyncQueueSink`) write data to the target system in the same epoch transaction. The write and acknowledgment are atomic.
- **Asynchronous sinks** (for example, `TAsyncQueueSink`{% if audience == "internal" %}, `TLogbrokerSink`{% endif %}) synchronously store messages in {{product-name}} in the `output_messages` table, then deliver them after the epoch is committed, using durable progress in the target system for deduplication. `TAsyncQueueSink` skips replayed message IDs up to `last_message_id` in the producer session’s `user_meta`; IDs must strictly increase, and session sequence numbers are physical.{% if audience == "internal" %} `TLogbrokerSink` uses `(producer_id, seqNo)` and resends with the same `seqNo`.{% endif %} This implements the [transactional outbox](https://en.wikipedia.org/wiki/Inbox_and_outbox_pattern#The_outbox_pattern) pattern with deduplication in the target system, if it supports it.

### What the developer must do {#developer-responsibilities}

Flow’s exactly-once guarantees apply to the pipeline’s internal state and built-in delivery mechanisms. However, your custom code can break these guarantees if you don’t follow these rules.

#### Computation determinism {#determinism}

Determinism requirements depend on the computation type.

- **For [Swift](../../../flow/concepts/swift.md) computations** (`TSwiftMapComputation`, `TSwiftOrderedSourceComputation`, `TSwiftStableBatchSourceComputation`) determinism is strictly required. In Swift computations, computation results aren’t materialized between epochs and can be recalculated on restart. If different attempts to compute the same message yield different results, you might mix results from different attempts, or lose or duplicate data.
- **For regular computations** (`TTransformComputation`, `TTransformOrderedSourceComputation`) non-deterministic code is technically allowed: exactly one attempt (out of all attempts caused by job restarts) is applied atomically. No result mixing occurs. However, if your code produces different output on a rerun, it can lead to unexpected behavior — especially if it has side effects (like writing to external systems) or updates state based on non-deterministic values.

{% note warning "What breaks determinism" %}

- Using the current time (`Now()`, `time.time()`) in business logic.
- Generating random numbers.
- Calling external services whose results can change between calls.

{% endnote %}

#### Side effects {#side-effects}

Any action outside Flow — an HTTP request, writing to a file, sending a notification — **isn’t covered** by exactly-once guarantees. If a job restarts, such an action might be executed again.

If side effects are unavoidable, you must ensure their idempotency yourself (for example, by using the message’s unique ID as an idempotency key).

#### External state {#external-state}

Updates to Flow’s [internal state](../../../flow/concepts/stateful.md) (YSON-state, External State via `IExternalStateManager`) are atomic and safe. However, if a computation modifies data in an external system (a database, cache), those changes aren’t part of the epoch transaction and might be duplicated.

### What Flow guarantees automatically {#automatic-guarantees}

- Internal streams between [computations](../../../flow/concepts/glossary.md#computation) — exactly-once.
- [State](../../../flow/concepts/stateful.md) updates — atomic with message processing.
- Timer processing and deletion — in the same transaction.
- Advancing [source](../../../flow/concepts/glossary.md#source) offsets — only after a successful epoch commit.

## At-least-once semantics {#at-least-once}

At-least-once guarantees that each message is processed **at least once**, but allows repeated processing. This can be useful when your business logic is naturally idempotent and the cost of deduplication is unreasonably high.

### Mode `processing_mode: at_least_once_consistent` {#processing-mode}

You set the `processing_mode` parameter at the `TTransformComputation` level in the spec. The default value is `exactly_once`.

```
"computations" = {
    "MyComputation" = {
        "processing_mode" = "at_least_once_consistent";
        ...
    };
};
```

**What changes**: input message deduplication by `message_id` is disabled. Messages might be processed again after a job restart.

**What doesn’t change**: state remains consistent (that’s why “consistent” is in the mode name). Epoch transactionality, the Lease mechanism, and the atomicity of state updates all keep working.

**When to use it**: when deduplication overhead is significant and your business logic is idempotent (for example, `insert_or_assign` instead of `increment`).

### Batching in Swift computations: `allow_batching_with_relaxed_guarantees` {#swift-allow-batching-with-relaxed-guarantees}

You set the `allow_batching_with_relaxed_guarantees` parameter in the `parameters` block of a `TSwiftMapComputation` computation. The default value is `%false`.

```
"computations" = {
    "MyBatcher" = {
        "parameters" = {
            "allow_batching_with_relaxed_guarantees" = %true;
        };
        ...
    };
};
```

**What changes**: a single output message can combine multiple input messages (batching) — for example, to collapse many small messages into one large message and reduce the load on the number of messages per partition downstream. The combined message gets a `MessageId` derived deterministically from the set of its parents' `MessageId`s, and an input message is considered processed only after all its children are delivered.

**What this means for guarantees**: on restart, the batch boundaries might differ. A replay that reproduces a batch with the same set of parents yields the same `MessageId` and is deduplicated; but if a parent ends up in a batch with a different composition, that batch's `MessageId` is different — downstream computations must be ready to see each parent’s content more than once (at-least-once). Also, the `MessageId` order within a single key isn’t preserved on the downstream computations’ side: any logic that relies on `MessageId` ordering within a key must be rewritten to account for this.

**When to use it**: when you need to aggregate the message stream (batching/collapsing), and the downstream logic is idempotent and doesn’t depend on `MessageId` order within a key. With the flag disabled (default), each output message has exactly one parent and the Swift computation keeps exactly-once guarantees.

{% if audience == "internal" %}

### At-least-once sinks {#at-least-once-sinks}

The [Logbroker](../../../yandex-specific/flow/extensions/logbroker.md) connector provides separate sink classes with at-least-once semantics:

- `TAtLeastOnceLogbrokerSink`
- `TAtLeastOnceLogbrokerFramingSink`

These sinks inherit from `TSyncSinkBase` and write to Logbroker directly during epoch processing, **without intermediate storage** of output messages in {{product-name}} tables.

**Why at-least-once**: writing to Logbroker is an external operation that isn’t rolled back if the epoch transaction fails. If the epoch transaction doesn’t commit after a successful write to Logbroker, the same messages are sent again on restart. There’s no persistent `producer_id`/`seqNo` that would let Logbroker deduplicate such repeats.

**Trade-off**: skipping intermediate storage in {{product-name}} reduces latency and cost, but allows duplicates in Logbroker on failures.

{% endif %}

## At-most-once semantics {#at-most-once}

At-most-once guarantees that each message is processed **no more than once**, but allows message loss.

The asynchronous [YT Queue sink](../../../flow/connectors/queue.md) supports this mode. Enable it with the static parameter `at_most_once_strategy.enabled`. The dynamic `at_most_once_strategy` parameters control the queue byte limit (`total_queue_bytes_limit`) and the shutdown grace period (`suspend_destruction_duration`). Messages are acknowledged before delivery and may be dropped when the local queue is full or a write outcome is uncertain.

**When to use it**: for telemetry, metrics, best-effort notifications — scenarios where losing some messages is acceptable and throughput is more important than reliability.

## Ordering guarantees {#ordering}

Flow **doesn’t guarantee** global message processing order. However, there are guarantees for derived messages with matching [keys](../../../flow/concepts/glossary.md#key) within a single [lineage](../../../flow/concepts/lineage.md) chain.

For details, see the [Message processing order](../../../flow/concepts/ordering.md) section.

## How connectors affect guarantees {#connectors}

Each [connector](../../../flow/connectors/about.md) has its own set of guarantees, which depend on the connection type (source/sink) and the sink variant (sync/async/at-least-once).

### Queue (QYT) {#queue-guarantees}

- **Source**: exactly-once — consumer offsets advance only after epoch commit.
- **Synchronous sink** (`TSyncQueueSink`): exactly-once — writing to the queue happens in the main epoch transaction. Works only on the main processing cluster.
- **Asynchronous sink** (`TAsyncQueueSink`): exactly-once — messages are stored in `output_messages`, then delivered through a Queue API producer session. Its `user_meta.last_message_id` stores the last written message ID, so replayed messages with IDs up to it are skipped. IDs must strictly increase; session sequence numbers are physical. Works cross-cluster.

For more details, see [Queue](../../../flow/connectors/queue.md).

### Static Table {#static-table-guarantees}

- **Source**: exactly-once — deduplication by read ranges.
- **Sink** (`TArrivalOrderTableSink`): exactly-once — the output table and its progress commit in a single master transaction; a per-partition frontier deduplicates replay, so a partially covered replay writes only the uncovered tail without restarting the job; the delivery callback fires only after that external commit and the following Flow commit.

For more details, see [Static Table](../../../flow/connectors/static-table.md).

### HTTP {#http-guarantees}

- **Source**: none.
- **Asynchronous sink** (`TAsyncHttpSink`): at-least-once — POST requests run outside the epoch transaction, so the receiver must make the operation idempotent or deduplicate the stable message ID sent in `Idempotency-Key` by default.

For more details, see [HTTP extension](../../../flow/extensions/http.md).

### Kafka {#kafka-guarantees}

- **Source**: exactly-once — offsets are stored in the pipeline state and advance only after epoch commit.
- **Asynchronous sink** (`TKafkaSink`): exactly-once by default — messages are stored in `output_messages` and written after epoch commit in Kafka transactions together with a progress marker, and a restarted sink skips the messages the marker covers. Consumers must read with `isolation.level = read_committed`. If the marker is lost while messages may already be committed, the sink stops instead of writing possible duplicates. With `delivery_guarantee = at_least_once`, the sink writes with an idempotent producer without transactions, and a restart may write again messages that are already in Kafka.
- **Synchronous sink** (`TAtLeastOnceKafkaSink`): at-least-once — each epoch waits for Kafka to acknowledge its records. If the epoch does not commit after a successful write, the same records are written again on restart.

For more details, see [Kafka extension](../../../flow/extensions/kafka.md#guarantees).

{% if audience == "internal" %}

### Logbroker (YDB Topics) {#logbroker-guarantees}

- **Source**: exactly-once — consumer offsets are fixed after epoch commit.
- **Exactly-once sinks** (`TLogbrokerSink`, `TLogbrokerFramingSink`): messages are stored in `output_messages`, then delivered with `producer_id` + `seqNo` with retries. Logbroker deduplicates repeats within a single cluster. The cost is an extra write to {{product-name}}.
- **At-least-once sinks** (`TAtLeastOnceLogbrokerSink`, `TAtLeastOnceLogbrokerFramingSink`): writing to Logbroker without intermediate storage. Lower latency, but duplicates are possible on failures.

#|
|| | **Exactly-once sink** | **At-least-once sink** ||
|| Intermediate storage in {{product-name}} | Yes (`output_messages`) | No ||
|| Deduplication in Logbroker | `producer_id` + `seqNo` | No ||
|| Latency | Higher (extra write) | Lower ||
|| Duplicates on failure | No | Possible ||
|#

For more details, see [Logbroker](../../../yandex-specific/flow/extensions/logbroker.md).

{% endif %}

### ClickHouse {#clickhouse-guarantees}

The ClickHouse extension provides two guarantee levels across three sink classes; your choice directly affects message processing guarantees:

- **Exactly-once sinks** (`TClickHouseBatchingSink`, recommended by default, and `TShardedClickHouseBatchingSink`): messages are stored in `output_messages` and deterministically grouped into batches by the same `MessageId` boundaries. In an unsharded sink, `insert_deduplication_token` equals the batch’s maximum `MessageId`. With `shard_hosts`, each shard receives that batch token with a `:<shard name>` suffix. A byte-identical replay carries the **same** deduplication token even after `group_by` repartitioning, so exactly-once survives repartitioning. ClickHouse deduplicates the repeat by the token.
- **At-least-once sink** (`TAtLeastOnceClickHouseSink`): the epoch batch is written synchronously during processing without intermediate storage and without a deduplication token. Lower latency and load on {{product-name}}. A failed write prevents the epoch from committing, so messages are not lost. Known transient errors are retried without a limit; unclassified errors are attempted at most `max_insert_attempts` times in total (10 by default), and permanent errors fail immediately. On failure after a successful write but before epoch commit, the same batch is written again, so duplicates are possible.

Exactly-once requires one of the ClickHouse table engines that deduplicate inserted blocks (see [Data Replication](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication) and [SharedMergeTree](https://clickhouse.com/docs/cloud/reference/shared-merge-tree) in the ClickHouse documentation):

- `ReplicatedMergeTree`
- `ReplicatedReplacingMergeTree`
- `ReplicatedSummingMergeTree`
- `ReplicatedAggregatingMergeTree`
- `SharedMergeTree`

Each sink instance creates its writer session lazily on the first write and keeps it until the instance stops. Complete target metadata validation runs when that session starts. Dynamic reconfiguration recreates clients when the write timeout changes and updates the relevant deduplication-window checks, but it does not repeat engine, schema, or replication-identity validation. After changing the target table, pause and start the pipeline so new sink instances validate it. `Distributed` tables, engines outside the `MergeTree` family, and multi-host or failover targets within a shard that cannot be proven to identify the same logical table are rejected. A single-host, non-replicated `MergeTree` without block deduplication is accepted with a warning, but exactly-once degrades to at-least-once. The deduplication window is finite and gets evicted: if a replay reaches ClickHouse later than the deduplication token’s eviction, exactly-once also degrades to at-least-once. If a known deduplication window is shorter than `replay_horizon`, the sink writes a structured warning with the attributes `Database`, `Table`, `DedupWindowSetting`, `ReplayHorizon`, and `DedupWindow`.

Summary table of guarantees by sink class:

#|
|| | **Exactly-once sink** | **At-least-once sink** ||
|| Intermediate storage in {{product-name}} | Yes (`output_messages`) | No ||
|| Deduplication in ClickHouse | `insert_deduplication_token` (max `MessageId`; with `shard_hosts`, plus `:<shard name>`) | No ||
|| Latency | Higher (extra write) | Lower ||
|| Loss on failure | No | No ||
|| Duplicates on failure | No | Possible ||
|#

For more details, see [ClickHouse extension](../../../flow/extensions/clickhouse.md).

### Service log {#servicelog-guarantees}

- **Source**: exactly-once — deduplication by read ranges. The service log is an infinite source that cycles through the table. Exactly-once guarantees apply within each cycle.
- No sink. The sorted dynamic table used as a service log source is often populated by the pipeline itself via [external state](../../../flow/concepts/stateful.md#external-state) operations. For example, a `TTransformComputation` type computation updates table records at each epoch.

For more details, see [Service log](../../../flow/connectors/servicelog.md).

{% if audience == "internal" %}

### GrUT WatchLog {#grut-guarantees}

- **Source**: exactly-once — consumer offsets are fixed after epoch commit.
- No sink.

For more details, see [GrUT WatchLog](../../../yandex-specific/flow/extensions/grut-watchlog.md).

### BigRT Queue {#bigrt-guarantees}

An extension over the [Queue](../../../flow/connectors/queue.md) connector that adds batching and compression. Guarantees are identical to the base Queue connector:

- **Source**: exactly-once.
- **Synchronous sink** (`TSyncBigRTQueueSink`): exactly-once.
- **Asynchronous sink** (`TAsyncBigRTQueueSink`): exactly-once.

For more details, see [BigRT Queue](../../../yandex-specific/flow/extensions/bigrt.md).

### Monium {#monium-guarantees}

Monium is a pull-based metrics system; unlike queues (Queue, Logbroker, BigRT), it has neither a persisted offset on the server side nor a message-level deduplication mechanism (`producer_id`/`seqNo`). This limits the extension’s guarantees compared to queue connectors.

- **Source** (`TMoniumSource`): the poller periodically calls `DataService.Read` for the half-open interval `[LastPolledTo, min(now, LastPolledTo + poll_interval))` (`from_time` is included, `to_time` is excluded — matches `containsOpenClose` from Solomon’s `Interval`) and emits each time-series point as a separate message plus a technical heartbeat at the end of each poll. After a successful response, `LastPolledTo` is set to the poll’s `to_time`, so a point at the boundary goes only to the next poll — poll windows don’t overlap, and points at window boundaries aren’t duplicated. On pipeline restart, `LastPolledTo` is restored from `GetPersistedEventWatermark()` (this is the `Meta.EventWatermark` of the last committed heartbeat, equal to the corresponding poll’s `to_time`), so downtime of any duration **doesn’t cause point loss** — the source iteratively catches up with history in `poll_interval` steps. At the internal streams level, each message gets a unique offset (exactly-once for internal streams); Flow doesn’t deduplicate by point content (`(sensor, timestamp, labels)`) — this is **at-least-once** at the metric points level.
- **Sink** (`TMoniumSink`): exactly-once at the framework level — messages are stored in `output_messages`, then delivered via `MetricsDataService.Write` with exponential backoff. Monium **doesn’t support** message-level deduplication, so on a network retry the same `(timestamp, labels)` point might be written again. This is safe for metrics whose overwrites are idempotent (`DGAUGE`, `IGAUGE` — the last write by `(timestamp, labels)` wins), but it can cause artifacts for delta metrics; monitor your sensors’ behavior and, if in doubt, use `DGAUGE`.

For more details, see [Monium](../../../yandex-specific/flow/extensions/monium.md).

{% endif %}

## Fault tolerance {#fault-tolerance}

- The [pipeline](../../../flow/concepts/glossary.md#pipeline) survives the failure of individual machines and data centers.
- While the pipeline remains active and scheduling continues, if a job fails, the controller removes it, aborts its [Lease](#lease) if it is still active, and schedules the necessary replacement jobs for the affected current partitions, with a new Lease for each replacement job. See [Lease transaction](#lease) for the fencing and recovery sequence.
- Internal streams are stored in {{product-name}} dynamic tables — data loss isn’t possible during normal storage operation.
- [Automatic partition balancing](../../../flow/about.md) redistributes load when the cluster topology changes.

## See also

- [Flow overview](../../../flow/about.md)
- [Message processing order](../../../flow/concepts/ordering.md)
- [Timers](../../../flow/concepts/timers.md)
- [Stateful processing](../../../flow/concepts/stateful.md)
- [Connectors](../../../flow/connectors/about.md)
