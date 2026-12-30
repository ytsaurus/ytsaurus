# Key Visitor Streams in {{product-name}} Flow

## Why you need key-visitor streams {#why-key-visitors}

Stateful computations accumulate an [internal state](../../../flow/concepts/glossary.md#state) per key while processing incoming messages. You often need to periodically scan this state—even without an incoming message for a specific key. Common tasks include:

- **TTL / eviction**: iterate over all keys and delete outdated records.
- **Periodic aggregates**: emit the current value for each key once a day.
- **Forced re-evaluation**: trigger a recalculation for all keys in the background.

Standard timers (see [Timers](../../../flow/concepts/timers.md)) aren’t suitable here. You must register them for each key in advance, but the set of keys can grow without an explicit “new key appeared” event. For example, keys may arrive only via state stores, not through a message stream.

A key-visitor stream solves this problem. A background task in the worker periodically scans the entire state of a partition and emits a `TVisit` message for each key into a special internal stream. The process function subscribes to this stream via `ProcessVisit` (C++) or `on_visit` / `OnVisit` / `onVisit` (Python / Go / Java) and decides how to handle its state, just like it would for a regular incoming message.

To delete expired rows based on the last event time, [set up state retention](../../../flow/concepts/state-retention.md).

## How it works {#how-it-works}

### Pass lifecycle {#pass-lifecycle}

1. **Background fill**. A worker scans pages of keys and buffers visits. All partitions follow the same calendar rounds. Each round starts at a multiple of `period` since the Unix epoch. With `period=1h`, each hour starts a new round.
2. **Emit**. Ready `TVisit` messages are delivered by the engine via `GetNextBatch` and reach the process function in `ProcessVisit`.
3. **Coverage**. The worker records the start time of the round in which it generated each page. As the consumer takes visits, the worker saves progress for the consumed range in `key_visitor_states` in the same transaction as the computation results. A change to `period` leaves saved times intact.
4. **Next round**. Once a partition has covered its range, it waits for the next round. If work remains at the boundary, the worker visits the oldest ranges first. One visit in the current round clears any missed rounds for that key.
5. **Final pass**. With the default `finite=%true`, when every followed stream is Completed (by default, all input and source streams—see `upstream_streams`), the visitor finishes after a final pass and its partitions become `Completed`. With the default `full_final_pass=%true`, that pass starts after the inputs finish and guarantees at least one complete scan. Setting `full_final_pass=%false` marks the current pass final and can finish sooner without that guarantee. With `finite=%false`, there is no final pass and the visitor keeps scanning.

### Partitioning {#partitioning}

The state is partitioned by the uint64 hash of the first column in `group_by_schema` (usually `farm_hash(key)`). Each partition uses its own `TKeyVisitor` to scan its hash range.

The static `bucket_count` parameter divides a partition into equally sized hash ranges called buckets (16 by default). The worker chooses among buckets with the oldest outstanding round. It recursively compares the two halves of the bucket list and prefers the half with the smaller fraction already scanned. Within a bucket it reads the leftmost eligible range first.

The scan schedule is based on the width of the hash range. Halfway through the round, the worker aims to cover half the range, spreading reads across buckets. If a new partition boundary separates the scanned and unscanned parts of a bucket, [lag can increase](#repartitioning-lag).

For each range, the worker records the start time of the last round in which it visited that range. It stores this information at both bucket boundaries. After repartitioning, it clips visible ranges to the new buckets. A partition entirely inside a former bucket may see neither boundary. For example, a child `[30, 40)` cannot see the boundaries of `[20, 51)`. A bucket with no history starts at the current phase of the round. Halfway through a round, the worker assumes the first half is covered. Those keys can wait until the next round. The same rule applies on first startup and when replacing state that predates calendar rounds.

If merged partitions restore a mix of final and ordinary pass coverage, the visitor keeps the committed coverage and timestamps but resumes an ordinary pass. With the default `full_final_pass=%true`, it finishes that pass and starts a new complete final scan after all followed streams complete. This can repeat visits from a previously final pass.

## Guarantees {#guarantees}

| Property | Guarantee |
|---|---|
| Each key per round | With stable keys and partition boundaries, a complete scan of a round visits each eligible key once. Pauses or slow reads can extend the interval between visits beyond two periods. |
| Worker restart | With unchanged boundaries the worker recovers committed progress. Uncommitted pages may be read again. |
| Partition rebalance | Only visible bucket boundaries supply progress. Missing history can delay or repeat visits. See [Partitioning](#partitioning). |
| Completion of followed streams | With default `finite=%true`, the visitor completes after the inputs and sources selected by `upstream_streams` finish. Default `full_final_pass=%true` guarantees a full pass started after completion; `%false` may finish during the current pass. |
| `finite=%false` | No final pass: the visitor scans while the pipeline runs. |
| `Period` | Best-effort. Under throttler load or slow `KeyStates` reads, the achieved period grows. See observability below. |
| Scan order | The oldest round takes priority. Keys are sorted within each scanned range. |

## Which computations support visit streams {#supported-computations}

| Process-function adapter | Visit stream support |
|---|---|
| `TProcessFunctionComputation` | ✓ |
| `TProcessFunctionSwiftMapComputation` | ✓ (only for state handling: emitting to output from `ProcessVisit` is forbidden, see [Swift](../../../flow/concepts/swift.md#swift-map)) |
| `TProcessFunctionSourceComputation` | ✗ |
| `TProcessFunctionTransformOrderedSourceComputation` | ✗ |

## Configuration {#configuration}

To make a computation accept a visit stream, you must fill the `key_visitor_streams` field in its static spec:

```yson
"tester" = {
    "computation_class_name" = "NYT::NFlow::TProcessFunctionComputation";
    "processing_function" = "NYT::NFlow::NMyProject::TMyFunction";
    "group_by_schema" = [...];
    "key_visitor_streams" = {
        "visit_iter" = {};
    };
    ...
};
```

### Schema requirements {#schema-requirements}

- `group_by_schema` must start with a `uint64` column. This column is used as the hash to split the partition into buckets. The check runs at spec submit time.

### Static spec parameters {#static-params}

- `time_filter` selects a key if at least one row in the key sources has a timestamp at or below the cutoff. The visitor emits the key once even if several rows match. A missing row or a joiner in `weak_external_names` cannot trigger a visit. If a joiner marks a range unreadable, other sources can still trigger visits in that range.
- Flow rounds milliseconds and microseconds down to whole seconds. A null timestamp counts as zero. Negative values in signed columns pass the scan, but the C++ state accessor’s `GetTimestamp()` throws because `TSystemTimestamp` is unsigned.
- `names` lists internal states to scan. An empty list skips internal states. If you specify only `external_names`, the visitor scans only the listed external sources.
- `weak_external_names`: a list of visitor-driven external-state joiners scanned in step with the visit stream without contributing keys. Such a joiner is read over the same key ranges as the other sources, so its row is available in `ProcessVisit` for the visit key, but a key present only in the joiner produces no visit (a left join against the keys of `names`/`external_names`). Must not overlap with `external_names`; the "at most one visit stream per joiner" rule covers both lists. See [Static table joiner](#static-table-joiner).
- `external_names`: a list of [external-state managers](../../../flow/concepts/glossary.md#state) and visitor-driven external-state joiners (see [Static table joiner](#static-table-joiner)) for the computation, whose tables are used to count keys. This lets the visitor scan the external state (including that of companion computations) and evict outdated records via `clear()` in the visit handler. If only `external_names` is specified (without `names`), only the listed external state is scanned; internal states aren’t scanned. If neither `names` nor `external_names` is specified, all internal states and all external-state managers of the computation are scanned, but joiners aren’t; a joiner is scanned only if explicitly listed in `external_names`, and in no more than one visit stream of the computation (checked at spec submit time).
- `upstream_streams`: which of the computation’s input and source streams the visitor follows, that is, whose completion it waits for before the final pass (see [Pass lifecycle](#pass-lifecycle)). When unspecified, all input and source streams of the computation. Only meaningful with `finite=%true` (see [Dynamic spec parameters](#dynamic-params)). For when the list needs narrowing, see [`streams_dependency`](#deps).

### Dynamic spec parameters {#dynamic-params}

In `dynamic_spec.computations.<id>.key_visitor_streams.<name>`:

- `period` sets the target round duration. The default is one day.
- `catchup_speedup_multiplier` limits the scan rate while catching up. The default and effective maximum are 1.2. The worker requests only work already due, so it cannot use the extra capacity to run ahead of schedule.
- `catchup_lag_threshold` is ignored. You can remove it from the dynamic spec.
- `max_scan_rows_per_iteration` limits the total number of rows the visitor reads across its sources per iteration. Rows rejected by `time_filter` count toward the limit. Each source resumes at the next row, even if it has the same computation key as the previous row.
- `buffer_row_limit`: the maximum size of the internal buffer of ready visits between the background fill and `GetNextBatch`.
- `finite`: whether the visitor follows the computation inputs and sources to completion. Default `%true` performs a final pass after they finish, then completes the partitions. Set `%false` for a periodic scanner that must run throughout the pipeline lifetime, especially a computation with no input or source streams. This dynamic setting can be switched on a running pipeline to request completion. Switching back to `%false` resumes scanning only before a pass has been marked final; once partitions are `Completed`, they must be recreated by repartitioning.
- `full_final_pass`: whether the final pass must be a complete scan begun after the inputs finish. Default `%true` guarantees at least one such scan. With `%false`, the current pass can be marked final and stop sooner, without that guarantee.
- `background_fill_period` sets the delay between idle iterations (500 ms by default). An iteration reads at most one page per source within the shared row limit. When a range needs more pages, the visitor schedules the next iteration immediately.

### Computation with only a visit stream {#key-visitor-only}

A key-visitor stream can be the **only** source of work for a computation: `input_stream_ids` is empty, there are no `source_streams`, and work comes only from scanning the external state (`external_names`). This is the auditor pattern: periodically re-evaluate keys in an external table without a message stream. Such a computation is partitioned by uint64 hash ranges in the same way as an input-driven one (see [Partitioning](#partitioning)); the number of partitions is set by `min_partition_count` / `max_partition_count` / `desired_partition_count` in the dynamic spec.

The requirement for `group_by_schema` (first column must be `uint64`, see [Schema requirements](#schema-requirements)) is mandatory for such a computation—the partition ranges are built from it.

Set `finite=%false` in the [dynamic parameters](#dynamic-params) for this input-free scanner. With default `%true`, there are no inputs to wait for, so its first pass is final and the partitions complete after one full scan.

{% note warning %}

**One external table, one writer.** A visitor computation modifies the external state. Don’t modify the same external table from multiple computations: concurrent writes from different computations aren’t serialized and lead to races and lost updates. At spec validation time, YT path ownership is checked: if two computations declare writes (via their external-state managers) to the same `(cluster, path)`, the spec submit fails with the `claimed for writing` error.

{% endnote %}

### Clear expired rows in a visit handler {#clear-expired-rows}

A filtered visit carries the inclusive cutoff in Unix seconds. Read it as `TimestampUpperBound` in C++ and Go, `timestamp_upper_bound` in Python, or `getTimestampUpperBound()` in Java and Kotlin. Unfiltered visits have no cutoff.

Check the current timestamp of each row before clearing it. For example, with a cutoff of 100, timestamps 90 in A and 105 in B trigger one visit. If neither row has changed, clear only A.

### Static table joiner {#static-table-joiner}

The scan can read not only the computation’s state but also an external **static** table—via the external-state joiner `TStaticTableKeyVisitorJoiner`, listed in `external_names`. The table must be sorted by the computation’s `group_by_schema`: the prefix of its key columns must match that schema in names and types. The joiner reads the table sequentially, in the same key order as the state scan, and passes the table row to `ProcessVisit` as a read-only state for the visit key. Table keys take part in the scan on an equal footing with state keys: a visit arrives even for a key that isn’t yet in the computation’s own state.

If several rows share a computation key, `ProcessVisit` receives the last row for that key in table order. An earlier row can satisfy the time filter and trigger the visit.

This is the basis of the reconciliation pattern: a periodic scan aligns the computation’s own state with the external table—keys present in the table are updated, and keys missing from it are deleted. Requirements for the table, behavior when the source is unavailable, and a code example are in the [TStaticTableKeyVisitorJoiner](../../../flow/cpp/state.md#static-table-key-visitor-joiner) section.

For the enrichment pattern, where the computation’s own state drives the keys and the table is read only for its row data, list the joiner in `weak_external_names` instead of `external_names`. It is still read in step with the scan over the same key ranges, but a key absent from the state produces no visit—the scan becomes a left join against the computation’s own keys. The joiner’s row for a visit key is available as usual; a key missing from the table yields an empty state.

### `streams_dependency` {#deps}

By default, the visit stream is **not** part of the computation’s `streams_dependency`: visitors are usually for internal cleanup and don’t produce output, and a stuck visitor shouldn’t block the completion of output streams. The “last pass” signal is delivered to the visitor locally by the worker (`SetUpstreamCompleted`)—this doesn’t require an edge in the graph.

If the process function **emits messages to output from `ProcessVisit`**, you must explicitly list the visit stream as the parent of that output in `streams_dependency`. Example:

```yson
"streams_dependency" = {
    "visits" = ["keys"; "visit_iter"];
};
```

Here, `visits` is the output stream, `keys` is the input, and `visit_iter` is the key-visitor stream. For a computation with only a visit stream (no input), there’s a single parent: `"visits" = ["visit_iter"]`.

If that output comes back to the same computation as an input stream, you get a **cyclic topology**: the cycle `visit_iter → requests → … → responses` closes on the computation’s own input stream. By default, the visitor follows that input, but it only completes once the visitor stops scanning the state.

In a production pipeline this doesn’t matter: sources are infinite, input streams never complete, and no value of `upstream_streams` starts a final pass. It matters where all pipeline sources are [finite](../../../flow/python/testing.md) and the pipeline must reach [`completed`](../../../flow/concepts/glossary.md#start-stop-pause-pipeline), that is, in [integration tests](../../../flow/python/testing.md). There, keep in `upstream_streams` (see [Static spec parameters](#static-params)) only the input streams that don’t depend on the visitor:

```yson
"input_stream_ids" = ["keys"; "responses"];
"output_stream_ids" = ["requests"];
"key_visitor_streams" = {
    "visit_iter" = {
        "upstream_streams" = ["keys"];
    };
};
"streams_dependency" = {
    "requests" = ["keys"; "visit_iter"];
};
```

Here, `responses` is produced by the visitor via `requests`, so the visitor follows `keys` only.

## Observability {#observability}

### Visit EventTimestamp {#event-timestamp}

All visits in a page share the same timestamps. `SystemTimestamp` and `AlignmentTimestamp` record the time after the read. `EventTimestamp` estimates when the page was due. Before adding the page, the visitor subtracts the estimated number of overdue visits divided by the target rate from the current time, rounding the delay down to whole seconds. Pages already in the buffer count toward generated progress. If the rate is unknown or zero, the visit uses the current time.

The stream estimates the same delay from committed progress. The system and event watermarks are each limited by the corresponding earliest timestamp among uncommitted visits, including buffered visits. For positive debt without a usable rate the estimated minimum is unknown. A completed empty stream has no minimum timestamps. Aggregate lag cannot tell you how long an individual key has waited.

### Scheduled visit rate {#scheduled-visit-rate}

The visit stream reports the target rate in both `new_count_per_sec` and `offered_count_per_sec`. It divides the estimated number of matching keys by the period in seconds. `processed_count_per_sec` measures committed visits. `count` and `ready_count` estimate missed visits in previous rounds plus any shortfall against the current round’s plan, using committed range coverage and sampled key density. A final sweep has its own schedule and accrues at most one pass of work.

The estimate uses the density of distinct matching keys in recently scanned hash ranges: smoothed key count divided by smoothed hash coverage, multiplied by the partition's hash span. Both counters use the same observation timestamps and a 30-second EMA window. Before the window matures, the ratio of cumulative counts and coverage provides an initial estimate. Empty reads contribute coverage with zero keys and can lower the estimated density; an estimated zero does not mean that the visitor is `Empty`.

The counters are not reset between passes. With no new reads, including while the buffer is full, the estimated rate stays unchanged. After a restart or repartitioning, the worker estimates the rate from new local observations. The per-bucket density samples used to estimate debt are persisted separately. Without positive hash coverage, the rate is absent; this includes ranges with identical hash values at both boundaries, even after a complete pass. Small samples, uneven hash distribution, and capped reads within one hash can cause transient bias. Changes in unscanned regions are not immediately visible. Once the finite visitor becomes `Empty`, its New and Offered rates are zero.

### Why lag can increase after repartitioning {#repartitioning-lag}

Within one partition, progress ahead of schedule in one range can offset a shortfall in another. After a split, the worker calculates each partition’s shortfall for the current round separately. A partition ahead of schedule contributes zero to the total. The total can therefore increase even if the worker restores all committed progress.

Suppose `period=1h` and there are no missed visits from previous rounds. The partition has 600 matching keys spread evenly across five [buckets](#partitioning). Halfway through the hour, the worker has committed visits for the first 60 of 120 keys in each bucket. The partition is on schedule.

Split the partition in half. The new boundary cuts through the middle of the third bucket. All 60 visited keys in that bucket go to the left partition. The remaining 60 go to the right partition.

#|
|| **Partition** | **Keys** | **Scheduled visits** | **Committed visits** | **Shortfall** (`ready_count`) ||
|| Before the split | 600 | 300 | 300 | 0 ||
|| Left | 300 | 150 | 180 | 0 ||
|| Right | 300 | 150 | 120 | 30 ||
|#

The total stays at 300 committed visits, but the stream’s `ready_count` rises from 0 to 30. At a target rate of five visits per minute, the right partition is six minutes behind schedule. If it commits six visits per minute [while catching up](#dynamic-params), the shortfall shrinks by one visit per minute. At that rate, it catches up in 30 minutes.

The `time_lag` and `event_time_lag` charts can show a more gradual increase. The lagging partition holds back the stream’s [watermarks](../../../flow/concepts/watermarks.md). Published watermarks never move backward, so lag grows while they stay at the same value.

### Diagnostics {#diagnostics}

- **State backend is unavailable**. If reading the state during a scan fails, the worker doesn’t crash: an error is reported to `/key_visitor/<stream>/background_fill`, and the read is automatically retried. A transient YT/RPC error resolves on retry; a persistent issue (schema mismatch, missing table) remains visible in the status and doesn’t break the pipeline.
