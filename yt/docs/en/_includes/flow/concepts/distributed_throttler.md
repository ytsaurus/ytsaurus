# Distributed Throttler in {{product-name}} Flow

Use the distributed throttler to globally limit the rate across the entire [pipeline](../../../flow/concepts/glossary.md#pipeline). Jobs use it before processing messages or performing custom actions. The `mode` parameter selects its implementation.

You can apply quotas to either the number of processed messages or the total size of their payload in bytes — separately or together.

Typical use cases:

- Limit the total load on an external API from all Jobs.
- Evenly distribute bandwidth across [partitions](../../../flow/concepts/glossary.md#partition) of a single [`Computation`](../../../flow/concepts/computation.md).
- Slow down reading from a source.

## Throttling modes {#modes}

The `dynamic_spec/throttlers/<id>/mode` parameter selects the implementation; an omitted entry uses `prefetching`. In both modes, `limit` sets the named throttler's total pipeline-wide limit, and quota classes divide it between groups of computations.

If you omit `limit` and leave `use_class_weights_as_limit = %false`, the throttler imposes no rate limit. Setting `limit = 0` stops quota accrual.

Workers can spend quota at the same time in both modes. If expensive calls to an external service must run one at a time, use a separate concurrency limit.

### Prefetching {#prefetching}

The default mode is `prefetching`. The Controller maintains a token bucket; clients prefetch quota chunks and spend them locally. The server chooses a class by weight and serves requests with older timestamps first within that class. The server bucket and local prefetching allow quota accumulation, so processing can be bursty.

The `period`, `request_period` and `max_grant_amount` parameters apply only to this mode.

### Adaptive {#adaptive}

On its first quota request, a worker opens a session with the controller. It sends a heartbeat every `adaptive.heartbeat_period` (10 seconds by default). For each partition it reports the quota class, cumulative admitted quota units and the current job priority set by `SetPriority`. A partition is active if it has a pending request, received quota, or tried to acquire quota since the previous heartbeat.

With no rate limit, the worker still opens a session and sends heartbeats. Once the controller confirms unlimited admission, the worker drains the queue without waiting for quota. The confirmation is valid for `adaptive.rate_lease_timeout`. If it expires, the worker waits for another reply. When a finite limit takes effect again, the worker starts with a zero balance.

On each heartbeat, the controller recalculates target rates for active partitions. The base weight estimates how many quota units a partition needs to advance its stabilized timestamp by one second. The controller keeps two minutes of observations with nonzero ordering keys. With at least five observations, it divides the quota admitted between the first minimum timestamp and the last maximum timestamp by the difference in seconds. If the partition has no estimate, it takes the mean measured weight of active peers in its computation at its current priority level, or 1 if none have an estimate. The controller then adjusts the weight for [relative lag](#priority).

The controller grants the reporting worker up to the sum of its partitions’ target rates, subject to the rate available across the pipeline. A lower grant frees capacity for other workers immediately. The worker applies the grant when it receives the reply, so a delayed or lost reply can temporarily bring the total rate in use above the limit. Each grant is valid for `adaptive.rate_lease_timeout` (30 seconds by default). For uninterrupted admission, set the lease timeout longer than the heartbeat period and leave enough time for the heartbeat RPC to complete.

One token bucket serves all jobs using the same throttler ID on a worker. It can accumulate credit up to the assigned rate multiplied by `adaptive.local_bucket_period` (100 ms by default). The worker uses the weights from its latest heartbeat to share quota among ready jobs. If a job cannot use its share, other ready jobs on the same worker can use it. With positive credit, the worker selects a ready batch and charges its full cost. If the balance becomes negative, the next batch waits for the debt to clear. After an idle period, a worker can spend the saved credit in addition to its rate over a second.

## Priority by lag {#priority}

Within each quota class, the highest active priority level receives the full budget when it is the only level. When levels compete, the highest receives 95% and all lower levels share the remaining 5%. The level comes from the current ordering key’s staleness and input stream priority. For catch-up, the controller compares the largest stabilized timestamps observed over the last two minutes among active partitions of the same computation and priority level. A partition with no observation gets a lag multiplier of 1. Otherwise its multiplier is `(1 + lag / acceptable_lag) ^ log2(1 + doubling_boost)`, where lag is the difference from the most advanced peer in seconds.

With the defaults of `adaptive.acceptable_lag = 2m` and `adaptive.doubling_boost = 0.3`, lags of 0, 2 and 6 minutes give multipliers of 1, 1.3 and 1.69. Setting `doubling_boost` to `0` disables the lag adjustment. In Prefetching mode, the server serves requests with older timestamps first.

The timestamp is compared by staleness first (messages older than `stale_input_boost_age`), then by [input stream priority](../../../flow/concepts/ordering.md#stream-priorities), and then by time. The `read_alignment_timestamp` of source streams uses the default priority 0 and is never treated as stale. A source before its first read or a job with no input timestamp reports a zero ordering key. Prefetching gives that request precedence. In Adaptive, active partitions with a zero key share the lower-priority budget with the other lower-priority partitions while their quota class has an active nonzero key. Each zero-key partition has weight 1. If all active keys in the class are zero, those partitions can use the full budget available to the class. A new nonzero key takes effect on the next heartbeat.

## Weighted quota classes {#quota-classes}

Declare quota classes in `classes`. When classes compete for quota, their weights determine their shares. In Prefetching mode, the server selects among classes with queued requests. In Adaptive mode, the controller divides the rate among active classes and adjusts partition weights within each class for lag. A worker can spend spare quota on other ready jobs using the same throttler on that worker. When a partition spends more than a fifth of a heartbeat interval waiting for quota, the worker reports quota pressure on its next heartbeat.

The controller estimates a partition’s demand from two active heartbeat intervals without quota pressure. It keeps recent observations across idle intervals for up to two minutes. For each interval it counts admitted units and the units requested but not granted by synchronous calls, including retries. It allows 25% headroom above the higher of the two rates. For a partition using `TryAcquireAvailable`, the controller allows room for one whole unit in the local bucket, subject to the available rate. Spare capacity goes first to partitions at the same priority level, then to other levels in the same quota class, and finally to other classes. When the rate covers all estimated demands, the controller distributes the remainder by weight. A new report of quota pressure restores the partition’s eligibility for its weighted share.

Computations without a configured class use the reserved `default` class with weight `1.0`. Use `input_rows_throttler_class_id` and `input_bytes_throttler_class_id` to select a class for the corresponding throttler. Validation rejects unknown class names. Manual requests through `GetThrottlerOrThrow` use the same class as automatic requests to that throttler.

```yson
"dynamic_spec" = {
    "throttlers" = {
        "output_quota" = {
            "limit" = 1000.0;
            "period" = "1s";
            "request_period" = "500ms";
            "max_grant_amount" = 50;
            "classes" = {
                "vip" = {"weight" = 5.0;};
                "regular" = {"weight" = 3.0;};
                "bulk" = {"weight" = 1.0;};
            };
        };
    };
    "computations" = {
        "ReaderVip" = {
            "input_rows_throttler_id" = "output_quota";
            "input_rows_throttler_class_id" = "vip";
        };
    };
}
```

### Weights as absolute rates

Setting `use_class_weights_as_limit = %true` makes the bucket rate the sum of the declared class weights, so a weight reads as quota units per second instead of a share of a separately chosen `limit`. With `5.0`, `3.0` and `1.0` the throttler emits 9 units per second, and each class is served at its weight while all of them stay backlogged. Work conservation is unchanged: a class still exceeds its weight while the others are idle, so the weight is a floor under contention, not a cap.

The option requires at least one class and is mutually exclusive with `limit` — setting both is rejected by validation.

The reserved `default` class is not part of the sum. Classless traffic on such a throttler competes at weight `1.0` on top of the declared rate and pushes every declared class below its weight. In Prefetching mode, the `/classless_requests` and `/unknown_class_requests` counters record these requests.

In `prefetching`, `max_grant_amount` bounds the quota chunk served at once. Smaller chunks reduce the delay before another class can receive quota.

## Live reconfiguration {#reconfigure}

All throttler settings, including `mode`, are in `dynamic_spec`. Adding a throttler and binding it to a Computation can be done in one update. A mode change replaces the implementation and discards its accumulated state; cached `IThroughputThrottlerPtr` handles remain valid.

A request fails if the controller has removed the throttler or serves it in a different mode. Remove its computation references in the same update.

## Quota classes and watermark alignment {#watermark-alignment}

Quota availability does not override watermark alignment: reading is allowed only when the output limits, the alignment, and the read window restriction are all satisfied at once. So a heavier class will not speed reading up while alignment is holding the source back — weight distributes quota only. Configuring alignment itself is covered in [watermark strategy](../../../flow/concepts/watermarks.md).

## What happens if the Controller is unavailable {#controller-unavailable}

Each quota request uses the worker's current controller channel. While the client retries a request according to `retrying_channel`, it can still serve calls from cached quota. If a retry reaches the new Controller, the pending request can complete.

If the quota RPC ultimately fails, the local throttler keeps its first terminal error. Pending and subsequent `Throttle()` calls return that error in their futures. Synchronous methods, including `TryAcquire()`, throw the error even if local quota remains. Recreating the client clears the failure. The same rule applies when the Controller rejects a request for an unknown throttler ID.

## What happens if there isn’t enough quota {#quota-insufficient}

Each `Throttle()` call has its own `throttle_timeout` (five minutes by default). When it expires, the future for that call returns a timeout error. Other calls can still receive quota as long as the client is healthy. If the underlying quota RPC exhausts its retries first, the whole client fails as described above. Automatic input throttling propagates either error to the Job.

The timeout applies to automatic and manual calls in both modes. Configure it in `dynamic_spec/throttlers/<id>/throttle_timeout`. It must be positive.

## Configuration {#configuration}

Declare throttlers in `dynamic_spec/throttlers`; set `mode = adaptive` to use Adaptive. In the example below, `external_api_quota` is a user-defined throttler ID, and `RequestEnricher` is the Computation name:

```yson
"dynamic_spec" = {
    "throttlers" = {
        "external_api_quota" = {
            "mode" = "adaptive";
            "adaptive" = {
                "local_bucket_period" = "100ms";
                "acceptable_lag" = "2m";
                "doubling_boost" = 0.3;
            };
            "limit" = 100.0;
            "throttle_timeout" = "5m";
        };
    };
    "computations" = {
        "RequestEnricher" = {
            "input_rows_throttler_id" = "external_api_quota";
            "max_rows_per_batch" = 100;
        };
    };
}
```

Fields of `TDynamicThrottlerSpec`:

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TDynamicThrottlerSpec.md) %}

## Usage {#usage}

You have two options — automatic and manual. They don’t conflict: you can use one or both at the same time.

### Automatic: limit the input batch rate {#auto}

`TDynamicComputationSpec` includes two fields — `input_rows_throttler_id` and `input_bytes_throttler_id`. If you set them, the Computation waits for a quota before each `Process` iteration:

- By the number of messages in the input batch (`input_rows_throttler_id`).
- By the sum of the `byte_size` of the batch messages — this is the system size of the serialized representation, excluding network-level compression or encryption (`input_bytes_throttler_id`).

The wait is recorded as a separate `Input.Throttle` span in the Computation’s tracing (visible in Jaeger and in the “Epoch parts time” charts in the UI).

The ID must be declared in `dynamic_spec/throttlers`. Both fields may be set at once — the iteration then waits for both quotas — but they must name **different** throttlers: a throttler meters either a message count or a byte size, and a shared token bucket would be summing counts with bytes. Such a spec is rejected by validation.

### Manual: `GetThrottlerOrThrow(id)` from user code {#manual}

Manual quota requests are available only in C++. During batch processing, request quota in the worker or in a [C++ companion](../../../flow/cpp/companion.md#throttlers). For example, before each external API call, request one unit from `external_api_quota` and wait for admission.

```cpp
auto throttler = context->GetThrottlerOrThrow(TThrottlerId("external_api_quota"));
WaitFor(throttler->Throttle(1)).ThrowOnError();
```

In a C++ companion, each call accepts an `amount` from `0` to `UINT32_MAX` inclusive. The worker also checks the [balance limits](../../../flow/cpp/companion.md#throttlers) before applying the operation.

If the same job also uses this name for automatic input throttling, both requests charge the same client and quota class. The manual call consumes additional quota.

You can save the returned `IThroughputThrottlerPtr` across batches of the same job. It follows changes to the limit and mode. While the name is absent from `dynamic_spec/throttlers`, operations on a saved handle fail, `GetThrottlerOrThrow` throws and `TryGetThrottler` returns `nullptr`. After the name is added again, the saved handle works again. If you got `nullptr`, repeat the lookup.

In Adaptive mode with a finite limit, `TryAcquire(amount)` charges the entire request when the queue is empty and the worker has any positive credit under a valid grant. With one unit available, `TryAcquire(100)` succeeds and leaves a debt of 99 units. `TryAcquireAvailable(amount)` takes up to the requested amount in whole units, so the same call would take one unit. Both methods yield to queued batches. The worker reports the unserved amount on its next heartbeat. Use `Throttle(amount)` to wait for quota and share it by class weight.

`Acquire(amount)` charges the worker immediately, even before its first grant or at a zero rate. `Release(amount)` repays the shared debt and makes any remaining credit available up to the current bucket capacity. With no valid grant, a refund can only repay debt.

`GetAvailable()` returns the worker’s signed balance in whole units, rounded toward zero. `IsOverdraft()` tests whether the balance is zero or negative, including fractional debt. `GetQueueTotalAmount()` counts the units queued by this job. `GetEstimatedOverdraftDuration()` divides that amount by the worker’s current rate. It returns zero for an empty queue with a positive rate and `TDuration::Max()` without a positive, valid grant. These queries do not initiate a quota request.

While an unlimited lease is valid, `GetAvailable()` returns the maximum `i64` value, `IsOverdraft()` returns `false`, and `GetEstimatedOverdraftDuration()` returns zero.

## Monitoring {#monitoring}

On the **Distributed throttler** tab of the Flow dashboard:

- In both modes, worker metrics `consumed.rate` and `wait_time.max` show the actual admission rate and the longest wait per computation.
- In Prefetching, controller metrics `value.rate`, `queue_size` and `wait_time.max` show how much quota the server grants and how long requests wait. Workers refill their local quota with `RequestQuota`.
- In Adaptive, workers open a session with `AdaptiveHandshake` and renew their grants with `AdaptiveHeartbeat`. The RPC panels show the call rate, failures, timeouts and maximum latency for each method.

## See also {#see-also}

- [Spec, DynamicSpec and Config](../../../flow/concepts/spec.md)
- [Computation](../../../flow/concepts/computation.md)
