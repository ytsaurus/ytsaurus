# Troubleshoot {{product-name}} Flow

Start with the [pipeline state, flow view, and logs](diagnostics.md). Record the cluster, pipeline path, operation and job IDs, and the first error time. Change a spec or restart an operation only after locating the cause: a restart can discard evidence from a live job.

## Failed jobs {#failed-jobs}

**Symptom:** the controller repeatedly schedules a job that exits with an error. Find the first error in the [controller log](vanilla/diagnostics/logs.md) and fetch the finished job's `stderr` by ID. For a user code or spec error, reproduce it on a test pipeline and fix it. For OOM, compare the memory limit with actual use and collect a [memory profile](profiling.md#orchid). Do not raise limits before finding the cause.

## Retryable errors {#retryable-errors}

Flow retries {{product-name}} request and transaction commit errors by default, including errors without a known retryable code. Classified lease loss and errors marked by a Flow component with `flow_non_retriable=true` stop retries. Components set this attribute automatically; no manual retry configuration is required for their terminal errors. Retries use backoff and remain cancellable. Each transaction commit and transaction marker cleanup has a `retryable_request.timeout` budget that includes waits between attempts.

Set `retryable_request.retry_unknown_errors` to `%false` in the dynamic computation spec to retry only explicitly classified transient errors. This setting applies to the main computation YT client and transaction manager. Separate clients created by extensions may use their own settings.

**Symptom:** jobs remain alive, but a {{product-name}} or external sink request keeps failing. Find the first repeated message and check target availability, permissions, and quota. If the fault is temporary, watch whether lag falls after service recovery. Otherwise, correct the address or credentials in the config and deploy according to the [release guide](vanilla/releases.md).

## Hung processing or draining {#hung-processing}

If output stops changing in `working`, check whether any messages are ready. Compare epoch numbers and buffer usage for the same partition in `get-flow-view` and worker logs. Avoid stopping the pipeline for diagnosis.

If the pipeline stays in `draining` after a stop request, find the first stream with unfinished work. Compare two snapshots of the same partition. Allow enough time for a typical batch or commit between snapshots. If the job changed or the worker restarted, separate recovery from the initial delay.

#|
|| What changed | What to check ||
|| The queue shrinks and epochs finish | Compare partitions. A partition with 600 messages left, a steady rate of 10 messages per second, and no new arrivals needs about one minute to clear its queue. Later stages may need more time. ||
|| The sender has messages that the receiver has yet to accept | Check the receiving job assignment and available space for the next message. The sender can wait for permission to send without reporting any send errors. ||
|| The receiver accepted messages, but the sender is waiting for processing confirmation | Check the receiver's epochs, retries, and commits. Locate the oldest unconfirmed message. ||
|| Buffers are empty and no messages are in transit | Check whether all workers report metrics. If empty epochs finish, compare the intervals between them with `batch_duration` and the time spent in `Input.WaitForBatch`. Check which inputs have yet to reach `Drained`. ||
|#

Empty buffers alone do not indicate that the pipeline has stopped. The job must receive the drain status of its input streams. On versions that support `drained_batch_period`, this parameter can shorten the wait for a partial batch. The computation's dynamic spec must specify the period and enable `draining`. The job must have at least one input, and all inputs must reach `Drained` or later in the current spec generation. The job then uses the smaller of `batch_duration` and `drained_batch_period`. This limit applies to a single wait. Confirm that `get-pipeline-state` returns `stopped`.

If work is ready but epochs do not finish, save the worker log and capture [thread and fiber backtraces](profiling.md#backtraces) before restarting. In user C++ code, check waits and `catch (...)` handlers. These handlers can intercept fiber control exceptions that do not derive from `std::exception`. Verify the fix in a test environment. If failed jobs prevent draining during an update, follow the [bad-spec recovery procedure](vanilla/releases.md#recovery-from-bad-spec).

## Slow processing {#slow-processing}

Compare two intervals of equal length with similar input rates. For one stream, track the outstanding message count, the age of the oldest message, and the processing rate. Even if the queue shrinks from a thousand messages to two, one old message can hold back the watermark. Check [ready messages and timers](diagnostics.md#logs-and-metrics). Source offset differences and stream message counts can use different units.

Computations exchange messages through bounded buffers. If the receiver stops confirming processing, the sender's output buffer and the source's read window can fill up. Start with the stream whose queue is growing. Trace the oldest unconfirmed message to the first computation that stopped making progress.

For example, the source waits in `Input.ReadWindow` while the next computation retries a table request. For an ordered source, the window fills when the difference between the alignment timestamps of the last message read and the oldest unconfirmed message reaches `max_read_window`. Compare the timing of retries and offset confirmations. If reading resumes after a successful request and commit, investigate the request error. If every successful commit releases the window at the configured interval, consider the commit frequency and the additional memory a wider window would require.

If `Process` takes the most time, compare the [CPU profile](profiling.md#cpu) with external call durations. Time in `Process` includes synchronous requests. If the output buffer overflows, check the receiver and its write quota.

To evaluate a change in partition count, compare the number of working jobs, throughput, and queue growth after warm-up. Compare the busiest partition with its peers. Adding partitions cannot split a single hot key. For independent keys, check for spare capacity on the workers and in the external service.

## Slow {{product-name}} access {#slow-yt}

**Symptom:** table read or write waits dominate logs and epoch time. Inspect load, tablet health, and errors for the affected tables with the cluster's available tools; compare with the [dynamic table FAQ](../../user-guide/dynamic-tables/faq.md). For uneven load, inspect sharding and key distribution. Plan resharding or a processing-mode change separately: each can alter load or processing guarantees.

Before resharding, check the planned tablet count for each pipeline table. Substitute the cluster name and pipeline path in `reshard_flow_tables --proxy <cluster> --pipeline-path <pipeline_path> --dry-run`. A dry run does not reserve quota.

The tool caps each physical table at 10,000 tablets and limits growth to the remaining bundle quota. For example, a table with 9,000 tablets can grow to at most 9,300 if the bundle has 300 tablets available. The tool shrinks tables first so other tables in the same bundle can use the freed quota.

If the quota cannot accommodate a plain table's `min_tablet_count`, the tool skips the table and logs a warning. When resharding a Chaos table, the tool ignores each data replica's `min_tablet_count` but still applies the table limit and bundle quota to each replica.

## Throttler errors {#throttler-errors}

**Symptom:** a job reports `Throttle()` exceptions or spends time in `Input.Throttle`. Compare demand with the [Distributed Throttler](../concepts/distributed_throttler.md) quota and check controller reachability. If demand greatly exceeds quota, reduce load or request an appropriate limit; if the controller is unavailable, restore connectivity first. Do not disable throttling to hide the error.

## Invalid pipeline spec {#invalid-spec}

**Symptom:** after a controller update, the pipeline enters `paused` and `start-pipeline` does not resume it, while controller errors (`describe-pipeline`) contain `spec_validation`: the current controller rejects the spec. Alternatively, the controller keeps restarting its loop with the error `Cannot recover the pipeline specs embedded in FlowState` because it cannot parse the stored spec. In both cases, upload a fixed spec with `set-pipeline-specs`: a static spec change is accepted in `stopped`, or in any other state except `completed` with `allow_spec_update_without_stop=true` (outside `paused`, this requires FlowCoreTarget to be set, and running jobs are restarted with the new spec); a change of the dynamic spec alone is accepted in any state. Until the controller loads the pipeline state, `get-pipeline-state`, `set-pipeline-specs`, `set-flow-core-target`, and the start and stop commands still work; the stored spec can be viewed as is with `get-pipeline-spec` and `get-pipeline-dynamic-spec`, and the error is shown in the pipeline messages (`describe-pipeline` with `status_only=true`).

## Zombie processes and version mismatch {#zombie-processes}

**Symptom:** new jobs stop being assigned after a release or the pipeline enters `paused` and shows `binary mismatch` in **Messages**. A spec update may fail with `FlowCoreTargetMismatch`. Compare runner, controller, and worker revisions and look for processes from the previous operation. Wait for the switchover or redeploy a matching set of binaries. [Resetting version checks](vanilla/releases.md#flow-core-target-workarounds) is only a controlled recovery step after verifying all processes: it removes protection against zombie processes.
