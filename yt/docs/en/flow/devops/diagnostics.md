# Diagnose a {{product-name}} Flow pipeline

Use this sequence when a pipeline does not start, stops, or stops producing output. You need `read` permission on its node and access to its Vanilla operation. Substitute your pipeline path and cluster.

## State and jobs {#state-and-jobs}

```bash
yt --proxy <cluster> flow get-pipeline-state //path/to/pipeline
yt --proxy <cluster> flow describe-pipeline //path/to/pipeline --status-only
```

Check the pipeline state and read `status` and `messages` in the `describe-pipeline` response with `--status-only`. If they do not pinpoint the problem, locate the affected computation, stream, and partition.

```bash
yt --proxy <cluster> flow describe-pipeline //path/to/pipeline
yt --proxy <cluster> flow get-flow-view //path/to/pipeline
```

Record the UTC time, pipeline state, and current job ID. Repeat the check after a typical batch interval. Compare the epoch number, queue size, and confirmed offset if the source reports one. If the job changes, keep both IDs and the reassignment time. For a past incident, use logs and metrics from the affected interval.

## Logs and available metrics {#logs-and-metrics}

Read the [controller log](vanilla/diagnostics/logs.md) for state changes and job scheduling; use the worker log for an individual computation error. Fetch `stderr` of a finished job with the [operation and job ID command](vanilla/diagnostics/logs.md#finished-jobs). Save the first substantive error and its timestamp before retrying.

If your installation provides a UI or metrics, compare job status, input and output buffer sizes, lag, and epoch phase time. Specific dashboards depend on the deployment. The commands above and logs remain the diagnostic path when a dashboard is unavailable. Rising lag with working jobs leads to [slow-processing troubleshooting](troubleshooting.md#slow-processing).

On the General dashboard, `Ready time lag` estimates the maximum time unprocessed messages have been waiting since becoming ready. For timers, this wait starts when their trigger condition is met. `Ready backlog (messages)` counts unprocessed messages; timer streams contribute only timers that have triggered and are still awaiting processing. With paged timer storage, a timer whose trigger condition is met can remain outside the ready backlog until its page is loaded and it triggers. See [Monitoring timer lag](../concepts/timers.md#monitoring) for details.

`Ready backlog (bytes)` sums the available size estimates in bytes for the ready backlog. Streams without a size estimate still contribute to the message count but not to the byte sum. The byte panels therefore may cover fewer messages than the count panels.

Event time shows the ready and total backlog side by side for message count and byte size. The total backlog includes timers that have not triggered yet, including those whose trigger condition is not yet met. The total byte panel also sums only available size estimates. `Stream time lag` is also available. Check the total backlog as well: a stalled watermark can leave timers waiting indefinitely. However, a difference between the total and ready backlog alone does not indicate a stalled watermark: paged storage can also delay triggering timers whose condition is already met.

The controller exports these duration metrics with a `computation_id` tag. All values are in seconds:

- `yt.flow.controller.computations.batch_duration`: the configured `batch_duration`, including its default value when no dynamic override exists.
- `yt.flow.controller.computations.partition_epoch_duration.avg`: the unweighted average of the mean nonempty epoch durations reported for executing partitions.
- `yt.flow.controller.computations.partition_epoch_duration.max`: the maximum of those per-job means.

Each job's mean covers its entire lifetime, including processing and waiting within nonempty epochs. It is not a recent-window average; `.max` is not the longest individual epoch. Only fresh status snapshots with a positive nonempty epoch count and a reported duration contribute. If none qualify, both epoch duration metrics are zero. The epoch duration dashboard panel shows the maximum per-job mean minus the configured `batch_duration`, in seconds. With no qualifying fresh observations, the panel shows `-batch_duration`, so a negative value alone does not imply that observed epochs were shorter than the configured batch duration.

## Next step {#next-step}

Match the observed status or error to the [troubleshooting guide](troubleshooting.md). For a hang, capture [backtraces and Orchid data](profiling.md) before restarting: that evidence can disappear with the job. Do not delete state as a diagnostic step.
