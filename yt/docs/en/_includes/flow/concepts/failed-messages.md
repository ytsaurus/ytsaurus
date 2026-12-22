# Saving failed messages

If a message cannot be processed now and your application allows deferring its processing, save it with `output->AddFailedMessage(message, error)` and return from its handler. Flow writes it to the `<pipeline_path>/failed_messages` system table and continues processing other messages. This avoids repeated job failures caused by the same invalid data.

The mechanism is available for C++ functions running under the `NYT::NFlow::TProcessFunctionComputation` or materialized-source `NYT::NFlow::TProcessFunctionTransformOrderedSourceComputation` adapter inside the worker. Swift, [process function graphs](../../../flow/cpp/process-functions.md#function-graph), and companions are not supported yet.

1. Enable failed-message capture at the root of the pipeline's [static spec](../../../flow/concepts/spec.md). It is disabled by default:

   ```yson
   {
       failure_handler = {
           enabled = %true;
       };
   }
   ```

2. In your process function, explicitly select the messages whose processing can be deferred. For example, for streams with an `int64` column named `value`, this handler saves messages with a negative value and forwards the rest to the `output` stream:

   ```cpp
   void ProcessMessage(
       const TInputMessageConstPtr& message,
       const IOutputCollectorPtr& output,
       const IRuntimeContextPtr& context) override
   {
       if (GetColumnValue<i64>(*message, "value") < 0) {
           output->AddFailedMessage(message, TError("value must be non-negative"));
           return;
       }

       output->AddMessage(context->ConvertToOutputMessage(*message, TStreamId("output")));
   }
   ```

Pass the original `message` received by `ProcessMessage`. Exceptions are not caught automatically: an unhandled exception still fails the epoch.

Writes to `failed_messages` commit atomically with the epoch's state and outputs. After a successful commit, the failed input is considered processed; if the write fails, the epoch does not commit. The table stores the payload, key, message and stream IDs, event timestamp, and the supplied error in `diagnostic`. For Transform, `stream_spec_id` contains the stream spec version ID. For Source, this field is `null`. The `failed_at` field contains the time of the epoch in which Flow writes the failure, in milliseconds.

`AddFailedMessage` does not undo earlier state changes, emitted messages, or timers. Validate the input before these actions if you need to defer them for a failed message.

## Repairing and discarding {#repair-and-discard}

Before using either command on an existing pipeline, [migrate its internal tables](../../../flow/devops/vanilla/releases.md#yt-sync) to the current definitions, including creating and mounting `<pipeline_path>/repaired_messages`. This table is required for both repair and discard.

The `yt flow repair-failed-message` and `yt flow discard-failed-message` commands repair and discard failed messages, respectively. For repair, the stream must still be an input of the specified computation in the currently applied spec. Discard also works for errors whose computation or stream has since been removed. In this version, repair is available for Transform messages. Use discard for Source messages.

Replay is currently supported only for unbounded input streams. Do not submit repair requests for finite inputs: replay is not yet coordinated with downstream completion or the final KeyVisitor pass. After an input completes, a request may remain `Queued`. If the job is still processing another input, a repair may be marked `Repaired` even though the completed downstream branch will not process its output.

Pass the complete serialized Flow row in the same binary format as `failed_messages.payload`. Pass the bytes to `--payload` as a quoted YSON string, or pass a byte string in the `payload` field of `flow_execute`. To retry the original message unchanged, pass its stored payload directly. The controller validates the row against the stored stream schema, checks its grouping key and size, and writes the supplied bytes to `repaired_messages.payload`.

For a row with a `uint64` column containing `7u` and a `string` column containing `"abc"`:

```bash
yt flow repair-failed-message //home/example/pipeline \
  --computation-id transform --message-id '"original-id"' \
  --payload '"\x00\x02\x00\x04\x07\x01\x10\x03abc"'
```

`message_id` is an opaque byte string; copy it from `failed_messages` without changes. `--message-id` accepts a **YSON-encoded** string, including quotation marks. If `--computation-id` and `--message-id` match multiple rows, add `--stream-id`, `--key`, or both filters to select one row. This applies to both repair and discard. `--key` is the original positional YSON list from the table; keep computed key components. `--event-timestamp <seconds>` changes the event timestamp; omitting it preserves the original value.

To permanently discard a message that has not been repaired:

```bash
yt flow discard-failed-message //home/example/pipeline \
  --computation-id transform --message-id '"original-id"'
```

## Replay {#replay}

After `repair-failed-message`, the corrected message is passed to the same `ProcessMessage` that processed the original message. Its `message_id`, stream, and key are preserved. A `replay_status = Queued` response means that the request has been saved and is waiting to be processed. Processing is asynchronous and may not start immediately.

To check the result, read the statuses from `<pipeline_path>/failed_messages`, filtering rows by `computation_id` and `message_id`:

```bash
yt select-rows \
  'computation_id, stream_id, key, message_id,
   replay_status, replay_attempts, replay_at, diagnostic
   from [//home/example/pipeline/failed_messages]
   where computation_id = "transform" and message_id = "original-id"'
```

If multiple rows match, also filter by `stream_id` and `key`.

The `replay_status` field shows the result:

- `Queued`: The message is waiting to be replayed. Check that the pipeline is running and the required input is still being processed. Only an identical repair command can be repeated in this state; changing the payload or discarding the message is not allowed. These actions become available again after the status changes to `Failed`.
- `Repaired`: The message has been processed successfully. Its request has been removed from `repaired_messages`, while the row in `failed_messages` is retained for history.
- `Failed`: During replay, the handler called `AddFailedMessage` again. Check the updated payload and `diagnostic`, then repair the message again or discard it.
- `Discarded`: The message was rejected with `discard-failed-message` and will not be replayed.

`replay_attempts` contains the number of completed replay attempts. `replay_at` is the time of the last attempt in milliseconds. After successful processing, the payload and `diagnostic` in `failed_messages` describe the last failure rather than the corrected version of the message.

### Repeated failure {#repeated-failure}

On a repeated failure, the same `failed_messages` row is updated with the new payload, event timestamp, failure time, and `diagnostic`. The message ID is preserved.

For a row with the `Failed` status, call `repair-failed-message` again with a new payload or reject it with `discard-failed-message`. Repeating a repair command after an unsuccessful replay is treated as a new request. While the row remains `Queued`, repeating an identical command does not create another attempt.

### Replay batch size {#replay-batch-size}

By default, each job reads one repaired message per cycle. To increase this number for the pipeline, set `failure_handler.repaired_messages_max_rows_per_read`. The value must be positive. For example:

```yson
{
    failure_handler = {
        repaired_messages_max_rows_per_read = 100;
        repaired_messages_poll_period = "60s";
    };
}
```

The effective row limit is the smaller of `failure_handler.repaired_messages_max_rows_per_read` and the target computation's `max_rows_per_batch`. The byte limit comes from that computation's `max_bytes_per_batch`. For example, a global repair limit of 100 and a computation row limit of 20 allow at most 20 repairs in one batch. Raising only the repair setting does not change ordinary input or timer batching.

The global `failure_handler.repaired_messages_poll_period` controls the pause after a cycle that accepted no messages from eligible inputs. A nonempty cycle does not incur this pause.


## Metrics

The `yt.flow.worker.computation.tables.captured_rows` counter tracks messages accepted for capture into `failed_messages` after removing duplicates within the batch. It increments when preparing the write, before the epoch commits. Transaction retries do not increment it again.

The metric is exported with the `table=failed_messages`, `computation_id`, and `tag=<computation_id>:failed_messages` labels. Monitoring exposes the message capture rate as `yt.flow.worker.computation.tables.captured_rows.rate`.

## Capture rate limit {#throttling}

Flow automatically creates a dedicated [distributed throttler](../../../flow/concepts/distributed_throttler.md) named `failed_messages`. Its budget is shared across the entire pipeline: adding jobs or workers does not increase the available quota.

Quota is requested before opening the epoch transaction. When quota is exhausted, the job waits: messages are retained, but the epoch commit and subsequent batches are delayed. Repeated `AddFailedMessage` calls for the same key, stream, and message ID within a batch consume one quota unit. Recapturing an already stored message also consumes quota; internal retries of the same epoch commit do not request it again.

Configure the throttler under `throttlers.failed_messages` at the root of the **dynamic spec**. For example, to raise the limit to 300 messages per minute, set 5 messages per second:

```yson
{
    throttlers = {
        failed_messages = {
            limit = 5.0;
        };
    };
}
```

`limit` is measured in messages per second: use `N / 60` for a limit of `N` messages per minute. Omitting `failed_messages` from the map restores its default limit, including when other throttlers are configured. Setting `limit = #` explicitly removes the limit.

Changes apply without restarting the pipeline. Update the corresponding section of the existing dynamic spec while preserving other settings; also update the runner configuration so the next release retains the change.

The throttler limits the average quota grant rate. Writes commit in batches with the epoch, so the number of rows appearing during a particular minute may exceed the average minute budget. Do not use the name `failed_messages` for other user actions: they would consume the same budget.
