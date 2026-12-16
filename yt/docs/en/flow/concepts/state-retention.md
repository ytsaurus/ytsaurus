# Set up state retention with visits

Suppose you want to delete a user's state after seven days without events. A [key visitor](key_visitor.md) finds eligible keys even if they never receive another message. The visit handler decides whether to delete the state.

This example uses an existing writable [external state](stateful.md#external-state) named `/user-state`. In the state manager's `timestamp` setting, specify the column that stores the last event time and the units it uses. The visitor and the handler must read the same timestamp.

## Track the last event time {#timestamp}

When processing a message, update the timestamp only if the event is newer than the one stored in the state. This way, a late event won't shorten the retention period.

The SDK reads and writes whole Unix seconds. Flow converts between seconds and the units specified by `format`.

{% list tabs group=interface %}

- C++

  Use the state client `State_` in `ProcessMessage`.

  ```cpp
  auto state = State_.GetState(message);
  if (message->EventTimestamp > state.GetTimestamp()) {
      state.SetTimestamp(message->EventTimestamp);
  }
  ```

- Python

  ```python
  state = ctx.external_state("/user-state", message)
  if message.event_timestamp > state.get_timestamp():
      state.set_timestamp(message.event_timestamp)
  ```

- Go

  ```go
  state, err := flow.OpenExternalState(rt, "/user-state", message)
  if err != nil {
      return err
  }
  timestamp, err := state.GetTimestamp()
  if err != nil {
      return err
  }
  if message.EventTimestamp > timestamp {
      return state.SetTimestamp(message.EventTimestamp)
  }
  return nil
  ```

- Java

  ```java
  var state = ctx.getState(StateDescriptors.external("/user-state"), message);
  if (Long.compareUnsigned(message.getEventTimestamp(), state.getTimestamp()) > 0) {
      state.setTimestamp(message.getEventTimestamp());
  }
  ```

- Kotlin

  ```kotlin
  val state = ctx.getState(StateDescriptors.external("/user-state"), message)
  if (message.eventTimestamp.toULong() > state.getTimestamp().toULong()) {
      state.setTimestamp(message.eventTimestamp)
  }
  ```

{% endlist %}

## Set the retention period {#configure-retention}

Add a visit stream named `gc` to the computation's static spec. Set `delay` to the retention period.

```yson
key_visitor_streams = {
    gc = {
        external_names = ["/user-state"];
        time_filter = {delay = "7d";};
    };
};
```

In the [dynamic spec](key_visitor.md#dynamic-params), use `period` to set the target duration of a full scan. The default is one day. If a key expires just after the visitor checks it, the visitor checks it again on the next pass. The actual deletion time depends on the scan rate and when the handler receives the visit.

```yson
key_visitor_streams = {
    gc = {period = "1d";};
};
```

## Handle a visit {#handle-visit}

Each visit carries the cutoff the visitor used to select the key. Read the state again. If a new event has advanced the timestamp past the cutoff since the scan, keep the state. You can delete the state if the timestamp is positive and at or below the cutoff.

If the row is missing or all its value columns are `null`, the handler writes nothing. This prevents a visit from recreating deleted state.

If the row contains data but reading the timestamp returns zero, the handler sets the timestamp to the system time when the visit was created and skips deletion. This also applies when the timestamp column is `null`.

{% list tabs group=interface %}

- C++

  In `ProcessVisit`, use the same state client as in `ProcessMessage`.

  ```cpp
  if (!visit->TimestampUpperBound) {
      return;
  }
  auto state = State_.GetState(visit->Key);
  if (state.IsEmpty()) {
      return;
  }
  auto timestamp = state.GetTimestamp();
  if (timestamp == ZeroSystemTimestamp) {
      state.SetTimestamp(visit->SystemTimestamp);
  } else if (timestamp <= *visit->TimestampUpperBound) {
      state.Clear();
  }
  ```

- Python

  In `on_visit`, check whether any state fields have values.

  ```python
  bound = visit.timestamp_upper_bound
  if bound is None:
      return
  state = ctx.external_state("/user-state", visit)
  if not state.keys():
      return
  timestamp = state.get_timestamp()
  if timestamp == 0:
      state.set_timestamp(visit.system_timestamp)
  elif timestamp <= bound:
      state.clear()
  ```

- Go

  In `OnVisit`, use `Columns()` to check whether the row has any non-null values.

  ```go
  bound := visit.TimestampUpperBound
  if bound == nil {
      return nil
  }
  state, err := flow.OpenExternalState(rt, "/user-state", visit)
  if err != nil {
      return err
  }
  timestamp, err := state.GetTimestamp()
  if err != nil {
      return err
  }
  if timestamp == 0 {
      if row, ok := state.Get(); !ok || len(row.Columns()) == 0 {
          return nil
      }
      return state.SetTimestamp(visit.SystemTimestamp)
  }
  if timestamp <= *bound {
      return state.Clear()
  }
  return nil
  ```

- Java

  Compare the timestamps as unsigned integers in `onVisit`.

  ```java
  Long bound = visit.getTimestampUpperBound();
  if (bound == null) {
      return;
  }
  var state = ctx.getState(StateDescriptors.external("/user-state"), visit);
  long timestamp = state.getTimestamp();
  if (timestamp == 0) {
      var payload = state.get();
      if (payload != null && payload.getRow().getValues().stream().anyMatch(cell -> cell.getValue() != null)) {
          state.setTimestamp(visit.getSystemTimestamp());
      }
  } else if (Long.compareUnsigned(timestamp, bound) <= 0) {
      state.clear();
  }
  ```

- Kotlin

  In `onVisit`, convert both timestamps to `ULong` before comparing them.

  ```kotlin
  val bound = visit.timestampUpperBound ?: return
  val state = ctx.getState(StateDescriptors.external("/user-state"), visit)
  val timestamp = state.getTimestamp()
  if (timestamp == 0L) {
      val payload = state.get() ?: return
      if (payload.row.values.any { it.value != null }) {
          state.setTimestamp(visit.systemTimestamp)
      }
  } else if (timestamp.toULong() <= bound.toULong()) {
      state.clear()
  }
  ```

{% endlist %}

## Choose a time source {#time-source}

By default, the visitor subtracts `delay` from the [event time watermark](watermarks.md) across all input and source streams of the computation. If the watermark stops advancing, so does the cutoff. To use a subset of streams, list them in `time_filter.streams`.

To measure seven days by wall-clock time, set `time_filter = {time_type = "current_time"; delay = "7d";}`. The visitor subtracts seven days from the current time even if events stop arriving. If the computation has [only a visit stream](key_visitor.md#key-visitor-only), also set `finite = %false` in the dynamic settings for `gc` to keep scanning after the first pass.
