# State retention

A computation keeps an [external state](stateful.md#external-state) named `/user-state` for each user. The state should expire seven days after the user's last event, even if no more messages arrive for that key.

Use a [key-visitor stream](key_visitor.md) to clean up expired state. The visitor periodically scans the state table and selects keys by the time of the last event. The process function receives a visit for each selected key and decides whether to clear the state.

## Last event time {#timestamp}

The computation needs read-write access to the state. In the state manager's [`timestamp` setting](../generated_docs/all_yson_structs.md#NYT_NFlow_TExternalStateTimestampSpec), specify the non-key column name (`column`) and time units (`format`).

The visitor and the state accessor use the same column. `GetTimestamp()` reads its value, and `SetTimestamp()` updates it. Both methods use whole Unix seconds. Flow converts the value to seconds on reads and to the units specified by `format` on writes.

Messages may arrive out of order. To prevent a late message from shortening the retention period, keep the maximum `EventTimestamp` for each key.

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

## Key-visitor stream configuration {#configure-retention}

Add a key-visitor stream named `gc` to the computation's static spec. Set `external_names` to the list of state names and `time_filter.delay` to the retention period. By default, the visitor uses [event time](#time-source).

```yson
key_visitor_streams = {
    gc = {
        external_names = ["/user-state"];
        time_filter = {delay = "7d";};
    };
};
```

In the [dynamic spec](key_visitor.md#dynamic-params), `period` sets the target duration of a scan round. This example uses the default of one day.

```yson
key_visitor_streams = {
    gc = {period = "1d";};
};
```

If the state expires just after the visitor checks the key, the next check has to wait until another round. The state may therefore persist for more than seven days. The extra time depends on how quickly the visitor scans keys and the process function handles visits.

## Visit handling {#handle-visit}

`TimestampUpperBound` contains the cutoff that the visitor used to select the key. Suppose the watermark reaches noon on May 10. With `delay = "7d"`, the visitor selects keys whose last event occurred at or before noon on May 3.

By the time the visit arrives, the computation may have updated the state with an event from May 5. It's too early to delete that state. In the visit handler, read the state again and compare the last event time with the cutoff from the visit.

- If `TimestampUpperBound` isn't set, skip the visit.
- If the row is missing or all its non-key columns are `null`, the state is empty. Check for empty state before calling `SetTimestamp()` to avoid recreating a deleted row.
- If the state isn't empty but `GetTimestamp()` returns zero, set the timestamp to the visit creation time (`SystemTimestamp`). This includes a `null` timestamp. Keep the state for now.
- If the last event time is positive and at or below the cutoff, clear the state. Leave more recent state unchanged.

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

## Time source {#time-source}

By default, the visitor takes the minimum [`EventWatermark`](watermarks.md#event-watermark) across all input and source streams of the computation. It subtracts `delay` from that watermark. If the watermark stops advancing, so does the cutoff. To use a subset of streams, list them in `time_filter.streams`.

To let state expire even when messages stop arriving, set `time_filter = {time_type = "current_time"; delay = "7d";}`. The visitor then subtracts seven days from the current time.

If the computation has [only a key-visitor stream](key_visitor.md#key-visitor-only), set `finite = %false` in the dynamic spec for `gc`. Otherwise, the visitor stops after the first full scan.
