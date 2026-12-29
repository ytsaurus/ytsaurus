# Computation in {{product-name}} Flow (Python)

{% note info %}

This page describes Python-specific details for working with computations. For general concepts, see the [Computation](../../../flow/concepts/computation.md) section.

{% endnote %}

## Computation Types {#computation-types}

In Flow, there are two types of `Computation`: [`Swift`](../../../flow/concepts/glossary.md#swift) and `Transform`. Your choice determines how exactly-once guarantees are provided and what transformations you can implement.

| Type | Guarantee Approach | Use Case |
|------|--------------------|----------|
| `Swift` | The transformation code is deterministic and will be called again if needed | Stateless transformations |
| `Transform` | The result is always stored in YT, so no determinism requirements apply to the transformations | Stateful transformations [Learn more](../../../flow/concepts/stateful.md) |

What determinism means and what breaks if you violate it is explained in the [Determinism requirement](../../../flow/concepts/swift.md#determinism) section.

When using a [companion](../../../flow/concepts/glossary.md#companion), you select `Swift` or `Transform` by specifying `computation_class_name` in the static [spec](../../../flow/concepts/glossary.md#spec-and-dynamic-spec):
- `NYT::NFlow::NCompanion::TTransformCompanionComputation` — for `Transform`.
- `NYT::NFlow::NCompanion::TSwiftMapCompanionComputation` — for `Swift`.
- `NYT::NFlow::NCompanion::TTransformOrderedSourceCompanionComputation` — for a `Transform` source.
- `NYT::NFlow::NCompanion::TSwiftOrderedSourceCompanionComputation` — for a `Swift` source.

## Creating a Computation {#computation}

Put `@pipeline.computation("mapper")` above the handler to register it. The decorator returns the original handler, which you can import into a unit test. The handler below is part of the [Word Count example](../../../flow/python/examples/wordcount.md).

{% code '/yt/yt/flow/examples/python/word_count/__main__.py' lang='python' %}

{% note warning %}

`process_function=None` is not allowed: computations without business logic aren’t registered in Python. If you need [passthrough](../../../flow/concepts/glossary.md#passthrough), don’t register the computation in Python at all. Instead, specify the C++ passthrough class in `computation_class_name` in the static spec (see [Passthrough Computation](../../../flow/concepts/computation.md#passthrough)).

{% endnote %}

In the static spec, you create a Computation with the same `id` (in this example, `mapper`):
```yson
"mapper" = {
    "computation_class_name" = "NYT::NFlow::NCompanion::TTransformCompanionComputation";
    "group_by_schema" = [
        ...
    ];
    "input_stream_ids" = [...];
    "output_stream_ids" = [...];
    "required_resource_ids" = {
        "CompanionManager" = {
            "worker" = true;
            "controller" = false;
        };
    };
    "parameters" = {
        ...
    };
};
```

For more on specs, see the [Spec, DynamicSpec, and Config](../../../flow/concepts/spec.md) section.

## SourceComputation {#sourcecomputation}

`SourceComputation` is the top node in the [pipeline](../../../flow/concepts/glossary.md#pipeline) graph that reads data from external sources. On the worker side, it corresponds to [TSwiftOrderedSourceComputation](../../../flow/concepts/computation.md#tswiftorderedsourcecomputation) or [TTransformOrderedSourceComputation](../../../flow/concepts/computation.md#ttransformorderedsourcecomputation).

Pass `source=True` to `@pipeline.computation(...)` or `pipeline.add(...)` to register a `SourceComputation`. This setting selects the source adapter independently of the callback mode. You filter [messages](../../../flow/concepts/glossary.md#message) inside the Process Function using the [distribute](../../../flow/python/distribute.md) flag.

For deterministic processing without user state, set `TSwiftOrderedSourceCompanionComputation` in the static spec. If the source uses internal state or nondeterministic logic, use `TTransformOrderedSourceCompanionComputation`: the worker materializes its output and commits that output atomically with state and the source offset. The internal-state key is the source partition key.

### Parameters

| Parameter | Required | Description |
|-----------|----------|-------------|
| `computation_id` | Yes | Unique identifier |
| `fn` (process function) | Yes | Function for processing messages |

### Creating a SourceComputation

{% code '/yt/yt/flow/examples/python/shuffle/__main__.py#shuffle_reader' lang='python' %}

For a passthrough Source, don’t use Python. Instead, specify `NYT::NFlow::TSwiftPassthroughOrderedSourceComputation` in `computation_class_name` in the spec, and leave the computation unregistered in the Python companion. See [Passthrough Computation](../../../flow/concepts/computation.md#passthrough) for more details.

### Interaction with Worker {#companion-info}

When initializing, the [Worker](../../../flow/concepts/glossary.md#worker) requests information about registered `Computation` and `SourceComputation` objects from the Python companion. The source computation on the worker side sends input messages to the Python companion, which applies the `ProcessFunction` and returns the result.

## Process Function {#process-function}

A synchronous function can handle individual messages or batches. Set the mode on the decorator or on `pipeline.add(...)`.

- `mode="row"` calls `handler(message, output, ctx)` once per input message.
- `mode="batch"` calls `handler(events, output, ctx)` with a list of input messages.

When a plain function is registered without `mode`, the SDK selects batch mode if the first parameter is named `messages`. Other parameter names select row mode. Use an explicit mode for a batch handler with a parameter named `events`.

To handle timers alongside messages, use a class with the corresponding callbacks or subclass [RowFunction or BatchFunction]({{source-root}}/yt/yt/flow/library/python/companion/computation.py). The worker transfers data in batches in both modes.

### RowFunction {#row-function}

`RowFunction` receives [messages](../../../flow/concepts/glossary.md#message) and [timers](../../../flow/concepts/glossary.md#timer) one at a time. The class provides two methods:

- `on_message(message, output, ctx)` — called for each input message.
- `on_timer(timer, output, ctx)` — called when a timer fires (optional).

#### Example of a stateless function

```python
from yt.yt.flow.library.python.companion.computation import RowFunction


class X2Mapper(RowFunction):
    def on_message(self, message, output, ctx):
        builder = ctx.message_builder("x2_numbers")        # 1
        number = message.payload["number"]                  # 2
        builder.set("number_x2", number * 2)                # 3
        output.add_message(builder.finish())                # 4
```

Let’s go line by line:

1. `ctx.message_builder("x2_numbers")` — creates a `MessageBuilder` for the output [stream](../../../flow/concepts/glossary.md#stream-and-computation) with id = `x2_numbers`. A stream with this identifier must be present in the `output_stream_ids` list in the static [spec](../../../flow/concepts/glossary.md#spec-and-dynamic-spec) of the computation.
2. `message.payload["number"]` — gets the value of the `number` field from the incoming message. The payload supports dict-like access to fields.
3. `builder.set("number_x2", number * 2)` — writes the value to the `number_x2` field. This field must exist in the schema of the `x2_numbers` stream in the static spec.
4. `output.add_message(builder.finish())` — the `finish()` method returns the completed message and resets the builder for reuse. The message is added to the `OutputCollector`.

### BatchFunction {#batch-function}

`BatchFunction` receives the entire list of messages and timers that came from the [worker](../../../flow/concepts/glossary.md#worker). The class provides two methods:

- `on_messages(messages, output, ctx)` — called for a batch of messages.
- `on_timers(timers, output, ctx)` — called for a batch of timers (optional).

{% note warning %}

A batch corresponds to one worker request and may contain messages with **different [keys](../../../flow/concepts/glossary.md#key)**. By default, the SDK passes all events in the batch as candidate parents. The worker determines the actual parents using the output stream's dependencies (`streams_dependency`).

Use `output.for_parents(group)` to create a collector scoped to the input events that produced the output. If you have IDs, use `output.set_parent_ids(ids)` with a single `message_id` string or a list of IDs from the current batch. In `RowFunction`, the SDK selects the current input message automatically.

- **Transform**: The default event timestamp is the minimum among the actual parents. The parent selection affects [lineage](../../../flow/concepts/lineage.md#explicit-lineage) even when you set the event timestamp explicitly.
- **Swift Map**: By default, each distributed output requires exactly one actual parent message. Multiple actual parent messages are allowed only with [`allow_batching_with_relaxed_guarantees`](../../../flow/concepts/guarantees.md#swift-allow-batching-with-relaxed-guarantees). For a single input, use `output.for_parents([message])` to select it explicitly. Swift Map skips outputs with `distribute=False`. SDK validation still applies.

For per-key processing in Transform or in Swift Map with relaxed batching, group the batch by key and select the parents for each group.

```python
def on_messages(self, messages, output, ctx):
    groups = {}
    for message in messages:
        groups.setdefault(message.key["user_id"], []).append(message)
    for group in groups.values():
        out = output.for_parents(group)
        ...  # Process the group, emit via out.
```

In a Swift computation the grouping and the parent assignment must be deterministic, including the order of groups. A Python `dict` preserves insertion order, so the example above is reproducible; unordered structures (such as `set`) must not be used. For details, see [Determinism requirement](../../../flow/concepts/swift.md#determinism). For a complete example, see [batch_compaction]({{source-root}}/yt/yt/flow/examples/python/batch_compaction): a Swift computation with `allow_batching_with_relaxed_guarantees` that collapses same-key messages into one.

{% endnote %}

#### Example of a batch function

The Batch Compaction handler groups `events` by key. Each call to `output.for_parents(group).emit(...)` attaches only that group's input messages, in their original order, to the compacted output. This example uses Swift with relaxed batching guarantees.

{% code '/yt/yt/flow/examples/python/batch_compaction/__main__.py' lang='python' lines='[BEGIN event_compactor]-[END event_compactor]' %}

You can also implement the batch handler as a class and reuse a message builder.

```python
from yt.yt.flow.library.python.companion.computation import BatchFunction


class X2BatchMapper(BatchFunction):
    def on_messages(self, messages, output, ctx):
        builder = ctx.message_builder("x2_numbers")         # 1
        for message in messages:                             # 2
            number = message.payload["number"]               # 3
            builder.set("number_x2", number * 2)             # 4
            output.add_message(builder.finish())             # 5
```

The key difference from `RowFunction` is:

- You create the `MessageBuilder` once for the entire batch (line 1).
- The `finish()` method returns the completed message and resets the `MessageBuilder` to its initial state, so you can reuse it for the next message (line 5).

## Message Filtering {#message-filtering}

To filter messages in source computations, use the per-message [distribute](../../../flow/python/distribute.md) flag: you emit the message from the Process Function with `distribute=False`, and it isn’t published further along the graph, but it’s still considered when evaluating the [watermark](../../../flow/concepts/watermarks.md).

## Registration in Pipeline {#pipeline-registration}

Use `@pipeline.computation(id, ...)` to register handlers at their definitions. Use `pipeline.add(id, handler, ...)` to register handlers programmatically, for example when iterating over a collection of IDs and handlers as in [Retryable Async Request](../../../flow/python/examples/retryable_async_request.md). Both forms accept the same registration options. You can pass a function, a class with message callbacks, or an instance. A class passed for registration is instantiated without arguments.

{% note warning %}

Each Computation must have a unique identifier that matches the identifiers in the static spec. Trying to register a Computation with an existing identifier will cause an error and prevent the companion from starting.

{% endnote %}

## RuntimeContext {#runtime-context}

[Source code]({{source-root}}/yt/yt/flow/library/python/companion/context.py)

`RuntimeContext` (`ctx`) gives you access to the computation’s runtime context. Key methods:

| Method | Description |
|--------|-------------|
| `ctx.message_builder(stream_id)` | Create a `MessageBuilder` for the specified output [stream](../../../flow/concepts/glossary.md#stream-and-computation) |
| `ctx.parameters` | Map of the computation’s parameters from the spec |
| `ctx.min_watermark` | Minimum event [watermark](../../../flow/concepts/glossary.md#timestamps-and-watermarks) across the streams in `input_stream_ids`. A missing watermark for a listed stream counts as `0`. For a source with no inputs, the worker sends an empty list, so the value is `2**64 - 1` even if the batch includes a source watermark. If the received job info lacks the field, the property returns the minimum of the last reported value for each stream, or `0` if no values were reported. |
| `ctx.min_input_watermark` | Alias for `ctx.min_watermark`. |
| `ctx.min_reported_watermark` | The batch-wide minimum previously returned by `ctx.min_watermark`. Includes timer and source watermarks when supplied. The worker request minimum is capped at `2**63 - 1` and defaults to that value when the batch supplies no watermarks. |
| `ctx.watermark(stream_id)` | [Watermark](../../../flow/concepts/glossary.md#timestamps-and-watermarks) of a specific stream (`int` or `None`) |
| `ctx.system_watermark(stream_id)` | [System watermark](../../../flow/concepts/watermarks.md#systemwatermark) of a specific stream (`int` or `None`) |
| `ctx.state(name, message)` | Get the YSON [state](../../../flow/concepts/glossary.md#state) tied to the message key |
| `ctx.raw_state(name, message)` | Get the state as raw bytes |
| `ctx.proto_state(name, message, ProtoClass)` | Get the Protobuf state |
| `ctx.external_state(name, message)` | Get the external state |

For more on working with states, see the [Working with States (Python)](../../../flow/python/state.md) section.

### MessageBuilder {#message-builder}

You use `MessageBuilder` to create output messages:

```python
builder = ctx.message_builder("stream_id")
builder.set("field_name", value)
message = builder.finish()
output.add_message(message)
```

The `finish()` method returns the completed `Message` object and resets the builder for reuse. The `stream_id` field must be present in the `output_stream_ids` list in the static [spec](../../../flow/concepts/glossary.md#spec-and-dynamic-spec) of the computation.

### Computation Parameters {#parameters}

```python
wait_for_actions = ctx.parameters["wait_for_actions"]
```

The `ctx.parameters` map contains the parameters specified in the static spec of the computation.

### Watermarks {#watermarks}

```python
# Minimum watermark across all input streams
min_wm = ctx.min_watermark

# Watermark of a specific stream (int or None)
stream_wm = ctx.watermark("stream_id")

# System watermark of a specific stream (int or None)
stream_system_wm = ctx.system_watermark("stream_id")
```

## OutputCollector {#output-collector}

[Source code]({{source-root}}/yt/yt/flow/library/python/companion/computation.py)

Use `OutputCollector` to send processing results:

For a mapping of column names to values, call `output.emit(stream_id, mapping, ...)`. The SDK uses the output stream's schema to build the message. `distribute` controls downstream publication and defaults to `True`. In Swift, `message_id_suffix` selects the message ID suffix and defaults to the sequence number. For example, [Shuffle](../../../flow/python/examples/shuffle.md) uses `output.emit()` to publish parsed event fields.

If an integer value falls outside the range of its `int64` or `uint64` column, `output.emit()` raises `OverflowError` with the column name before adding the message to the output.

The worker sets the final system timestamp regardless of the `system_timestamp` argument. Transform uses the epoch timestamp. Swift Map inherits the system timestamp of its single parent or uses the maximum system timestamp across multiple parents.

The worker uses a nonzero `event_timestamp` from `emit()`. If the argument is omitted or zero, the worker uses the minimum event timestamp across the output's parents. A configured `event_timestamp_assigner` with a column overrides the result with a timestamp derived from that column.

| Method | Description |
| --- | --- |
| `output.add_message(message)` | Add an output message (a `Message` object obtained via `builder.finish()`) |
| `output.add_message(message, options)` | Add a message with `AddMessageOptions` controlling distribution and the Swift message ID suffix |
| `output.add_timer(trigger_timestamp, event_timestamp, stream_id)` | Add a [timer](../../../flow/concepts/glossary.md#timer) with the specified trigger time |
| `output.for_parents(events)` | Create an `OutputCollector` for the given input events |
| `output.set_parent_ids(parent_ids)` | Set parent IDs to track the [lineage](../../../flow/concepts/lineage.md) of messages. Returns a new `OutputCollector` |

For a Swift computation, `MessageIdSuffix.payload_hash()` or `MessageIdSuffix.user_defined(value)` makes message identity independent of emission order:

```python
output.add_message(
    message,
    AddMessageOptions(message_id_suffix=MessageIdSuffix.payload_hash()),
)
```

See [Determinism requirement](../../../flow/concepts/swift.md#determinism) for when to choose a suffix and its restrictions.

Example of creating an output message and a timer:

```python
def on_message(self, message, output, ctx):
    # Create an output message
    builder = ctx.message_builder("output_stream")
    builder.set("field", value)
    output.add_message(builder.finish())

    # Create a timer
    output.add_timer(trigger_timestamp=1000, event_timestamp=500)
```

## ExtendedMessage {#extended-message}

An incoming [message](../../../flow/concepts/glossary.md#message) (`ExtendedMessage`) contains:
- `message.payload` — Payload with dict-like access to fields: `message.payload["field"]`.
- `message.stream_id` — The ID of the input [stream](../../../flow/concepts/glossary.md#stream-and-computation) (`str`).
- `message.key` — The [key](../../../flow/concepts/glossary.md#key) of the message (Payload) from `group_by_schema`: `message.key["field"]`.
- `message.event_timestamp` — The event timestamp of the message (`int`).

## Timer {#timer}

A [timer](../../../flow/concepts/glossary.md#timer) object (`Timer`) contains:
- `timer.key` — The [key](../../../flow/concepts/glossary.md#key) of the timer (Payload): `timer.key["field"]`.
- `timer.stream_id` — The ID of the timer’s stream (`str`).
- `timer.trigger_timestamp` — The trigger time (`int`).
- `timer.event_timestamp` — The event timestamp (`int`).

## CompanionManager resource configuration {#companion-manager}

To run a Python companion, you need to declare the `CompanionManager` resource in a static spec:

```yson
"CompanionManager" = {
    "resource_class_name" = "NYT::NFlow::NCompanion::TCompanionManager";
    "parameters" = {
        "entrypoint" = {
            "executable" = "./py_companion";
        };
    };
    "dependencies" = {};
};
```

Use `parameters.process_batch_timeout` to set the [batch timeout](../../../flow/concepts/companion.md#timeouts) independently of `parameters.timeout` for control requests.

The `resource_class_name` parameter specifies the resource class that will launch the companion.
For a Python companion, `resource_class_name` must always be `NYT::NFlow::NCompanion::TCompanionManager`.

The companion process is described by the `entrypoint` parameter (`executable`, `args`, `env`). When you [launch a pipeline from a host](../../../flow/python/getting-started.md#launch) via `pipeline.run()`, you don’t need to fill in `entrypoint` manually: the Python binary sets `entrypoint = {"executable" = "./py_companion"}` for every `TCompanionManager` resource in the spec, and `flow_server` delivers the binary to the job under that name.

The key difference from the Java configuration is that Java has a separate resource class `NYT::NFlow::NCompanion::TJavaCompanionManager` with parameters `jdk_bin_path`, `classpath`, and `main_class`, while the Python companion uses the shared `TCompanionManager` with the `entrypoint` parameter.

For more details about the spec, see the section [Spec, DynamicSpec and Config](../../../flow/concepts/spec.md).

## See also

- [Computation (concept)](../../../flow/concepts/computation.md)
- [Working with states (Python)](../../../flow/python/state.md)
- [Quick start (Python)](../../../flow/python/getting-started.md)
- [Companion](../../../flow/concepts/companion.md)
