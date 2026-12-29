# Shuffle in {{product-name}} Flow (Python)

The Shuffle [pipeline](../../../../flow/concepts/glossary.md#pipeline) parses JSON events, redistributes them by four successive keys, and counts the resulting [messages](../../../../flow/concepts/glossary.md#message) by `value` in external [state](../../../../flow/concepts/glossary.md#state).

[Source code]({{source-root}}/yt/yt/flow/examples/python/shuffle)

## Structure {#structure} {#key-patterns}

1. `map_event` handles input from the queue as the `reader` [source](../../../../flow/concepts/glossary.md#source) computation, registered with `source=True`. It reads JSON from `message.payload["data"]` and passes a mapping to `output.emit()` to write a typed message to the `event` [stream](../../../../flow/concepts/glossary.md#stream-and-computation).
1. Four computations configured in the pipeline spec forward the messages, partitioning them in turn by `key_a`, `key_b`, `key_c`, and `key_d`. Each intermediate stream also feeds `reducer`, so one input event contributes four messages to the count.
1. `reduce_event` handles input to `reducer`, whose key in the spec is `value`. It reads `count` from the external row, defaulting to zero, then calls `state.update()` to increment that field and preserve any other columns.

## `__main__.py` {#pipeline-code} {#__main__py} {#event_mapperpy} {#event_reducerpy}

{% code '/yt/yt/flow/examples/python/shuffle/__main__.py#shuffle_example' lang='python' %}

