# Async Request in {{product-name}} Flow (Python)

This example shows how to send requests between computations and accumulate results by key. It's the Python version of the [C++ example](../../../../flow/cpp/examples/async_request.md).

[Source code]({{source-root}}/yt/yt/flow/examples/python/async_request)

## Request processing {#structure} {#структура}

1. The `state` computation receives an event from the `event` stream and sends a request to the `request` stream. The `keep_state` function generates a random 64-bit `request_id`. This ID connects the request to its response.
1. The `processor` computation receives the request. The `process_request` function computes the length of the string and sends it to the `response` stream with the key and request ID. The request contains all the data needed for this computation.
1. When the response returns to `state`, `keep_state` adds the length to `total_length` in the `/state` external state for the message key. The `state.update()` method updates the field in the external state row.

## Pipeline code {#pipeline-code} {#__main__py} {#state_keeper_functionpy} {#request_processor_functionpy} {#ключевые-паттерны} {#key-patterns}

The `@pipeline.computation("state")` and `@pipeline.computation("processor")` decorators register plain functions. The [pipeline spec](../../../../flow/concepts/glossary.md#spec-and-dynamic-spec) defines the computation IDs and connects the streams.

{% code '/yt/yt/flow/examples/python/async_request/__main__.py' lang='python' lines='[BEGIN example]-[END example]' %}
