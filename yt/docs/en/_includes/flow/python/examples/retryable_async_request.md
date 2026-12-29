# Retryable Async Request in {{product-name}} Flow (Python)

This example adds [timer](../../../../flow/concepts/glossary.md#timer)-based retries to [Async Request](../../../../flow/python/examples/async_request.md). The `keep_state` function still sends requests from `event` to `request` and sums response lengths in external state.

[Source code]({{source-root}}/yt/yt/flow/examples/python/retryable_async_request)

## Retries {#structure} {#структура} {#key-patterns} {#ключевые-паттерны}

1. `RequestProcessorFunction.on_message()` reads the request and makes the first attempt. The `_is_request_successful()` function simulates failures based on the request ID and the number of failed attempts.
1. After a failure, the handler increments `failed_attempts`, stores the request in the `request-state` internal state, and sets a timer for five seconds later. The `on_timer()` method reads the saved request and retries it. The simulation succeeds by the third attempt.
1. On success, the handler uses `output.emit()` to send the result to the `response` stream and clears the state. If the timer fires after the state is cleared, `on_timer()` skips the retry.

## Pipeline code {#pipeline-code} {#__main__py} {#state_keeper_functionpy} {#request_processor_functionpy}

The pipeline registers both handlers in one loop using `pipeline.add()`. Use this approach when you already have a sequence of computation IDs paired with handlers. In this example, the sequence pairs the plain function `keep_state` with `state` and the class with two callbacks with `processor`.

{% code '/yt/yt/flow/examples/python/retryable_async_request/__main__.py' lang='python' lines='[BEGIN example]-[END example]' %}
