# Wait Click Join in {{product-name}} Flow (Python)

This example joins events from the `hit` and `action` streams by the `(hit_id, hit_time)` key. The `join` computation stores data in external state and produces a result when a timer fires. It's the Python version of the [C++ example](../../../../flow/cpp/examples/wait_click_join.md).

[Source code]({{source-root}}/yt/yt/flow/examples/python/wait_click_join)

## Collect data and set a timer {#structure} {#структура} {#join_process_functionpy} {#__main__py} {#on_message}

The `@pipeline.computation("join")` decorator registers `JoinProcessFunction` with its `on_message()` and `on_timer()` callbacks.

The `on_message()` method reads `wait_for_actions` from the spec and adds it to `hit_time` to find the end of the window. It skips messages whose event time is at or after the window end or before the minimum input watermark. [Learn more about watermarks](../../../../flow/concepts/glossary.md#timestamps-and-watermarks).

Accepted messages update individual fields of the `/join-state` external state row through `state.update()`. The `output.add_timer(max_time, hit_time)` method sets a timer for the window end with `hit_time` as its event timestamp.

{% code '/yt/yt/flow/examples/python/wait_click_join/__main__.py' lang='python' lines='[BEGIN join]-[END join]' keep-indents %}

## Produce the result when the timer fires {#on_timer} {#key-patterns} {#ключевые-паттерны}

When the timer fires, `on_timer()` reads the external state row for the timer key. If the state contains data from `hit` and a nonzero show time, it sends a result to `joined_action` through `output.emit()`. The `is_click` and `click_time` fields depend on whether an action supplied a nonzero click time. The method clears the state for the key even when there's no result.

{% code '/yt/yt/flow/examples/python/wait_click_join/__main__.py' lang='python' lines='[BEGIN on_timer]-[END on_timer]' keep-indents %}
