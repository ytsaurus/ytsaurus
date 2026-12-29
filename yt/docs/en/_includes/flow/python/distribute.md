# The distribute flag in {{product-name}} Flow (Python)

The `distribute` flag is a per-message flag that you set when you add an output [message](../../../flow/concepts/glossary.md#message) to [SourceComputation](../../../flow/python/computation.md#sourcecomputation). It controls whether the message is published further along the processing graph.

The `distribute` flag ensures:

- Correct [watermark](../../../flow/concepts/watermarks.md) evaluation: messages with `distribute=False` are still accounted for by the watermark generator (unlike filtering in `on_message`, which can break the watermark).
- Assignment of deterministic identifiers to messages.

{% note warning %}

To filter a message in `SourceComputation`, don’t skip it in `on_message`. Instead, emit it with `distribute=False`. This way, the message isn’t published further, but it remains accounted for in watermark evaluation.

{% endnote %}

## When to use distribute=False

Use the `distribute=False` flag when:

- You need to filter some output messages at the source-computation stage.
- Correct watermark evaluation is important.

If you don’t set the flag, it defaults to `True`, and the message is published further.

## Usage {#usage}

In the source handler, pass `distribute=False` for the output you want to filter. For example, if the handler detects a duplicate, emit it on its output stream with the flag.

```python
output.emit("hits", {"data": message.payload.get_raw("data")}, distribute=False)
```

The watermark generator still accounts for that message. For an output you want to publish, use the default `distribute=True`. If you already built a `Message` with a builder, you can pass the same flag to `output.add_message(message, distribute=False)`.

## Registering a source-computation {#registration}

Set `source=True` when registering the function with the decorator or with `pipeline.add(...)`. The following [Shuffle source](../../../flow/python/examples/shuffle.md) publishes every parsed event.

{% code '/yt/yt/flow/examples/python/shuffle/__main__.py#shuffle_reader' lang='python' %}

## See also

- [Computation (Python)](../../../flow/python/computation.md)
- [Watermarks](../../../flow/concepts/watermarks.md)
- [The distribute flag (Java)](../../../flow/java/distribute.md)
{% if audience == "internal" %}- [Example lb_wait_click_join](../../../flow/python/examples/lb_wait_click_join.md){% endif %}
