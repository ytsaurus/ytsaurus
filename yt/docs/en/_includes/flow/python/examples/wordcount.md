# Word Count in {{product-name}} Flow (Python)

Use this simple stateful-pipeline example in Python to count how many times each word appears. You’ll use an internal YSON-state for the counts.

[Source code]({{source-root}}/yt/yt/flow/examples/python/word_count)

## Structure

The pipeline includes a single transform-computation called `mapper`. You use it to read words from the input stream and update the counter in the state.

## `__main__.py` {#__main__py} {#word_count_mapperpy}

The `@pipeline.computation("mapper")` decorator registers `word_count_mapper` under the computation ID used in the spec.

{% code '/yt/yt/flow/examples/python/word_count/__main__.py' lang='python' %}

## Key patterns

1. The computation's `group_by_schema` groups messages by `word`.
2. `ctx.state("word-state", message)` selects the YSON state for that key. The first message starts the counter at zero.
3. The handler increments `count` in place. The SDK saves the updated dictionary at the end of the batch.

The [Word Count unit test](../../../../flow/python/testing.md#word-count-harness) imports this handler and checks the counter with `ComputationHarness`.
