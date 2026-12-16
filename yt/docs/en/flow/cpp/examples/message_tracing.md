# Message tracing in {{product-name}} Flow (C++)

This example shows how to continue an external trace while processing a message in {{product-name}} Flow. A Python producer sends three rows to a queue. The C++ process function trims the text and writes the result to an output queue. [Source code]({{source-root}}/yt/yt/flow/examples/cpp/message_tracing)

## How the trace context travels {#trace-context}

The producer creates two `PublishMessage` spans with different trace IDs. It serializes each span's W3C context as a `traceparent` string and writes it to a column in the input queue. It omits the column from the third row. [Producer code]({{source-root}}/yt/yt/flow/examples/cpp/message_tracing/producer.py)

`TMessageTracingProcessFunction` passes the incoming `traceparent` to `TryCreateMessageTraceContextGuard()`. When the incoming context is sampled, `NormalizeMessage` continues its trace. The existing `NTracing::TChildTraceContextGuard` opens a nested `TrimText` span. Both guards install and finish their spans within their scopes. The function processes the third row without message spans. The runtime enters processing with tracing disabled, so the child guard needs no condition: without a sampled message context it creates no span, even when epoch tracing is sampled. [Process function API](../process-functions.md)

```text
PublishMessage
└── NormalizeMessage
    └── TrimText
```

In [pipeline.yson]({{source-root}}/yt/yt/flow/examples/cpp/message_tracing/pipeline.yson), the `TProcessFunctionTransformOrderedSourceComputation` adapter reads the input queue through `TQueueSource`. `TSyncQueueSink` writes the `normalized` stream to the output queue. The `tracer.trace_probability = 0` setting disables sampling for epoch traces. Message spans follow the sampling flag in `traceparent`.

## Run the example {#run-example}

Provision a pipeline root, two mounted ordered dynamic tables with one tablet each, and a consumer registered to the input queue. The input queue has an `int64` column named `id`, a `string` column named `text`, and an optional `string` column named `traceparent`. The output queue has `id` and `text`. Both queues use the `$timestamp` and `$cumulative_data_weight` system columns. The [test's yt-sync configuration]({{source-root}}/yt/yt/flow/examples/cpp/message_tracing/test/yt_sync.py) shows the full schema and consumer registration.

Set `cluster_url`, `proxy_role`, `path`, and the queue and consumer paths in a copy of `pipeline.yson`. To [run the pipeline in a Vanilla operation](../../devops/vanilla/initial-deploy.md#enable), add the following block. Use the Jaeger gRPC address of the same tracing backend where the producer sends OTLP gRPC spans.

```yson
"vanilla" = {
    "enable" = %true;
    "pool" = "<pool>";
    "worker" = {"count" = 1;};
    "node_config" = {
        "jaeger" = {
            "service_name" = "message-tracing-worker";
            "collector_channel_config" = {"address" = "<jaeger_grpc_address>";};
        };
    };
};
```

Build and launch the example from the repository root.

```bash
example=yt/yt/flow/examples/cpp/message_tracing
ya make -r "$example"
YT_FLOW_WAIT=0 "$example/message_tracing" --config /path/to/configured/pipeline.yson
```

Install the producer's dependencies in a Python environment, then send the messages to the input queue.

```bash
python3 -m pip install ytsaurus-client opentelemetry-sdk opentelemetry-exporter-otlp-proto-grpc
python3 "$example/producer.py" \
    --proxy '<yt_http_proxy>' \
    --input-queue //path/to/input_queue \
    --otlp-endpoint '<otlp_grpc_endpoint>'
```

The producer prints two trace IDs. Look up either ID to see the `PublishMessage → NormalizeMessage → TrimText` chain. The output queue contains `(1, "alpha")`, `(2, "beta")`, and `(3, "gamma")`.

## Tests {#tests}

The integration test runs the pipeline on a local cluster and checks the three output records. The unit test uses a recording exporter to check the trace IDs and parent links of the four Flow spans.

```bash
ya test yt/yt/flow/examples/cpp/message_tracing
```

## Process function implementation {#process-function}

{% code '/yt/yt/flow/examples/cpp/message_tracing/lib/message_tracing_process_function.cpp' lang='cpp' %}
