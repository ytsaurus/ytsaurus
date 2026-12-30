# Quick start in {{product-name}} Flow (Python)

You implement Python computations in Flow through the [companion](../../../flow/concepts/glossary.md#companion) mechanism. Python code runs in a separate gRPC process that interacts with the C++ [worker](../../../flow/concepts/glossary.md#worker).

[Python SDK source code for Flow]({{source-root}}/yt/yt/flow/library/python/companion)

[Examples]({{source-root}}/yt/yt/flow/examples/python)

For objects shared by jobs in one Python process, see [Companion resources](../../../flow/python/resources.md). Processing callbacks also have access to [shared HTTP clients](../../../flow/python/http-client.md).

## Application architecture {#architecture}

Any Flow [pipeline](../../../flow/concepts/glossary.md#pipeline) consists of three components:
- `Runner` — starts the pipeline and sets a new version of the [spec](../../../flow/concepts/glossary.md#spec-and-dynamic-spec).
- `Controller` — manages the pipeline’s operation.
- `Worker` — performs the actual data processing.

## Pipeline API {#pipeline-api}

The `Pipeline` class registers [computations](../../../flow/concepts/glossary.md#stream-and-computation) and runs the Python companion. The [Word Count](../../../flow/python/examples/wordcount.md) example defines the handler and the entry point in one file.

{% code '/yt/yt/flow/examples/python/word_count/__main__.py' lang='python' %}

The decorator registers the function under `"mapper"`. This ID matches the computation key in the static [spec](../../../flow/concepts/glossary.md#spec-and-dynamic-spec). The handler gets a YSON dictionary for the message key and increments `count` in place. The SDK saves the modified dictionary at the end of the batch. The entry-point guard lets the [unit test](../../../flow/python/testing.md#word-count-harness) import the handler without starting the pipeline.

## Computation and SourceComputation {#computation-and-source}

Register a transform or Swift map with `@pipeline.computation(id)`. For an ordered source, pass `source=True` to the decorator. Choose the corresponding worker-side class in the spec. See [SourceComputation](../../../flow/python/computation.md#sourcecomputation) for the classes and the [Shuffle](../../../flow/python/examples/shuffle.md) example for a source handler.

## Process Function {#process-function}

Use a synchronous function to process one message at a time or a batch of messages. If you also handle timers, use a class with the corresponding message and timer callbacks. See [Process Function](../../../flow/python/computation.md#process-function) for both forms.

## Message filtering {#message-filtering}

In a source computation, set `distribute=False` in `output.emit(...)` to suppress downstream delivery while still accounting for the message in watermark calculation. See [The distribute flag](../../../flow/python/distribute.md).

## Node companion {#node-companion}

The entry point calls `pipeline.run()`. Its behavior depends on how the process starts.

- From the host with neither `YT_FLOW_MODE` nor `YT_FLOW_COMPANION_CONFIG` set, it enriches the spec and passes control to `flow_server`. See [Launching the pipeline](#launch).
- In a worker or controller job, `flow_server` sets both variables and `pipeline.run()` starts the companion's gRPC server.

The same binary launches the pipeline and serves as its companion in a job.

## Companion CPU parallelism {#companion-process-count}

The Python companion can scale across multiple CPU cores: at startup, it forks into `N` interpreter processes that listen on the **same** gRPC port with the `SO_REUSEPORT` option. The Linux kernel distributes incoming RPC calls among them, and each process handles its own batches under its own GIL — this gives an almost linear performance gain across N cores. By default (`companion_process_count = 0`), the fan-out is enabled only if a finite cgroup CPU quota exists; without an explicit limit (`unlimited` — a typical situation in a dev/CI container), the companion remains single-process.

`N` comes from `companion_process_count` in the companion’s config:

- `0` (default) — automatic selection based on the cgroup CPU quota: `ceil(quota)`, capped at 16. Without a finite quota — `1` (no forks).
- `>0` — an explicit value (also capped at 16). `1` returns to single-process behavior (no forks, no `SO_REUSEPORT`).

{% note warning %}

Memory consumption may grow proportionally to the number of interpreters: each process holds its own copy of the loaded pipeline and any objects used in it. If you increase `companion_process_count`, increase the companion’s `memory_limit` accordingly.

{% endnote %}

## Building with ya make {#build}

You build a project with a Python companion using `ya make`. In the `ya.make` file, you must specify dependencies on the Python SDK:

```
PEERDIR(
    yt/yt/flow/library/python/companion
)
```

{% if audience == "internal" %}

The full `__main__.py` for the working pipeline [`python_vanilla_shuffle`]({{source-root}}/yt/yt/flow/yandex/dev/pipelines/python_vanilla_shuffle) looks like this:

{% code '/yt/yt/flow/yandex/dev/pipelines/python_vanilla_shuffle/__main__.py' lang='python' %}

{% endif %}

## Launching the pipeline {#launch}

To launch your pipeline, provision its tables and queues on the cluster and prepare a config for that environment. For Word Count, the test fills in the cluster and pipeline settings and substitutes the queue and consumer paths in `examples/python/word_count/test/pipeline.yson`. A manual launch requires supplying those values and preparing the input queue and consumer.

Use this command template with your own binary and config paths.

```bash
./my_pipeline --config /path/to/pipeline.yson --flow-bin /path/to/flow_server
```

Here’s what happens:

- The Python binary (it links `library/python/companion`) reads `pipeline.yson`, enriches the spec — it writes *itself* into it as a Python companion, which `flow_server` will deliver to the Job — and writes the expanded config.
- Then it passes control to the specified `flow_server` via `execv` (`flow_server --config <expanded config>`).

`flow_server` is not embedded in the Python binary. This keeps the pipeline lightweight and allows whoever runs the pipeline to select the `flow_server` version. If `--flow-bin` is not specified, the runner uses the path from the `YT_FLOW_BIN` environment variable. To build Word Count and `flow_server`, run this from the Arcadia root.

```bash
cd yt/yt/flow
ya make examples/python/word_count bin/flow_server
```

To run the [Word Count unit test](../../../flow/python/testing.md#word-count-harness), run `ya make -t unittests` from `yt/yt/flow/examples/python/word_count`. The test exercises the handler locally without a cluster.

`flow_server` handles the entire launch: it validates the spec, creates a vanilla Operation if needed, **sets the pipeline’s spec** (`set-pipeline-specs`), and starts the pipeline. The Python side only *builds* and enriches the spec and never sets it directly.

### The `vanilla` block {#vanilla}

If the `pipeline.yson` file includes a `vanilla` block with `enable = %true`, `flow_server` launches the pipeline as a single YT vanilla Operation (Controller + Workers) and delivers the Python binary to the Job as a companion. This is a one-click launch — you don’t need a separately started `flow_server`.

```yson
{
    "cluster_url" = "{{flow-example-cluster}}";
    "path" = "//home/flow-dev/python-vanilla-shuffle/pipeline";
    "spec" = { ... };
    "vanilla" = {
        "enable" = %true;
        "pool" = "yt-dev";
        "controller" = {
            "count" = 1;
            "cpu_limit" = 4;
            "memory_limit" = 12884901888;
        };
        "worker" = {
            "count" = 5;
            "cpu_limit" = 4;
            "memory_limit" = 12884901888;
        };
    };
}
```

Required parameters: `pool` and `worker.count`. For the other fields (`cpu_limit`, `memory_limit`, number of Controllers, etc.), reasonable default values exist — see the full list of fields and their descriptions in [TVanillaConfig](../../../flow/generated_docs/all_yson_structs.md#NYT_NFlow_TVanillaConfig) and [TVanillaTaskConfig](../../../flow/generated_docs/all_yson_structs.md#NYT_NFlow_TVanillaTaskConfig).

### Updating the spec of a running pipeline {#release}

`flow_server` is the only component that sets the pipeline’s spec; the Python side only builds the spec. Therefore, the process for rolling out changes to an already running pipeline is:

1. Rebuild the Python binary (`ya make ...`).
2. Run `./my_pipeline --config pipeline.yson --flow-bin <flow_server>` again.

`flow_server` will set the spec again and start the pipeline. For a vanilla launch, the make-before-break strategy is used: the new Operation is prepared (the binary is loaded into the YT cache) while the old Operation continues to run, after which a switch occurs — the old Operation ends, and the prepared new one starts. The way the old Operation ends is controlled by the `YT_FLOW_GRACEFUL_UPDATE` environment variable: `1` (default) — the pipeline stops (`stop`), `0` — it’s paused (`pause`).

## See also

- [Computation (Python)](../../../flow/python/computation.md)
- [Working with states (Python)](../../../flow/python/state.md)
- [Examples](../../../flow/python/examples/wordcount.md)
- [Companion](../../../flow/concepts/companion.md)
