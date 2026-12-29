# Companion in {{product-name}} Flow

In Flow, you can run user code in a separate process. This process is called a companion process.

## Companion use cases
### Currently used

- Supporting computations in languages other than [C++](../../../flow/cpp/getting-started.md), such as [Python](../../../flow/python/getting-started.md), [Java and Kotlin](../../../flow/java/getting-started.md), and [Go](../../../flow/go/getting-started.md).
- Running user C++ code in a separate process through the [C++ companion](#cpp-companion).

### Planned

- Hot updating user code without stopping the [pipeline](../../../flow/concepts/glossary.md#pipeline).

## Workflow {#schema}

When you use a companion, the [Computation](../../../flow/concepts/glossary.md#stream-and-computation) consists of two parts: a specialized Computation on the [Worker](../../../flow/concepts/glossary.md#worker) side and a lightweight Computation on the companion side.

{% note info %}

You develop all business logic in the chosen programming language on the companion side, while the pipeline structure is still configured via the [spec](../../../flow/concepts/spec.md). In this workflow, the worker becomes an infrastructure binary that doesn’t depend on the pipeline logic. So, when you use Python, Go, Java, or Kotlin, you don’t need to write any C++ user code.

{% endnote %}

The Computation on the Worker side collects a batch of messages, enriches it with all the information needed for processing (states, parameters, watermark values, and so on), and sends it to the companion on the same host. C++ companions use YT RPC over a Unix domain socket by default. The C++ companion manager also supports YT RPC over TCP. Python, Go, and JVM companions use gRPC.

The batch is formed without regard to [keys](../../../flow/concepts/glossary.md#key) — one request may contain messages with different keys; this is how the worker collects batches for all computations. There is no per-key grouping in the companion protocol: if the business logic needs per-key processing, it is done in the companion code — see the [Python](../../../flow/python/computation.md#batch-function) example.

The companion returns its output in groups; each group carries [lineage](../../../flow/concepts/lineage.md) — the list of ids of the input messages of the batch its output was derived from (lineage is unrelated to keys). For when lineage must be set explicitly and what exactly to pass, see [When to set lineage explicitly](../../../flow/concepts/lineage.md#explicit-lineage).

In Unix-socket mode, the worker or controller creates the socket in a directory with permissions `0700` inside the job sandbox. The socket isolates jobs that run under different UIDs or have separate filesystem views. Jobs that share a UID and can see the same filesystem can access each other’s sockets.

![](../../../flow/_images/companion_v1.svg){inline=false}

Flow starts a companion when a standalone worker or controller loads its `CompanionManager` resource. Flow sends computation batches to worker companions. The Python, Java/Kotlin, and C++ SDKs can host [resources](../../../flow/concepts/glossary.md#resource) in either role. Go companions run only on workers.

### Configuration

Here’s an example of declaring the resource in a static spec for Java:

```yson
"CompanionManager" = {
    "resource_class_name" = "NYT::NFlow::NCompanion::TJavaCompanionManager";
    "parameters" = {
        "timeout" = "10s";
        "process_batch_timeout" = "10m";
        "jdk_bin_path" = "/app/ytflow/jdk/bin/java";
        "main_class" = "tech.ytsaurus.flow.examples.wordcount.WordCountApplication";
        "classpath" = "/app/ytflow/lib/*";
    };
    "dependencies" = {};
};
```

For a detailed description of all `TCompanionManagerParameters` parameters, see the section [CompanionManager resource configuration](../../../flow/java/computation.md#companion-manager).

The Python companion configuration is described in the section [CompanionManager resource configuration (Python)](../../../flow/python/computation.md#companion-manager).

Here’s an example of declaring a Computation in a static spec:

```yson
"computations" = {
    "mapper" = {
        "computation_class_name" = "NYT::NFlow::NCompanion::TTransformCompanionComputation";
        "group_by_schema" = [
            {"name" = "hash"; "expression" = "farm_hash(word)"; "type" = "uint64"; required = %true;};
            {"name" = "word"; "type" = "string";};
        ];
        "input_stream_ids" = ["words"];
        "output_stream_ids" = [];
        "required_resource_ids" = {
            "CompanionManager" = {
                "controller" = false;
                "worker" = true;
            };
        };
        "parameters" = {
            "internal_states" = ["word-state"];
        };
    };
};
```

The key point in this example is using the `CompanionManager` resource to launch the companion process and the specialized Computation class `NYT::NFlow::NCompanion::TTransformCompanionComputation`.

### Companion request timeouts {#timeouts}

In the static spec, set the following fields in the `parameters` of the `CompanionManager` resource for any companion SDK.

- `timeout` limits each control request, including `CompanionInfo`. The default is `10s`.
- `process_batch_timeout` limits one attempt to process the entire batch, including all sequential waits. The default is `10m`.

If your pipeline previously used `timeout` to limit batch processing, set `process_batch_timeout` to the same value.

### C++ companion {#cpp-companion}

You can move user C++ code out of the worker into a separate process as well. The SDK is located in `yt/yt/flow/library/cpp/companion/server`: you declare the served Computations in `TPipeline`, specifying the process function type (this typed declaration replaces `YT_FLOW_DEFINE_PROCESS_FUNCTION`), and build a separate binary with the `RunCompanionMain` entry point:

```cpp
int main(int argc, const char** argv)
{
    NYT::NFlow::NCompanionServer::TPipeline pipeline;
    pipeline.AddSource<TMyReadFunction, TMyReadParameters>("reader");
    pipeline.AddTransform<TMyMapFunction>("mapper");
    return NYT::NFlow::NCompanionServer::RunCompanionMain(argc, argv, std::move(pipeline));
}
```

The function is selected by the name from the `processing_function` field of the Computation spec, the same way as in the in-process `TProcessFunctionComputation` adapters. The worker launches the binary through the generic `TCompanionManager` resource:

```yson
"CompanionManager" = {
    "resource_class_name" = "NYT::NFlow::NCompanion::TCompanionManager";
    "parameters" = {
        "transport" = "yt_rpc";
        "entrypoint" = {
            "executable" = "/path/to/my_companion";
        };
    };
};
```

A process function in a companion can take the HTTP clients from `IRuntimeInitContext` in `Init` (`GetHttpClient()`, `GetHttpsClient()`). The clients are configured by the `http_client_config`, `https_client_config` and `http_poller_threads` fields of the `companion` block of the worker node config ([TCompanionConfig](../../../flow/generated_docs/all_yson_structs.md#NYT_NFlow_NCompanion_TCompanionConfig)).

During batch processing, a C++ process function can [request quota from a distributed throttler](../../../flow/cpp/companion.md#throttlers) through `IRuntimeContext`. Updating `dynamic_spec/throttlers` alone preserves the running job and its cached throttler handles.

Limitations of the C++ companion:

- sync process functions aren’t supported (the companion protocol has no Sync phase): a function that overrides `Sync` is rejected during initialization;
- process function graphs aren’t supported;
- `AsPartition()` and `AsKey()` of the init context, as well as joins by internal state (`CreateJoinedStateKeyProvider`), aren’t supported and throw an exception;
- `AddFailedMessage` isn’t supported;
- `TProcessFunctionContext` has `InitContext`, `ComputationSpec`, `Logger`, `StatusProfiler` and `Invoker` set. A function can schedule callbacks on the serialized job invoker and wait for them with `WaitFor`. `ClientsCache` and `RetryableClient` are `nullptr`.
- an internal state must be declared in the computation's `internal_states` parameter, and its holder must support YSON serialization;
- mutable internal and external state is accessible only for keys of messages, timers, and visits in the current batch. Reading or erasing another key raises an error. The worker sends state with the batch. `PreloadKeyStates` only checks the requested keys and returns a completed future. The future succeeds for a batch key even if it has no stored value, and fails if any requested key is outside the batch;
- `GetStreamSpecs()->ComputeKey()` can’t compute a key when `group_by_schema` has computed columns: a companion doesn’t evaluate expressions. The key arrives with the message — use `message->Key`;
- external states are supported only as `TSimpleExternalState`;
- output timers can only reference the key of one of the parent entities of the batch;
- the companion runs as a single multithreaded process.

For `ProcessBatch` and `ProcessBatchWithCallbacks` over YT RPC, the request and response each have a 1 GiB limit for the protobuf body and static attachments combined. The companion checks the response size after processing the batch. If the response exceeds the limit, the worker’s companion client reports `CompanionBatchTooLarge` without retrying the RPC.

For an example, see `yt/yt/flow/examples/cpp/companion_word_count`.

For registration, build dependencies and worker wiring, see [Running C++ process functions in a companion](../../../flow/cpp/companion.md). [Companion-hosted resources](#companion-resources) are available through `GetStaticResource`; resources that exist only in the worker are not transferred automatically.

#### Migrating persisted internal state {#internal-state-migration}

To move an existing computation into a C++ companion, follow the [step-by-step guide](../../../flow/cpp/move-to-companion.md). It covers moving the function, checking existing values, and rolling back.

### Companion resource wiring {#companion-resources}

A companion-hosted resource is created inside the companion process. The worker or controller holds a proxy and sends lifecycle commands to it. Resource APIs are documented for [Go](../../../flow/go/computation.md#companion-resources), [Python](../../../flow/python/resources.md), [Java and Kotlin](../../../flow/java/resources.md), and [C++](../../../flow/cpp/companion.md#resources-and-http).

Three names serve different purposes:

#|
|| **Name** | **Where it is used** ||
|| Implementation name | `parameters.companion_resource_class` selects a factory registered in the companion. ||
|| Resource id | A key in `spec.resources` identifies one resource in the pipeline. Several ids can use one implementation. ||
|| Alias | A dependency or computation requirement can expose the resource under `alias`. Without an alias, lookup uses the resource id. ||
|#

After registering the implementation in your language SDK, connect it in the spec:

1. Configure the companion manager according to the language's getting-started guide.
1. Add the resource to `spec.resources` with `resource_class_name = "NYT::NFlow::NCompanion::TCompanionResource"`. Set `parameters.companion_resource_class` to the registered implementation name, and put your static parameters in the same `parameters` map.
1. In the resource's `dependencies`, require the manager under the alias `CompanionManager`. You can omit the alias if its resource ID is `CompanionManager`.
1. Declare any other companion-hosted dependencies in that map. Their aliases are local to the resource's dependency context. Flow initializes dependencies before dependents on the same node.
1. In the computation's `required_resource_ids`, set the hosted resource's `worker` and `controller` flags to select where it loads. Both flags default to `%true`. For a computation that runs in the worker's companion, also require the manager on the worker under the alias `CompanionManager`. User code looks up the hosted resource by its alias.
1. Put dynamic resource parameters in `dynamic_spec.resources.<resource_id>.parameters`. Flow delivers updates to the resource lifecycle; changing static configuration follows the [pipeline configuration rules](../../../flow/devops/vanilla/releases.md#release-and-configure-basic-rules).

See the maintained [Go]({{source-root}}/yt/yt/flow/tests/companion/resource/go/pipeline/pipeline.yson), [Python]({{source-root}}/yt/yt/flow/tests/companion/resource/python/pipeline.yson), [JVM]({{source-root}}/yt/yt/flow/tests/companion/resource/java/companion/src/main/resources/pipeline.yson) and [C++]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/pipeline.yson) specs. They distinguish the resource id `greeting`, computation alias `greeting_view`, and dependency-local alias `dependency`.

#### Initialization and recovery {#companion-resource-failures}

The proxy's `parameters.init_backoff` controls retries during initial loading. An unregistered resource class, an unsupported resource command or a stale resource incarnation fails that loading attempt without the transient-error retry loop. For an unknown class, compare `companion_resource_class` with the registration in the actual companion executable.

`parameters.keep_alive_interval` controls periodic idempotent initialization. It must be positive. Repeated initialization of an unchanged live instance does not call its factory or `load` again. Periodic initialization can retry a failed reconfiguration and rebuild resources after a companion process restart. If a dependency instance changes, a dependent resource can be recreated with the updated binding.

Batches carry exact resource-instance and configuration references. A missing or stale reference prevents that batch from entering user code; the worker can initialize the graph and retry. This mechanism does not synchronize the mutable state of a resource already held by a batch. Follow the language-specific lifecycle and concurrency rules.

### Worker-side metrics {#worker-metrics}

The worker reports the state of its connection to a companion in any language:

- `yt.flow.worker.computation.companion_client.retry_count` counts repeated companion calls of a computation, tagged with `computation_id`. The `operation` tag names the call: `DoProcess`, `GetCompanionInfo`, `PutJob` or `ResourceExecute`.
- `yt.flow.worker.resource.companion_client.retry_count` counts repeated calls of the companion manager and of companion-hosted resource proxies. The `resource` tag identifies the resource.
- `yt.flow.worker.resource.companion_resource.init_retry_count` counts retries of the initial loading of a companion-hosted resource; see [Initialization and recovery](#companion-resource-failures).
- `yt.flow.worker.resource.companion_manager.restarts` counts restarts of the companion process.

The standard `yt.rpc.client.*` metrics describe the RPCs to the companion: request time, request and response sizes, failed and timed-out requests. They are tagged by method, not by computation.

### Types of Computations for working with companions {#computation-types}

- `NYT::NFlow::NCompanion::TSwiftMapCompanionComputation`: An implementation of [TSwiftMapComputation](../../../flow/concepts/computation.md#tswiftmapcomputation) that delegates data processing to the companion process.
- `NYT::NFlow::NCompanion::TSwiftOrderedSourceCompanionComputation`: An implementation of [TSwiftOrderedSourceComputation](../../../flow/concepts/computation.md#tswiftorderedsourcecomputation) that delegates data processing to the companion process.
- `NYT::NFlow::NCompanion::TTransformCompanionComputation`: An implementation of [TTransformComputation](../../../flow/concepts/computation.md#ttransformcomputation) that delegates data processing to the companion process.
- `NYT::NFlow::NCompanion::TTransformOrderedSourceCompanionComputation`: An implementation of [TTransformOrderedSourceComputation](../../../flow/concepts/computation.md#ttransformorderedsourcecomputation) that delegates data processing to the companion process.

`TSwiftMapCompanionComputation` accepts only messages as input. Spec validation rejects any timer streams (`timer_streams`) or key-visitor streams (`key_visitor_streams`). A timer in the output fails the batch.

To enrich messages with data from an external table, declare an [external state joiner](../../../flow/cpp/state.md#external-state-joiner) in `external_state_joiners`, for example `NYT::NFlow::TSimpleExternalStateJoiner`. The joiner provides read-only access. Swift Map companions support only joiners that take keys from messages. Each joiner must have `auto_preload = %true` (the default). This applies in both batching modes. Choose a joiner and state format supported by the companion SDK.

By default, the joiner uses the computation's grouping key. Set `join_on/key_schema_override` to derive a different key from the message and `join_on/key_provider_streams` to select the input streams that supply lookup keys. For `TSimpleExternalStateJoiner`, the reference table's key schema must match `join_on/key_schema_override` when it is set or `group_by_schema` otherwise. For example, if the computation groups by `word` and joins on `tag`, the reference table is keyed by `tag`. For a message with `word=alpha` and `tag=beta`, the joiner looks up the row keyed by `beta`.

For joined state in table row format, C++ `TJoinedStateKeyClient::GetState(message)` derives the lookup key from the message. Message-based accessors in Python, Go, and Java/Kotlin use the grouping key. If the lookup key differs, pass it explicitly in these SDKs. For a message from a selected input stream, build a `Payload` that matches the key sent by the worker, using the columns, order, and types in the override schema.

- In Python, call `ctx.joined_external_state(name, dataclasses.replace(message, key=join_key))`. Use the original message when emitting output.
- In Go, get the holder with `rt.JoinedExternalState(name)` and call `holder.Get(joinKey)`.
- In Java or Kotlin, pass a `Keyed` that returns the lookup key to `ctx.getState(StateDescriptors.externalReadOnly(name), keyed)`, for example `() -> joinKey` in Java or `Keyed { joinKey }` in Kotlin.

A new lookup during replay can read a newer value from the reference table. The default Swift Map mode requires [deterministic replay](../../../flow/concepts/swift.md#determinism). The output must preserve its message count and order, keys, IDs, event timestamps, and parent lineage. This includes event timestamps read from an enriched field via `watermark_strategy/event_timestamp_assigner/column`.

Only non-key payload fields that cannot affect downstream message keys may vary. Downstream computations may then persist different values for those fields. Verify that the pipeline works correctly with those differences.

Setting `parameters/allow_batching_with_relaxed_guarantees = %true` enables [relaxed batching with at-least-once processing](../../../flow/concepts/guarantees.md#swift-allow-batching-with-relaxed-guarantees). To materialize and commit the output of one successful processing attempt when the reference table can change, use `TTransformCompanionComputation` in its default `exactly_once` mode.

Before upgrading, check the static specs of `TSwiftMapCompanionComputation` computations for joiners with `auto_preload = %false`. The upgraded controller rejects those specs even after the pipelines have [drained](../../../flow/concepts/glossary.md#start-stop-pause-pipeline). Remove unused joiners from the static specs while the affected pipelines are stopped.

`TTransformCompanionComputation` rejects a spec where an external state manager has `auto_preload = %false`: the companion receives states with the batch and can’t load them on demand.

Two modes are available for a Source computation. `TSwiftOrderedSourceCompanionComputation` doesn’t materialize the output and requires deterministic processing without user state. `TTransformOrderedSourceCompanionComputation` materializes the output and commits it together with the internal state and the source offset in the epoch transaction. Choose it for non-deterministic processing or for working with internal state; the key of such a state is the source partition key. The spec limitations are the same as for [TTransformOrderedSourceComputation](../../../flow/concepts/computation.md#ttransformorderedsourcecomputation).

For more details on implementing pipelines using companions, see [Java and Kotlin](../../../flow/java/getting-started.md), [Python](../../../flow/python/getting-started.md), and [Go](../../../flow/go/getting-started.md).

## See also

- [Computation](../../../flow/concepts/computation.md)
- [Quick start (Java)](../../../flow/java/getting-started.md)
- [Quick start (Python)](../../../flow/python/getting-started.md)
- [Quick start (Go)](../../../flow/go/getting-started.md)
