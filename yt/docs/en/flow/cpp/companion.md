# Running C++ process functions in a companion

The C++ companion SDK hosts [process functions](process-functions.md) in a separate process managed by a Flow worker. It is useful when your user code needs a separate executable and address space. Build the companion separately from the worker and the runner; the worker sends batches to it through the [companion protocol](../concepts/companion.md).

This reference assumes you already have a C++ process function and know how to configure and deploy a pipeline. The maintained [resource companion executable]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/companion/main.cpp), its [build file]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/companion/ya.make) and [pipeline spec]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/pipeline.yson) show the registration and wiring together.

If your function already runs in the worker process, follow the guide to [moving it into a companion](move-to-companion.md).

## Register hosted functions and resources {#registration}

Use `NYT::NFlow::NCompanionServer::TPipeline` from `yt/yt/flow/library/cpp/companion/server/pipeline.h`. Populate it before starting the server:

- `AddTransform<TFunction, TStaticParameters, TDynamicParameters>(computationId)` declares a hosted transform computation and registers its process function and parameter schemas.
- `AddSource<TFunction, TStaticParameters, TDynamicParameters>(computationId)` declares a hosted source computation. Both parameter types default to `TEmptyProcessFunctionParameters`.
- `AddResource<TResource>()` registers a companion-hosted resource class. Resource ids are declared in the spec, not in this call.

The computation id must match the spec. The spec's `processing_function` still selects the registered function by its C++ type name. Typed function registration replaces `YT_FLOW_DEFINE_PROCESS_FUNCTION` for that declaration; `AddResource` replaces `YT_FLOW_DEFINE_RESOURCE`. Avoid duplicate registration through both mechanisms. Duplicate computation ids are rejected.

Pass the populated pipeline to `NYT::NFlow::NCompanionServer::RunCompanionMain(argc, argv, std::move(pipeline))`, declared in `companion_main.h`. The executable's `ya.make` must depend on `yt/yt/flow/library/cpp/companion/server`; add the dependencies required by your functions and resources. The maintained build file above contains the complete dependency list for its example.

### Register an ordered source {#ordered-source}

`AddSource` registers a computation. To serve `OrderedSourceExecute` requests, register a factory in the separate ordered source registry with `AddOrderedSource`. The example assumes that `TEventsSource` implements `IHostedOrderedSource` and accepts a `TOrderedSourceContext`. Add the factory before calling `RunCompanionMain`:

```cpp
using namespace NYT::NFlow::NCompanionServer;

pipeline.AddOrderedSource("events", BIND([] (const TOrderedSourceContext& context) -> IHostedOrderedSourcePtr {
    return NYT::New<TEventsSource>(context);
}));
```

On the client side, set `ConnectorClass` to the same name. For example, to list partitions through a local `ICompanionClient`:

```cpp
using namespace NYT::NFlow::NCompanion;

auto request = NYT::New<TCompanionOrderedSourceExecuteRequest>();
request->ConnectorClass = "events";
request->Operation = TCompanionOrderedSourceExecuteRequest::TListPartitions{};
auto response = NYT::NConcurrency::WaitFor(client->OrderedSourceExecute(request))
    .ValueOrThrow();
```

Check `response->Result` for a `TError` before using the partition list.

Each valid request invokes the factory to create a fresh instance. Calls can run concurrently. If your source needs an identity or configuration, pass them in each request. Set `SourceIdentity` to the source identity and `Parameters` to a serialized YSON map. If you omit `Parameters`, the C++ client sends an empty map (`{}`). The server rejects other YSON types before calling the factory.

## Connect the executable to Flow {#wiring}

1. Make the executable and its runtime dependencies available in each job environment that starts the companion. For a [Vanilla launch](../devops/vanilla/initial-deploy.md), use `vanilla.worker.local_files` or `vanilla.controller.local_files` to upload a local executable to the task sandbox.
1. Declare a `NYT::NFlow::NCompanion::TCompanionManager` resource and set `parameters.transport` to `yt_rpc`. In its `parameters.entrypoint`, set `executable` to its absolute path in the job environment or to `./<file>` for an executable delivered to the sandbox. `args` supplies command-line arguments and `env` supplies additional environment variables.
1. For each hosted computation, select a [companion computation class](../concepts/companion.md#computation-types) in `computation_class_name`, set `processing_function`, and require the manager on the worker under alias `CompanionManager` (`worker = %true`, `controller = %false`). Keep the computation id consistent with `AddTransform` or `AddSource`.
1. When using the standard `flow_server` runner with function types registered only in the companion, set the runner configuration's `abort_on_specs_parseability_error` to `%false`. The runner cannot parse a function type absent from its own registry. The companion executable must still register the selected function and parameter schemas correctly.

For a controller-hosted resource, follow [Companion resource wiring](../concepts/companion.md#companion-resources) and set `controller = %true` on the resource requirement.

The manager uses a Unix domain socket by default. For YT RPC over TCP, set `parameters.use_unix_domain_socket` to `%false` in the static spec. Set `companion.port` in the node config or allocate at least three ports for the task in Vanilla to receive the RPC port through `YT_PORT_2`. Stop the pipeline jobs before applying a change to this setting.

The [C++ companion test harness]({{source-root}}/yt/yt/flow/library/python/integration_test_base/yt_flow_cpp_base.py) shows this separation: `flow_server` acts as the runner, while the manager entrypoint points to the C++ executable. Its integration test checks output that includes values loaded in the serving companion process.

## Startup and execution boundaries {#execution}

`RunCompanionMain` starts the companion server. The standalone Flow worker or controller sets `YT_FLOW_MODE` to `Worker` or `Controller` and supplies `YT_FLOW_COMPANION_CONFIG` with `transport = "yt_rpc"`. In Unix-socket mode, the node supplies an absolute `unix_domain_socket_path` inside the job sandbox. In shell wrappers, use `exec` so the companion runs as a direct child of the node. In TCP mode, the node supplies a positive `port`. The worker sends computation batches to its companion. The controller uses its companion for hosted resources. Use the Flow runner to launch the pipeline; the companion entry point does not implement the runner's pipeline-launch command.

The C++ companion uses one multithreaded process. Make shared objects safe for concurrent use.

The supported interfaces and their boundaries are described in [C++ companion limitations](../concepts/companion.md#cpp-companion). Select the hosting mode explicitly rather than assuming every native process-function facility is available out of process.

## Companion-hosted resources and HTTP clients {#resources-and-http}

Register hosted resource classes with `AddResource<TResource>()` and connect proxies on the worker or controller using [Companion resource wiring](../concepts/companion.md#companion-resources). In a process function's `Init`, `IRuntimeInitContext::GetStaticResource(alias)` returns the bound companion-side resource. The [maintained mapper]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/companion/main.cpp) demonstrates this path. A resource that exists only in the worker is not transferred into the companion automatically.

`IRuntimeInitContext::GetHttpClient()` and `GetHttpsClient()` provide shared HTTP clients. Configure them through `http_client_config`, `https_client_config` and `http_poller_threads` in the worker's `companion` block; see [TCompanionConfig](../generated_docs/all_yson_structs.md#NYT_NFlow_NCompanion_TCompanionConfig).

## Distributed throttlers {#throttlers}

Use the same [manual throttling API](../concepts/distributed_throttler.md#manual) as in the worker. Declare the name in `dynamic_spec/throttlers`. No additional resource or port is required.

When the worker and the C++ SDK both support callbacks over YT RPC, the worker uses `ProcessBatchWithCallbacks` if the effective configuration contains any named throttlers. This includes the built-in `failed_messages` throttler, so omitting `dynamic_spec/throttlers` still enables callbacks. Quota requests and replies travel over the same Unix domain socket or TCP connection as the batch. The companion opens no connection to the worker.

With callbacks enabled, `TryGetThrottler` returns `nullptr` for a missing name only after the worker confirms its absence. If the effective throttler map is empty, the worker uses `ProcessBatch` and the SDK returns `nullptr` locally. Older versions and gRPC also use `ProcessBatch`. Batches that do not access throttlers still work. Both lookup methods throw if the worker lacks callback support or the lookup fails.

`GetThrottlerOrThrow` and `TryGetThrottler` wait for the worker’s reply when callbacks are enabled. Save the handle across batches to avoid repeated lookups. Each operation on the handle sends a separate callback. Only `Throttle(amount)` returns a future immediately. Canceling it leaves other calls in the batch running. Each batch attempt supports up to 256 concurrent callbacks. Throttler names are limited to 4096 bytes.

For `Throttle`, `TryAcquire`, `TryAcquireAvailable`, `Acquire` and `Release`, pass an `amount` from `0` to `UINT32_MAX` (4,294,967,295) inclusive. The SDK rejects values outside this range before sending the callback. It never splits a request. `Throttle` returns a failed future and the other four methods throw an exception.

For positive amounts the worker checks the full request against the current balance from `GetAvailable()`, even if the operation could grant less. It rejects `Release` if adding the amount would exceed `INT64_MAX / 2`. For the other four methods it rejects the call if subtracting the amount would take the balance below `-(INT64_MAX / 2)`. You can still reduce excess credit or repay excess debt. Zero goes directly to the worker’s throttler.

Use the handle only during batch processing. Each call belongs to the current attempt. Each `Throttle` has its own `throttle_timeout` (default `5m`), and all calls share the remaining batch timeout. When the attempt ends, the worker cancels pending waits.

Quota grants are independent of epoch commits. If the reply is lost, the SDK does not retry the balance change automatically. Running the batch again can consume quota again.

## Metrics {#metrics}

The worker collects the companion's metrics together with its own: the combined `/solomon_proxy` endpoint on the worker's monitoring port also reads the companion's `/metrics`. This requires an enabled worker metrics exporter and a companion monitoring port, `companion.monitoring_port`; a Vanilla launch fills it in automatically, see the [port settings](../devops/vanilla/initial-deploy.md#advanced-config). Every companion series carries the `flow_process=companion` tag.

User code reports metrics under the same names as in the worker:

- `IRuntimeInitContext::GetProfiler()` in a process function writes `yt.flow.worker.computation.*` with the `computation_id` tag.
- `TResourceContext::Profiler` of a companion-hosted resource writes `yt.flow.worker.resource.*` with the `resource` tag. One resource instance serves all jobs of the companion process, so its metrics are not split by job.

The `flow_process=companion` tag separates these series from worker series with the same name; a sensor producer can't override it.

The companion also reports its own metrics, `yt.flow.companion.*`. Batch metrics are tagged with `computation_id`:

- `request.count`, `request.size`, `request.duration` and `request.cpu_time`: received batches, their size, wall time and CPU time. `request.message_count`, `request.timer_count` and `request.visit_count`: inputs per batch.
- `request.response.count`: batch outcomes by `status`.
- `job.recreation.count`: batches that carry the job description and create the job in this process again, for example after a companion restart.
- `state.size` and `state.item_count`: states transferred with batches, tagged with `direction`, `state_type` and `state_name`.

`job.count` reports the number of jobs hosted by the process, and `resource.execute.count` counts resource commands by `command` and `status`. Metrics of the worker's connection to the companion are listed in [Worker-side metrics](../concepts/companion.md#worker-metrics).

Companion counters belong to the companion process. After a companion restart they start from zero, as worker counters do after a worker restart; the worker forwards companion series without adding them to its own. If the worker repeats a batch, for example after an RPC timeout, user code can process it again and count it twice.

## Source and tests {#source-and-tests}

- [Companion server SDK]({{source-root}}/yt/yt/flow/library/cpp/companion/server).
- [Registration tests]({{source-root}}/yt/yt/flow/library/cpp/companion/server/unittest/pipeline_ut.cpp) and [startup configuration tests]({{source-root}}/yt/yt/flow/library/cpp/companion/server/unittest/config_ut.cpp).
- [Resource integration test]({{source-root}}/yt/yt/flow/tests/companion/resource/cpp/test_resource.py) and [shared lifecycle scenario]({{source-root}}/yt/yt/flow/tests/companion/resource/common/companion_resource_test_base.py), covering dependency values, dynamic updates and recovery after companion restart.
