# Spec, DynamicSpec, and Config in {{product-name}} Flow

Use a spec to describe the pipeline you want. Any high-level API to Flow generates a pipeline spec.

A pipeline has two specs: `Spec` and `DynamicSpec`:

- `Spec` is a static object that contains the topology of the entire pipeline. You can change this object only if the pipeline is stopped, or with a forced update that restarts the running jobs with the new spec without a drain (see [set-pipeline-spec](../../../flow/tools/cli.md)). The system guarantees that at runtime, every part of the system has the same view of the `Spec`.
- `DynamicSpec` is the dynamic part of the spec. You can change it at any time, and the changes apply asynchronously to all parts of the system. `DynamicSpec` usually stores buffer sizes, timeouts, the number of partitions, and so on.

The node’s `Config` is also an important part. Unlike the spec, you set the config exactly once per release, and you can’t change it dynamically. In the future, some config parameters might move to the specs.

{% note warning %}

All parameters in Flow have optimal default values. Don’t change the settings unless you’re sure what they do and how they can affect the system.

{% endnote %}

You can find the default values by searching for the parameter name in the Flow codebase. They’re mostly grouped in the file [spec.cpp]({{source-root}}/yt/yt/flow/library/cpp/common/spec.cpp).

## Spec

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TPipelineSpec.md) %}

### Computation

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TComputationSpec.md) %}

#### WatermarkStrategy {#watermark-strategy}

Fill this for `SourceComputation`. Other `Computation` types might not support it, or might support it only partially.

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TWatermarkStrategySpec.md) %}

##### EventTimestampAssigner {#event-timestamp-assigner}

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TEventTimestampAssignerSpec.md) %}

##### WatermarkGenerator {#watermark-generator}

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TWatermarkGeneratorSpec.md) %}

Settings for `IdlePartitions`:

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TIdlePartitionsSpec.md) %}

Settings for `UnavailablePartitionGroups`:

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TUnavailablePartitionGroupsSpec.md) %}

##### WatermarkAlignment {#watermark-alignment}

Use this module to align input [streams](../../../flow/concepts/glossary.md#stream-and-computation). It can cause a complete read stop if there are availability issues or problems estimating the `Watermark` for individual [partitions](../../../flow/concepts/glossary.md#partition) or `SourceComputation`.

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TWatermarkAlignmentSpec.md) %}

##### WatermarkPercentile {#watermark-percentile}

Use this module to ignore old data in streams when calculating `EventWatermark`. Each partition maintains a set of unprocessed messages for each outgoing stream. By default, the system calculates `EventWatermark` using the minimum `EventTimestamp` value across all messages (that is, it accounts for `100%` of events).

If an event falls within the `value` percentile, it’s always included in the `EventWatermark` calculation. If an event doesn’t fall within the specified percentile but its `EventTimestamp` differs from those events by no more than `delay`, it’s also included in the `EventWatermark` calculation. So the calculation algorithm is `EventWatermark = max(MinEventTimestamp, PercentileEventTimestamp - delay)`, where `MinEventTimestamp` is the minimum across all events, and `PercentileEventTimestamp` is the `EventTimestamp` value at the corresponding `value` percentile.

Keep in mind that the `inflight` set for a single stream within a partition can contain dozens of messages at a time. That’s why values like `99` or `99.9` can behave almost identically to `100`—meaning they won’t produce the desired effect. Also, even if old events make up less than 1% of the entire stream, they might be unevenly distributed across partitions. That’s why it’s better to use values like `80` or `90`. To avoid negative effects like ignoring recent events, there’s the `delay` parameter: it ensures that only truly old events are excluded from the calculation. If there are no such old events, the system works the same as when `value` is `100`, without losing any information.

This module affects only the `EventWatermark` calculation and doesn’t affect `SystemWatermark`.

{% note warning %}

The settings don’t affect how the system aggregates information from different partitions. The system always uses the minimum value across all partitions.

{% endnote %}

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TWatermarkPercentileSpec.md) %}

##### LateDataPartitions {#late-data-partitions}

Use this module to ignore partitions that contain only old data. It works similarly to `WatermarkPercentile`, but at the level of all partitions, not individual messages inside a partition.

`WatermarkPercentile` lets you ignore old messages **inside a partition**, but if an entire partition contains only old data, it will still slow down the overall `EventWatermark`. The `LateDataPartitions` module solves this by letting you ignore such partitions entirely.

The calculation algorithm is `FinalWatermark = max(MinPartitionWatermark, PercentilePartitionWatermark - Delay)`, where `MinPartitionWatermark` is the minimum watermark across all partitions, and `PercentilePartitionWatermark` is the partition’s watermark at the specified `value` percentile (partitions are sorted by watermark).

If a partition falls within the `value` percentile, it’s always included. If a partition doesn’t fall within the specified percentile but its watermark differs from the percentile value by no more than `delay`, it’s also included. Partitions with a watermark below the threshold (`PercentileWatermark - Delay`) are considered to contain only late data, and their watermark is “hidden” (set to `FinalWatermark`).

For example, with `value=90` and 100 partitions: 90% of the partitions (those with the highest watermarks) are always included, and the remaining 10% (those with the lowest watermarks) are included only if their lag from the 90th percentile doesn’t exceed `delay`.

{% note warning %}

This module runs **after** `IdlePartitions`. Idle partitions are already excluded from the calculation before the `LateDataPartitions` logic applies.

{% endnote %}

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TLateDataPartitionsSpec.md) %}

#### Timer

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TTimerSpec.md) %}

If you don’t specify `streams` and `streams_with_delays`, the timer monitors the streams according to `streams_dependency` with zero extra delay. For `current_time` timers, `streams` and `streams_with_delays` are ignored: such a timer triggers when the current time reaches `TriggerTimestamp`.

#### Source {#source_spec}

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TSourceSpec.md) %}

Built-in [source](../../../flow/concepts/glossary.md#source) implementations are described in the [connector documentation](../../../flow/connectors/about.md).

#### Sink {#sink_spec}

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TSinkSpec.md) %}

Built-in [sink](../../../flow/concepts/glossary.md#sink) implementations are described in the [connector documentation](../../../flow/connectors/about.md).

#### HeavyHitters

This module detects high-frequency keys.

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_THeavyHittersSpec.md) %}

#### InputOrdering

These settings control the order in which the system processes events from input streams. Messages older than `stale_input_boost_age` go first, then [stream priorities](../../../flow/concepts/ordering.md#stream-priorities) are compared, and for equal priorities, events with the earliest timestamps are processed first.

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TInputOrderingSpec.md) %}

### Streams

Register only `output` streams in `streams`. `Source` streams exist only inside their corresponding partitions and aren’t persisted in YT. `Timer` streams have a fixed schema.

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TStreamSpec.md) %}

### Resource

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TResourceSpec.md) %}

## DynamicSpec

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TDynamicPipelineSpec.md) %}

`Stream` and `Resource` currently don’t have or don’t support dynamic parameters.

### Computation

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TDynamicComputationSpec.md) %}

#### Source

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TDynamicSourceSpec.md) %}

#### Sink

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TDynamicSinkSpec.md) %}

### JobManager

This is the config for the module that manages [jobs](../../../flow/concepts/glossary.md#job) on the [controller](../../../flow/concepts/glossary.md#controller).

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TDynamicJobManagerSpec.md) %}

### JobTracker

This is the config for the module that manages jobs on the [worker](../../../flow/concepts/glossary.md#worker).

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TDynamicJobTrackerSpec.md) %}

#### BufferStateManager

This is the config for the module that manages buffer sizes.

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TDynamicBufferStateManagerSpec.md) %}

All dimensional parameters in this config (measured in number of items or bytes) can be parsed from strings like "50K".

### ControllerConnector

This is the config for managing the connection between the worker and the controller.

Don’t change it unless necessary.

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TDynamicControllerConnectorSpec.md) %}

## Parameters {#parameters}

The `parameters` field exists in the `Computation`, `Source`, `Sink`, and `Resource` specs. It contains parameters of the selected built-in implementation, such as a process-function adapter. Check the selected class’s documentation for supported fields, and don’t use this block for user-logic parameters.

Set C++ process-function parameters separately in `processing_function_parameters`. Declare a regular [yson struct](../../../user-guide/storage/data-types.md#yson_struct), register its type with the function, and read it through the runtime context:

```cpp
struct TMyParameters
    : public NYTree::TYsonStruct
{
    i64 Threshold;

    REGISTER_YSON_STRUCT(TMyParameters);

    static void Register(TRegistrar registrar);
};

YT_FLOW_DEFINE_PROCESS_FUNCTION(TMyFunction, TMyParameters);
```

```yson
"processing_function_parameters" = {
    "threshold" = 10;
};
```

Static parameters are available in `Init` through `initContext->GetParameters<TMyParameters>()`; dynamic parameters are available through `context->GetDynamicParameters<TMyParameters>()`. For more details, see [Process functions](../../../flow/cpp/process-functions.md#parameters).

## Config

This is the config for a Flow cluster node.

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TFlowNodeConfig.md) %}

### CPU budget {#cpu-budget}

On large CI machines or local hosts, automatic thread pools can allocate more threads than a Flow process needs. Set `YTFLOW_CPU_LIMIT` in the environment of workers and other Flow nodes that launch a C++ companion. The worker job pool uses its worker’s CPU budget; each C++ companion execution pool uses the budget of its launching node.

For example, set a budget and an explicit conversion factor before starting the processes:

```bash
export YTFLOW_CPU_LIMIT=6000
export YTFLOW_CPU_TO_VCPU_FACTOR=1
```

`YTFLOW_CPU_LIMIT` is a nonnegative integer in milli-vCPU: `1000` is one vCPU. Flow converts the budget to CPU core equivalents using the node's CPU-to-vCPU factor, then rounds up to whole threads, with a minimum of one thread per automatic pool. A zero budget also uses one thread. With a factor of `1`, `6000` allows at most six threads per automatic pool; with a factor of `1.5`, it allows at most four. The budget cannot increase a known CPU allocation or the detected host CPU count.

The optional `YTFLOW_CPU_TO_VCPU_FACTOR` overrides the node's detected conversion factor. Its value must be a positive finite number. An unset or empty factor keeps normal detection; with `YTFLOW_CPU_LIMIT` set, an unknown factor defaults to `1`. Setting the factor alone does not establish a CPU budget when none is known.

An explicit `job_tracker.job_threads` takes precedence over automatic sizing. An unset or empty `YTFLOW_CPU_LIMIT` leaves the normal budget detection in place. These settings do not enforce an operating-system CPU quota.

The Flow test framework defaults the limit to `6000` and keeps automatic factor detection. Both values can be overridden with same-named `--test-param` parameters. Effective nonempty values are forwarded to vanilla jobs; companions receive their launching node’s resolved CPU budget.

The vanilla launcher persists these nonempty values in the ordinary job environment in the operation spec, so reanimate does not require them again.

Raising these parameters does not change the CPU resources allocated to vanilla jobs. When Flow resolves an allocation of one CPU with factor `1`, the job uses one thread in its automatic pools, even with a limit of `6000`.

### Controller

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_NController_TControllerConfig.md) %}

#### PersistedStateManager

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_NController_TPersistedStateManagerConfig.md) %}

#### LeaseManager

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_NController_TLeaseManagerConfig.md) %}

#### ControllerService

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_NController_TControllerServiceConfig.md) %}


Plus a small buffer for the case where some live partitions also won’t receive any writes.

## Runner config {#runner-config}

This is the config for running a pipeline. The format of this config isn’t standardized; you can use whatever config works best for your tasks.

Flow provides a simple version of this config, `NYT::NFlow::TSimpleRunnerConfig`, and a program, `NYT::NFlow::TSimpleRunnerProgram`, to run a pipeline using this config. The Flow test framework relies on this config format to inject the cluster and the pipeline path in the local {{product-name}}, and to apply test default parameters for faster test runs.

### SimpleRunnerConfig

{% include notitle [_](../../../flow/generated_docs/NYT_NFlow_TSimpleRunnerConfig.md) %}

## See also

- [Autoscaler](../../../flow/concepts/autoscaler.md)
- [Computation](../../../flow/concepts/computation.md)
- [Watermarks and Timers](../../../flow/concepts/watermarks.md)
- [Connectors](../../../flow/connectors/about.md)

[*idle_partitions_max_ratio_default_value]: Why 0.4: if {% if audience == "internal" %}`Logbroker`{% else %}the source{% endif %} stops writing to one of the data centers, about a third of the partitions will become `idle`.

[*paramsClasses]: `Computation`, `Source`, `Sink`, `Resource`
