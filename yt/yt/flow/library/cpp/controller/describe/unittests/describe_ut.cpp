#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>
#include <yt/yt/flow/library/cpp/controller/describe/common.h>
#include <yt/yt/flow/library/cpp/controller/describe/data_channels.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_computation.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_computations.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_partition.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_pipeline.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_worker.h>
#include <yt/yt/flow/library/cpp/controller/describe/describe_workers.h>
#include <yt/yt/flow/library/cpp/controller/describe/draw_pipeline_graph.h>
#include <yt/yt/flow/library/cpp/controller/describe/fill_graph_limits.h>
#include <yt/yt/flow/library/cpp/controller/describe/pipeline_description_unroll.h>

#include <yt/yt/flow/library/cpp/controller/job_manager.h>

#include <yt/yt/flow/library/cpp/common/checksum.h>
#include <yt/yt/flow/library/cpp/common/column_evaluator_cache.h>
#include <yt/yt/flow/library/cpp/common/describe_traits.h>
#include <yt/yt/flow/library/cpp/common/flow_core_build_info.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/internal_urls.h>
#include <yt/yt/flow/library/cpp/common/job_directory.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/authenticator.h>

#include <yt/yt/flow/library/cpp/connectors/common/ordered_batching_async_sink_base.h>
#include <yt/yt/flow/library/cpp/connectors/common/sink_controller_base.h>
#include <yt/yt/flow/library/cpp/connectors/common/source_base.h>
#include <yt/yt/flow/library/cpp/connectors/common/source_controller_base.h>

#include <yt/yt/flow/library/cpp/connectors/random/source.h>

#include <yt/yt/flow/library/cpp/computation/simple_external_state_manager.h>
#include <yt/yt/flow/library/cpp/computation/static_table_key_visitor_joiner.h>
#include <yt/yt/flow/library/cpp/computation/transform_computation.h>

#include <yt/yt/flow/library/cpp/misc/debug_build_warning.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/json/json_writer.h>

#include <library/cpp/resource/resource.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/gtest/matchers.h>

#include <util/string/split.h>

#include <util/system/sanitizers.h>
#include <util/system/type_name.h>

namespace NYT::NFlow::NDescribe {
namespace {

using NYT::ToProto;

using namespace NController;
using namespace NLogging;
using namespace NYson;
using namespace NYTree;

using namespace ::testing;
using ::testing::AllOf;
using ::testing::Return;
using ::testing::StrictMock;

////////////////////////////////////////////////////////////////////////////////

class TTestSinkController
    : public TSinkControllerBase
{
public:
    using TSinkControllerBase::TSinkControllerBase;

    std::optional<i64> GetReceiverChannelCount() override
    {
        return std::nullopt;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TTestSink
    : public TOrderedBatchingAsyncSinkBase
{
public:
    using TSinkController = TTestSinkController;

    TTestSink(
        TSinkContextPtr context,
        TDynamicSinkContextPtr dynamicContext,
        std::shared_ptr<std::vector<std::pair<i64, std::vector<i64>>>> storage = {})
        : TOrderedBatchingAsyncSinkBase(std::move(context), std::move(dynamicContext))
        , Storage_(std::move(storage))
    { }

    void DoInit(const std::string& /*producerId*/) override
    { }

    TFuture<void> DoDistribute(const std::vector<NYT::NFlow::TOutputMessageConstPtr>& /*messages*/, i64 /*seqNo*/) override
    {
        return OKFuture;
    }

private:
    std::shared_ptr<std::vector<std::pair<i64, std::vector<i64>>>> Storage_;
};

YT_FLOW_DEFINE_SINK(TTestSink);

////////////////////////////////////////////////////////////////////////////////

struct TTestPathSinkParameters
    : public TTestSink::TParameters
{
    NYPath::TRichYPath Path;

    REGISTER_YSON_STRUCT(TTestPathSinkParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("path", &TThis::Path)
            .AddOption(EYTPathOwnership::SharedWrite)
            .Default();
    }
};

class TTestPathSink
    : public TTestSink
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TTestPathSinkParameters);

    using TTestSink::TTestSink;
};

YT_FLOW_DEFINE_SINK(TTestPathSink);

struct TTestPathSourceParameters
    : public TRandomSource::TParameters
{
    NYPath::TRichYPath Path;

    REGISTER_YSON_STRUCT(TTestPathSourceParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("path", &TThis::Path)
            .AddOption(EYTPathOwnership::ReadOnly)
            .Default();
    }
};

class TTestPathSource
    : public TRandomSource
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TTestPathSourceParameters);

    using TRandomSource::TRandomSource;
};

YT_FLOW_DEFINE_SOURCE(TTestPathSource);

////////////////////////////////////////////////////////////////////////////////

TComputationSpecPtr CreateComputationSpec(bool withSource)
{
    auto spec = New<TComputationSpec>();
    spec->GroupBySchema = New<NTableClient::TTableSchema>(std::vector<NTableClient::TColumnSchema>{
        NTableClient::TColumnSchema("hash", NTableClient::EValueType::Uint64).SetRequired(true)});
    if (withSource) {
        spec->ComputationClassName = "NYT::NFlow::TSwiftPassthroughOrderedSourceComputation";
        spec->SourceStreams["Source"] = New<TSourceSpec>();
        spec->SourceStreams["Source"]->SourceClassName = TypeName<TRandomSource>();
    } else {
        spec->ComputationClassName = "NYT::NFlow::TPassthroughComputation";
        spec->InputStreamIds.insert("input_stream");
        spec->TimerStreams["timer_stream"] = New<TTimerSpec>();
    }
    spec->OutputStreamIds.insert("output_stream");
    return spec;
}

TDynamicComputationSpecPtr CreateDynamicComputationSpec(bool withSource, int partitionCount)
{
    auto spec = New<TDynamicComputationSpec>();
    if (withSource) {
        auto& source = spec->SourceStreams["Source"];
        source = New<TDynamicSourceSpec>();
        source->Parameters->AddChild("partition_count", NYTree::ConvertToNode(partitionCount));
    } else {
        spec->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(partitionCount));
    }
    return spec;
}

////////////////////////////////////////////////////////////////////////////////

//! Fake storage handler. Enough for this test since there's no recovery after restart.
class TStorageHandler : public TPersistedStateStorageHandlerBase<std::string>
{
public:
    using TStorageRow = typename TPersistedStateStorageHandlerBase<std::string>::TStorageRow;

    void Select(TSequenceId, std::vector<TStorageRow>&) override
    { }

    void Execute(std::vector<TStorageRow>&&, const std::vector<TSequenceId>&, bool, const std::vector<TPersistedStateCommitContext*>&) override
    { }
};

////////////////////////////////////////////////////////////////////////////////

class TDescribeTest
    : public ::testing::Test
{
public:
    struct TComputationPrepareSpec
    {
        int PartitionCount = 0;
        bool WithSource = false;
    };

    std::vector<TComputationPrepareSpec> ComputationPrepareSpecs = {
        {.PartitionCount = 3},
        {.PartitionCount = 3},
        {.PartitionCount = 3, .WithSource = true},
    };

    int WorkerCount = 1;

    TIntrusivePtr<TStorageHandler> StorageHandler = New<TStorageHandler>();
    TPersistedStateControlPtr<std::string> PersistedControl;
    TFlowViewPtr FlowView;
    IJobManagerPtr JobManager;
    IJobDirectoryPtr JobDirectory;
    TPipelineSpecPtr Spec;
    TDynamicPipelineSpecPtr DynamicSpec;
    TPipelineDescription Pipeline;

    void Prepare()
    {
        Pipeline = TPipelineDescription();
        Spec = New<TPipelineSpec>();
        DynamicSpec = New<TDynamicPipelineSpec>();

        // Prevent slow balancer iterations.
        DynamicSpec->JobManager->RebalanceActionMinTime = TDuration::Zero();
        DynamicSpec->JobManager->RebalanceSyncPeriod = TDuration::Zero();

        int totalPartitions = 0;
        for (int i = 0; i < std::ssize(ComputationPrepareSpecs); ++i) {
            const auto& prepareSpec = ComputationPrepareSpecs[i];
            auto computationId = TComputationId(Format("Computation_%v", i + 1));
            Spec->Computations[computationId] = CreateComputationSpec(prepareSpec.WithSource);

            Spec->Computations[computationId]->Sinks[TSinkId(Format("Sink_%v", i + 1))] = New<TSinkSpec>();
            Spec->Computations[computationId]->Sinks[TSinkId(Format("Sink_%v", i + 1))]->SinkClassName = TypeName<TTestSink>();

            DynamicSpec->JobManager->AsyncBalancing = false;
            DynamicSpec->Computations[computationId] = CreateDynamicComputationSpec(prepareSpec.WithSource, prepareSpec.PartitionCount);
            totalPartitions += prepareSpec.PartitionCount;
        }

        auto streamSpec = New<TStreamSpec>();
        streamSpec->ClassName = "FakeClassName";
        streamSpec->Schema = ConvertTo<NTableClient::TTableSchemaPtr>(NYson::TYsonString(TStringBuf(R""""(
            [{name="value"; type="string";};]
        )"""")));
        Spec->Streams["output_stream"] = streamSpec;
        Spec->Postprocess();

        FlowView->State->ExecutionSpec->PipelineSpec->TrySetValue(Spec, TestVersionProvider());
        FlowView->State->ExecutionSpec->DynamicPipelineSpec->TrySetValue(DynamicSpec, TestVersionProvider());
        FlowView->State->ExecutionSpec->ExtendedPipelineSpec->TrySetValue(BuildExtendedPipelineSpec(Spec), TestVersionProvider());
        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 0u);
        auto context = New<TJobManagerContext>();
        context->Invoker = GetCurrentInvoker();
        context->MainCycleInvoker = GetCurrentInvoker();
        context->PipelinePath = NYPath::TRichYPath::Parse("<cluster=pipeline_cluster>//pipeline/path");
        context->VersionProvider = TestVersionProvider();
        context->StatusProfiler = CreateSyncStatusProfiler();
        JobManager = CreateJobManager(context, Spec, DynamicSpec, FlowView->State->JobManagerState, /*authenticator*/ nullptr);
        FlowView->CurrentSpec->TrySetValue(Spec, TestVersionProvider());

        FlowView->State->StartMutation();
        JobManager->DoPartitioning(FlowView);
        FlowView->State->CommitMutation();

        for (int i = 0; i < WorkerCount; ++i) {
            auto worker = New<NFlow::TWorker>();
            worker->RpcAddress = Format("worker-%v.net:81", i + 1);
            worker->MonitoringAddress = Format("worker-%v.net:80", i + 1);
            worker->IncarnationId = TIncarnationId(TGuid::Create());
            FlowView->State->Workers[worker->RpcAddress] = worker;
        }

        FlowView->State->StartMutation();
        JobManager->DoPartitioning(FlowView);
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), static_cast<size_t>(totalPartitions));

        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            auto& partitionJobStatus = FlowView->Feedback->PartitionJobStatuses[partitionId];
            partitionJobStatus = New<TPartitionJobStatus>();
            auto& jobStatus = partitionJobStatus->CurrentJobStatus;
            jobStatus = New<TJobStatus>();

            auto performance = ConvertTo<TNodePerformanceMetricsPtr>(
                TYsonString(TStringBuf(R""""(
                    {
                        "cpu_usage_10m" = 3.;
                        "cpu_usage_30s" = 2.;
                        "cpu_usage_current" = 1.;
                        "memory_usage_10m" = 3;
                        "memory_usage_30s" = 2;
                        "memory_usage_current" = 1;
                    }
                )"""")));
            ToProto(jobStatus->mutable_performance_metrics(), *performance);
            if (partition->ComputationId == "Computation_1") {
                jobStatus->mutable_performance_metrics()->set_cpu_usage_10m(30);
                jobStatus->mutable_performance_metrics()->set_memory_usage_10m(20);

                auto metrics = New<TNodeInputMetrics>();
                metrics->Global.MessagesPerSecond = 100;
                metrics->Global.BytesPerSecond = 1000;
                ToProto(jobStatus->mutable_input_metrics(), *metrics);
            }
        }
    }

    void SetUp() override
    {
        Reset();
    }

    void Reset()
    {
        FlowView = New<TFlowView>();
        PersistedControl = New<TPersistedStateControl<std::string>>(StorageHandler);
        FlowView->State->AttachToControl(PersistedControl);
        PersistedControl->Recover();
        JobManager = nullptr;
    }

    //! Runs DescribePipeline with .StatusOnly = true and the given controller FlowCoreVersion.
    TPipelineDescription DescribeStatus(
        std::string controllerFlowCoreVersion = GetBinaryChecksum(),
        std::string deployStageUrl = {})
    {
        return DescribePipeline({
            .FlowView = FlowView,
            .Logger = TLogger("test"),
            .StatusOnly = true,
            .ControllerFlowCoreVersion = std::move(controllerFlowCoreVersion),
            .DeployStageUrl = std::move(deployStageUrl),
        });
    }

    //! Checks that the YSON-serialized messages contain |text|. Cheap-but-good
    //! enough for substring assertions over a small message list.
    static bool MessagesContain(const std::vector<TMessage>& messages, const std::string& text)
    {
        return ConvertToYsonString(messages).ToString().Contains(text);
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_W(TDescribeTest, ValidateSpecs)
{
    Prepare();
    ValidateSpecs(Spec, DynamicSpec, Pipeline.Messages);
    EXPECT_TRUE(Pipeline.Messages.empty())
        << "Messages:" << ConvertToYsonString(Pipeline.Messages).ToString();

    SetNodeByYPath(Spec->Computations["Computation_1"]->Parameters, "/unrecognized_field_1", ConvertTo<INodePtr>(42));
    SetNodeByYPath(DynamicSpec->Computations["Computation_1"]->Parameters, "/unrecognized_field_1", ConvertTo<INodePtr>(42));

    ValidateSpecs(Spec, DynamicSpec, Pipeline.Messages);
    EXPECT_FALSE(Pipeline.Messages.empty());
}

TEST_W(TDescribeTest, GetTopForHighlighting)
{
    EXPECT_THAT(GetTopForHighlighting({{"A", 1}}), ::testing::UnorderedElementsAre());
    EXPECT_THAT(GetTopForHighlighting({{"A", 1}, {"B", 100}}), ::testing::UnorderedElementsAre(TComputationId("B")));
    EXPECT_THAT(GetTopForHighlighting({{"A", 1}, {"B", 1}}), ::testing::UnorderedElementsAre());
    EXPECT_THAT(GetTopForHighlighting({{"A", 100}, {"B", 100}, {"C", 0}, {"D", 0}, {"E", 0}}), ::testing::UnorderedElementsAre(TComputationId("A"), TComputationId("B")));
    EXPECT_THAT(GetTopForHighlighting({{"A", 3}, {"B", 3}, {"C", 1}}), ::testing::UnorderedElementsAre());
}

TEST_W(TDescribeTest, MakeComputationDescriptions)
{
    Prepare();

    Spec->Computations[TComputationId("Computation_1")]->ProcessingFunction = "MyProcessFunction";

    auto makeComputationDescriptions = [&] {
        return MakeComputationDescriptions(FlowView, GetComputationPartitionIntermediateDescriptions(FlowView), {});
    };

    auto makeExpectedMetrics = [] (double cpuUsage10m, i64 memoryUsage10m) {
        auto metrics = ConvertTo<TNodePerformanceMetricsPtr>(
            TYsonString(TStringBuf(R""""(
                {
                    "cpu_usage_10m" = 9.;
                    "cpu_usage_30s" = 6.;
                    "cpu_usage_current" = 3.;
                    "memory_usage_10m" = 9;
                    "memory_usage_30s" = 6;
                    "memory_usage_current" = 3;
                }
            )"""")));
        metrics->CpuUsage10m = cpuUsage10m;
        metrics->MemoryUsage10m = memoryUsage10m;
        return metrics;
    };

    struct TExpectedComputation
    {
        std::string ClassName;
        std::string ProcessFunction;
        TNodePerformanceMetricsPtr Metrics;
        bool Highlighted = false;
    };

    THashMap<TComputationId, TExpectedComputation> expectedComputations;
    expectedComputations[TComputationId("Computation_1")] = TExpectedComputation{
        .ClassName = "NYT::NFlow::TPassthroughComputation",
        .ProcessFunction = "MyProcessFunction",
        .Metrics = makeExpectedMetrics(/*cpuUsage10m*/ 90, /*memoryUsage10m*/ 60),
        .Highlighted = true,
    };
    expectedComputations[TComputationId("Computation_2")] = TExpectedComputation{
        .ClassName = "NYT::NFlow::TPassthroughComputation",
        .Metrics = makeExpectedMetrics(/*cpuUsage10m*/ 9, /*memoryUsage10m*/ 9),
    };
    expectedComputations[TComputationId("Computation_3")] = TExpectedComputation{
        .ClassName = "NYT::NFlow::TSwiftPassthroughOrderedSourceComputation",
        .Metrics = makeExpectedMetrics(/*cpuUsage10m*/ 9, /*memoryUsage10m*/ 9),
    };

    auto computations = makeComputationDescriptions();
    EXPECT_EQ(computations.size(), expectedComputations.size());
    for (const auto& [computationId, expected] : expectedComputations) {
        const auto& computationDescription = GetOrCrash(computations, computationId);

        EXPECT_EQ(computationDescription.PartitionsStats.Count, 3);
        EXPECT_EQ(computationDescription.Status, ELogLevel::Info);
        EXPECT_EQ(computationDescription.ClassName, expected.ClassName);
        EXPECT_EQ(computationDescription.ProcessFunction, expected.ProcessFunction);

        EXPECT_TRUE(*computationDescription.Metrics == *expected.Metrics);
        EXPECT_DOUBLE_EQ(computationDescription.CpuUsage, *expected.Metrics->CpuUsage10m);
        EXPECT_DOUBLE_EQ(computationDescription.MemoryUsage, expected.Metrics->MemoryUsage10m.value_or(0));

        EXPECT_EQ(computationDescription.HighlightCpuUsage, expected.Highlighted);
        EXPECT_EQ(computationDescription.HighlightMemoryUsage, expected.Highlighted);
    }

    {
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            ToProto(&(*FlowView->Feedback->PartitionJobStatuses[partitionId]->CurrentJobStatus->mutable_retryable_errors())["test"], TError("error"));
        }

        computations = makeComputationDescriptions();
        EXPECT_EQ(computations["Computation_1"].Status, ELogLevel::Warning) << ConvertToYsonString(computations["Computation_1"], EYsonFormat::Text).ToString();

        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            FlowView->Feedback->PartitionJobStatuses[partitionId]->CurrentJobStatus->clear_retryable_errors();
        }

        computations = makeComputationDescriptions();
        EXPECT_EQ(computations["Computation_1"].Status, ELogLevel::Info);
    }

    {
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            auto partitionState = FlowView->EphemeralState->GetPartitionState(partitionId);
            partitionState->PreviousJobFailInstant = TInstant::Seconds(FlowView->State->CurrentTimestamp.Underlying());
            partitionState->PreviousJobFailError = TError("error");
        }

        computations = makeComputationDescriptions();
        EXPECT_EQ(computations["Computation_1"].Status, ELogLevel::Warning) << ConvertToYsonString(computations["Computation_1"], EYsonFormat::Text).ToString();

        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            FlowView->EphemeralState->GetPartitionState(partitionId)->PreviousJobFailError = TError();
        }

        computations = makeComputationDescriptions();
        EXPECT_EQ(computations["Computation_1"].Status, ELogLevel::Info);
    }
}

////////////////////////////////////////////////////////////////////////////////

//! Strips the job of one partition of |computationId| and returns its id.
std::optional<TPartitionId> StripJobOfSomePartition(const TFlowViewPtr& flowView, const TComputationId& computationId)
{
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    for (const auto& [partitionId, partition] : layout->Partitions) {
        if (partition->ComputationId != computationId || !partition->CurrentJobId.has_value()) {
            continue;
        }
        // The binding refers into the record set; copy before the mutation
        // below invalidates references (the CoW tree contract).
        auto strippedPartitionId = partitionId;
        auto jobId = *partition->CurrentJobId;
        flowView->State->StartMutation();
        layout->RemoveJob(jobId, EJobFinishReason::Rebalanced);
        flowView->State->CommitMutation();
        return strippedPartitionId;
    }
    return std::nullopt;
}

i64 CountOfJobState(const THashMap<EPartitionJobState, i64>& countByJobState, EPartitionJobState jobState)
{
    auto it = countByJobState.find(jobState);
    return it == countByJobState.end() ? 0 : it->second;
}

TEST_W(TDescribeTest, PartitionsStatsCountByJobState)
{
    Prepare();
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        FlowView->Feedback->PartitionJobStatuses[partitionId]->CurrentJobStatus->set_inited_time(TInstant::Now().MicroSeconds());
    }

    auto statsOf = [&] (const TComputationId& computationId) {
        auto computations = MakeComputationDescriptions(FlowView, GetComputationPartitionIntermediateDescriptions(FlowView), {});
        return GetOrCrash(computations, computationId).PartitionsStats;
    };

    {
        auto stats = statsOf(TComputationId("Computation_1"));
        EXPECT_EQ(stats.Count, 3);
        EXPECT_EQ(CountOfJobState(stats.CountByJobState, EPartitionJobState::Working), 3);
    }

    ASSERT_TRUE(StripJobOfSomePartition(FlowView, TComputationId("Computation_1")).has_value());

    {
        auto stats = statsOf(TComputationId("Computation_1"));
        auto executingIt = stats.CountByState.find(EPartitionDescribeState::Executing);
        ASSERT_NE(executingIt, stats.CountByState.end());
        EXPECT_EQ(executingIt->second, 3)
            << "Partition state alone still reports every partition as executing, which is why job state is needed";
        EXPECT_EQ(CountOfJobState(stats.CountByJobState, EPartitionJobState::Working), 2);
        EXPECT_EQ(CountOfJobState(stats.CountByJobState, EPartitionJobState::Unknown), 1);
    }
}

TEST_W(TDescribeTest, WarnsOnPartitionStuckWithoutJob)
{
    Prepare();

    auto strandedPartitionId = StripJobOfSomePartition(FlowView, TComputationId("Computation_1"));
    ASSERT_TRUE(strandedPartitionId.has_value());

    auto describe = [&] {
        auto computations = MakeComputationDescriptions(FlowView, GetComputationPartitionIntermediateDescriptions(FlowView), {});
        return GetOrCrash(computations, TComputationId("Computation_1"));
    };

    for (auto pipelineState : {EPipelineState::Working, EPipelineState::Draining}) {
        FlowView->State->StartMutation();
        FlowView->State->ExecutionSpec->PipelineState->TrySetValue(pipelineState, TestVersionProvider());
        FlowView->State->CommitMutation();

        // A partition that has just lost its job is mid-rebalance, not stuck.
        FlowView->Feedback->UpdateTime = TInstant::Now();
        FlowView->Feedback->PartitionJobStatuses[*strandedPartitionId]->CurrentJobStatusUpdateTime = FlowView->Feedback->UpdateTime;
        EXPECT_EQ(describe().Status, ELogLevel::Info);

        // Minutes later it is, and the computation must stop reporting itself as healthy.
        FlowView->Feedback->PartitionJobStatuses[*strandedPartitionId]->CurrentJobStatusUpdateTime =
            FlowView->Feedback->UpdateTime - TDuration::Minutes(5);
        auto description = describe();
        EXPECT_EQ(description.Status, ELogLevel::Warning)
            << ConvertToYsonString(description, EYsonFormat::Text).ToString();
        EXPECT_TRUE(MessagesContain(description.Messages, "have had no job"))
            << ConvertToYsonString(description.Messages, EYsonFormat::Text).ToString();
    }
}

TEST_W(TDescribeTest, DoesNotWarnOnPartitionsWithoutJobsWhenPipelineIsInactive)
{
    Prepare();

    auto strandedPartitionId = StripJobOfSomePartition(FlowView, TComputationId("Computation_1"));
    ASSERT_TRUE(strandedPartitionId.has_value());

    FlowView->Feedback->UpdateTime = TInstant::Now();
    FlowView->Feedback->PartitionJobStatuses[*strandedPartitionId]->CurrentJobStatusUpdateTime = TInstant::Zero();

    for (auto pipelineState : {EPipelineState::Paused, EPipelineState::Stopped}) {
        FlowView->State->StartMutation();
        FlowView->State->ExecutionSpec->PipelineState->TrySetValue(pipelineState, TestVersionProvider());
        FlowView->State->CommitMutation();

        auto computations = MakeComputationDescriptions(FlowView, GetComputationPartitionIntermediateDescriptions(FlowView), {});
        const auto& description = GetOrCrash(computations, TComputationId("Computation_1"));
        EXPECT_EQ(description.Status, ELogLevel::Info)
            << ConvertToYsonString(description, EYsonFormat::Text).ToString();
        EXPECT_FALSE(MessagesContain(description.Messages, "have had no job"))
            << ConvertToYsonString(description.Messages, EYsonFormat::Text).ToString();
    }
}

TEST_W(TDescribeTest, RegisterStreams)
{
    Prepare();
    for (const auto& [computationId, computationSpec] : Spec->Computations)
    {
        auto computationDescription = TPipelineComputationDescription();
        RegisterStreams(Spec, computationId, Pipeline, computationDescription, TDescribeTraitsContext{});
    }
    EXPECT_TRUE(Pipeline.Sources.find("Computation_3/Source") != Pipeline.Sources.end());
    EXPECT_TRUE(Pipeline.Streams.find("input_stream") != Pipeline.Streams.end());
    for (const auto& [computationId, computationSpec] : Spec->Computations) {
        if (computationSpec->TimerStreams.empty()) {
            continue;
        }
        EXPECT_TRUE(Pipeline.Streams.find(TStreamId(Format("%v/timer_stream", computationId))) != Pipeline.Streams.end());
    }
    ASSERT_TRUE(Pipeline.Streams.find("output_stream") != Pipeline.Streams.end());
    ASSERT_GE(Pipeline.Streams.at("output_stream").Messages.size(), 1u);
}

TEST_W(TDescribeTest, RegisterStreamsListsAllSinkInputs)
{
    Prepare();
    auto& computation = Spec->Computations["Computation_1"];
    computation->OutputStreamIds.insert("second_stream");
    // A sink with two inputs and a second sink that reads one of them.
    computation->Sinks["Sink_1"]->InputStreamIds = {"second_stream", "output_stream"};
    auto& extraSink = computation->Sinks["Sink_extra"] = New<TSinkSpec>();
    extraSink->SinkClassName = TypeName<TTestSink>();
    extraSink->InputStreamIds = {"output_stream"};

    for (const auto& [computationId, computationSpec] : Spec->Computations) {
        auto computationDescription = TPipelineComputationDescription();
        RegisterStreams(Spec, computationId, Pipeline, computationDescription, TDescribeTraitsContext{});
    }

    auto outputStream = MakeStreamGraphId(TStreamId("output_stream"));
    auto secondStream = MakeStreamGraphId(TStreamId("second_stream"));
    const auto& sink = Pipeline.Sinks.at(TSinkId("Computation_1/Sink_1"));
    EXPECT_EQ(sink.StreamGraphEntityIds, (std::vector{outputStream, secondStream}));
    EXPECT_TRUE(sink.StreamGraphEntityId == outputStream || sink.StreamGraphEntityId == secondStream);
    const auto& extra = Pipeline.Sinks.at(TSinkId("Computation_1/Sink_extra"));
    EXPECT_EQ(extra.StreamGraphEntityIds, (std::vector{outputStream}));
    EXPECT_EQ(extra.StreamGraphEntityId, outputStream);

    auto node = ConvertToNode(sink)->AsMap();
    EXPECT_EQ(node->GetChildOrThrow("stream_ids")->AsList()->GetChildCount(), 2);
}

TEST_W(TDescribeTest, FillTopHeavyHittersMessages)
{
    Prepare();
    auto converterCache = CreatePayloadConverterCache(CreateFastColumnEvaluatorCache());
    auto jobDirectory = CreateJobDirectory(converterCache, TLogger("test"));
    jobDirectory->Reconfigure(FlowView->State->ExecutionSpec->Layout, Spec);

    for (auto& [computationId, computationSpec] : Spec->Computations) {
        if (computationId == "Computation_3") {
            continue;
        }
        std::vector<std::tuple<double, TKey, TPartitionId>> topHeavyHitters;

        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (partition->ComputationId != computationId) {
                continue;
            }
            FlowView->Feedback->PartitionJobStatuses[partitionId] = New<TPartitionJobStatus>();
            FlowView->Feedback->PartitionJobStatuses[partitionId]->CurrentJobStatus = New<TJobStatus>();
        }

        for (int i = 0; i < 1000; ++i) {
            double ratio = RandomNumber<double>();
            TKey key = MakeKey(RandomNumber<ui32>());
            auto route = jobDirectory->FindRouteByKey(computationId, key);
            if (!route) {
                continue;
            }
            auto partitionId = route->PartitionId;
            topHeavyHitters.emplace_back(ratio, key, partitionId);

            auto* metrics = FlowView->Feedback->PartitionJobStatuses[partitionId]->CurrentJobStatus->mutable_input_metrics()->mutable_global();
            auto* entry = metrics->add_heavy_hitters();
            entry->set_frequency(ratio);
            ToProto(entry->mutable_key(), key.Underlying());
            metrics->set_messages_per_second(1000);
        }

        if (topHeavyHitters.empty()) {
            continue;
        }
        int topSize = computationSpec->HeavyHitters.Limit;
        std::partial_sort(topHeavyHitters.begin(), topHeavyHitters.begin() + std::min(topSize, static_cast<int>(topHeavyHitters.size())), topHeavyHitters.end(), std::greater{});
        if (static_cast<int>(topHeavyHitters.size()) > topSize) {
            topHeavyHitters.resize(topSize);
        }
        std::vector<std::string> topHeavyHittersStrings;
        for (auto& tuple : topHeavyHitters) {
            topHeavyHittersStrings.emplace_back(Format("Key=%v, Ratio=%v, PartitionId=%v", std::get<1>(tuple), std::get<0>(tuple), std::get<2>(tuple)));
        }
        TYsonString messageYson = ConvertToYsonString(topHeavyHittersStrings, NYson::EYsonFormat::Text);
        FillTopHeavyHittersMessages(FlowView, GetComputationPartitionIntermediateDescriptions(FlowView), computationId, Pipeline.Computations[computationId]);
        ASSERT_TRUE(Pipeline.Computations[computationId].Messages.size() > 0u);
        EXPECT_TRUE(messageYson == *Pipeline.Computations[computationId].Messages.back().Yson);
    }
}

TEST_W(TDescribeTest, FillStreamTraverseData)
{
    Prepare();
    for (auto& [computationId, computationSpec] : Spec->Computations) {
        FlowView->State->TraverseData->Computations[computationId] = ConvertTo<TNodeTraverseDataPtr>(
            TYsonString(TStringBuf(R""""(
                {
                    "streams" = {
                        "input_stream" = {
                            "inflight_metrics" = {
                                "processed_bytes_per_sec" = 100.;
                                "byte_size" = 100;
                                "count" = 10;
                            }
                        };
                        "output_stream" = {
                            "inflight_metrics" = {
                                "processed_bytes_per_sec" = 200.;
                                "byte_size" = 200;
                                "count" = 20;
                            }
                        }
                    }
                }
            )"""")));
    }
    FillStreamTraverseData(FlowView, Spec, Pipeline);
    EXPECT_TRUE(Pipeline.Streams.find("input_stream") == Pipeline.Streams.end());
    EXPECT_TRUE(Pipeline.Streams.find("Computation_3/input_stream") != Pipeline.Streams.end());
    EXPECT_TRUE(Pipeline.Streams.find("output_stream") != Pipeline.Streams.end());
    EXPECT_TRUE(Pipeline.Streams["output_stream"].BytesPerSecond == 200);
    EXPECT_TRUE(Pipeline.Streams["output_stream"].InflightBytes == 200);
    EXPECT_TRUE(Pipeline.Streams["output_stream"].InflightRows == 20);

    // A stream known only from the traverse data gets its global name, and the graphs label it.
    EXPECT_EQ(Pipeline.Streams["Computation_3/input_stream"].GlobalName, TStreamId("Computation_3/input_stream"));

    for (const auto& diagram : {BuildMermaidComputationsGraph(Pipeline), BuildMermaidUnrolledGraph(Pipeline)}) {
        EXPECT_THAT(diagram, HasSubstr("s_stm_2dComputation__3_2finput__stream([\"Computation_3/input_stream\"])")) << diagram;
        EXPECT_THAT(diagram, Not(HasSubstr("([\"\"])"))) << diagram;
    }
}

TEST_W(TDescribeTest, FillComputationPerformanceMetrics)
{
    TExtendedComputationDescription description;
    auto& partitions = description.Partitions;
    for (int i = 1; i <= 3; ++i) {
        auto& partition = partitions.emplace_back();
        partition.PartitionId = TPartitionId(TGuid::Create());
        partition.CpuUsage = i;
        partition.MemoryUsage = 1000 * (4 - i);
        partition.BytesPerSecond = i * 100;
        partition.MessagesPerSecond = i * 10;
    }
    FillComputationPerformanceMetrics(description);
    const auto& performanceMetrics = description.PerformanceMetrics;

    EXPECT_EQ(performanceMetrics.Min.CpuUsage, 1);
    EXPECT_EQ(performanceMetrics.Min.CpuUsageExamplePartition, partitions[0].PartitionId);
    EXPECT_EQ(performanceMetrics.Average.CpuUsage, 2);
    EXPECT_EQ(performanceMetrics.Average.CpuUsageExamplePartition, partitions[1].PartitionId);
    EXPECT_EQ(performanceMetrics.Max.CpuUsage, 3);
    EXPECT_EQ(performanceMetrics.Max.CpuUsageExamplePartition, partitions[2].PartitionId);
    EXPECT_EQ(performanceMetrics.Total.CpuUsage, 6);

    EXPECT_EQ(performanceMetrics.Average.MemoryUsage, 2000);
    EXPECT_EQ(performanceMetrics.Average.MemoryUsageExamplePartition, partitions[1].PartitionId);

    EXPECT_EQ(performanceMetrics.Min.MessagesPerSecond, 10);
    EXPECT_EQ(performanceMetrics.Min.MessagesPerSecondExamplePartition, partitions[0].PartitionId);

    EXPECT_EQ(performanceMetrics.Min.BytesPerSecond, 100);
    EXPECT_EQ(performanceMetrics.Min.BytesPerSecondExamplePartition, partitions[0].PartitionId);
}

TEST_W(TDescribeTest, FillComputationPartitionErrorMetrics)
{
    auto now = TInstant::Now();
    TExtendedComputationDescription description;
    auto& partitions = description.Partitions;
    for (int i = 1; i <= 3; ++i) {
        auto& partition = partitions.emplace_back();
        partition.PartitionId = TPartitionId(TGuid::Create());
        partition.LastRetryableErrorInstant = now - (TDuration::Minutes(1) - TDuration::Seconds(1)) * i;
        partition.PreviousJobFailInstant = now - (TDuration::Minutes(5) - TDuration::Seconds(1)) * i;
        partition.PreviousRebalancingInstant = now - (TDuration::Minutes(30) - TDuration::Seconds(1)) * i;
    }
    FillComputationPartitionErrorMetrics(description, now);
    const auto& byTime1m = description.PartitionWithErrorByTimeAndType.at("1m");

    EXPECT_EQ(byTime1m.HasRetryableError.Count, 1);
    EXPECT_EQ(byTime1m.HasRetryableError.ExamplePartition, partitions[0].PartitionId);

    EXPECT_EQ(byTime1m.RestartBecauseFail.Count, 0);
    EXPECT_FALSE(byTime1m.RestartBecauseFail.ExamplePartition);

    EXPECT_EQ(byTime1m.RestartBecauseRebalancing.Count, 0);
    EXPECT_FALSE(byTime1m.RestartBecauseRebalancing.ExamplePartition);

    EXPECT_EQ(byTime1m.TotalWithProblems.Count, 1);
    EXPECT_EQ(byTime1m.TotalWithProblems.ExamplePartition, partitions[0].PartitionId);

    const auto& byTime5m = description.PartitionWithErrorByTimeAndType.at("5m");

    EXPECT_EQ(byTime5m.HasRetryableError.Count, 3);

    EXPECT_EQ(byTime5m.RestartBecauseFail.Count, 1);
    EXPECT_EQ(byTime5m.RestartBecauseFail.ExamplePartition, partitions[0].PartitionId);

    EXPECT_EQ(byTime5m.RestartBecauseRebalancing.Count, 0);

    EXPECT_EQ(byTime5m.TotalWithProblems.Count, 3);

    const auto& byTime30m = description.PartitionWithErrorByTimeAndType.at("30m");

    EXPECT_EQ(byTime30m.HasRetryableError.Count, 3);

    EXPECT_EQ(byTime30m.RestartBecauseFail.Count, 3);

    EXPECT_EQ(byTime30m.RestartBecauseRebalancing.Count, 1);
    EXPECT_EQ(byTime30m.RestartBecauseRebalancing.ExamplePartition, partitions[0].PartitionId);

    EXPECT_EQ(byTime30m.TotalWithProblems.Count, 3);
}

TEST_W(TDescribeTest, DescribePipeline)
{
    Prepare();
    auto statusDescription = DescribePipeline({.FlowView = FlowView, .Logger = TLogger("test"), .StatusOnly = true});
    ui64 messagesSize = statusDescription.Messages.size();
    EXPECT_GE(messagesSize, 1u);
    EXPECT_FALSE(statusDescription.Partial);

    // Helper function to check if any message contains the expected text.
    auto containsText = [] (const std::vector<TMessage>& messages, const TString& text) {
        // Serialize the entire messages vector to YSON and search in it.
        auto messagesStr = ConvertToYsonString(messages).ToString();
        return messagesStr.contains(text);
    };

    // Add authenticator.
    auto mockAuthenticator = New<StrictMock<TMockPipelineAuthenticator>>();
    auto authentication = New<TPipelineAuthenticationDescription>();
    authentication->Method = EPipelineAuthenticationMethod::OAuth;
    authentication->SubjectType = EPipelineAuthenticationSubjectType::User;
    authentication->Subject = "fake-user";
    authentication->DisplayName = "FakeAuthDescription description 1";
    EXPECT_CALL(*mockAuthenticator, GetPipelineAuthenticationDescription())
        .WillRepeatedly(Return(authentication));
    statusDescription = DescribePipeline({.FlowView = FlowView, .Logger = TLogger("test"), .Authenticator = mockAuthenticator, .StatusOnly = true});
    EXPECT_EQ(
        ConvertToYsonString(statusDescription.Authentication).ToString(),
        ConvertToYsonString(authentication).ToString());
    EXPECT_EQ(statusDescription.WorkerCount, WorkerCount);
    ASSERT_TRUE(statusDescription.CurrentResourceUsage);
    EXPECT_DOUBLE_EQ(statusDescription.CurrentResourceUsage->CpuUsageCores, 9.0);
    EXPECT_EQ(statusDescription.CurrentResourceUsage->MemoryUsage, 9);
    EXPECT_TRUE(containsText(statusDescription.Messages, "FakeAuthDescription"))
        << "Messages:" << ConvertToYsonString(statusDescription.Messages).ToString();
    messagesSize = statusDescription.Messages.size();

    // Add unknown field to parameters.
    DynamicSpec->Computations["Computation_1"]->Parameters->AddChild("not_existing_field_42", GetEphemeralNodeFactory()->CreateMap());
    statusDescription = DescribePipeline({.FlowView = FlowView, .Logger = TLogger("test"), .Authenticator = mockAuthenticator, .StatusOnly = true});
    EXPECT_TRUE(containsText(statusDescription.Messages, "not_existing_field_42"))
        << "Messages:" << ConvertToYsonString(statusDescription.Messages).ToString();

    auto description = DescribePipeline({.FlowView = FlowView, .Logger = TLogger("test"), .Authenticator = mockAuthenticator});
    EXPECT_EQ(description.Status, statusDescription.Status);
    EXPECT_EQ(description.Messages.size(), statusDescription.Messages.size());
    EXPECT_EQ(description.Computations.size(), 3u);
}

// After a recovered pipeline gets a replaced spec, its traverse data may still have computations that the spec lacks.
TEST_W(TDescribeTest, DescribeToleratesComputationMissingFromSpec)
{
    Prepare();

    auto traverseData = ConvertTo<TNodeTraverseDataPtr>(TYsonStringBuf(TStringBuf(R""""({
            "streams" = {
                "output_stream" = {
                    "state" = "Active";
                    "inflight_metrics" = {
                        "count" = 10;
                        "byte_size" = 100;
                        "processed_bytes_per_sec" = 200.;
                    }
                };
            }
        })"""")));
    for (const auto& computationId : {TComputationId("Computation_1"), TComputationId("Computation_removed")}) {
        FlowView->State->TraverseData->Computations[computationId] = CloneYsonStruct(traverseData);
    }

    for (bool statusOnly : {false, true}) {
        SCOPED_TRACE(Format("StatusOnly: %v", statusOnly));
        auto description = DescribePipeline({.FlowView = FlowView, .Logger = TLogger("test"), .StatusOnly = statusOnly});
        // Computations present in the spec are still described from their traverse data.
        EXPECT_TRUE(MessagesContain(description.Messages, "TotalStreams: 1"));
        if (!statusOnly) {
            EXPECT_EQ(description.Computations.size(), Spec->Computations.size());
            EXPECT_FALSE(description.Computations.contains(TComputationId("Computation_removed")));
            EXPECT_EQ(description.Streams.at(TStreamId("output_stream")).InflightRows, 10);
        }
    }
}

TEST_W(TDescribeTest, DescribePipelineExposesDataChannelEdges)
{
    Prepare();
    FlowView->EphemeralState->PipelinePath = NYPath::TRichYPath::Parse("<cluster=pipeline_cluster>//pipeline/path");

    auto& writer = Spec->Computations["Computation_1"];
    writer->OutputStreamIds.insert("second_stream");
    auto& sink = writer->Sinks["Sink_1"];
    sink->InputStreamIds = {"output_stream", "second_stream"};
    sink->SinkClassName = TypeName<TTestPathSink>();
    auto setSinkPath = [&] (TStringBuf path) {
        sink->Parameters = ConvertToNode(TYsonString(Format("{path=%Qv}", path)))->AsMap();
    };

    // A sink without input streams has no graph entity and gets no edges.
    auto& streamlessSink = Spec->Computations["Computation_2"]->Sinks["Sink_2"];
    streamlessSink->SinkClassName = TypeName<TTestPathSink>();
    streamlessSink->Parameters = ConvertToNode(TYsonString(TStringBuf("{path=\"//q\"}")))->AsMap();

    // A sink-only channel produces no edge.
    auto& sinkOnly = Spec->Computations["Computation_3"]->Sinks["Sink_3"];
    sinkOnly->InputStreamIds = {"output_stream"};
    sinkOnly->SinkClassName = TypeName<TTestPathSink>();
    sinkOnly->Parameters = ConvertToNode(TYsonString(TStringBuf("{path=\"//only_written\"}")))->AsMap();

    auto& source = Spec->Computations["Computation_3"]->SourceStreams["Source"];
    source->SourceClassName = TypeName<TTestPathSource>();
    auto setSourcePath = [&] (TStringBuf path) {
        source->Parameters = ConvertToNode(TYsonString(Format("{path=%Qv}", path)))->AsMap();
    };
    auto sourceStreamId = MakeGlobalStreamId("Computation_3", "Source", Spec->Computations["Computation_3"]);

    auto describe = [&] {
        return DescribePipeline({.FlowView = FlowView, .Logger = TLogger("test")});
    };

    setSinkPath("//q");
    setSourcePath("<cluster=pipeline_cluster>//q");
    {
        auto description = describe();
        ASSERT_EQ(description.Edges.size(), 1u);
        const auto& edge = description.Edges[0];
        EXPECT_EQ(edge.From.Underlying(), "snk-Computation_1/Sink_1");
        EXPECT_EQ(edge.To, MakeSourceGraphId(sourceStreamId));
        EXPECT_EQ(edge.Kind, EGraphEdgeKind::DataChannel);
        EXPECT_EQ(edge.Label, "yt:pipeline_cluster://q");

        auto node = ConvertToNode(edge)->AsMap();
        EXPECT_EQ(node->GetChildValueOrThrow<std::string>("kind"), "data_channel");
        EXPECT_EQ(node->GetChildValueOrThrow<std::string>("from"), "snk-Computation_1/Sink_1");

        // The sink node reads both of its input streams; the edge goes from the sink node to the source node.
        for (const auto& diagram : {BuildMermaidComputationsGraph(description), BuildMermaidUnrolledGraph(description)}) {
            EXPECT_THAT(diagram, HasSubstr("s_stm_2doutput__stream --> e_snk_2dComputation__1_2fSink__1")) << diagram;
            EXPECT_THAT(diagram, HasSubstr("s_stm_2dsecond__stream --> e_snk_2dComputation__1_2fSink__1")) << diagram;
            EXPECT_THAT(diagram, HasSubstr("e_snk_2dComputation__1_2fSink__1 -.->|yt:pipeline_cluster://q| e_src_2d")) << diagram;
        }

        auto unrolled = UnrollPipelineDescription(description);
        ASSERT_EQ(unrolled.Edges.size(), 1u);
        EXPECT_EQ(unrolled.Edges[0].Label, edge.Label);

        auto status = DescribeStatus();
        EXPECT_TRUE(status.Edges.empty());
        EXPECT_EQ(status.Messages.size(), description.Messages.size());
    }

    setSinkPath("<clusters=[a;b]>//q");
    setSourcePath("<cluster=b>//q");
    {
        auto description = describe();
        ASSERT_EQ(description.Edges.size(), 1u);
        EXPECT_EQ(description.Edges[0].Label, "yt:b://q");
    }

    // A path with both attributes is on the union of their clusters.
    setSinkPath("<cluster=a;clusters=[c;b]>//q");
    {
        auto description = describe();
        ASSERT_EQ(description.Edges.size(), 1u);
        EXPECT_EQ(description.Edges[0].Label, "yt:b://q");
    }

    setSinkPath("<cluster=a;clusters=[a;c]>//q");
    EXPECT_TRUE(describe().Edges.empty());

    // An unknown source class yields no channels and no extra messages.
    source->SourceClassName = "NYT::NFlow::TUnknownSource";
    setSinkPath("<cluster=b>//q");
    {
        auto description = describe();
        EXPECT_TRUE(description.Edges.empty());
        EXPECT_EQ(DescribeStatus().Messages.size(), description.Messages.size());
    }
}

using TDataChannelEdgeList = std::vector<std::tuple<std::string, std::string, std::string>>;

TDataChannelEdgeList GetDataChannelEdges(const TPipelineDescription& pipeline)
{
    TDataChannelEdgeList edges;
    for (const auto& edge : pipeline.Edges) {
        EXPECT_EQ(edge.Kind, EGraphEdgeKind::DataChannel);
        edges.emplace_back(edge.From.Underlying(), edge.To.Underlying(), edge.Label);
    }

    return edges;
}

TEST_W(TDescribeTest, DescribePipelineExposesKeyVisitorStreams)
{
    Prepare();
    FlowView->EphemeralState->PipelinePath = NYPath::TRichYPath::Parse("<cluster=pipeline_cluster>//pipeline/path");

    auto parameters = [] (TStringBuf yson) {
        return ConvertToNode(TYsonString(yson))->AsMap();
    };

    auto keyVisitorStream = [] (TStringBuf yson) {
        return ConvertTo<TKeyVisitorStreamSpecPtr>(TYsonString(yson));
    };

    // Visits its own state manager and, in the scan-all mode, all of its own states.
    auto& owner = Spec->Computations["Computation_1"];
    auto& stateManager = owner->ExternalStateManagers["/state"] = New<TExternalStateManagerSpec>();
    stateManager->ExternalStateManagerClassName = TypeName<TSimpleExternalStateManager>();
    stateManager->Parameters = parameters("{path=\"//states/one\"}");
    owner->KeyVisitorStreams["own_visit"] = keyVisitorStream("{bucket_count=8; external_names=[\"/state\"]}");
    owner->KeyVisitorStreams["scan"] = keyVisitorStream("{bucket_count=8}");
    owner->KeyVisitorStreams["internal_visit"] = keyVisitorStream("{bucket_count=8; names=[\"/internal\"]}");

    // Visits joiners: one reads the state table of Computation_1, one reads what a sink writes, one is unknown.
    // A lookup joiner of the same table is not visitor-driven, so the key-visitor stream does not sweep it.
    auto& visitor = Spec->Computations["Computation_2"];
    auto addJoiner = [&] (const TStateName& name, const std::string& className, TStringBuf path) {
        auto& joiner = visitor->ExternalStateJoiners[name] = New<TExternalStateJoinerSpec>();
        joiner->ExternalStateJoinerClassName = className;
        joiner->Parameters = parameters(Format("{path=%Qv}", path));
    };

    addJoiner("/other", TypeName<TStaticTableKeyVisitorJoiner>(), "<cluster=pipeline_cluster>//states/one");
    addJoiner("/lookup", TypeName<TSimpleExternalStateJoiner>(), "<cluster=pipeline_cluster>//states/one");
    addJoiner("/sunk", TypeName<TStaticTableKeyVisitorJoiner>(), "//sunk");
    addJoiner("/unknown", "NYT::NFlow::TNoSuchJoiner", "//states/one");
    visitor->KeyVisitorStreams["joiner_visit"] = keyVisitorStream("{bucket_count=8; external_names=[\"/other\"]}");
    visitor->KeyVisitorStreams["sink_visit"] = keyVisitorStream("{bucket_count=8; names=[]; weak_external_names=[\"/sunk\"]}");
    visitor->KeyVisitorStreams["lookup_visit"] = keyVisitorStream("{bucket_count=8; names=[]; external_names=[\"/lookup\"]}");
    visitor->KeyVisitorStreams["unknown_visit"] = keyVisitorStream("{bucket_count=8; external_names=[\"/unknown\"]}");

    auto& sink = Spec->Computations["Computation_3"]->Sinks["Sink_3"];
    sink->InputStreamIds = {"output_stream"};
    sink->SinkClassName = TypeName<TTestPathSink>();
    sink->Parameters = parameters("{path=\"//sunk\"}");

    // A source reading a state manager's table is fed by the state manager's computation.
    auto& source = Spec->Computations["Computation_3"]->SourceStreams["Source"];
    source->SourceClassName = TypeName<TTestPathSource>();
    source->Parameters = parameters("{path=\"//states/one\"}");

    auto description = DescribePipeline({.FlowView = FlowView, .Logger = TLogger("test")});

    auto ownVisit = MakeStreamGraphId(TStreamId("Computation_1/own_visit"));
    auto scan = MakeStreamGraphId(TStreamId("Computation_1/scan"));
    const auto& ownerDescription = GetOrCrash(description.Computations, TComputationId("Computation_1"));
    auto internalVisit = MakeStreamGraphId(TStreamId("Computation_1/internal_visit"));
    EXPECT_EQ(ownerDescription.KeyVisitorStreams, (THashSet<TGraphEntityId>{ownVisit, scan, internalVisit}));
    EXPECT_EQ(ownerDescription.ExtendedKeyVisitorStreams.size(), 3u);
    EXPECT_EQ(GetOrCrash(description.Streams, TStreamId("Computation_1/own_visit")).Id, ownVisit);
    EXPECT_EQ(GetOrCrash(description.Streams, TStreamId("Computation_1/own_visit")).Name.Underlying(), "own_visit");

    EXPECT_EQ(GetDataChannelEdges(description), (TDataChannelEdgeList{
            {"cmp-Computation_1", "src-Computation_3/Source", "yt:pipeline_cluster://states/one"},
            {"cmp-Computation_1", "stm-Computation_1/internal_visit", ""},
            {"cmp-Computation_1", "stm-Computation_1/own_visit", ""},
            {"cmp-Computation_1", "stm-Computation_1/scan", ""},
            {"cmp-Computation_1", "stm-Computation_2/joiner_visit", "yt:pipeline_cluster://states/one"},
            {"snk-Computation_3/Sink_3", "stm-Computation_2/sink_visit", "yt:pipeline_cluster://sunk"},
                                                }));

    // '-' is _2d, '/' is _2f, '_' is __.
    auto computationsGraph = BuildMermaidComputationsGraph(description);
    EXPECT_THAT(computationsGraph, HasSubstr("s_stm_2dComputation__1_2fown__visit --> c_cmp_2dComputation__1")) << computationsGraph;
    EXPECT_THAT(computationsGraph, HasSubstr("c_cmp_2dComputation__1 -.-> s_stm_2dComputation__1_2fown__visit")) << computationsGraph;
    EXPECT_THAT(
            computationsGraph,
            HasSubstr("c_cmp_2dComputation__1 -.->|yt:pipeline_cluster://states/one| s_stm_2dComputation__2_2fjoiner__visit"))
        << computationsGraph;
    EXPECT_THAT(computationsGraph, Not(HasSubstr("-.-> s_stm_2dComputation__2_2flookup__visit"))) << computationsGraph;
    EXPECT_THAT(
            computationsGraph,
            HasSubstr("e_snk_2dComputation__3_2fSink__3 -.->|yt:pipeline_cluster://sunk| s_stm_2dComputation__2_2fsink__visit"))
        << computationsGraph;
    EXPECT_THAT(
            computationsGraph,
            HasSubstr("c_cmp_2dComputation__1 -.->|yt:pipeline_cluster://states/one| e_src_2dComputation__3_2fSource"))
        << computationsGraph;

    // Computation_1 is split into sub-nodes in the unrolled graph, so its edges have no single node to start from.
    auto unrolledGraph = BuildMermaidUnrolledGraph(description);
    EXPECT_THAT(unrolledGraph, Not(HasSubstr("c_cmp_2dComputation__1 -.->"))) << unrolledGraph;
    EXPECT_THAT(unrolledGraph, HasSubstr("e_snk_2dComputation__3_2fSink__3 -.->|yt:pipeline_cluster://sunk|")) << unrolledGraph;
}

//! Describes the static spec of the key-visitor integration test pipeline at |path| (relative to yt/yt/flow/tests),
//! letting |patch| adjust the spec node first.
TPipelineDescription DescribeKeyVisitorTestPipeline(TStringBuf path, const std::function<void(const IMapNodePtr&)>& patch = {})
{
    auto config = ConvertToNode(TYsonString(NResource::Find(path)));
    auto specNode = config->AsMap()->GetChildOrThrow("spec")->AsMap();
    if (patch) {
        patch(specNode);
    }

    auto spec = ConvertTo<TPipelineSpecPtr>(specNode);
    TParsedPipelineParameters parsedParameters;
    TRegistry::Get()->ValidatePipelineSpecParseability(specNode, &parsedParameters);
    TDescribeTraitsContext context{.PipelinePath = NYPath::TRichYPath::Parse("<cluster=primary>//pipeline")};

    TPipelineDescription pipeline;
    for (const auto& [computationId, _] : spec->Computations) {
        auto& computation = pipeline.Computations[computationId];
        computation.Id = MakeComputationGraphId(computationId);
        RegisterStreams(spec, computationId, pipeline, computation, context);
    }

    FillDataChannelEdges(spec, parsedParameters, /*jobManagerState*/ nullptr, context, TLogger("test"), pipeline);
    return pipeline;
}

TEST(TKeyVisitorTestPipelinesTest, KeyVisitorStreamsAreFedByTheirProducers)
{
    // All internal states (the scan-all mode) and an own external state manager are produced by the computation.
    for (auto path : {"key_visitor/cpp/pipeline/pipeline.yson", "key_visitor/cpp/pipeline_external/pipeline.yson"}) {
        auto pipeline = DescribeKeyVisitorTestPipeline(path);
        EXPECT_EQ(
                GetOrCrash(pipeline.Computations, TComputationId("tester")).KeyVisitorStreams,
                (THashSet<TGraphEntityId>{TGraphEntityId("stm-tester/visit_iter")}))
            << path;
        EXPECT_EQ(GetDataChannelEdges(pipeline), (TDataChannelEdgeList{{"cmp-tester", "stm-tester/visit_iter", ""}})) << path;

        auto diagram = BuildMermaidComputationsGraph(pipeline);
        EXPECT_THAT(diagram, HasSubstr("s_stm_2dtester_2fvisit__iter --> c_cmp_2dtester")) << diagram;
        EXPECT_THAT(diagram, HasSubstr("c_cmp_2dtester -.-> s_stm_2dtester_2fvisit__iter")) << diagram;
    }

    // Internal states plus a static-table joiner whose table nothing in the pipeline writes.
    auto joinerPath = "key_visitor/joiner/pipeline/pipeline.yson";
    auto joinerPipeline = DescribeKeyVisitorTestPipeline(joinerPath);
    EXPECT_EQ(GetDataChannelEdges(joinerPipeline), (TDataChannelEdgeList{{"cmp-mirror", "stm-mirror/visit_iter", ""}}));

    // mirror is not split, so the unrolled graph draws its edge from its single node.
    auto unrolledGraph = BuildMermaidUnrolledGraph(joinerPipeline);
    EXPECT_THAT(unrolledGraph, HasSubstr("c_cmp_2dmirror -.-> s_stm_2dmirror_2fvisit__iter")) << unrolledGraph;

    // Once a sink writes the joiner's table, the sink feeds the key-visitor stream too.
    auto withSink = DescribeKeyVisitorTestPipeline(joinerPath, [] (const IMapNodePtr& specNode) {
        auto keyReader = specNode->GetChildOrThrow("computations")->AsMap()->GetChildOrThrow("key_reader")->AsMap();
        // The test registry has no queue connector, and a source that fails to parse would hide the sink.
        auto source = keyReader->GetChildOrThrow("source_streams")->AsMap()->GetChildOrThrow("queue")->AsMap();
        source->GetChildOrThrow("source_class_name")->AsString()->SetValue(TypeName<TRandomSource>());
        keyReader->AddChild("sinks", ConvertToNode(TYsonString(Format("{writer={sink_class_name=%Qv; input_stream_ids=[keys]; parameters={path=\"//path/to/source\"}}}", TypeName<TTestPathSink>()))));
    });
    EXPECT_EQ(GetDataChannelEdges(withSink), (TDataChannelEdgeList{
            {"cmp-mirror", "stm-mirror/visit_iter", ""},
            {"snk-key_reader/writer", "stm-mirror/visit_iter", "yt:primary://path/to/source"},
                                             }));
}

TEST_W(TDescribeTest, DescribePipelineUsesProvidedNow)
{
    Prepare();

    const auto now = TInstant::Seconds(1'000'000);
    for (const auto& [partitionId, status] : FlowView->Feedback->PartitionJobStatuses) {
        Y_UNUSED(partitionId);
        status->CurrentJobStatus->set_inited_time((now - TDuration::Minutes(1)).MicroSeconds());
    }

    auto describeAt = [&] (TInstant describeNow) {
        return DescribePipeline({
            .FlowView = FlowView,
            .Now = describeNow,
            .Logger = TLogger("test"),
        });
    };

    auto description = describeAt(now);
    for (const auto& [computationId, computation] : description.Computations) {
        Y_UNUSED(computationId);
        EXPECT_EQ(computation.UnstablePartitionCount, computation.TotalPartitionCount);
    }

    description = describeAt(now + TDuration::Minutes(10));
    for (const auto& [computationId, computation] : description.Computations) {
        Y_UNUSED(computationId);
        EXPECT_EQ(computation.UnstablePartitionCount, 0);
    }
}

TEST_W(TDescribeTest, DescribePipelineAggregatesBestEffortCurrentResourceUsage)
{
    Prepare();
    auto partitionIt = FlowView->State->ExecutionSpec->Layout->Partitions.begin();

    auto missingCpuPartitionId = partitionIt++->first;
    FlowView->Feedback->GetCurrentJobStatus(missingCpuPartitionId)->mutable_performance_metrics()->clear_cpu_usage_current();

    auto missingStatusPartitionId = partitionIt++->first;
    FlowView->Feedback->PartitionJobStatuses[missingStatusPartitionId]->CurrentJobStatus = nullptr;

    auto finishedPartitionId = partitionIt++->first;
    FlowView->Feedback->GetCurrentJobStatus(finishedPartitionId)->set_is_finished(true);

    auto& partitionWithoutJob = partitionIt++->second;
    partitionWithoutJob->CurrentJobId.reset();

    auto description = DescribePipeline({
        .FlowView = FlowView,
        .Logger = TLogger("test"),
        .StatusOnly = true,
    });
    ASSERT_TRUE(description.CurrentResourceUsage);
    EXPECT_DOUBLE_EQ(description.CurrentResourceUsage->CpuUsageCores, 5.0);
    EXPECT_EQ(description.CurrentResourceUsage->MemoryUsage, 6);
}

TEST_W(TDescribeTest, DescribePipelineIdentifiesPartitionBlockingProgress)
{
    Prepare();
    const auto [partitionId, partition] = *FlowView->State->ExecutionSpec->Layout->Partitions.begin();
    FlowView->EphemeralState->PartitionMissingTraverseData = partitionId;

    auto expected = Format("missing traverse data from partition %v of computation %v", partitionId, partition->ComputationId);
    auto description = DescribeStatus();
    auto it = std::find_if(description.Messages.begin(), description.Messages.end(), [&] (const TMessage& message) {
        return message.Text.find(expected) != std::string::npos;
    });
    ASSERT_NE(it, description.Messages.end());
    EXPECT_EQ(it->Level, ELogLevel::Warning);
}

TEST_W(TDescribeTest, DescribePipelineExposesControllerBuildType)
{
    Prepare();

    auto findCommonInfo = [] (const std::vector<TMessage>& messages) {
        return std::find_if(messages.begin(), messages.end(), [] (const TMessage& message) {
            return message.Text == "Pipeline common information and useful commands";
        });
    };
    auto findSlowBuildWarning = [] (const std::vector<TMessage>& messages) {
        return std::find_if(messages.begin(), messages.end(), [] (const TMessage& message) {
            return message.Level == ELogLevel::Warning &&
                message.Text.find("slow build") != std::string::npos;
        });
    };

    // Build type is carried in via TDescribePipelineArguments (sourced from the
    // leader-controller's node_info). A slow value drives the warning; a non-slow value
    // shows just the info line; an empty value omits both (old binaries / old views).
    {
        auto description = DescribePipeline({
            .FlowView = FlowView,
            .Logger = TLogger("test"),
            .StatusOnly = true,
            .ControllerBuildType = "ASAN",
        });

        auto commonInfoIt = findCommonInfo(description.Messages);
        ASSERT_NE(commonInfoIt, description.Messages.end())
            << "Common-info message missing; Messages:" << ConvertToYsonString(description.Messages).ToString();
        ASSERT_TRUE(commonInfoIt->MarkdownText.has_value());
        EXPECT_THAT(*commonInfoIt->MarkdownText, HasSubstr("Controller build type: `ASAN`"));

        auto slowBuildIt = findSlowBuildWarning(description.Messages);
        ASSERT_NE(slowBuildIt, description.Messages.end())
            << "Expected slow-build warning, none found; Messages:" << ConvertToYsonString(description.Messages).ToString();
        ASSERT_TRUE(slowBuildIt->MarkdownText.has_value());
        EXPECT_THAT(*slowBuildIt->MarkdownText, HasSubstr("ASAN"));
        EXPECT_THAT(*slowBuildIt->MarkdownText, HasSubstr("ya make -r"));
    }

    {
        auto description = DescribePipeline({
            .FlowView = FlowView,
            .Logger = TLogger("test"),
            .StatusOnly = true,
            .ControllerBuildType = "release",
        });

        auto commonInfoIt = findCommonInfo(description.Messages);
        ASSERT_NE(commonInfoIt, description.Messages.end());
        ASSERT_TRUE(commonInfoIt->MarkdownText.has_value());
        EXPECT_THAT(*commonInfoIt->MarkdownText, HasSubstr("Controller build type: `release`"));

        EXPECT_EQ(findSlowBuildWarning(description.Messages), description.Messages.end())
            << "Unexpected slow-build warning for a release build; Messages:" << ConvertToYsonString(description.Messages).ToString();
    }

    {
        // Empty BuildType (old binary / pre-field view): no line, no warning.
        auto description = DescribePipeline({
            .FlowView = FlowView,
            .Logger = TLogger("test"),
            .StatusOnly = true,
        });

        auto commonInfoIt = findCommonInfo(description.Messages);
        ASSERT_NE(commonInfoIt, description.Messages.end());
        ASSERT_TRUE(commonInfoIt->MarkdownText.has_value());
        EXPECT_THAT(*commonInfoIt->MarkdownText, Not(HasSubstr("Controller build type:")));

        EXPECT_EQ(findSlowBuildWarning(description.Messages), description.Messages.end())
            << "Unexpected slow-build warning with empty BuildType; Messages:" << ConvertToYsonString(description.Messages).ToString();
    }
}

TEST_W(TDescribeTest, DescribePipelineExposesFlowTablesBundle)
{
    Prepare();

    // The bundle link uses the cluster from the ephemeral pipeline path.
    FlowView->EphemeralState->PipelinePath = NYPath::TRichYPath::Parse("<cluster=pipeline_cluster>//pipeline/path");

    auto findCommonInfo = [] (const std::vector<TMessage>& messages) {
        return std::find_if(messages.begin(), messages.end(), [] (const TMessage& message) {
            return message.Text == "Pipeline common information and useful commands";
        });
    };

    // The bundle name is carried in via TDescribePipelineArguments (resolved via the YT
    // connector) and rendered as a clickable markdown link. A set clock_cluster_tag is shown
    // next to the link; an empty bundle omits the line (old binaries / unresolved bundle).
    {
        auto description = DescribePipeline({
            .FlowView = FlowView,
            .Logger = TLogger("test"),
            .StatusOnly = true,
            .FlowTablesBundle = {.Bundle = "my_project"},
        });

        auto commonInfoIt = findCommonInfo(description.Messages);
        ASSERT_NE(commonInfoIt, description.Messages.end());
        ASSERT_TRUE(commonInfoIt->MarkdownText.has_value());
        EXPECT_THAT(*commonInfoIt->MarkdownText, HasSubstr(
            "Tablet cell bundle: [my_project]"
            "(/pipeline_cluster/tablet_cell_bundles/tablet_cells?activeBundle=my_project)"));
        EXPECT_THAT(*commonInfoIt->MarkdownText, Not(HasSubstr("clock_cluster_tag")));
    }

    {
        auto description = DescribePipeline({
            .FlowView = FlowView,
            .Logger = TLogger("test"),
            .StatusOnly = true,
            .FlowTablesBundle = {
                .Bundle = "my_project",
                .ClockClusterTag = NObjectClient::TCellTag(42),
            },
        });

        auto commonInfoIt = findCommonInfo(description.Messages);
        ASSERT_NE(commonInfoIt, description.Messages.end());
        ASSERT_TRUE(commonInfoIt->MarkdownText.has_value());
        EXPECT_THAT(*commonInfoIt->MarkdownText, HasSubstr(
            "Tablet cell bundle: [my_project]"
            "(/pipeline_cluster/tablet_cell_bundles/tablet_cells?activeBundle=my_project)"
            " (clock_cluster_tag: 42)"));
    }

    {
        // Empty bundle (old binary / pre-field view): no line.
        auto description = DescribePipeline({
            .FlowView = FlowView,
            .Logger = TLogger("test"),
            .StatusOnly = true,
        });

        auto commonInfoIt = findCommonInfo(description.Messages);
        ASSERT_NE(commonInfoIt, description.Messages.end());
        ASSERT_TRUE(commonInfoIt->MarkdownText.has_value());
        EXPECT_THAT(*commonInfoIt->MarkdownText, Not(HasSubstr("Tablet cell bundle:")));
    }
}

TEST_W(TDescribeTest, DescribePipelineNoFlowView)
{
    Prepare();
    auto statusDescription = DescribePipeline({.FlowView = nullptr, .Logger = TLogger("test"), .StatusOnly = true});
    ui64 messagesSize = statusDescription.Messages.size();
    EXPECT_EQ(messagesSize, 1u)
        << "Messages:" << ConvertToYsonString(statusDescription.Messages).ToString();

    auto authenticator = New<StrictMock<TMockPipelineAuthenticator>>();
    auto authentication = New<TPipelineAuthenticationDescription>();
    authentication->Method = EPipelineAuthenticationMethod::OAuth;
    authentication->SubjectType = EPipelineAuthenticationSubjectType::User;
    authentication->Subject = "alice";
    authentication->DisplayName = "alice";
    EXPECT_CALL(*authenticator, GetPipelineAuthenticationDescription())
        .WillOnce(Return(authentication));
    statusDescription = DescribePipeline({
        .FlowView = nullptr,
        .ControllerErrors = {
            {"a", TError("b")},
        },
        .Logger = TLogger("test"),
        .Authenticator = authenticator,
        .StatusOnly = true,
    });
    EXPECT_EQ(statusDescription.Messages.size(), messagesSize + 1u)
        << "Messages:" << ConvertToYsonString(statusDescription.Messages).ToString();
    EXPECT_EQ(statusDescription.Authentication, authentication);
    EXPECT_EQ(statusDescription.WorkerCount, 0);
    EXPECT_FALSE(statusDescription.CurrentResourceUsage);
    EXPECT_EQ(statusDescription.ControllerBuildInfo, GetFlowCoreBuildInfo());
    EXPECT_TRUE(statusDescription.Partial);

    EXPECT_THROW(DescribePipeline({.FlowView = nullptr, .Logger = TLogger("test")}), TErrorException);
}

TEST_W(TDescribeTest, DescribeComputations)
{
    Prepare();
    auto description = DescribeComputations(FlowView, {});
    EXPECT_EQ(description.Computations.size(), Spec->Computations.size());
}

TEST_W(TDescribeTest, DescribeComputation)
{
    Prepare();
    auto description = DescribeComputation(FlowView, "Computation_1", {});
    EXPECT_EQ(description.Name, "Computation_1");
    ASSERT_EQ(description.Partitions.size(), 3u);
    EXPECT_EQ(description.Partitions[0].ComputationId, "Computation_1");
    EXPECT_EQ(description.CpuUsage, 90);
}

TEST_W(TDescribeTest, RoutesComputationControllerAndPartitioningErrors)
{
    Prepare();

    const std::string computation1Component = "/job_manager/computation_controllers/Computation_1/async_http_sink";
    const std::string computation2Component = "/job_manager/partitioning/Computation_2/throughput";
    const std::string staleComputationComponent = "/job_manager/partitioning/Computation_10/throughput";
    const std::string pipelineComponent = "/job_manager/resource_manager/failed_resource";
    THashMap<std::string, TError> controllerErrors = {
        {computation1Component, TError("Computation 1 controller error")},
        {computation2Component, TError("Computation 2 controller error")},
        {staleComputationComponent, TError("Stale computation controller error")},
        {pipelineComponent, TError("Pipeline controller error")},
    };

    auto pipelineDescription = DescribePipeline({
        .FlowView = FlowView,
        .ControllerErrors = controllerErrors,
        .Logger = TLogger("test"),
    });

    const auto& computation1 = GetOrCrash(pipelineDescription.Computations, TComputationId("Computation_1"));
    const auto& computation2 = GetOrCrash(pipelineDescription.Computations, TComputationId("Computation_2"));
    EXPECT_EQ(computation1.Status, ELogLevel::Warning);
    EXPECT_EQ(computation2.Status, ELogLevel::Warning);
    EXPECT_TRUE(MessagesContain(computation1.Messages, computation1Component));
    EXPECT_FALSE(MessagesContain(computation1.Messages, computation2Component));
    EXPECT_FALSE(MessagesContain(computation1.Messages, staleComputationComponent));
    EXPECT_TRUE(MessagesContain(computation2.Messages, computation2Component));

    auto hasDirectRetryableError = [] (const std::vector<TMessage>& messages, const std::string& component) {
        return std::any_of(messages.begin(), messages.end(), [&] (const TMessage& message) {
            return message.Text.starts_with("Retryable error in component") &&
                message.Text.find(component) != std::string::npos;
        });
    };
    EXPECT_TRUE(hasDirectRetryableError(pipelineDescription.Messages, computation1Component));
    EXPECT_TRUE(hasDirectRetryableError(pipelineDescription.Messages, computation2Component));
    EXPECT_TRUE(hasDirectRetryableError(pipelineDescription.Messages, staleComputationComponent));
    EXPECT_TRUE(hasDirectRetryableError(pipelineDescription.Messages, pipelineComponent));

    auto computationsDescription = DescribeComputations(FlowView, controllerErrors);
    const TComputationDescription* listedComputation1 = nullptr;
    const TComputationDescription* listedComputation2 = nullptr;
    for (const auto& computation : computationsDescription.Computations) {
        if (computation.Name == "Computation_1") {
            listedComputation1 = &computation;
        } else if (computation.Name == "Computation_2") {
            listedComputation2 = &computation;
        }
    }
    ASSERT_NE(listedComputation1, nullptr);
    ASSERT_NE(listedComputation2, nullptr);
    EXPECT_EQ(listedComputation1->Status, ELogLevel::Warning);
    EXPECT_EQ(listedComputation2->Status, ELogLevel::Warning);
    EXPECT_TRUE(MessagesContain(listedComputation1->Messages, computation1Component));
    EXPECT_FALSE(MessagesContain(listedComputation1->Messages, computation2Component));
    EXPECT_FALSE(MessagesContain(listedComputation1->Messages, staleComputationComponent));
    EXPECT_TRUE(MessagesContain(listedComputation2->Messages, computation2Component));

    auto computationDescription = DescribeComputation(
        FlowView,
        TComputationId("Computation_1"),
        controllerErrors);
    EXPECT_EQ(computationDescription.Status, ELogLevel::Warning);
    EXPECT_TRUE(MessagesContain(computationDescription.Messages, computation1Component));
    EXPECT_FALSE(MessagesContain(computationDescription.Messages, computation2Component));
    EXPECT_FALSE(MessagesContain(computationDescription.Messages, staleComputationComponent));
    EXPECT_FALSE(MessagesContain(computationDescription.Messages, pipelineComponent));

    auto statusOnlyDescription = DescribePipeline({
        .FlowView = FlowView,
        .ControllerErrors = controllerErrors,
        .Logger = TLogger("test"),
        .StatusOnly = true,
    });
    EXPECT_TRUE(hasDirectRetryableError(statusOnlyDescription.Messages, computation1Component));
    EXPECT_TRUE(hasDirectRetryableError(statusOnlyDescription.Messages, computation2Component));
}

TEST_W(TDescribeTest, DescribePartition)
{
    Prepare();
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId == "Computation_1") {
            auto description = DescribePartition(FlowView, partitionId, TError("no orchid in test"));
            EXPECT_EQ(description.ComputationId, "Computation_1");
            EXPECT_GE(description.Messages.size(), 2u);
            EXPECT_EQ(description.CpuUsage, 30);
            EXPECT_GE(description.MessagesPerSecond, 1);
            EXPECT_GE(description.BytesPerSecond, 1);
            EXPECT_TRUE(description.CurrentWorkerAddress.has_value());
            return;
        }
    }
    ASSERT_TRUE(false) << "Computation_1 not found";
}

TEST_W(TDescribeTest, DescribeWorker)
{
    Prepare();
    for (const auto& [_, worker] : FlowView->State->Workers) {
        worker->VcpuFactor = 1.5;
        worker->VcpuLimit = 15'000;
    }
    auto workersDescription = DescribeWorkers(FlowView);
    ASSERT_EQ(workersDescription.Workers.size(), 1u);
    EXPECT_EQ(workersDescription.Workers[0].VcpuLimit, 15'000);
    auto description = DescribeWorker(FlowView, workersDescription.Workers[0].Address);
    EXPECT_EQ(description.Address, "worker-1.net:81");
    ASSERT_EQ(description.Partitions.size(), 9u);
    EXPECT_GE(description.Messages.size(), 1u);
    EXPECT_GE(description.CpuUsage, 1.0);
    EXPECT_EQ(description.VcpuFactor, 1.5);
    EXPECT_EQ(description.VcpuLimit, 15'000);
}

TEST_W(TDescribeTest, DescribeWorkerShowsDeployStageLink)
{
    Prepare();
    auto workersDescription = DescribeWorkers(FlowView);
    ASSERT_EQ(workersDescription.Workers.size(), 1u);
    auto address = workersDescription.Workers[0].Address;

    auto usefulLinks = [&] (const std::string& deployStageUrl) {
        auto description = DescribeWorker(FlowView, address, deployStageUrl);
        for (const auto& message : description.Messages) {
            if (message.Text == "Useful links" && message.MarkdownText) {
                return *message.MarkdownText;
            }
        }
        ADD_FAILURE() << "Useful links message not found";
        return std::string{};
    };

    EXPECT_THAT(usefulLinks(/*deployStageUrl*/ {}), Not(HasSubstr("Deploy stage pods")));

    const std::string url = "https://deploy.example.com/stages/my-stage/status?tab=pods";
    EXPECT_THAT(usefulLinks(url), HasSubstr("Deploy stage pods: [" + url + "](" + url + ")"));
}

TEST_W(TDescribeTest, MakeLinks)
{
    // clang-format off
    auto testNode = BuildYsonNodeFluently()
        .BeginMap()
            .Item("empty_field").Value("")
            .Item("path_field").Value("//home/test")
            .Item("non_path_field").Value("some_value")
            .Item("cluster_path").Value("<cluster=test_cluster>//home/test")
            .Item("nested").BeginMap()
                .Item("path").Value("//tmp/data")
            .EndMap()
        .EndMap()->AsMap();
    // clang-format on

    auto traits = New<TDescribeTraitsBase>(
        TDescribeTraitsContext{.PipelinePath = NYPath::TRichYPath::Parse("<cluster=default_cluster>//pipeline")});
    traits->MakeLinks(testNode);

    EXPECT_EQ(ConvertToYsonString(testNode->FindChild("empty_field"), EYsonFormat::Text).ToString(), "\"\"");

    EXPECT_EQ(ConvertToYsonString(testNode->FindChild("non_path_field"), EYsonFormat::Text).ToString(), "\"some_value\"");

    // Path without cluster falls back to the pipeline's cluster.
    auto pathField = ConvertToYsonString(testNode->FindChild("path_field"), EYsonFormat::Text).ToString();
    EXPECT_TRUE(pathField.Contains("/default_cluster/navigation?path=//home/test")) << pathField;

    // Path with its own cluster keeps it.
    auto clusterPath = ConvertToYsonString(testNode->FindChild("cluster_path"), EYsonFormat::Text).ToString();
    EXPECT_TRUE(clusterPath.Contains("/test_cluster/navigation?path=//home/test")) << clusterPath;

    // Nested path.
    auto nestedPath = ConvertToYsonString(testNode->FindChild("nested")->AsMap()->FindChild("path"), EYsonFormat::Text).ToString();
    EXPECT_TRUE(nestedPath.Contains("/default_cluster/navigation?path=//tmp/data")) << nestedPath;
}

TEST(TMakeLinksTest, SinkAndSourceLinksApplyDefaultTraits)
{
    TDescribeTraitsContext context{.PipelinePath = NYPath::TRichYPath::Parse("<cluster=default_cluster>//pipeline")};

    // clang-format off
    auto parameters = BuildYsonNodeFluently()
        .BeginMap()
            .Item("path").Value("//home/test")
        .EndMap();
    // clang-format on

    // TTestSink and TRandomSource have no custom traits, so the helpers fall back to the default
    // TDescribeTraitsBase: the YT "path" parameter is turned into a clickable link node.
    {
        auto sink = MakeSinkLinks(parameters, TypeName<TTestSink>(), context)->AsMap();
        auto path = ConvertToYsonString(sink->FindChild("path"), EYsonFormat::Text).ToString();
        EXPECT_TRUE(path.Contains("/default_cluster/navigation?path=//home/test")) << path;
    }

    {
        auto source = MakeSourceLinks(parameters, TypeName<TRandomSource>(), context)->AsMap();
        auto path = ConvertToYsonString(source->FindChild("path"), EYsonFormat::Text).ToString();
        EXPECT_TRUE(path.Contains("/default_cluster/navigation?path=//home/test")) << path;
    }
}

TEST(TRegistryDescribeTraitsTest, EveryEntityHasDefaultTraits)
{
    TDescribeTraitsContext context;
    // Default traits come from the base interfaces, so every registered entity has them.
    EXPECT_TRUE(TRegistry::Get()->CreateSourceDescribeTraits(TypeName<TRandomSource>(), context));
    EXPECT_TRUE(TRegistry::Get()->CreateSinkDescribeTraits(TypeName<TTestSink>(), context));
    EXPECT_TRUE(TRegistry::Get()->CreateExternalStateManagerDescribeTraits(TypeName<TSimpleExternalStateManager>(), context));
    // An unknown class has no traits.
    EXPECT_FALSE(TRegistry::Get()->CreateSinkDescribeTraits("NYT::NFlow::TNoSuchSink", context));
    EXPECT_FALSE(TRegistry::Get()->CreateExternalStateManagerDescribeTraits("NYT::NFlow::TNoSuchStateManager", context));
}

TEST(TRegistryDescribeTraitsTest, StateManagerDefaultTraitsHighlightYTPaths)
{
    auto traits = TRegistry::Get()->CreateExternalStateManagerDescribeTraits(
        TypeName<TSimpleExternalStateManager>(),
        TDescribeTraitsContext{.PipelinePath = NYPath::TRichYPath::Parse("<cluster=test_cluster>//pipeline")});
    ASSERT_TRUE(traits);

    // clang-format off
    auto parameters = BuildYsonNodeFluently()
        .BeginMap()
            .Item("path").Value("//home/state")
        .EndMap()->AsMap();
    // clang-format on
    traits->MakeLinks(parameters);

    auto path = ConvertToYsonString(parameters->FindChild("path"), EYsonFormat::Text).ToString();
    EXPECT_TRUE(path.Contains("/test_cluster/navigation?path=//home/state")) << path;
}

TEST(TRegistryDescribeTraitsTest, DefaultTraitsHighlightYTPaths)
{
    auto traits = TRegistry::Get()->CreateSinkDescribeTraits(
        TypeName<TTestSink>(),
        TDescribeTraitsContext{.PipelinePath = NYPath::TRichYPath::Parse("<cluster=test_cluster>//pipeline")});
    ASSERT_TRUE(traits);

    // clang-format off
    auto parameters = BuildYsonNodeFluently()
        .BeginMap()
            .Item("path").Value("//home/test")
        .EndMap()->AsMap();
    // clang-format on
    traits->MakeLinks(parameters);

    auto path = ConvertToYsonString(parameters->FindChild("path"), EYsonFormat::Text).ToString();
    EXPECT_TRUE(path.Contains("/test_cluster/navigation?path=//home/test")) << path;
}

// Expected execution time is about 10s.
TEST_W(TDescribeTest, AdequatePerformance)
{
    // The full ~10s workload slows down enough under TSAN to trip the 300s TEST_W
    // watchdog; keep the code paths covered there on a proportionally smaller view.
    const int scale = NSan::TSanIsOn() ? 10 : 1;

    ComputationPrepareSpecs = {};
    for (int i = 0; i < 10; ++i) {
        ComputationPrepareSpecs.push_back(
            TComputationPrepareSpec{.PartitionCount = 10000 / scale, .WithSource = (i % 2 == 0)});
    }
    WorkerCount = 1000 / scale;

    Prepare();

    // Run all major describes.

    auto run = [&] (const std::string& component, auto f) {
        auto now = TInstant::Now();
        auto value = f();
        ::testing::Test::RecordProperty(component + "_execution_time", ToString((TInstant::Now() - now).SecondsFloat()));
        return value;
    };

    run("describe_pipeline", [&] {
        return DescribePipeline({.FlowView = FlowView, .Logger = TLogger("test"), .StatusOnly = false});
    });

    auto computationsDescription = run("describe_computations", [&] {
        return DescribeComputations(FlowView, {});
    });
    ASSERT_GE(computationsDescription.Computations.size(), 1u);
    auto firstComputationDescription = run("describe_computation", [&] {
        return DescribeComputation(FlowView, TComputationId(computationsDescription.Computations[0].Name), {});
    });

    auto workersDescription = run("describe_workers", [&] {
        return DescribeWorkers(FlowView);
    });
    ASSERT_GE(workersDescription.Workers.size(), 1u);
    run("describe_worker", [&] {
        return DescribeWorker(FlowView, workersDescription.Workers[0].Address);
    });

    ASSERT_GE(firstComputationDescription.Partitions.size(), 1u);
    run("describe_partition", [&] {
        return DescribePartition(FlowView, firstComputationDescription.Partitions[0].PartitionId, TError("No orchid in test"));
    });
}

TEST_W(TDescribeTest, FillPerformanceMessage)
{
    TExtendedComputationDescription description;
    auto& partitions = description.Partitions;

    for (int i = 0; i < 3; ++i) {
        auto& partition = partitions.emplace_back();
        partition.PartitionId = TPartitionId(TGuid::FromString(Format("%v-0-0-0", i + 1)));
        partition.CpuUsage = (i + 1) * 10.0;
        partition.MemoryUsage = (i + 1) * 1000;
        partition.BytesPerSecond = (i + 1) * 100;
        partition.MessagesPerSecond = (i + 1) * 10;
    }

    // Create intermediate descriptions with epoch part times and limits.
    std::vector<TPartitionIntermediateDescription> intermediateDescriptions;
    for (int i = 0; i < 3; ++i) {
        auto& desc = intermediateDescriptions.emplace_back();
        desc.Partition = New<TPartition>();
        desc.Partition->PartitionId = partitions[i].PartitionId;
        desc.PartitionJobStatus = New<TPartitionJobStatus>();
        desc.PartitionJobStatus->CurrentJobStatus = New<TJobStatus>();

        // Add epoch part times.
        auto& times = *desc.PartitionJobStatus->CurrentJobStatus->mutable_epoch_part_times();
        times["component_a"] = 0.3 + i * 0.1;
        times["component_b"] = 0.2 + i * 0.05;
        times["component_c"] = 0.1 + i * 0.02;

        // Add input limits.
        {
            auto& limits = *(*desc.PartitionJobStatus->CurrentJobStatus->mutable_input_limits())["buffer"].mutable_streams();
            NFlow::TJobEntityLimitStatus limit1;
            limit1.Limit = 100 + i * 50;
            limit1.Used = 10 + i * 5;
            limit1.Pending = 200;
            ToProto(&limits["stream1"], limit1);

            NFlow::TJobEntityLimitStatus limit2;
            limit2.Limit = 150 + i * 75;
            limit2.Used = 15 + i * 8;
            limit2.Pending = 300;
            ToProto(&limits["stream2"], limit2);
        }

        // Add output limits.
        {
            auto& limits = *(*desc.PartitionJobStatus->CurrentJobStatus->mutable_output_limits())["buffer"].mutable_streams();
            NFlow::TJobEntityLimitStatus limit1;
            limit1.Limit = 80 + i * 40;
            limit1.Used = 8 + i * 4;
            limit1.Pending = 160;
            ToProto(&limits["stream1"], limit1);

            NFlow::TJobEntityLimitStatus limit2;
            limit2.Limit = 120 + i * 60;
            limit2.Used = 12 + i * 6;
            limit2.Pending = 240;
            ToProto(&limits["stream2"], limit2);
        }
    }

    FillPerformanceMessage(description, intermediateDescriptions);

    // Check that a message was added.
    ASSERT_EQ(description.Messages.size(), 1u);

    const auto& message = description.Messages.back();
    ASSERT_TRUE(message.MarkdownText.has_value());
    EXPECT_FALSE(message.MarkdownText->empty());
    // Canonize the markdown output.
#ifdef YT_INTERNAL_FLOW
    // SRC_ resolves golden files via the Arcadia source root, which is not available in opensource test runs.
    EXPECT_THAT(*message.MarkdownText, NGTest::GoldenFileEq(SRC_("canondata/fill_performance_message.md")));
#endif
}

TEST_W(TDescribeTest, FillPerformanceMessageReportsPartitionsWithoutJobStatus)
{
    TExtendedComputationDescription description;

    std::vector<TPartitionIntermediateDescription> intermediateDescriptions;
    for (int i = 0; i < 3; ++i) {
        auto& desc = intermediateDescriptions.emplace_back();
        desc.Partition = New<TPartition>();
        desc.Partition->PartitionId = TPartitionId(TGuid::FromString(Format("%v-0-0-0", i + 1)));
        if (i == 2) {
            // A partition that lost its job reports no buffer usage at all, however backlogged it
            // is, so it silently drops out of the aggregation below.
            continue;
        }
        desc.PartitionJobStatus = New<TPartitionJobStatus>();
        desc.PartitionJobStatus->CurrentJobStatus = New<TJobStatus>();

        NFlow::TJobEntityLimitStatus limit;
        limit.Limit = 100;
        limit.Used = 10;
        limit.Pending = 200;
        // Both sections must be non-empty, so that the note is the one rendered under a real
        // table rather than the placeholder for a section with no data at all.
        ToProto(&(*(*desc.PartitionJobStatus->CurrentJobStatus->mutable_input_limits())["buffer"].mutable_streams())["stream1"], limit);
        ToProto(&(*(*desc.PartitionJobStatus->CurrentJobStatus->mutable_output_limits())["buffer"].mutable_streams())["stream1"], limit);
    }

    FillPerformanceMessage(description, intermediateDescriptions);

    ASSERT_EQ(description.Messages.size(), 1u);
    const auto& message = description.Messages.back();
    ASSERT_TRUE(message.MarkdownText.has_value());
    EXPECT_THAT(*message.MarkdownText, HasSubstr("Input Limits (Max by Partition)")) << *message.MarkdownText;
    EXPECT_THAT(*message.MarkdownText, HasSubstr("1 of 3 partitions have no live job status"))
        << *message.MarkdownText;
}

TEST_W(TDescribeTest, FillStreamStateMessage)
{
    Prepare();

    // Add traverse data with different stream states.
    for (auto& [computationId, computationSpec] : Spec->Computations) {
        FlowView->State->TraverseData->Computations[computationId] = ConvertTo<TNodeTraverseDataPtr>(TYsonStringBuf(TStringBuf(R""""({
                "streams" = {
                    "output_stream" = {
                        "state" = "Active";
                        "system_watermark" = 100;
                        "event_watermark" = 100;
                        "inflight_metrics" = {
                            "count" = 10;
                            "byte_size" = 100;
                        }
                    };
                    "timer_stream" = {
                        "state" = "Completed";
                        "system_watermark" = 200;
                        "event_watermark" = 200;
                        "inflight_metrics" = {
                            "count" = 0;
                            "byte_size" = 0;
                        }
                    }
                }
            })"""")));
    }

    // Add traverse data for source streams.
    FlowView->State->TraverseData->Computations["Computation_3"] = ConvertTo<TNodeTraverseDataPtr>(TYsonStringBuf(TStringBuf(R""""({
            "streams" = {
                "Source" = {
                    "state" = "Drained";
                    "system_watermark" = 150;
                    "event_watermark" = 150;
                    "inflight_metrics" = {
                        "count" = 0;
                        "byte_size" = 0;
                    }
                };
                "output_stream" = {
                    "state" = "Active";
                    "system_watermark" = 100;
                    "event_watermark" = 100;
                    "inflight_metrics" = {
                        "count" = 10;
                        "byte_size" = 100;
                    }
                }
            }
        })"""")));

    // Add job status with traverse data for example partitions.
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId == "Computation_1") {
            auto traverse = ConvertTo<TFromPartitionTraverseDataPtr>(TYsonStringBuf(TStringBuf(R""""({
                        "node" = {
                            "streams" = {
                                "output_stream" = {
                                    "state" = "Active";
                                    "system_watermark" = 100;
                                    "event_watermark" = 100;
                                    "inflight_metrics" = {
                                        "count" = 10;
                                        "byte_size" = 100;
                                    }
                                }
                            }
                        }
                    })"""")));
            ToProto(FlowView->Feedback->PartitionJobStatuses[partitionId]->CurrentJobStatus->mutable_traverse(), *traverse->Node);
        }
    }

    std::vector<TMessage> messages;
    auto intermediateDescriptions = GetComputationPartitionIntermediateDescriptions(FlowView);
    FillStreamStateMessage(FlowView, intermediateDescriptions, messages);

    ASSERT_EQ(messages.size(), 1u);

    const auto& message = messages.back();
    ASSERT_TRUE(message.MarkdownText.has_value());
    EXPECT_FALSE(message.MarkdownText->empty());

    EXPECT_TRUE(message.Text.find("Stream state info") != std::string::npos);

    EXPECT_TRUE(message.MarkdownText->find("Active") != std::string::npos);
    EXPECT_TRUE(message.MarkdownText->find("Completed") != std::string::npos);
    EXPECT_TRUE(message.MarkdownText->find("Drained") != std::string::npos);

    auto markdownText = *message.MarkdownText;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        SubstGlobal(markdownText, ToString(partitionId), Format("<hide %v partition>", partition->ComputationId));
    }

#ifdef YT_INTERNAL_FLOW
    // SRC_ resolves golden files via the Arcadia source root, which is not available in opensource test runs.
    EXPECT_THAT(markdownText, NGTest::GoldenFileEq(SRC_("canondata/fill_stream_state_message.md")));
#endif
}

TEST(TGraphEntityIdTest, Prefixes)
{
    EXPECT_EQ(MakeStreamGraphId(TStreamId("q")).Underlying(), "stm-q");
    EXPECT_EQ(MakeSourceGraphId(TStreamId("q")).Underlying(), "src-q");
    EXPECT_EQ(MakeSinkGraphId(TSinkId("s")).Underlying(), "snk-s");
    EXPECT_EQ(MakeComputationGraphId(TComputationId("c")).Underlying(), "cmp-c");
}

TEST(TUnrollPipelineDescriptionTest, SplitsPerStreamsDependencyPair)
{
    auto in1 = MakeStreamGraphId(TStreamId("a"));
    auto in2 = MakeStreamGraphId(TStreamId("b"));
    auto out = MakeStreamGraphId(TStreamId("c"));

    TPipelineDescription original;
    original.Authentication = New<TPipelineAuthenticationDescription>();
    original.WorkerCount = 3;
    original.CurrentResourceUsage = New<TCurrentResourceUsage>();
    auto& computation = original.Computations[TComputationId("comp")];
    computation.Id = MakeComputationGraphId(TComputationId("comp"));
    computation.InputStreams = {in1, in2};
    computation.OutputStreams = {out};
    computation.StreamsDependency[out] = {in1, in2};

    auto unrolled = UnrollPipelineDescription(original);

    EXPECT_EQ(unrolled.Authentication, original.Authentication);
    EXPECT_EQ(unrolled.WorkerCount, original.WorkerCount);
    EXPECT_EQ(unrolled.CurrentResourceUsage, original.CurrentResourceUsage);

    // Two sub-computations, one per (out, in) pair.
    ASSERT_EQ(unrolled.Computations.size(), 2u);
    ASSERT_TRUE(unrolled.Computations.contains(TComputationId("comp_unrolled_1")));
    ASSERT_TRUE(unrolled.Computations.contains(TComputationId("comp_unrolled_2")));

    const auto& sub1 = unrolled.Computations.at(TComputationId("comp_unrolled_1"));
    EXPECT_EQ(sub1.Id.Underlying(), "cmp-comp-unrolled-1");
    EXPECT_EQ(sub1.InputStreams.size(), 1u);
    EXPECT_EQ(sub1.OutputStreams.size(), 1u);
    EXPECT_TRUE(sub1.StreamsDependency.empty());
}

TEST_F(TDescribeTest, FillExtendedStreams)
{
    Prepare();

    auto loaded = MakeStreamGraphId(TStreamId("Computation_1/_loaded_"));
    auto calm = MakeStreamGraphId(TStreamId("calm"));
    auto fillPartition = TPartitionId(TGuid::FromString("1-1-1-1"));
    auto writerPartition = TPartitionId(TGuid::FromString("2-2-2-2"));
    auto blockedPartition = TPartitionId(TGuid::FromString("3-3-3-3"));

    TPipelineComputationDescription comp;
    comp.InputStreams.insert(loaded);
    comp.OutputStreams.insert(calm);
    auto& inputStats = comp.InputLimitStats[loaded]["input_buffer_bytes"];
    inputStats.Max.Limit = 5_MB;
    inputStats.Max.Used = inputStats.Max.Limit * 71 / 100;
    inputStats.Max.Pending = inputStats.Max.Limit * 4 / 100;
    inputStats.MaxPartitionId = fillPartition;
    inputStats.MaxBlockedTimeShare = 0.31;
    inputStats.MaxBlockedPartitionId = blockedPartition;
    comp.OutputLimitStats[calm]["output_buffer_bytes"].Max.Used = 10;
    comp.OutputLimitStats[calm]["output_buffer_bytes"].Max.Limit = 100;
    Pipeline.Computations[TComputationId("Computation_1")] = comp;
    auto& writerStats = Pipeline.Computations[TComputationId("writer")].OutputLimitStats[loaded]["output_buffer_bytes"];
    writerStats.MaxBlockedTimeShare = 0.96;
    writerStats.MaxBlockedPartitionId = writerPartition;

    FillExtendedStreams(FlowView, Pipeline);
    const auto& filled = Pipeline.Computations[TComputationId("Computation_1")];

    ASSERT_EQ(filled.ExtendedInputStreams.size(), 1u);
    const auto& loadedMsg = filled.ExtendedInputStreams[0].Messages[0];
    EXPECT_TRUE(filled.ExtendedInputStreams[0].BackpressureDetected);
    EXPECT_EQ(loadedMsg.Level, ELogLevel::Warning);
    EXPECT_EQ(loadedMsg.Text, "Buffers: Computation_1/_loaded_");
    ASSERT_TRUE(loadedMsg.MarkdownText);
    const auto& loadedDetails = *loadedMsg.MarkdownText;
    EXPECT_EQ(loadedDetails, Format("input_buffer_bytes{blocked_share=**0.31**, limit=5.0MB, used=**71%%**, pending=4%%, backpressured_partition=%v}, writer{blocked_share=**0.96**}; Buffer sizing window: 60s (configured); Batch duration: 1s", fillPartition));
    EXPECT_THAT(loadedDetails, Not(HasSubstr(ToString(writerPartition))));
    EXPECT_THAT(loadedDetails, Not(HasSubstr(ToString(blockedPartition))));
    EXPECT_THAT(loadedDetails, Not(HasSubstr("Computation_1/_loaded_")));
    EXPECT_THAT(loadedDetails, Not(HasSubstr("Buffers:")));
    EXPECT_THAT(loadedDetails, Not(HasSubstr("buffers:")));

    ASSERT_EQ(filled.ExtendedOutputStreams.size(), 1u);
    const auto& calmMsg = filled.ExtendedOutputStreams[0].Messages[0];
    EXPECT_FALSE(filled.ExtendedOutputStreams[0].BackpressureDetected);
    EXPECT_EQ(calmMsg.Level, ELogLevel::Info);
    EXPECT_EQ(calmMsg.Text, "Buffers: calm");
    ASSERT_TRUE(calmMsg.MarkdownText);
    EXPECT_EQ(*calmMsg.MarkdownText, "output_buffer_bytes{limit=100B, used=10%}");

    ASSERT_FALSE(filled.Messages.empty());
    EXPECT_EQ(filled.Messages.back().Level, ELogLevel::Warning);

    inputStats.MaxBlockedTimeShare = 0.6;
    auto& countStats = comp.OutputLimitStats[calm]["in_flight_count"];
    countStats.Max.Used = 1200;
    countStats.Max.Pending = 200;
    auto& zeroStats = comp.OutputLimitStats[calm]["zero_bytes"];
    zeroStats.Max.Used = 1_KB;
    zeroStats.Max.Pending = 256;
    auto& controllerStats = comp.OutputLimitStats[calm]["controller"];
    controllerStats.MaxBlockedTimeShare = 0.6;
    controllerStats.MaxBlockedPartitionId = blockedPartition;
    auto& hiddenStats = comp.OutputLimitStats[calm]["hidden_count"];
    hiddenStats.Max.Limit = 1000;
    hiddenStats.Max.Pending = 100;
    Pipeline.Computations[TComputationId("Computation_1")] = comp;
    FillExtendedStreams(FlowView, Pipeline);

    const auto& updated = Pipeline.Computations[TComputationId("Computation_1")];
    ASSERT_TRUE(updated.ExtendedInputStreams[0].Messages[0].MarkdownText);
    const auto& blockedDetails = *updated.ExtendedInputStreams[0].Messages[0].MarkdownText;
    EXPECT_THAT(blockedDetails, HasSubstr(Format("backpressured_partition=%v", blockedPartition)));
    EXPECT_THAT(blockedDetails, Not(HasSubstr(ToString(fillPartition))));
    ASSERT_TRUE(updated.ExtendedOutputStreams[0].Messages[0].MarkdownText);
    const auto& zeroDetails = *updated.ExtendedOutputStreams[0].Messages[0].MarkdownText;
    EXPECT_THAT(zeroDetails, HasSubstr("in_flight_count{limit=0, used=**1.2K**, pending=200"));
    EXPECT_THAT(zeroDetails, HasSubstr("zero_bytes{limit=0B, used=**1.0KB**, pending=256B"));
    EXPECT_THAT(zeroDetails, HasSubstr(Format("controller{blocked_share=**0.60**, backpressured_partition=%v}", blockedPartition)));
    EXPECT_THAT(zeroDetails, Not(HasSubstr("hidden_count")));
}

TEST_F(TDescribeTest, BuildBuffersAndBackpressureMessage)
{
    auto in = MakeStreamGraphId(TStreamId("in"));
    auto calm = MakeStreamGraphId(TStreamId("calm"));
    auto out = MakeStreamGraphId(TStreamId("out"));
    auto fillPartition = TPartitionId(TGuid::FromString("1-1-1-1"));
    auto blockedPartition = TPartitionId(TGuid::FromString("2-2-2-2"));
    auto writerPartition = TPartitionId(TGuid::FromString("3-3-3-3"));

    TPipelineComputationDescription comp;
    comp.InputStreams = {in, calm};
    comp.OutputStreams = {out};

    // Nearly full input: the fill blocks (bold) and names its worst partition.
    auto& inStats = comp.InputLimitStats[in]["input_buffer_bytes"];
    inStats.Max.Used = 97;
    inStats.Max.Limit = 100;
    inStats.Max.Pending = 500;
    inStats.MaxPartitionId = fillPartition;

    // Calm input: visible, not blocking.
    auto& calmStats = comp.InputLimitStats[calm]["input_buffer_bytes"];
    calmStats.Max.Used = 10;
    calmStats.Max.Limit = 100;

    // Output with a low fill but a blocking blocked-time share.
    auto& outStats = comp.OutputLimitStats[out]["output_buffer_bytes"];
    outStats.Max.Used = 20;
    outStats.Max.Limit = 100;
    outStats.MaxBlockedTimeShare = 0.6;
    outStats.MaxBlockedPartitionId = blockedPartition;

    THashMap<TGraphEntityId, TWriterBlockedShare> writerBlocked;
    writerBlocked[in] = {0.56, writerPartition};

    auto message = BuildBuffersAndBackpressureMessage(comp, writerBlocked);
    ASSERT_TRUE(message.has_value());
    EXPECT_EQ(message->Level, NLogging::ELogLevel::Warning);
    const auto& markdown = *message->MarkdownText;

    EXPECT_LT(markdown.find("- input"), markdown.find("- output"));
    EXPECT_THAT(markdown, HasSubstr(Format("input_buffer_bytes{limit=100B, used=**97%%**, pending=500%%, backpressured_partition=%v}", fillPartition)));
    EXPECT_THAT(markdown, HasSubstr(Format("writer{blocked_share=**0.56**, backpressured_partition=%v}", writerPartition)));
    EXPECT_THAT(markdown, HasSubstr(Format("output_buffer_bytes{blocked_share=**0.60**, limit=100B, used=20%%, backpressured_partition=%v}", blockedPartition)));
    // The calm stream is listed without bold or a partition.
    EXPECT_THAT(markdown, HasSubstr("input_buffer_bytes{limit=100B, used=10%}\n"));

    EXPECT_FALSE(BuildBuffersAndBackpressureMessage(TPipelineComputationDescription{}, {}).has_value());
}

TEST_F(TDescribeTest, MermaidGraphEscapesBraces)
{
    Prepare();

    for (const auto& [computationId, computationSpec] : Spec->Computations) {
        auto& computationDescription = Pipeline.Computations[computationId];
        RegisterStreams(Spec, computationId, Pipeline, computationDescription, TDescribeTraitsContext{});
        auto& stats = computationDescription.OutputLimitStats[MakeStreamGraphId(TStreamId("output_stream"))]["output_buffer_bytes"];
        stats.Max.Limit = 100_MB;
        stats.Max.Used = 90_MB;
        stats.MaxBlockedTimeShare = 0.9;
    }

    // Braces are node syntax in mermaid and must reach the diagram as entities,
    // not as lookalike fullwidth symbols.
    auto diagram = BuildMermaidComputationsGraph(Pipeline);
    EXPECT_THAT(diagram, HasSubstr("&lbrace;"));
    EXPECT_THAT(diagram, HasSubstr("&rbrace;"));
    EXPECT_THAT(diagram, Not(HasSubstr("{")));
    EXPECT_THAT(diagram, Not(HasSubstr("\uff5b")));
    EXPECT_THAT(diagram, Not(HasSubstr("\uff5d")));
}

// The edge lines of a Mermaid diagram in emission order: the indices of linkStyle refer to them.
std::vector<std::string> GetMermaidEdgeLines(const std::string& diagram)
{
    std::vector<std::string> edgeLines;
    for (const auto& line : StringSplitter(diagram).Split('\n')) {
        auto text = std::string(line.Token());
        if (text.find("-->") != std::string::npos || text.find("-.->") != std::string::npos) {
            edgeLines.push_back(std::move(text));
        }
    }

    return edgeLines;
}

// The edge lines that a linkStyle with |style| applies to.
std::vector<std::string> GetStyledMermaidEdgeLines(const std::string& diagram, TStringBuf style)
{
    auto edgeLines = GetMermaidEdgeLines(diagram);
    std::vector<std::string> result;
    for (const auto& line : StringSplitter(diagram).Split('\n')) {
        int index = 0;
        auto text = std::string(line.Token());
        if (text.find(style) != std::string::npos && sscanf(text.c_str(), "  linkStyle %d", &index) == 1) {
            EXPECT_LT(index, std::ssize(edgeLines)) << diagram;
            if (index < std::ssize(edgeLines)) {
                result.push_back(edgeLines[index]);
            }
        }
    }

    return result;
}

constexpr TStringBuf WarningLinkStyle = "stroke:#cc0000";

TEST_F(TDescribeTest, MermaidGraphShowsDataChannelEdges)
{
    Prepare();
    Spec->Computations["Computation_1"]->Sinks["Sink_1"]->InputStreamIds = {"output_stream"};

    for (const auto& [computationId, computationSpec] : Spec->Computations) {
        auto& computationDescription = Pipeline.Computations[computationId];
        RegisterStreams(Spec, computationId, Pipeline, computationDescription, TDescribeTraitsContext{});
    }

    auto sourceStreamId = MakeStreamGraphId(MakeGlobalStreamId("Computation_3", "Source", Spec->Computations["Computation_3"]));
    auto outputStreamId = MakeStreamGraphId(TStreamId("output_stream"));

    // A warning edge, to check that the link style indices stay aligned.
    auto& stats = Pipeline.Computations["Computation_1"].OutputLimitStats[outputStreamId]["output_buffer_bytes"];
    stats.Max.Limit = 100;
    stats.Max.Used = 100;

    auto sourceGraphId = Pipeline.Sources.at(MakeGlobalStreamId("Computation_3", "Source", Spec->Computations["Computation_3"])).Id;
    TGraphEdge edge;
    edge.From = MakeSinkGraphId(TSinkId("Computation_1/Sink_1"));
    edge.To = sourceGraphId;
    edge.Kind = EGraphEdgeKind::DataChannel;
    edge.Label = "yt:b://q";
    Pipeline.Edges.push_back(edge);

    // Mermaid syntax characters of a valid YT path are encoded.
    auto parenthesized = edge;
    parenthesized.Label = "yt:a://tmp/q(a)[b]#c";
    Pipeline.Edges.push_back(parenthesized);

    // Edges between entities absent from the graph are skipped.
    auto missing = edge;
    missing.From = MakeSinkGraphId(TSinkId("Computation_1/missing_sink"));
    missing.Label = "yt:a://missing";
    Pipeline.Edges.push_back(missing);

    // "src-Computation_3/Source" and "stm-Computation_3/Source" encoded: '-' is _2d, '/' is _2f, '_' is __.
    ASSERT_EQ(sourceGraphId.Underlying(), "src-Computation_3/Source");
    ASSERT_EQ(sourceStreamId.Underlying(), "stm-Computation_3/Source");
    std::string sourceNode = "e_src_2dComputation__3_2fSource";
    std::string sourceStreamNode = "s_stm_2dComputation__3_2fSource";

    for (const auto& diagram : {BuildMermaidComputationsGraph(Pipeline), BuildMermaidUnrolledGraph(Pipeline)}) {
        // Sources and sinks are nodes connected to their streams; the stream labels have no annotations.
        EXPECT_THAT(diagram, HasSubstr(Format("%v[/\"Computation_3/Source", sourceNode))) << diagram;
        EXPECT_THAT(diagram, HasSubstr("e_snk_2dComputation__1_2fSink__1[\\\"Computation_1/Sink_1")) << diagram;
        EXPECT_THAT(diagram, HasSubstr(Format("%v --> %v", sourceNode, sourceStreamNode))) << diagram;
        EXPECT_THAT(diagram, HasSubstr("s_stm_2doutput__stream --> e_snk_2dComputation__1_2fSink__1")) << diagram;
        EXPECT_THAT(diagram, Not(HasSubstr("(source)"))) << diagram;
        EXPECT_THAT(diagram, Not(HasSubstr("(sink)"))) << diagram;

        auto expectedEdge = Format("e_snk_2dComputation__1_2fSink__1 -.->|yt:b://q| %v", sourceNode);
        EXPECT_THAT(diagram, HasSubstr(expectedEdge)) << diagram;
        EXPECT_THAT(diagram, HasSubstr("-.->|yt:a://tmp/q#40;a#41;#91;b#93;#35;c|")) << diagram;
        EXPECT_THAT(diagram, Not(HasSubstr("missing"))) << diagram;

        auto edgeLines = GetMermaidEdgeLines(diagram);
        auto dataEdgeIndex = std::find_if(edgeLines.begin(), edgeLines.end(), [] (const auto& line) {
            return line.find("-.->") != std::string::npos;
        }) - edgeLines.begin();
        ASSERT_LT(dataEdgeIndex, std::ssize(edgeLines));
        EXPECT_THAT(diagram, HasSubstr(Format("linkStyle %v stroke:#3366cc", dataEdgeIndex))) << diagram;
        auto warningEdgeLines = GetStyledMermaidEdgeLines(diagram, WarningLinkStyle);
        EXPECT_FALSE(warningEdgeLines.empty()) << diagram;
        for (const auto& line : warningEdgeLines) {
            EXPECT_THAT(line, HasSubstr("-->|"));
            EXPECT_THAT(line, HasSubstr("s_stm_2doutput__stream"));
        }
    }
}

TEST_F(TDescribeTest, BufferSizingWindowsUsePerSideSettingsWithoutFeedback)
{
    Prepare();
    FlowView->Feedback->PartitionJobStatuses.clear();
    Spec->Computations.clear();
    DynamicSpec->Computations.clear();
    auto producer = New<TComputationSpec>();
    producer->ComputationClassName = "NYT::NFlow::TPassthroughComputation";
    producer->OutputStreamIds.insert(TStreamId("stream"));
    producer->SourceStreams[TStreamId("source")] = New<TSourceSpec>();
    GetOrCrash(producer->SourceStreams, TStreamId("source"))->SourceClassName = TypeName<TRandomSource>();
    producer->StreamsDependency[TStreamId("stream")].insert(TStreamId("source"));
    Spec->Computations[TComputationId("producer")] = producer;
    auto consumer = New<TComputationSpec>();
    consumer->ComputationClassName = "NYT::NFlow::TPassthroughComputation";
    consumer->InputStreamIds.insert(TStreamId("stream"));
    consumer->TimerStreams[TStreamId("timer")] = New<TTimerSpec>();
    consumer->StreamsDependency[TStreamId("timer")].insert(TStreamId("stream"));
    Spec->Computations[TComputationId("consumer")] = consumer;
    auto secondConsumer = New<TComputationSpec>();
    secondConsumer->ComputationClassName = "NYT::NFlow::TPassthroughComputation";
    secondConsumer->InputStreamIds.insert(TStreamId("stream"));
    Spec->Computations[TComputationId("second_consumer")] = secondConsumer;
    auto secondConsumerDynamic = New<TDynamicComputationSpec>();
    secondConsumerDynamic->BatchDuration = TDuration::Seconds(7);
    DynamicSpec->Computations[TComputationId("second_consumer")] = secondConsumerDynamic;
    auto producerDynamic = New<TDynamicComputationSpec>();
    producerDynamic->BatchDuration = TDuration::Seconds(100);
    DynamicSpec->Computations[TComputationId("producer")] = producerDynamic;
    auto consumerDynamic = New<TDynamicComputationSpec>();
    consumerDynamic->BatchDuration = TDuration::Seconds(3);
    DynamicSpec->Computations[TComputationId("consumer")] = consumerDynamic;
    const auto& buffers = DynamicSpec->JobTracker->BufferStateManager;
    buffers->InputBuffer->MinDuration = TDuration::Seconds(1);
    buffers->InputBuffer->MaxDuration = TDuration::Seconds(100);
    buffers->InputBuffer->DurationMultiplier = 1;
    buffers->OutputBuffer->MinDuration = TDuration::Seconds(1);
    buffers->OutputBuffer->MaxDuration = TDuration::Seconds(6);
    buffers->OutputBuffer->DurationMultiplier = 2;
    auto describeEdges = [&] {
        TPipelineDescription result;
        for (const auto& [computationId, spec] : Spec->Computations) {
            RegisterStreams(Spec, computationId, result, result.Computations[computationId], TDescribeTraitsContext{});
        }

        FillExtendedStreams(FlowView, result);
        return result;
    };

    auto description = describeEdges();
    const auto& input = GetOrCrash(description.Computations, TComputationId("consumer")).ExtendedInputStreams.front();
    const auto& output = GetOrCrash(description.Computations, TComputationId("producer")).ExtendedOutputStreams.front();
    ASSERT_EQ(input.Messages.size(), 1u);
    ASSERT_EQ(output.Messages.size(), 1u);
    EXPECT_EQ(input.Messages.front().Text, "Buffers: stream");
    EXPECT_EQ(output.Messages.front().Text, "Buffers: stream");
    ASSERT_TRUE(input.Messages.front().MarkdownText);
    EXPECT_EQ(*input.Messages.front().MarkdownText, "Buffer sizing window: 3s (automatic); Batch duration: 3s");
    ASSERT_TRUE(output.Messages.front().MarkdownText);
    EXPECT_EQ(*output.Messages.front().MarkdownText, "Buffer sizing window: 6s (automatic); Cumulative batch duration: 107s");
    const auto& secondInput = GetOrCrash(description.Computations, TComputationId("second_consumer")).ExtendedInputStreams.front();
    EXPECT_TRUE(MessagesContain(secondInput.Messages, "Buffer sizing window: 7s (automatic)"));
    EXPECT_EQ(output.Messages.front().Level, ELogLevel::Info);
    EXPECT_FALSE(output.BackpressureDetected);
    EXPECT_TRUE(GetOrCrash(description.Computations, TComputationId("producer")).ExtendedSourceStreams.front().Messages.empty());
    EXPECT_TRUE(GetOrCrash(description.Computations, TComputationId("consumer")).ExtendedTimerStreams.front().Messages.empty());

    buffers->OutputBuffer->MinDuration.reset();
    description = describeEdges();
    EXPECT_TRUE(MessagesContain(GetOrCrash(description.Computations, TComputationId("producer")).ExtendedOutputStreams.front().Messages, "6s (configured)"));
    buffers->EnableV2 = false;
    description = describeEdges();
    EXPECT_TRUE(MessagesContain(GetOrCrash(description.Computations, TComputationId("consumer")).ExtendedInputStreams.front().Messages, "100s (configured)"));

    producer->ComputationClassName = "remote_custom_source";
    description = describeEdges();
    EXPECT_TRUE(MessagesContain(GetOrCrash(description.Computations, TComputationId("consumer")).ExtendedInputStreams.front().Messages, "Buffer sizing window"));

    consumer->ComputationClassName = "remote_custom_transform";
    description = describeEdges();
    EXPECT_TRUE(GetOrCrash(description.Computations, TComputationId("consumer")).ExtendedInputStreams.front().Messages.empty());
    EXPECT_TRUE(GetOrCrash(description.Computations, TComputationId("producer")).ExtendedOutputStreams.front().Messages.empty());
}

TEST_F(TDescribeTest, BlockedTimeShareReachesDescribeFromJobStatus)
{
    Prepare();

    // Charge a blocked-time share on one partition's output buffer, exactly the
    // way a worker reports it, and check it survives the whole aggregation path
    // into the rendered computation message.
    TPartitionId blockedPartitionId;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId != TComputationId("Computation_1")) {
            continue;
        }
        auto& jobStatus = FlowView->Feedback->PartitionJobStatuses[partitionId]->CurrentJobStatus;
        auto& limitStatus = (*(*jobStatus->mutable_output_limits())["output_buffer_bytes"].mutable_streams())["output_stream"];
        limitStatus.set_limit(100_MB);
        limitStatus.set_used(10_MB);
        limitStatus.set_blocked_time_share(0.75);
        blockedPartitionId = partitionId;
        break;
    }
    ASSERT_FALSE(blockedPartitionId == TPartitionId());

    for (const auto& [computationId, computationSpec] : Spec->Computations) {
        auto& computationDescription = Pipeline.Computations[computationId];
        RegisterStreams(Spec, computationId, Pipeline, computationDescription, TDescribeTraitsContext{});
    }
    FillGraphLimits(FlowView, GetComputationPartitionIntermediateDescriptions(FlowView), Pipeline);
    FillExtendedStreams(FlowView, Pipeline);

    const auto& computation = Pipeline.Computations.at(TComputationId("Computation_1"));
    const TMessage* message = nullptr;
    for (const auto& candidate : computation.Messages) {
        if (candidate.Text == "Stream buffers and backpressure") {
            message = &candidate;
        }
    }
    ASSERT_TRUE(message);
    EXPECT_EQ(message->Level, ELogLevel::Warning);
    EXPECT_THAT(*message->MarkdownText, HasSubstr("blocked_share=**0.75**"));
    EXPECT_THAT(*message->MarkdownText, HasSubstr(Format("backpressured_partition=%v", blockedPartitionId)));

    // The consumers of that stream see the producer's blocked share as their own
    // writer-side signal.
    auto writerShares = ComputeWriterBlockedTimeShares(Pipeline);
    const auto* share = writerShares.FindPtr(MakeStreamGraphId(TStreamId("output_stream")));
    ASSERT_TRUE(share);
    EXPECT_EQ(share->Share, 0.75);
    EXPECT_EQ(share->ExamplePartitionId, blockedPartitionId);
}

TEST_F(TDescribeTest, MermaidNodeIdsAreInjective)
{
    Prepare();
    // Valid sink names that a lossy encoding would merge.
    auto& computation = Spec->Computations["Computation_1"];
    for (const auto& sinkId : {"a-b", "a_b"}) {
        auto& sink = computation->Sinks[TSinkId(sinkId)] = New<TSinkSpec>();
        sink->SinkClassName = TypeName<TTestSink>();
        sink->InputStreamIds = {"output_stream"};
    }

    for (const auto& [computationId, computationSpec] : Spec->Computations) {
        auto& computationDescription = Pipeline.Computations[computationId];
        RegisterStreams(Spec, computationId, Pipeline, computationDescription, TDescribeTraitsContext{});
    }

    for (const auto& diagram : {BuildMermaidComputationsGraph(Pipeline), BuildMermaidUnrolledGraph(Pipeline)}) {
        EXPECT_THAT(diagram, HasSubstr("e_snk_2dComputation__1_2fa_2db[\\\"Computation_1/a-b")) << diagram;
        EXPECT_THAT(diagram, HasSubstr("e_snk_2dComputation__1_2fa__b[\\\"Computation_1/a_b")) << diagram;
        EXPECT_THAT(diagram, HasSubstr("s_stm_2doutput__stream --> e_snk_2dComputation__1_2fa_2db")) << diagram;
        EXPECT_THAT(diagram, HasSubstr("s_stm_2doutput__stream --> e_snk_2dComputation__1_2fa__b")) << diagram;
    }
}

TEST_F(TDescribeTest, SourceStreamLimitsReachDescribe)
{
    Prepare();

    // A source computation reports the read window of its source stream by the local stream id.
    TPartitionId limitedPartitionId;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId != TComputationId("Computation_3")) {
            continue;
        }

        auto& jobStatus = FlowView->Feedback->PartitionJobStatuses[partitionId]->CurrentJobStatus;
        auto& limitStatus = (*(*jobStatus->mutable_input_limits())["max_read_window_seconds"].mutable_streams())["Source"];
        limitStatus.set_limit(120);
        limitStatus.set_used(120);
        limitedPartitionId = partitionId;
        break;
    }

    ASSERT_FALSE(limitedPartitionId == TPartitionId());

    for (const auto& [computationId, computationSpec] : Spec->Computations) {
        auto& computationDescription = Pipeline.Computations[computationId];
        RegisterStreams(Spec, computationId, Pipeline, computationDescription, TDescribeTraitsContext{});
    }

    FillGraphLimits(FlowView, GetComputationPartitionIntermediateDescriptions(FlowView), Pipeline);
    FillExtendedStreams(FlowView, Pipeline);

    auto sourceStreamId = MakeStreamGraphId(MakeGlobalStreamId("Computation_3", "Source", Spec->Computations["Computation_3"]));
    const auto& computation = Pipeline.Computations.at(TComputationId("Computation_3"));
    const auto& stats = computation.InputLimitStats.at(sourceStreamId).at("max_read_window_seconds");
    EXPECT_EQ(stats.Max.Used, 120);
    EXPECT_EQ(stats.Max.Limit, 120);
    EXPECT_EQ(stats.MaxPartitionId, limitedPartitionId);

    ASSERT_EQ(computation.ExtendedSourceStreams.size(), 1u);
    EXPECT_EQ(computation.ExtendedSourceStreams[0].StreamGraphEntityId, sourceStreamId);
    EXPECT_TRUE(computation.ExtendedSourceStreams[0].BackpressureDetected);
    ASSERT_TRUE(computation.ExtendedSourceStreams[0].Messages[0].MarkdownText);
    const auto& details = *computation.ExtendedSourceStreams[0].Messages[0].MarkdownText;
    EXPECT_THAT(details, HasSubstr(Format("max_read_window_seconds{limit=2m, used=**100%%**, backpressured_partition=%v}", limitedPartitionId)));

    // The source edge is drawn with the limit and highlighted.
    auto diagram = BuildMermaidComputationsGraph(Pipeline);
    EXPECT_THAT(diagram, HasSubstr("max_read_window_seconds")) << diagram;
    // The read window is in seconds, not bytes.
    EXPECT_THAT(diagram, HasSubstr("limit=2m")) << diagram;
    EXPECT_THAT(diagram, Not(HasSubstr("limit=120B"))) << diagram;
    auto warningEdgeLines = GetStyledMermaidEdgeLines(diagram, WarningLinkStyle);
    bool hasWarningSourceEdge = std::ranges::any_of(warningEdgeLines, [] (const auto& line) {
        return line.find("max_read_window_seconds") != std::string::npos;
    });

    EXPECT_TRUE(hasWarningSourceEdge) << diagram;
}

TEST_F(TDescribeTest, AsyncProcessorBlockedTimeShareReachesDescribe)
{
    Prepare();

    // A job reports the saturated async processor that holds back a swift timer stream by the local
    // id of the stream; the limit type names the processor.
    TPartitionId blockedPartitionId;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId != TComputationId("Computation_1")) {
            continue;
        }
        auto& jobStatus = FlowView->Feedback->PartitionJobStatuses[partitionId]->CurrentJobStatus;
        auto& limitStatus = (*(*jobStatus->mutable_input_limits())[MakeAsyncProcessorLimitType("fetcher")].mutable_streams())["timer_stream"];
        limitStatus.set_blocked_time_share(0.6);
        blockedPartitionId = partitionId;
        break;
    }
    ASSERT_FALSE(blockedPartitionId == TPartitionId());

    for (const auto& [computationId, computationSpec] : Spec->Computations) {
        auto& computationDescription = Pipeline.Computations[computationId];
        RegisterStreams(Spec, computationId, Pipeline, computationDescription, TDescribeTraitsContext{});
    }
    FillGraphLimits(FlowView, GetComputationPartitionIntermediateDescriptions(FlowView), Pipeline);
    FillExtendedStreams(FlowView, Pipeline);

    auto timerStreamId = MakeStreamGraphId(MakeGlobalStreamId("Computation_1", "timer_stream", Spec->Computations["Computation_1"]));
    const auto& computation = Pipeline.Computations.at(TComputationId("Computation_1"));
    const auto& stats = computation.InputLimitStats.at(timerStreamId).at("async_processor/fetcher");
    EXPECT_EQ(stats.MaxBlockedTimeShare, 0.6);
    EXPECT_EQ(stats.MaxBlockedPartitionId, blockedPartitionId);

    ASSERT_EQ(computation.ExtendedTimerStreams.size(), 1u);
    EXPECT_EQ(computation.ExtendedTimerStreams[0].StreamGraphEntityId, timerStreamId);
    EXPECT_TRUE(computation.ExtendedTimerStreams[0].BackpressureDetected);
    ASSERT_TRUE(computation.ExtendedTimerStreams[0].Messages[0].MarkdownText);
    const auto& details = *computation.ExtendedTimerStreams[0].Messages[0].MarkdownText;
    EXPECT_THAT(details, HasSubstr(Format("async_processor/fetcher{blocked_share=**0.60**, backpressured_partition=%v}", blockedPartitionId)));

    const TMessage* message = nullptr;
    for (const auto& candidate : computation.Messages) {
        if (candidate.Text == "Stream buffers and backpressure") {
            message = &candidate;
        }
    }
    ASSERT_TRUE(message);
    EXPECT_EQ(message->Level, ELogLevel::Warning);
    // The entry is not a buffer: it has a blocked share and no limit.
    EXPECT_THAT(*message->MarkdownText, HasSubstr(Format("async_processor/fetcher{blocked_share=**0.60**, backpressured_partition=%v}", blockedPartitionId)));
}

TEST_F(TDescribeTest, FillStreamStatisticsMessages)
{
    Prepare();

    // Register streams into Pipeline so FillStreamStatisticsMessages has something to iterate over.
    for (const auto& [computationId, computationSpec] : Spec->Computations) {
        auto computationDescription = TPipelineComputationDescription();
        RegisterStreams(Spec, computationId, Pipeline, computationDescription, TDescribeTraitsContext{});
    }

    // Set speed statistics for "output_stream".
    {
        auto& stats = FlowView->State->SpeedStatistics.StreamSpeed1d[TStreamId("output_stream")];
        stats.ProcessedMessagesPerSecond = 42.5;
        stats.ProcessedBytesPerSecond = 12345.6;
    }

    // Set timestamp statistics for "output_stream".
    {
        auto& tsStats = FlowView->EphemeralState->MessageTransferingInfo->StreamTimestampStatistics[TStreamId("output_stream")];
        tsStats.AlignmentToEventTimestampBiasSum = 300;
        tsStats.MessageCount = 100;
    }

    FillStreamStatisticsMessages(FlowView, Pipeline);

    // "output_stream" should have a statistics message.
    ASSERT_TRUE(Pipeline.Streams.contains("output_stream"));
    const auto& streamMessages = Pipeline.Streams.at("output_stream").Messages;
    ASSERT_GE(streamMessages.size(), 1u);

    // Find the statistics message.
    const TMessage* statsMessage = nullptr;
    for (const auto& msg : streamMessages) {
        if (msg.Text == "Stream statistics") {
            statsMessage = &msg;
            break;
        }
    }
    ASSERT_NE(statsMessage, nullptr) << "No 'Stream statistics' message found";
    ASSERT_TRUE(statsMessage->MarkdownText.has_value());

    const auto& md = *statsMessage->MarkdownText;
    EXPECT_TRUE(md.find("messages/s") != std::string::npos) << md;
    EXPECT_TRUE(md.find("bytes/s") != std::string::npos) << md;
    EXPECT_TRUE(md.find("42.50") != std::string::npos) << md;
    EXPECT_TRUE(md.find("12345.60") != std::string::npos) << md;
    EXPECT_TRUE(md.find("Alignment bias") != std::string::npos) << md;
    EXPECT_TRUE(md.find("Message count") != std::string::npos) << md;
    EXPECT_TRUE(md.find("100") != std::string::npos) << md;

    // Streams without data should not have a statistics message.
    for (const auto& [streamIdStr, streamDescription] : Pipeline.Streams) {
        if (streamIdStr == "output_stream") {
            continue;
        }
        for (const auto& msg : streamDescription.Messages) {
            EXPECT_NE(msg.Text, "Stream statistics")
                << "Unexpected statistics message on stream " << streamIdStr.Underlying();
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

// Tests for BuildDeterministicTopologicalIndex.
// The function uses Kahn's algorithm with a sorted set, so independent nodes are always emitted in lexicographic order.

TEST(TBuildDeterministicTopologicalIndexTest, TopologicalOrderIsRespected)
{
    // Graph: a -> b -> d, a -> c -> d.
    // b and c are independent; b < c lexicographically, so b comes first.
    // Isolated vertex "z" is added as a key with no edges.
    // Since "b" < "c" < "z", order is: a=0, b=1, c=2, d=3, z=4.
    // (When "a" is processed, b and c become ready; z was ready from the start.
    //  ready = {b, c, z} -> pick b=1, then ready={c, z} -> pick c=2,
    //  then ready={d, z} -> pick d=3, then ready={z} -> pick z=4.)
    std::map<std::string, std::vector<std::string>> graph = {
        {"a", {"b", "c"}},
        {"b", {"d"}},
        {"c", {"d"}},
        {"d", {}},
        {"z", {}},
    };
    auto index = BuildDeterministicTopologicalIndex(graph);

    ASSERT_EQ(index.size(), 5u);

    // Topological constraints.
    EXPECT_LT(index.at("a"), index.at("b"));
    EXPECT_LT(index.at("a"), index.at("c"));
    EXPECT_LT(index.at("b"), index.at("d"));
    EXPECT_LT(index.at("c"), index.at("d"));

    // Exact deterministic positions (lexicographic tie-breaking).
    EXPECT_EQ(index.at("a"), 0u);
    EXPECT_EQ(index.at("b"), 1u);
    EXPECT_EQ(index.at("c"), 2u);
    EXPECT_EQ(index.at("d"), 3u);
    EXPECT_EQ(index.at("z"), 4u);
}

TEST(TBuildDeterministicTopologicalIndexTest, DeterministicAndStable)
{
    // Two independent chains: (p->q->r) and (x->y->z).
    // Roots p and x are both in-degree 0; p < x, so p goes first.
    // After p: q becomes ready, ready={q, x}, q < x, so q=1.
    // After q: r becomes ready, ready={r, x}, r < x, so r=2.
    // After r: ready={x}, x=3.
    // After x: y becomes ready, ready={y}, y=4.
    // After y: z becomes ready, ready={z}, z=5.
    // Isolated vertex "m" (m < p) is added as a key and goes first: m=0, then p=1, etc.
    std::map<std::string, std::vector<std::string>> graph = {
        {"m", {}},
        {"p", {"q"}},
        {"q", {"r"}},
        {"r", {}},
        {"x", {"y"}},
        {"y", {"z"}},
        {"z", {}},
    };

    auto index1 = BuildDeterministicTopologicalIndex(graph);
    auto index2 = BuildDeterministicTopologicalIndex(graph);

    // Must be identical across calls.
    EXPECT_EQ(index1, index2);

    ASSERT_EQ(index1.size(), 7u);

    // Topological constraints.
    EXPECT_LT(index1.at("p"), index1.at("q"));
    EXPECT_LT(index1.at("q"), index1.at("r"));
    EXPECT_LT(index1.at("x"), index1.at("y"));
    EXPECT_LT(index1.at("y"), index1.at("z"));

    // Exact deterministic positions.
    EXPECT_EQ(index1.at("m"), 0u); // Extra, isolated, lexicographically first.
    EXPECT_EQ(index1.at("p"), 1u);
    EXPECT_EQ(index1.at("q"), 2u);
    EXPECT_EQ(index1.at("r"), 3u);
    EXPECT_EQ(index1.at("x"), 4u);
    EXPECT_EQ(index1.at("y"), 5u);
    EXPECT_EQ(index1.at("z"), 6u);
}

////////////////////////////////////////////////////////////////////////////////

TEST_W(TDescribeTest, DescribeWorkerShowsGroups)
{
    WorkerCount = 0;
    Prepare();

    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = "[10.0.0.1]:81";
    worker->MonitoringAddress = "[10.0.0.1]:80";
    worker->IncarnationId = TIncarnationId(TGuid::Create());
    worker->Groups = {TWorkerGroupId("HEAVY_WORKER"), TWorkerGroupId("misc")};
    FlowView->State->Workers[worker->RpcAddress] = worker;

    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);
    JobManager->DistributeJobs(FlowView);
    FlowView->State->CommitMutation();

    auto workersDescription = DescribeWorkers(FlowView);
    ASSERT_EQ(workersDescription.Workers.size(), 1u);
    const auto expected = std::vector<TWorkerGroupId>{TWorkerGroupId("HEAVY_WORKER"), TWorkerGroupId("misc")};
    EXPECT_EQ(workersDescription.Workers[0].WorkerGroups, expected);
    EXPECT_EQ(workersDescription.Workers[0].Groups, expected);

    auto serialized = NYTree::ConvertToNode(workersDescription.Workers[0])->AsMap();
    EXPECT_TRUE(serialized->FindChild("groups"));
    EXPECT_TRUE(serialized->FindChild("worker_groups"));
}

TEST_W(TDescribeTest, DescribeWorkerWithIPv4Address)
{
    // Override the default worker address to use IPv4 format produced by FormatNetworkAddress.
    WorkerCount = 0;
    Prepare();

    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = "[10.0.0.1]:81";
    worker->MonitoringAddress = "[10.0.0.1]:80";
    worker->IncarnationId = TIncarnationId(TGuid::Create());
    FlowView->State->Workers[worker->RpcAddress] = worker;

    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);
    JobManager->DistributeJobs(FlowView);
    FlowView->State->CommitMutation();

    auto workersDescription = DescribeWorkers(FlowView);
    ASSERT_EQ(workersDescription.Workers.size(), 1u);
    EXPECT_EQ(workersDescription.Workers[0].Address, "[10.0.0.1]:81");

    auto description = DescribeWorker(FlowView, "[10.0.0.1]:81");
    EXPECT_EQ(description.Address, "[10.0.0.1]:81");
    EXPECT_EQ(description.MonitoringAddress, "[10.0.0.1]:80");

    EXPECT_EQ(description.MonitoringTag, "[10.0.0.1]");

    EXPECT_THAT(description.Address, testing::ContainsRegex(R"(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})"));
    EXPECT_THAT(description.Address, testing::Not(testing::HasSubstr("::")));
}

TEST_W(TDescribeTest, DescribePipelineShowsFlowCoreTargetNotSet)
{
    Prepare();
    auto description = DescribeStatus(/*controllerFlowCoreVersion*/ "");

    EXPECT_TRUE(MessagesContain(description.Messages, "Binary version (FlowCoreTarget): not set"))
        << "Messages:" << ConvertToYsonString(description.Messages).ToString();
}

TEST_W(TDescribeTest, DescribePipelineShowsFlowCoreTargetMatching)
{
    Prepare();
    FlowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(GetBinaryChecksum()), TestVersionProvider());

    auto description = DescribeStatus();

    EXPECT_TRUE(MessagesContain(description.Messages, "Flow binaries matching"))
        << "Messages:" << ConvertToYsonString(description.Messages).ToString();
}

TEST_W(TDescribeTest, DescribePipelineShowsControllerCommitInfo)
{
    Prepare();
    FlowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(std::string("mismatched_version")), TestVersionProvider());

    auto description = DescribeStatus();
    auto contains = [&] (const std::string& text) {
        return MessagesContain(description.Messages, text);
    };
    auto dump = [&] {
        return ConvertToYsonString(description.Messages).ToString();
    };

    const auto& buildInfo = GetFlowCoreBuildInfo();
    if (!buildInfo->IsEmpty()) {
        EXPECT_TRUE(contains("Controller build info:")) << "Messages:" << dump();
    }
    if (!buildInfo->CommitHash.empty()) {
#ifndef YT_INTERNAL_FLOW
        auto expectedCommit = "`" + buildInfo->CommitHash + "`";
#else
        auto expectedCommit = std::string(NInternalUrls::VcsCommitUrlPrefix) + buildInfo->CommitHash;
#endif
        EXPECT_TRUE(contains(expectedCommit)) << "Messages:" << dump();
    }
    if (buildInfo->SvnRevision > 0 && !buildInfo->CommitHash.empty()) {
#ifndef YT_INTERNAL_FLOW
        auto expectedRevision = "(`r" + std::to_string(buildInfo->SvnRevision) + "`)";
#else
        auto expectedRevision = std::string(NInternalUrls::VcsRevisionUrlPrefix) + std::to_string(buildInfo->SvnRevision);
#endif
        EXPECT_TRUE(contains(expectedRevision)) << "Messages:" << dump();
    }
    if (buildInfo->BuildTimestamp > 0) {
        EXPECT_TRUE(contains("* Built at: `")) << "Messages:" << dump();
    }
    if (!buildInfo->BuildHost.empty()) {
        EXPECT_TRUE(contains("* Built on: `" + buildInfo->BuildHost + "`")) << "Messages:" << dump();
    }
}

TEST_W(TDescribeTest, DescribePipelineUsesProvidedControllerBuildInfo)
{
    Prepare();
    FlowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(std::string("abc123 (commit hash)")), TestVersionProvider());

    auto buildInfo = New<TFlowCoreBuildInfo>();
    buildInfo->Author = "ui-test-user";
    buildInfo->Branch = "ui-test-branch";
    buildInfo->BuildHost = "localhost";
    buildInfo->BuildTimestamp = 1'000'000;

    auto nodeInfo = New<TNodeInfo>();
    nodeInfo->Name = "controller.example.net";
    nodeInfo->RpcAddress = "[::1]:9013";
    nodeInfo->FlowCoreVersion = GetBinaryChecksum();
    nodeInfo->CertificatePem = "pem";
    nodeInfo->CertificateSha256 = "sha256";

    auto deployInfo = New<TDeployInfo>();
    deployInfo->Type = EDeployType::Vanilla;
    deployInfo->Vanilla = New<TVanillaDeployInfo>();
    deployInfo->Vanilla->OperationId = "1-2-3-4";

    auto description = DescribePipeline({
        .FlowView = FlowView,
        .Logger = TLogger("test"),
        .StatusOnly = true,
        .ControllerFlowCoreVersion = GetBinaryChecksum(),
        .ControllerBuildInfo = buildInfo,
        .ControllerNodeInfo = nodeInfo,
        .DeployInfo = deployInfo,
    });

    EXPECT_TRUE(MessagesContain(description.Messages, "* Author: `ui-test-user`"));
    EXPECT_TRUE(MessagesContain(description.Messages, "ui-test-branch"));
    EXPECT_TRUE(MessagesContain(description.Messages, "* Built on: `localhost`"));
    EXPECT_TRUE(MessagesContain(description.Messages, "* Built at: `1970-01-12T13:46:40Z`"));

    EXPECT_EQ(description.FlowCoreTarget.Underlying(), "abc123 (commit hash)");
    ASSERT_TRUE(description.ControllerBuildInfo);
    EXPECT_EQ(*description.ControllerBuildInfo, *buildInfo);

    ASSERT_TRUE(description.ControllerNodeInfo);
    EXPECT_EQ(description.ControllerNodeInfo->Name, "controller.example.net");
    EXPECT_EQ(description.ControllerNodeInfo->RpcAddress, "[::1]:9013");
    EXPECT_EQ(description.ControllerNodeInfo->FlowCoreVersion, GetBinaryChecksum());
    EXPECT_FALSE(description.ControllerNodeInfo->CertificatePem);
    EXPECT_EQ(description.ControllerNodeInfo->CertificateSha256, "sha256");
    // The caller's node info is left intact.
    EXPECT_EQ(nodeInfo->CertificatePem, "pem");

    EXPECT_EQ(description.DeployInfo, deployInfo);
}

TEST_W(TDescribeTest, DescribePipelineShowsFlowCoreRevision)
{
    Prepare();
    FlowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(GetBinaryChecksum()), TestVersionProvider());

    auto buildInfo = New<TFlowCoreBuildInfo>();
    buildInfo->SvnRevision = 123;
    buildInfo->BaseSvnRevision = 456;
    auto describe = [&] {
        return DescribePipeline({
            .FlowView = FlowView,
            .Logger = TLogger("test"),
            .StatusOnly = true,
            .ControllerFlowCoreVersion = GetBinaryChecksum(),
            .ControllerBuildInfo = buildInfo,
        });
    };
    auto expectedMarkdown = [] (int revision) {
        auto revisionLink = NInternalUrls::VcsRevisionUrlPrefix.empty()
            ? Format("`r%v`", revision)
            : Format("[r%v](https://a.yandex-team.ru/arcadia/commit/r%v)", revision, revision);
        return revisionLink + " -- the base trunk revision of the FlowCore library, excluding commits from the user's branch.";
    };

    auto description = describe();
    bool found = false;
    for (int index = 1; index < std::ssize(description.Messages); ++index) {
        const auto& message = description.Messages[index];
        if (message.Text == "FlowCore library revision") {
            found = true;
            EXPECT_EQ(message.Level, ELogLevel::Info);
            EXPECT_EQ(description.Messages[index - 1].Text, "Flow binaries matching");
            EXPECT_THAT(message.MarkdownText, testing::Optional(testing::StrEq(expectedMarkdown(456))));
        }
    }
    EXPECT_TRUE(found);

    buildInfo->BaseSvnRevision = -1;
    EXPECT_FALSE(MessagesContain(describe().Messages, "FlowCore library revision"));

    buildInfo->BaseSvnRevision = 0;
    EXPECT_FALSE(MessagesContain(describe().Messages, "FlowCore library revision"));
}

TEST_W(TDescribeTest, DescribePipelineShowsFlowCoreTargetMismatch)
{
    Prepare();
    FlowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(std::string("mismatched_version")), TestVersionProvider());

    auto description = DescribeStatus();
    auto dump = [&] {
        return ConvertToYsonString(description.Messages).ToString();
    };

    EXPECT_TRUE(MessagesContain(description.Messages, "Binary version (FlowCoreTarget): `mismatched_version`")) << "Messages:" << dump();
    EXPECT_TRUE(MessagesContain(description.Messages, "Controller and Runner binary mismatch")) << "Messages:" << dump();
    EXPECT_TRUE(MessagesContain(description.Messages, "Rollout in progress?")) << "Messages:" << dump();

    bool foundError = false;
    for (const auto& msg : description.Messages) {
        if (msg.Text.starts_with("Controller and Runner binary mismatch")) {
            EXPECT_EQ(msg.Level, ELogLevel::Error);
            foundError = true;
        }
    }
    EXPECT_TRUE(foundError) << "Binary mismatch error message not found";
}

TEST_W(TDescribeTest, DescribePipelineShowsFlowCoreTargetMismatchedWorkers)
{
    Prepare();
    FlowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(GetBinaryChecksum()), TestVersionProvider());
    FlowView->EphemeralState->FlowCoreTargetMismatchedWorkers["old_version_1"] = {
        .ExampleAddress = "worker-old-1.net:81",
        .Count = 1,
    };
    FlowView->EphemeralState->FlowCoreTargetMismatchedWorkers["old_version_2"] = {
        .ExampleAddress = "worker-old-2.net:81",
        .Count = 1,
    };

    auto description = DescribeStatus();
    auto dump = [&] {
        return ConvertToYsonString(description.Messages).ToString();
    };

    EXPECT_TRUE(MessagesContain(description.Messages, "**Worker build info:**")) << "Messages:" << dump();

    bool foundError = false;
    for (const auto& msg : description.Messages) {
        if (msg.Text.find("Controller and Worker binary mismatch") != std::string::npos) {
            EXPECT_EQ(msg.Level, ELogLevel::Error);
            foundError = true;
        }
    }
    EXPECT_TRUE(foundError) << "Worker binary mismatch error message not found";
}

TEST_W(TDescribeTest, DescribePipelineShowsDeployStageLink)
{
    Prepare();

    EXPECT_FALSE(MessagesContain(DescribeStatus().Messages, "Deploy stage:"));

    const std::string url = "https://deploy.example.com/stages/my-stage/status?tab=pods";
    auto description = DescribeStatus(/*controllerFlowCoreVersion*/ GetBinaryChecksum(), url);
    EXPECT_TRUE(MessagesContain(description.Messages, "Deploy stage: [" + url + "](" + url + ")"))
        << "Messages:" << ConvertToYsonString(description.Messages).ToString();
}

TEST_W(TDescribeTest, DescribeWorkerShowsFlowCoreVersion)
{
    Prepare();

    auto workerIt = FlowView->State->Workers.begin();
    ASSERT_NE(workerIt, FlowView->State->Workers.end());
    workerIt->second->FlowCoreVersion = "test_flow_core_version_123";

    auto description = DescribeWorker(FlowView, workerIt->first);

    auto containsText = [] (const std::vector<TMessage>& messages, const std::string& text) {
        auto messagesStr = ConvertToYsonString(messages).ToString();
        return messagesStr.Contains(text);
    };

    EXPECT_TRUE(containsText(description.Messages, "test_flow_core_version_123"))
        << "Messages:" << ConvertToYsonString(description.Messages).ToString();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NDescribe
