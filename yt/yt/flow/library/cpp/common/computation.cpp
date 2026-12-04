#include "computation.h"

#include "computation_statistics.h"

#include "flow_view.h"
#include "message.h"
#include "spec.h"

namespace NYT::NFlow {

using namespace NApi;

////////////////////////////////////////////////////////////////////////////////

IClientPtr TComputationContextBase::GetClient() const
{
    THROW_ERROR_EXCEPTION_UNLESS(PipelinePath.GetCluster().has_value(), "Pipeline path must have cluster");
    return ClientsCache->GetClient(*PipelinePath.GetCluster());
}

IResourcePtr TComputationContextBase::GetStaticResource(const char resourceId[])
{
    return GetStaticResource(TResourceId(resourceId));
}

IResourcePtr TComputationContextBase::GetStaticResource(const TResourceId& resourceId)
{
    auto resource = GetOrDefault(StaticResources, resourceId);
    if (!resource) {
        THROW_ERROR_EXCEPTION("Static resource is not found")
            .With("resource_id", resourceId);
    }
    return resource;
}

////////////////////////////////////////////////////////////////////////////////

void IComputationRunContext::MarkPersisted(
    const std::vector<TInputMessageConstPtr>& messages)
{
    std::vector<TMessageId> messageIds;
    messageIds.reserve(messages.size());
    for (const auto& message : messages) {
        messageIds.push_back(message->MessageId);
    }
    MarkPersisted(std::span<const TMessageId>(messageIds));
}

void IComputationRunContext::MarkPersisted(TMessageId messageId)
{
    MarkPersisted(std::span<const TMessageId>(&messageId, 1));
}

void IComputationRunContext::MarkDeduplicated(
    const std::vector<TInputMessageConstPtr>& messages)
{
    std::vector<TMessageId> messageIds;
    messageIds.reserve(messages.size());
    for (const auto& message : messages) {
        messageIds.push_back(message->MessageId);
    }
    MarkDeduplicated(std::span<const TMessageId>(messageIds));
}

void IComputationRunContext::MarkDeduplicated(TMessageId messageId)
{
    MarkDeduplicated(std::span<const TMessageId>(&messageId, 1));
}

////////////////////////////////////////////////////////////////////////////////

void TComputationStatus::Register(TRegistrar registrar)
{
    registrar.Parameter("observed_keys", &TThis::ObservedKeys)
        .Default();
    registrar.Parameter("node_traverse", &TThis::NodeTraverse)
        .Default();
    registrar.Parameter("stream_reports", &TThis::StreamReports)
        .Default()
        .DontSerializeDefault();
    registrar.Parameter("inflight_history", &TThis::InflightHistory)
        .Default()
        .DontSerializeDefault();
    registrar.Parameter("processing_observation", &TThis::ProcessingObservation)
        .DontSerializeDefault()
        .Default();
    registrar.Parameter("partition_status", &TThis::PartitionStatus)
        .Default();
    registrar.Parameter("non_empty_iteration_count", &TThis::NonEmptyIterationCount)
        .Default();
    registrar.Parameter("epoch_part_times", &TThis::EpochPartTimes)
        .Default();
    registrar.Parameter("input_limits", &TThis::InputLimits)
        .Default();
    registrar.Parameter("output_limits", &TThis::OutputLimits)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TComputationPartitionStatus::Register(TRegistrar registrar)
{
    registrar.Parameter("computation_status", &TThis::ComputationStatus)
        .Default()
        .DontSerializeDefault();
    registrar.Parameter("active_source_status", &TThis::ActiveSourceStatus)
        .Default();
    registrar.Parameter("sink_statuses", &TThis::SinkStatuses)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void IComputation::SetInputProgress(THashMap<TStreamId, TStreamProgressPtr> /*inputStreams*/)
{
    THROW_ERROR_EXCEPTION("Computation does not support the InflightWindows progress mode");
}

void IComputation::TrimInflightHistory(NTransactionClient::TTimestamp /*timestamp*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void IComputation::TParametersBase::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void IComputation::TDynamicParametersBase::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void IComputation::TDynamicPartitionSpecBase::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
