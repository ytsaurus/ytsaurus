#include "job_tracker.h"

#include "bootstrap.h"
#include "config.h"
#include "controller_agent.h"
#include "operation.h"
#include "private.h"

#include <yt/yt/server/lib/controller_agent/helpers.h>
#include <yt/yt/server/lib/controller_agent/job_report.h>

#include <yt/yt/server/lib/controller_agent/proto/job_tracker_service.pb.h>

#include <yt/yt/server/lib/scheduler/exec_node_descriptor.h>
#include <yt/yt/server/lib/scheduler/helpers.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/core/concurrency/lease_manager.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/service_combiner.h>
#include <yt/yt/core/ytree/virtual.h>

#include <yt/yt/core/logging/log.h>

#include <library/cpp/yt/misc/variant.h>

#include <util/generic/hash_multi_map.h>

namespace NYT::NControllerAgent {

using namespace NConcurrency;
using namespace NScheduler;
using namespace NNodeTrackerClient;
using namespace NTracing;
using namespace NYTree;
using namespace NYson;
using namespace NServer;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, Logger, "JobTracker");
YT_DEFINE_LEAKY_GLOBAL(const NProfiling::TProfiler, JobTrackerProfiler, ControllerAgentProfiler().WithPrefix("/job_tracker"));
YT_DEFINE_LEAKY_GLOBAL(const NProfiling::TProfiler, NodeHeartbeatProfiler, JobTrackerProfiler().WithPrefix("/node_heartbeat"));
YT_DEFINE_LEAKY_GLOBAL(const NProfiling::TProfiler, SettleJobRequestProfiler, JobTrackerProfiler().WithPrefix("/settle_job"));

EJobStage JobStageFromJobState(EJobState jobState) noexcept
{
    switch (jobState) {
        case EJobState::Running:
        case EJobState::Waiting:
            return EJobStage::Running;
        case EJobState::Failed:
        case EJobState::Aborted:
        case EJobState::Completed:
            return EJobStage::Finished;
        default:
            YT_ABORT();
    }
}

std::vector<TJobId> CreateJobIdSampleForLogging(const std::vector<TStartedAllocationInfo>& allocations, int maxSampleSize)
{
    std::vector<TJobId> result;

    result.reserve(size(allocations));
    for (const auto& allocationInfo : allocations) {
        if (allocationInfo.StartedJobInfo) {
            result.push_back(allocationInfo.StartedJobInfo->JobId);

            if (ssize(result) >= maxSampleSize) {
                break;
            }
        }
    }

    return result;
}

std::vector<TJobId> CreateJobIdSampleForLogging(const std::vector<TJobToRelease>& jobs, int maxSampleSize)
{
    std::vector<TJobId> result;

    result.reserve(size(jobs));
    for (const auto& jobInfo : jobs) {
        result.push_back(jobInfo.JobId);

        if (ssize(result) >= maxSampleSize) {
            break;
        }
    }

    return result;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TJobTracker::TJobTrackerNodeOrchidService
    : public TVirtualMapBase
{
public:
    explicit TJobTrackerNodeOrchidService(const TJobTracker* jobTracker)
        : TVirtualMapBase(/*owningNode*/ nullptr)
        , JobTracker_(jobTracker)
    { }

    i64 GetSize() const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        return std::ssize(JobTracker_->RegisteredNodes_);
    }

    std::vector<std::string> GetKeys(i64 limit) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        std::vector<std::string> keys;
        keys.reserve(std::min(limit, GetSize()));
        for (const auto& [nodeId, nodeInfo] : JobTracker_->RegisteredNodes_) {
            if (std::ssize(keys) >= limit) {
                break;
            }

            keys.push_back(nodeInfo.NodeAddress);
        }

        return keys;
    }

    IYPathServicePtr FindItemService(const std::string& key) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        auto nodeIdIt = JobTracker_->NodeAddressToNodeId_.find(key);
        if (nodeIdIt == std::end(JobTracker_->NodeAddressToNodeId_)) {
            return nullptr;
        }

        auto nodeId = nodeIdIt->second;

        YT_VERIFY(JobTracker_->RegisteredNodes_.contains(nodeId));

        auto producer = TYsonProducer(BIND([
            jobTracker = JobTracker_,
            nodeId
        ] (IYsonConsumer* consumer) {
            auto nodeIt = jobTracker->RegisteredNodes_.find(nodeId);

            if (nodeIt == std::end(jobTracker->RegisteredNodes_)) {
                return;
            }

            const auto& nodeJobs = nodeIt->second.Jobs;

            BuildYsonFluently(consumer).BeginMap()
                .Item("jobs").DoMap([&] (TFluentMap fluent) {
                    for (const auto& [allocationId, allocationInfo] : nodeJobs.Allocations) {
                        if (const auto& runningJob = allocationInfo.GetRunningJob();
                            runningJob && runningJob->Confirmed) {
                            fluent
                                .Item(ToString(runningJob->JobId)).BeginMap()
                                .Item("operation_id").Value(allocationInfo.OperationId)
                                .Item("stage").Value(EJobStage::Running)
                            .EndMap();
                        }

                        for (const auto& [jobId, _] : allocationInfo.GetFinishedJobs()) {
                            fluent
                                .Item(ToString(jobId)).BeginMap()
                                .Item("operation_id").Value(allocationInfo.OperationId)
                                .Item("stage").Value(EJobStage::Finished)
                            .EndMap();
                        }
                    }
                })
                .Item("jobs_waiting_for_confirmation").DoMap([&] (TFluentMap fluent) {
                    for (const auto& [allocationId, allocationInfo] : nodeJobs.Allocations) {
                        if (const auto& runningJob = allocationInfo.GetRunningJob();
                            runningJob && !runningJob->Confirmed) {
                            fluent
                                .Item(ToString(runningJob->JobId)).BeginMap()
                                    .Item("operation_id").Value(allocationInfo.OperationId)
                                .EndMap();
                        }
                    }
                })
                .Item("jobs_to_release").DoMapFor(nodeJobs.JobsToRelease, [] (TFluentMap fluent, const auto& pair) {
                    const auto& [jobId, releaseFlags] = pair;

                    fluent
                        .Item(ToString(jobId)).BeginMap()
                            .Item("release_flags").Value(ToString(releaseFlags))
                        .EndMap();
                })
                .Item("jobs_to_abort").DoMapFor(nodeJobs.JobsToAbort, [] (TFluentMap fluent, const auto& pair) {
                    const auto& [jobId, jobToAbort] = pair;

                    fluent
                        .Item(ToString(jobId)).BeginMap()
                            .Item("abort_reason").Value(jobToAbort.AbortReason)
                            .Item("request_new_job").Value(jobToAbort.RequestNewJob)
                        .EndMap();
                })
            .EndMap();
        }));

        return IYPathService::FromProducerLazy(std::move(producer));
    }

private:
    const TJobTracker* const JobTracker_;
};

class TJobTracker::TJobTrackerAllocationOrchidService
    : public TVirtualMapBase
{
public:
    explicit TJobTrackerAllocationOrchidService(const TJobTracker* jobTracker)
        : TVirtualMapBase(/*owningNode*/ nullptr)
        , JobTracker_(jobTracker)
    { }

    i64 GetSize() const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        i64 size = 0;

        for (const auto& [nodeId, nodeInfo] : JobTracker_->RegisteredNodes_) {
            const auto& nodeJobs = nodeInfo.Jobs;
            size += ssize(nodeJobs.Allocations);
        }
        return size;
    }

    std::vector<std::string> GetKeys(i64 limit) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        std::vector<std::string> keys;
        keys.reserve(std::min(limit, GetSize()));
        for (const auto& [nodeId, nodeInfo] : JobTracker_->RegisteredNodes_) {
            const auto& nodeJobs = nodeInfo.Jobs;

            for (const auto& [allocationId, allocationInfo] : nodeJobs.Allocations) {
                if (std::ssize(keys) >= limit) {
                    return keys;
                }
                keys.push_back(ToString(allocationId));
            }
        }

        return keys;
    }

    IYPathServicePtr FindItemService(const std::string& key) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        auto allocationId = TAllocationId(TGuid::FromString(key));

        auto nodeId = NodeIdFromAllocationId(allocationId);

        auto nodeInfoIt = JobTracker_->RegisteredNodes_.find(nodeId);
        if (nodeInfoIt == std::end(JobTracker_->RegisteredNodes_)) {
            return nullptr;
        }

        TYsonString jobYson;

        const auto& nodeInfo = nodeInfoIt->second;
        const auto& nodeJobs = nodeInfo.Jobs;

        if (const auto* allocation = nodeJobs.FindAllocation(allocationId)) {
            jobYson = BuildYsonStringFluently().BeginMap()
                .Item("allocation_id").Value(allocation->AllocationId)
                .Item("operation_id").Value(allocation->OperationId)
                .Item("node_address").Value(nodeInfo.NodeAddress)
                .Item("finished").Value(allocation->IsFinished())
                .Item("jobs").BeginMap()
                    .Do([&] (TFluentMap fluent) {
                        if (const auto& runningJob = allocation->GetRunningJob()) {
                            fluent
                                .Item(ToString(runningJob->JobId)).BeginMap()
                                    .Item("stage").Value(
                                        runningJob->Confirmed
                                        ? FormatEnum(EJobStage::Running)
                                        : WaitingForConfirmationJobStage)
                                .EndMap();
                        }

                        for (const auto& [jobId, finishedJobInfo] : allocation->GetFinishedJobs()) {
                            fluent.Item(ToString(jobId)).BeginMap()
                                .Item("stage").Value(FormatEnum(EJobStage::Finished))
                            .EndMap();
                        }
                    })
                .EndMap()
                .Item("postponed_allocation_event").Value(ToString(allocation->GetPostponedEvent()))
                .OptionalItem(
                    "new_job_settling_barrier",
                    allocation->GetNewJobSettlingBarrier() ?
                    std::optional(ToString(*allocation->GetNewJobSettlingBarrier())) :
                    std::nullopt)
            .EndMap();
        }

        if (!jobYson) {
            return nullptr;
        }

        auto producer = TYsonProducer(BIND([yson = std::move(jobYson)] (IYsonConsumer* consumer) {
            consumer->OnRaw(yson);
        }));

        return IYPathService::FromProducer(std::move(producer));
    }

private:
    const TJobTracker* const JobTracker_;
};

class TJobTracker::TJobTrackerJobOrchidService
    : public TVirtualMapBase
{
public:
    explicit TJobTrackerJobOrchidService(const TJobTracker* jobTracker)
        : TVirtualMapBase(/*owningNode*/ nullptr)
        , JobTracker_(jobTracker)
    { }

    i64 GetSize() const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        i64 size = 0;

        for (const auto& [nodeId, nodeInfo] : JobTracker_->RegisteredNodes_) {
            const auto& nodeJobs = nodeInfo.Jobs;
            size += nodeJobs.GetJobCount() +
                nodeJobs.GetJobToConfirmCount() +
                std::ssize(nodeJobs.JobsToRelease) +
                std::ssize(nodeJobs.JobsToAbort);
        }
        return size;
    }

    std::vector<std::string> GetKeys(i64 limit) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        std::vector<std::string> keys;
        keys.reserve(std::min(limit, GetSize()));
        for (const auto& [nodeId, nodeInfo] : JobTracker_->RegisteredNodes_) {
            const auto& nodeJobs = nodeInfo.Jobs;

            for (const auto& [_, allocationInfo] : nodeJobs.Allocations) {
                if (std::ssize(keys) >= limit) {
                    break;
                }
                if (const auto& runningJob = allocationInfo.GetRunningJob()) {
                    keys.push_back(ToString(runningJob->JobId));
                }

                for (const auto& [jobId, _] : allocationInfo.GetFinishedJobs()) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }
                    keys.push_back(ToString(jobId));
                }
            }

            for (const auto& [jobId, _] : nodeJobs.JobsToAbort) {
                if (std::ssize(keys) >= limit) {
                    break;
                }
                keys.push_back(ToString(jobId));
            }

            for (const auto& [jobId, _] : nodeJobs.JobsToRelease) {
                if (std::ssize(keys) >= limit) {
                    break;
                }
                keys.push_back(ToString(jobId));
            }
        }

        return keys;
    }

    IYPathServicePtr FindItemService(const std::string& key) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        auto jobId = TJobId(TGuid::FromString(key));

        auto nodeId = NodeIdFromJobId(jobId);

        auto nodeInfoIt = JobTracker_->RegisteredNodes_.find(nodeId);
        if (nodeInfoIt == std::end(JobTracker_->RegisteredNodes_)) {
            return nullptr;
        }

        TYsonString jobYson;

        const auto& [
            nodeJobs,
            _,
            registrationId,
            nodeAddress,
            sequenceNumber
        ] = nodeInfoIt->second;

        if (const auto* allocation = nodeJobs.FindAllocation(jobId)) {
            std::optional<TString> jobStageString;
            if (allocation->HasRunningJob(jobId)) {
                if (allocation->GetRunningJob()->Confirmed) {
                    jobStageString = FormatEnum(EJobStage::Running);
                } else {
                    jobStageString = WaitingForConfirmationJobStage;
                }
            } else if (allocation->GetFinishedJobs().contains(jobId)) {
                jobStageString = FormatEnum(EJobStage::Finished);
            }

            if (jobStageString) {
                jobYson = BuildYsonStringFluently().BeginMap()
                    .Item("stage").Value(*jobStageString)
                    .Item("operation_id").Value(allocation->OperationId)
                    .Item("allocation_id").Value(allocation->AllocationId)
                    .Item("node_address").Value(nodeAddress)
                    .Item("postponed_allocation_event").Value(ToString(allocation->GetPostponedEvent()))
                .EndMap();
            }
        } else if (auto jobToAbortIt = nodeJobs.JobsToAbort.find(jobId);
            jobToAbortIt != std::end(nodeJobs.JobsToAbort))
        {
            jobYson = BuildYsonStringFluently().BeginMap()
                    .Item("stage").Value(AbortingJobStage)
                    .Item("abort_reason").Value(jobToAbortIt->second.AbortReason)
                    .Item("request_new_job").Value(jobToAbortIt->second.RequestNewJob)
                    .Item("node_address").Value(nodeAddress)
                    .Item("allocation_id").Value(AllocationIdFromJobId(jobId))
                .EndMap();
        } else if (auto jobToReleaseIt = nodeJobs.JobsToRelease.find(jobId);
            jobToReleaseIt != std::end(nodeJobs.JobsToRelease))
        {
            jobYson = BuildYsonStringFluently().BeginMap()
                    .Item("stage").Value(ReleasingJobStage)
                    .Item("release_flags").Value(ToString(jobToReleaseIt->second))
                    .Item("node_address").Value(nodeAddress)
                    .Item("allocation_id").Value(AllocationIdFromJobId(jobId))
                .EndMap();
        }

        if (!jobYson) {
            return nullptr;
        }

        auto producer = TYsonProducer(BIND([yson = std::move(jobYson)] (IYsonConsumer* consumer) {
            consumer->OnRaw(yson);
        }));

        return IYPathService::FromProducer(std::move(producer));
    }

private:
    const TJobTracker* const JobTracker_;
};

class TJobTracker::TJobTrackerOperationOrchidService
    : public TVirtualMapBase
{
public:
    explicit TJobTrackerOperationOrchidService(const TJobTracker* jobTracker)
        : TVirtualMapBase(/*owningNode*/ nullptr)
        , JobTracker_(jobTracker)
    { }

    i64 GetSize() const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        return std::ssize(JobTracker_->RegisteredOperations_);
    }

    std::vector<std::string> GetKeys(i64 limit) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        std::vector<std::string> keys;
        keys.reserve(std::min(limit, GetSize()));
        for (const auto& [operationId, operationInfo] : JobTracker_->RegisteredOperations_) {
            if (std::ssize(keys) >= limit) {
                break;
            }

            keys.push_back(ToString(operationId));
        }

        return keys;
    }

    IYPathServicePtr FindItemService(const std::string& key) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        auto operationId = TOperationId(TGuid::FromString(key));
        auto operationInfoIt = JobTracker_->RegisteredOperations_.find(operationId);
        if (operationInfoIt == std::end(JobTracker_->RegisteredOperations_)) {
            return nullptr;
        }

        const auto& operationInfo = operationInfoIt->second;

        auto traceContextGuard = CreateOperationTraceContextGuard(
            "JobTrackerOperationOrchidService",
            operationId);

        auto producer = TYsonProducer(BIND([
            jobsReady = operationInfo.JobsReady,
            suspended = operationInfo.Suspended,
            operationId,
            jobTracker = JobTracker_
        ] (IYsonConsumer* consumer) {
            BuildYsonFluently(consumer).BeginMap()
                .Item("jobs_ready").Value(jobsReady)
                .Item("suspended").Value(suspended)
                .Item("allocations").Do([&] (TFluentAny innerFluent) {
                    const auto& operationIt = jobTracker->RegisteredOperations_.find(operationId);

                    if (operationIt == std::end(jobTracker->RegisteredOperations_)) {
                        return;
                    }

                    innerFluent.DoListFor(operationIt->second.TrackedAllocationIds, [] (TFluentList fluent, TAllocationId allocationId) {
                        fluent
                            .Item().Value(allocationId);
                    });
                })
            .EndMap();
        }));

        return IYPathService::FromProducerLazy(std::move(producer));
    }

private:
    const TJobTracker* const JobTracker_;
};

class TJobTracker::TJobTrackerInflightSettleJobRequestsOrchidService
    : public TVirtualMapBase
{
public:
    explicit TJobTrackerInflightSettleJobRequestsOrchidService(const TJobTracker* jobTracker)
        : TVirtualMapBase(/*owningNode*/ nullptr)
        , JobTracker_(jobTracker)
    { }

    i64 GetSize() const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        return ssize(JobTracker_->SettleJobRequestInfos_);
    }

    std::vector<std::string> GetKeys(i64 limit) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        std::vector<std::string> keys;
        keys.reserve(std::min(limit, GetSize()));

        for (const auto& [allocationId, requestInfos] : JobTracker_->SettleJobRequestInfos_) {
            if (std::ssize(keys) >= limit) {
                return keys;
            }
            keys.push_back(ToString(allocationId));
        }

        return keys;
    }

    IYPathServicePtr FindItemService(const std::string& key) const override
    {
        YT_ASSERT_INVOKER_AFFINITY(JobTracker_->GetInvoker());

        auto allocationId = TAllocationId(TGuid::FromString(key));

        auto allocationIt = JobTracker_->SettleJobRequestInfos_.find(allocationId);
        if (allocationIt == JobTracker_->SettleJobRequestInfos_.end()) {
            return nullptr;
        }

        const auto& requestInfos = allocationIt->second;

        TYsonString allocationYson = BuildYsonStringFluently().BeginMap()
            .Item("allocation_id").Value(allocationId)
            .Item("requests").BeginList()
                .Do([&] (TFluentList fluent) {
                    for (const auto& [requestId, requestInfo] : requestInfos) {
                        fluent.Item().BeginMap()
                            .Item("request_id").Value(requestInfo.RequestId)
                            .Item("operation_id").Value(requestInfo.OperationId)
                            .OptionalItem("last_job_id", requestInfo.LastJobId)
                            .Item("stage").Value(requestInfo.Stage)
                            .Item("processing_start_time").Value(requestInfo.ProcessingStartTime)
                        .EndMap();
                    }
                })
            .EndList()
        .EndMap();

        auto producer = TYsonProducer(BIND([yson = std::move(allocationYson)] (IYsonConsumer* consumer) {
            consumer->OnRaw(yson);
        }));

        return IYPathService::FromProducer(std::move(producer));
    }

private:
    const TJobTracker* const JobTracker_;
};

////////////////////////////////////////////////////////////////////////////////

TJobTracker::TAllocationInfo*
TJobTracker::TNodeJobs::FindAllocation(TAllocationId allocationId)
{
    YT_VERIFY(allocationId);

    auto allocationIt = Allocations.find(allocationId);
    return allocationIt != end(Allocations) ? &allocationIt->second : nullptr;
}

TJobTracker::TAllocationInfo*
TJobTracker::TNodeJobs::FindAllocation(TJobId jobId)
{
    return FindAllocation(AllocationIdFromJobId(jobId));
}

const TJobTracker::TAllocationInfo*
TJobTracker::TNodeJobs::FindAllocation(TAllocationId allocationId) const
{
    YT_VERIFY(allocationId);

    auto allocationIt = Allocations.find(allocationId);
    return allocationIt != end(Allocations) ? &allocationIt->second : nullptr;
}

const TJobTracker::TAllocationInfo*
TJobTracker::TNodeJobs::FindAllocation(TJobId jobId) const
{
    return FindAllocation(AllocationIdFromJobId(jobId));
}

i64 TJobTracker::TNodeJobs::GetJobCount() const
{
    i64 count = 0;

    for (const auto& [_, allocationInfo] : Allocations) {
        count += ssize(allocationInfo.GetFinishedJobs()) + allocationInfo.GetRunningJob().has_value();
    }

    return count;
}

i64 TJobTracker::TNodeJobs::GetJobToConfirmCount() const
{
    i64 count = 0;

    for (const auto& [_, allocation] : Allocations) {
        if (const auto& runningJob = allocation.GetRunningJob();
            runningJob && !runningJob->Confirmed) {
            ++count;
        }
    }

    return count;
}

bool TJobTracker::TNodeInfo::CheckHeartbeatSequenceNumber(ui64 sequenceNumber)
{
    if (sequenceNumber == 0) {
        LastHeartbeatSequenceNumber = 0;
        return true;
    }

    if (sequenceNumber > LastHeartbeatSequenceNumber) {
        LastHeartbeatSequenceNumber = sequenceNumber;
        return true;
    }

    return false;
}

void TJobTracker::TOutBarrier::Release()
{
    Promise_.Set();
}

bool TJobTracker::TOutBarrier::IsEmpty() const
{
    return !Promise_;
}

void TJobTracker::TOutBarrier::Init()
{
    if (!Promise_) {
        Promise_ = NewPromise<void>();
    }
}

TJobTracker::TInBarrier::TInBarrier(const TOutBarrier& outBarrier)
    // NB(pogorelov): We must not cancel "out barrier" but should be able to cancel "in barrier".
    : Future_(outBarrier.Promise_.ToFuture().ToImmediatelyCancelable(/*propagateCancelation*/ false))
    , Id_(outBarrier.Id_)
    , OutBarrierCreationTime_(outBarrier.CreatedAt_)
{ }

template <NMpl::CInvocable<void(const TError&)> TCallback>
void TJobTracker::TInBarrier::Wait(TCallback&& onCanceled, const NLogging::TLogger& Logger) const
{
    if (Future_.IsSet()) {
        return;
    }

    auto callback = BIND([
        onCanceled = std::forward<TCallback>(onCanceled),
        Logger = Logger
    ] (const TError& error) mutable {
        if (error.IsOK()) {
            return;
        }

        if (error.GetCode() == NYT::EErrorCode::Canceled) {
            YT_TLOG_DEBUG("New job settling barrier cancelled")
                .With(error);
            std::forward<TCallback>(onCanceled)(error);
        } else {
            YT_TLOG_ALERT("Unexpected exception while waiting for new job settling barrier")
                .With(error);
        }
    });
    Future_.Subscribe(std::move(callback));

    // NB(pogorelov): Canceling request should not cancel barrier.
    WaitForFast(Future_.ToImmediatelyCancelable(/*propagateCancelation*/ false)).ThrowOnError();
}

void TJobTracker::TInBarrier::Cancel(const TError& error) const
{
    Future_.Cancel(error);
}

TJobTracker::TAllocationInfo::TAllocationInfo(
    TOperationId operationId,
    TAllocationId allocationId)
    : OperationId(operationId)
    , AllocationId(allocationId)
{
    YT_VERIFY(AllocationId);
    YT_VERIFY(OperationId);
}

bool TJobTracker::TAllocationInfo::IsEmpty() const noexcept
{
    return !RunningJob_ && FinishedJobs_.empty();
}

bool TJobTracker::TAllocationInfo::HasJob(TJobId jobId) const noexcept
{
    YT_VERIFY(jobId);

    return HasRunningJob(jobId) || FinishedJobs_.contains(jobId);
}

bool TJobTracker::TAllocationInfo::HasRunningJob(TJobId jobId) const noexcept
{
    YT_VERIFY(jobId);

    return RunningJob_.value_or(TRunningJobInfo{}).JobId == jobId;
}

std::optional<EJobStage> TJobTracker::TAllocationInfo::GetJobStage(TJobId jobId) const
{
    YT_VERIFY(jobId);

    if (HasRunningJob(jobId)) {
        return EJobStage::Running;
    }

    if (FinishedJobs_.contains(jobId)) {
        return EJobStage::Finished;
    }

    return std::nullopt;
}

bool TJobTracker::TAllocationInfo::ShouldBeRemoved() const noexcept
{
    return IsEmpty() && Finished_;
}

const std::optional<TJobTracker::TRunningJobInfo>& TJobTracker::TAllocationInfo::GetRunningJob() const
{
    return RunningJob_;
}

const THashMap<TJobId, TJobTracker::TFinishedJobInfo>& TJobTracker::TAllocationInfo::GetFinishedJobs() const
{
    return FinishedJobs_;
}

bool TJobTracker::TAllocationInfo::IsFinished() const noexcept
{
    return Finished_;
}

const std::optional<TSchedulerToAgentAllocationEvent>& TJobTracker::TAllocationInfo::GetPostponedEvent() const noexcept
{
    return PostponedAllocationEvent_;
}

void TJobTracker::TAllocationInfo::SetDisappearedFromNodeSince(TInstant from) noexcept
{
    YT_VERIFY(RunningJob_);

    RunningJob_->DisappearedFromNodeSince = from;
}

TJobTracker::TRequestedActionInfo& TJobTracker::TAllocationInfo::GetMutableRunningJobRequestedActionInfo() noexcept
{
    YT_VERIFY(RunningJob_);

    return RunningJob_->RequestedActionInfo;
}

void TJobTracker::TAllocationInfo::StartJob(TJobId jobId, bool confirmed)
{
    YT_VERIFY(jobId);
    YT_VERIFY(!RunningJob_);
    YT_VERIFY(!Finished_);

    RunningJob_.emplace(TRunningJobInfo{
        .JobId = jobId,
        .Confirmed = confirmed,
    });
}

bool TJobTracker::TAllocationInfo::ConfirmRunningJob() noexcept
{
    YT_VERIFY(RunningJob_);

    return !std::exchange(RunningJob_->Confirmed, true);
}

void TJobTracker::TAllocationInfo::FinishRunningJob() noexcept
{
    YT_VERIFY(RunningJob_);

    EmplaceOrCrash(
        FinishedJobs_,
        RunningJob_->JobId,
        TFinishedJobInfo());

    RunningJob_.reset();
}

void TJobTracker::TAllocationInfo::EraseRunningJobOrCrash()
{
    YT_VERIFY(RunningJob_);

    RunningJob_.reset();
}

bool TJobTracker::TAllocationInfo::EraseFinishedJob(TJobId jobId)
{
    return FinishedJobs_.erase(jobId);
}

TSchedulerToAgentAllocationEvent TJobTracker::TAllocationInfo::ConsumePostponedEventOrCrash()
{
    YT_VERIFY(PostponedAllocationEvent_);

    auto movedEvent = std::move(*PostponedAllocationEvent_);
    PostponedAllocationEvent_.reset();

    return movedEvent;
}

template <class TEventType>
TEventType TJobTracker::TAllocationInfo::ConsumePostponedEventOrCrash()
{
    auto event = ConsumePostponedEventOrCrash();

    return std::move(GetEventOrCrash<TEventType>(GetPtr(event)));
}

template <class TEvent>
TEvent& TJobTracker::TAllocationInfo::GetEventOrCrash(TNonNullPtr<TSchedulerToAgentAllocationEvent> event)
{
    auto* typedEvent = std::get_if<TEvent>(&event->EventSummary);
    YT_TLOG_FATAL_UNLESS(typedEvent, "Unexpected allocation event type")
        .With("Event", *event);
    return *typedEvent;
}

void TJobTracker::TAllocationInfo::SetNewJobSettlingBarrier(TInBarrier barrier)
{
    NewJobSettlingBarrier_ = std::move(barrier);
}

const std::optional<TJobTracker::TInBarrier>& TJobTracker::TAllocationInfo::GetNewJobSettlingBarrier() const
{
    return NewJobSettlingBarrier_;
}

void TJobTracker::TAllocationInfo::FinishAndClearJobs() noexcept
{
    RunningJob_.reset();
    FinishedJobs_.clear();
    Finished_ = true;

    if (auto barrier = GetNewJobSettlingBarrier()) {
        barrier->Cancel(TError("Allocation finished"));
    }
}

void TJobTracker::TAllocationInfo::Finish(TSchedulerToAgentAllocationEvent&& event)
{
    YT_TLOG_FATAL_IF(Finished_ || PostponedAllocationEvent_, "Event happened to already finished allocation")
        .With("AllocationId", AllocationId)
        .With("Finished", Finished_)
        .With("CurrentPostponedEvent", PostponedAllocationEvent_)
        .With("NodeId", NodeIdFromAllocationId(AllocationId))
        .With("NewEvent", event);

    Finished_ = true;
    PostponedAllocationEvent_ = std::move(event);

    if (auto barrier = GetNewJobSettlingBarrier()) {
        barrier->Cancel(TError("Allocation finished with event %v", GetPostponedEvent()));
    }
}

////////////////////////////////////////////////////////////////////////////////

TJobTracker::TJobTracker(TBootstrap* bootstrap, TJobReporterPtr jobReporter)
    : Bootstrap_(bootstrap)
    , JobReporter_(std::move(jobReporter))
    , Config_(bootstrap->GetConfig()->ControllerAgent->JobTracker)
    , ThreadPool_(CreateThreadPool(Config_->HeavyInvokerThreadCount, "JobTrackerHeavy"))
    , JobEventsControllerQueue_(bootstrap->GetConfig()->ControllerAgent->JobEventsControllerQueue)
    , HeartbeatProtoMessageBytes_(NodeHeartbeatProfiler().WithHot().Counter("/proto_message_bytes"))
    , HeartbeatTotalOutputDataStatisticsBytes_(NodeHeartbeatProfiler().WithHot().Counter("/data_statistics_bytes"))
    , HeartbeatTotalInputDataStatisticsBytes_(NodeHeartbeatProfiler().WithHot().Counter("/input_data_statistics_bytes"))
    , HeartbeatTotalDataStatisticsBytes_(NodeHeartbeatProfiler().WithHot().Counter("/total_data_statistics_bytes"))
    , HeartbeatStatisticsYsonBytes_(NodeHeartbeatProfiler().WithHot().Counter("/statistics_yson_bytes"))
    , HeartbeatEnqueuedControllerEvents_(NodeHeartbeatProfiler().WithHot().GaugeSummary("/enqueued_controller_events"))
    , SettleJobRequestWaitingOnBarriers_(SettleJobRequestProfiler().GaugeSummary("/settle_job_request_waiting_on_barriers"))
    , CancelledSettleJobRequestWaitingOnBarrierCount_(SettleJobRequestProfiler().WithHot().Counter("/cancelled_settle_job_request_waiting_on_barrier_count"))
    , HeartbeatCount_(NodeHeartbeatProfiler().WithHot().Counter("/count"))
    , StaleHeartbeatCount_(NodeHeartbeatProfiler().WithHot().Counter("/stale_count"))
    , ReceivedJobCount_(NodeHeartbeatProfiler().WithHot().Counter("/job_count"))
    , ReceivedUnknownOperationCount_(NodeHeartbeatProfiler().WithHot().Counter("/unknown_operation_count"))
    , ReceivedRunningJobCount_(NodeHeartbeatProfiler().WithHot().Counter("/running_job_count"))
    , ReceivedStaleRunningJobCount_(NodeHeartbeatProfiler().WithHot().Counter("/stale_running_job_count"))
    , ReceivedFinishedJobCount_(NodeHeartbeatProfiler().Counter("/finished_job_count"))
    , ReceivedDuplicatedFinishedJobCount_(NodeHeartbeatProfiler().WithHot().Counter("/duplicated_finished_job_count"))
    , ReceivedUnknownJobCount_(NodeHeartbeatProfiler().WithHot().Counter("/unknown_job_count"))
    , UnconfirmedJobCount_(NodeHeartbeatProfiler().WithHot().Counter("/unconfirmed_job_count"))
    , ConfirmedJobCount_(NodeHeartbeatProfiler().WithHot().Counter("/confirmed_job_count"))
    , DisappearedFromNodeJobAbortCount_(NodeHeartbeatProfiler().WithHot().Counter("/disappeared_from_node_job_count"))
    , JobAbortRequestCount_(JobTrackerProfiler().WithHot().Counter("/job_abort_request_count"))
    , JobReleaseRequestCount_(JobTrackerProfiler().WithHot().Counter("/job_release_request_count"))
    , JobInterruptionRequestCount_(JobTrackerProfiler().WithHot().Counter("/job_interruption_request_count"))
    , JobFailureRequestCount_(JobTrackerProfiler().WithHot().Counter("/job_failure_request_count"))
    , NodeRegistrationCount_(JobTrackerProfiler().WithHot().Counter("/node_registration_count"))
    , NodeUnregistrationCount_(JobTrackerProfiler().WithHot().Counter("/node_unregistration_count"))
    , ThrottledRunningJobEventCount_(NodeHeartbeatProfiler().WithHot().Counter("/throttled_running_job_event_count"))
    , ThrottledHeartbeatCount_(NodeHeartbeatProfiler().WithHot().Counter("/throttled_heartbeat_count"))
    , ThrottledOperationCount_(NodeHeartbeatProfiler().WithHot().Counter("/throttled_operation_count"))
    , WrongIncarnationRequestCount_(JobTrackerProfiler().WithHot().Counter("/wrong_incarnation_request_count"))
    , JobTrackerQueue_(New<NConcurrency::TActionQueue>("JobTracker"))
    , ExecNodes_(New<TRefCountedExecNodeDescriptorMap>())
    , OrchidService_(CreateOrchidService())
{
    auto hotProfiler = NodeHeartbeatProfiler().WithHot();
    for (auto jobStage : TEnumTraits<EJobStage>::GetDomainValues()) {
        for (int i = 0; i <= 1; ++i) {
            HeartbeatStatisticsBytes_[jobStage][i] = hotProfiler
                .WithTag("job_stage", FormatEnum(jobStage))
                .WithTag("known_jobs", i == 1 ? "true" : "false")
                .Counter("/statistics_bytes");
            HeartbeatJobResultBytes_[i] = hotProfiler
                .WithTag("known_jobs", i == 1 ? "true" : "false")
                .Counter("/job_result_bytes");
        }
    }

    constexpr int SupposedSettleJobRequestConcurrencyLimit = 10000;
    SettleJobRequestInfos_.reserve(SupposedSettleJobRequestConcurrencyLimit);
}

TFuture<void> TJobTracker::Initialize()
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

    auto cancelableInvoker = Bootstrap_->GetControllerAgent()->CreateCancelableInvoker(
        GetInvoker());

    // It is called in serialized invoker to prevent reordering with DoCleanup.
    return BIND(
        &TJobTracker::DoInitialize,
        MakeStrong(this),
        Passed(std::move(cancelableInvoker)))
        .AsyncVia(GetInvoker())
        .Run();
}

void TJobTracker::OnSchedulerConnected(TIncarnationId incarnationId)
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

    GetCancelableInvoker()->Invoke(BIND(
        &TJobTracker::SetIncarnationId,
        MakeStrong(this),
        incarnationId));
}

void TJobTracker::Cleanup()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    GetInvoker()->Invoke(BIND(
        &TJobTracker::DoCleanup,
        MakeStrong(this)));
}

void TJobTracker::ProcessHeartbeat(const TJobTracker::TCtxHeartbeatPtr& context)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto* request = &context->Request();

    auto incarnationId = FromProto<TIncarnationId>(request->controller_agent_incarnation_id());
    auto nodeDescriptor = FromProto<TNodeDescriptor>(request->node_descriptor());

    auto nodeId = FromProto<TNodeId>(request->node_id());

    if (nodeId == InvalidNodeId) {
        THROW_ERROR_EXCEPTION(
            "Invalid node id; node is likely offline");
    }

    if (!incarnationId) {
        WrongIncarnationRequestCount_.Increment();
        THROW_ERROR_EXCEPTION(
            NControllerAgent::EErrorCode::AgentDisconnected,
            "Controller agent disconnected");
    }

    std::shared_ptr<THashMap<TClusterName, bool>> clusterToNetworkBandwidthAvailability;
    if (request->has_cluster_network_bandwidth_availability()) {
        // Create non nullptr clusterToNetworkBandwidthAvailability for leader's heartbeat.
        clusterToNetworkBandwidthAvailability = std::make_shared<THashMap<TClusterName, bool>>();
        for (const auto& availability : request->cluster_network_bandwidth_availability().availability()) {
            const auto& clusterName = availability.cluster_name();
            (*clusterToNetworkBandwidthAvailability)[TClusterName(clusterName)] = availability.is_available();
        }

        YT_TLOG_DEBUG("Received cluster network bandwidth availability from leader")
            .With("NetworkAvailability", *clusterToNetworkBandwidthAvailability)
            .With("NodeId", nodeId)
            .With("NodeAddress", nodeDescriptor.GetDefaultAddress());
    }

    ProfileHeartbeatRequest(request);
    THashMap<TOperationId, std::vector<TJobEventSummary>> groupedJobSummaries;
    for (auto& job : *request->mutable_jobs()) {
        auto operationId = FromProto<TOperationId>(job.operation_id());

        auto traceContextGuard = CreateOperationTraceContextGuard(
            "ProcessHeartbeat",
            operationId);

        auto protoJobResultMessageBytes = job.result().ByteSizeLong();
        auto protoStatisticsMessageBytes = size(job.statistics());

        auto jobSummary = ParseJobSummary(&job, Logger());

        groupedJobSummaries[operationId].push_back(TJobEventSummary{
            .JobSummary = std::move(jobSummary),
            .ProtoJobResultMessageBytes = static_cast<i64>(protoJobResultMessageBytes),
            .ProtoStatisticsMessageBytes = static_cast<i64>(protoStatisticsMessageBytes)
        });
    }

    THashSet<TAllocationId> allocationIdsRunningOnNode;
    allocationIdsRunningOnNode.reserve(std::size(request->allocations()));

    for (const auto& allocationInfoProto : request->allocations()) {
        allocationIdsRunningOnNode.insert(
            FromProto<TAllocationId>(allocationInfoProto.allocation_id()));
    }

    auto unconfirmedJobs = NYT::FromProto<std::vector<TJobId>>(request->unconfirmed_job_ids());

    std::vector<TStoredJobInfo> storedJobs;
    storedJobs.reserve(std::size(request->stored_jobs()));
    for (const auto& storedJobProto : request->stored_jobs()) {
        storedJobs.push_back(TStoredJobInfo{
            .JobId = FromProto<TJobId>(storedJobProto.job_id()),
            .OperationId = FromProto<TOperationId>(storedJobProto.operation_id()),
        });
    }

    THeartbeatProcessingContext heartbeatProcessingContext{
        .RpcContext = context,
        .Logger = NControllerAgent::Logger()
            .WithTag("NodeId", nodeId)
            .WithTag("NodeAddress", nodeDescriptor.GetDefaultAddress()),
        .NodeAddress = nodeDescriptor.GetDefaultAddress(),
        .NodeId = nodeId,
        .IncarnationId = incarnationId,
        .Request = THeartbeatRequest{
            .GroupedJobSummaries = std::move(groupedJobSummaries),
            .AllocationIdsRunningOnNode = std::move(allocationIdsRunningOnNode),
            .UnconfirmedJobIds = std::move(unconfirmedJobs),
            .StoredJobs = std::move(storedJobs)
        },
        .ClusterToNetworkBandwidthAvailability = std::move(clusterToNetworkBandwidthAvailability),
    };

    BIND(
        &TJobTracker::DoProcessHeartbeat,
        Unretained(this),
        Passed(std::move(heartbeatProcessingContext)))
        .AsyncVia(GetCancelableInvokerOrThrow())
        .Run()
        .AsUnique().Subscribe(BIND([this, context] (TErrorOr<THeartbeatProcessingResult>&& heartbeatProcessingResultOrError) {
            if (!heartbeatProcessingResultOrError.IsOK()) {
                context->Reply(std::move(heartbeatProcessingResultOrError));
                return;
            }
            auto heartbeatProcessingResult = std::move(heartbeatProcessingResultOrError.Value());
            ProfileHeartbeatProperties(heartbeatProcessingResult.Counters);

            heartbeatProcessingResult.Context.RpcContext->Reply();
        })
            .Via(GetCurrentInvoker()));
}

void TJobTracker::SettleJob(const TJobTracker::TCtxSettleJobPtr& context)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto* request = &context->Request();
    auto* response = &context->Response();

    auto incarnationId = FromProto<TIncarnationId>(request->controller_agent_incarnation_id());
    auto nodeDescriptor = FromProto<TNodeDescriptor>(request->node_descriptor());

    auto nodeId = FromProto<TNodeId>(request->node_id());
    auto allocationId = FromProto<TAllocationId>(request->allocation_id());
    auto operationId = FromProto<TOperationId>(request->operation_id());
    std::optional<TJobId> lastJobId;
    if (request->has_last_job_id()) {
        lastJobId = FromProto<TJobId>(request->last_job_id());
    }

    if (nodeId == InvalidNodeId) {
        THROW_ERROR_EXCEPTION(
            "Invalid node id; node is likely offline");
    }

    THROW_ERROR_EXCEPTION_IF(
        !incarnationId,
        NControllerAgent::EErrorCode::AgentDisconnected,
        "Controller agent disconnected");

    auto Logger = NControllerAgent::Logger()
        .WithTag("NodeId", nodeId)
        .WithTag("NodeAddress", nodeDescriptor.GetDefaultAddress())
        .WithTag("OperationId", operationId)
        .WithTag("AllocationId", allocationId)
        .WithTag("LastJobId", lastJobId);

    TErrorOr<TJobStartInfo> jobInfoOrError;

    // We do not use cancelable invoker here for next reasons:
    // 1) All invokers we wait callbacks processed in are cancelable, so our request will be canceled (indirectly).
    // 2) We want guard destructors to be called from job invoker. (Here we rely on the fact that servers are never stopped via Shutdown.)
    SwitchTo(GetInvoker());

    {
        class TSettleJobRequestGuard
        {
        public:
            TSettleJobRequestGuard(
                TJobTracker& jobTracker,
                TAllocationId allocationId,
                TOperationId operationId,
                std::optional<TJobId> lastJobId,
                const TCtxSettleJobPtr& context)
                : JobTracker_(jobTracker)
                , AllocationId_(allocationId)
                , OperationId_(operationId)
                , LastJobId_(lastJobId)
            {
                YT_ASSERT_INVOKER_AFFINITY(JobTracker_.GetInvoker());

                AllocationInfosIt_ = JobTracker_.SettleJobRequestInfos_.emplace(allocationId, THashMultiMap<TGuid, TSettleJobRequestInfo>()).first;

                RequestInfoIt_ = JobTracker_.SettleJobRequestInfos_[allocationId].emplace(context->GetRequestId(), TSettleJobRequestInfo{
                    .RequestId = context->GetRequestId(),
                    .AllocationId = allocationId,
                    .OperationId = operationId,
                    .LastJobId = lastJobId,
                    .Stage = ESettleJobRequestStage::WaitingOnBarrier,
                    .RequestContext = context,
                });
            }

            ~TSettleJobRequestGuard()
            {
                YT_ASSERT_INVOKER_AFFINITY(JobTracker_.GetInvoker());

                JobTracker_.SettleJobRequestInfos_[AllocationId_].erase(RequestInfoIt_);
                if (JobTracker_.SettleJobRequestInfos_[AllocationId_].empty()) {
                    JobTracker_.SettleJobRequestInfos_.erase(AllocationInfosIt_);
                }
            }

            void SetStage(ESettleJobRequestStage stage)
            {
                YT_ASSERT_INVOKER_AFFINITY(JobTracker_.GetInvoker());

                RequestInfoIt_->second.Stage = stage;
            }

        private:
            TJobTracker& JobTracker_;
            TAllocationId AllocationId_;
            TOperationId OperationId_;
            std::optional<TJobId> LastJobId_;

            THashMultiMap<TGuid, TSettleJobRequestInfo>::iterator RequestInfoIt_;
            THashMap<TAllocationId, THashMultiMap<TGuid, TSettleJobRequestInfo>>::iterator AllocationInfosIt_;
        };

        TSettleJobRequestGuard SettleJobRequestGuard(*this, allocationId, operationId, lastJobId, context);

        THROW_ERROR_EXCEPTION_IF(
            !IncarnationId_,
            NControllerAgent::EErrorCode::AgentDisconnected,
            "Controller agent disconnected");

        if (incarnationId != IncarnationId_) {
            THROW_ERROR_EXCEPTION(
                NControllerAgent::EErrorCode::IncarnationMismatch,
                "Controller agent incarnation mismatch: expected %v, got %v)",
                IncarnationId_,
                incarnationId);
        }

        auto* nodeInfo = FindNodeInfo(nodeId);
        if (!nodeInfo) {
            YT_TLOG_INFO("Node is not registered in job tracker; skip settle job request");

            THROW_ERROR_EXCEPTION("Node is not registered in job tracker")
                .With("incarnation_id", IncarnationId_);
        }

        auto* allocationInfo = nodeInfo->Jobs.FindAllocation(allocationId);
        if (!allocationInfo) {
            YT_TLOG_INFO("Allocation is unknown; skip settle job request");

            THROW_ERROR_EXCEPTION("No such allocation %v", allocationId);
        }

        if (allocationInfo->IsFinished()) {
            YT_TLOG_INFO("Allocation is already finished; skip settle job request");

            THROW_ERROR_EXCEPTION("Allocation %v is already finished", allocationId);
        }

        WaitForNewSettleJobBarrier(*allocationInfo, Logger);

        auto operationIt = RegisteredOperations_.find(operationId);
        if (operationIt == std::end(RegisteredOperations_)) {
            YT_TLOG_INFO("Operation is not registered in job tracker; skip settle job request");

            THROW_ERROR_EXCEPTION("No such operation %v", operationId);
        }

        const auto& operationInfo = operationIt->second;

        auto operationController = operationInfo.OperationController.Lock();
        if (!operationController) {
            YT_TLOG_INFO("Operation controller is already reset, skip settle job request");

            THROW_ERROR_EXCEPTION("Operation %v controller is already reset", operationId);
        }

        if (!operationInfo.JobsReady) {
            YT_TLOG_INFO("Operation jobs are not ready yet, skip settle job request");

            THROW_ERROR_EXCEPTION("Operation %v jobs are not ready yet", operationId);
        }

        if (operationInfo.Suspended) {
            YT_TLOG_INFO("Operation is suspended, skip SettleJob request");

            THROW_ERROR_EXCEPTION("Operation %v is suspended", operationId);
        }

        SettleJobRequestGuard.SetStage(ESettleJobRequestStage::WaitingForController);

        auto asyncJobInfo = BIND(
            &IOperationController::SettleJob,
            operationController,
            allocationId,
            lastJobId)
            .AsyncVia(operationController->GetCancelableInvoker(EOperationControllerQueue::GetJobSpec))
            .Run();

        jobInfoOrError = WaitForFast(
            std::move(asyncJobInfo));

        if (Config_->TestingOptions) {
            SettleJobRequestGuard.SetStage(ESettleJobRequestStage::WaitingForDelay);
            MaybeDelay(Config_->TestingOptions->DelayInSettleJob);
        }

        // NB(pogorelov): Node may be unregistered concurrently.
        nodeInfo = FindNodeInfo(nodeId);
        if (!nodeInfo) {
            YT_TLOG_INFO("Node has been unregistered from job tracker during settle job request processing");

            THROW_ERROR_EXCEPTION("Node has been unregistered from job tracker during settle job request processing")
                .With("incarnation_id", IncarnationId_);
        }

        // NB(pogorelov): Allocation may finish concurrently.
        allocationInfo = nodeInfo->Jobs.FindAllocation(allocationId);
        if (!allocationInfo) {
            // Means that allocation has finished concurrently. Such a job will be aborted in controller.
            YT_TLOG_INFO("Allocation is unknown at the end of request processing; skip settle job request");

            THROW_ERROR_EXCEPTION("No such allocation %v", allocationId);
        }

        if (allocationInfo->IsFinished()) {
            YT_TLOG_INFO("Allocation is already finished; skip settle job request");

            THROW_ERROR_EXCEPTION("Allocation %v is already finished", allocationId);
        }

    }
    SwitchTo(NRpc::TDispatcher::Get()->GetHeavyInvoker());

    if (!jobInfoOrError.IsOK() || !jobInfoOrError.Value().JobSpecBlob) {
        auto error = !jobInfoOrError.IsOK()
            ? static_cast<TError>(jobInfoOrError)
            : TError("Controller returned empty job spec (has controller crashed?)");
        YT_TLOG_INFO("Failed to extract job spec")
            .With(error);

        ToProto(response->mutable_error(), error);

        context->Reply();

        return;
    }

    auto& jobInfo = jobInfoOrError.Value();
    ToProto(response->mutable_job_info()->mutable_job_id(), jobInfo.JobId);
    response->Attachments().push_back(std::move(jobInfo.JobSpecBlob));

    context->Reply();
}

TJobTrackerOperationHandlerPtr TJobTracker::RegisterOperation(
    TOperationId operationId,
    TWeakPtr<IOperationController> operationController)
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

    auto cancelableInvoker = GetCancelableInvoker();

    cancelableInvoker->Invoke(BIND(
        &TJobTracker::DoRegisterOperation,
        MakeStrong(this),
        operationId,
        Passed(std::move(operationController))));

    return New<TJobTrackerOperationHandler>(this, std::move(cancelableInvoker), operationId);
}

void TJobTracker::UnregisterOperation(
    TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

    GetCancelableInvoker()->Invoke(BIND(
        &TJobTracker::DoUnregisterOperation,
        MakeStrong(this),
        operationId));
}

void TJobTracker::UpdateExecNodes(TRefCountedExecNodeDescriptorMapPtr newExecNodes)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    GetInvoker()->Invoke(BIND(
        &TJobTracker::DoUpdateExecNodes,
        MakeStrong(this),
        Passed(std::move(newExecNodes))));
}

void TJobTracker::UpdateConfig(const TControllerAgentConfigPtr& config)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    GetInvoker()->Invoke(BIND(
        &TJobTracker::DoUpdateConfig,
        MakeStrong(this),
        config));
}

NYTree::IYPathServicePtr TJobTracker::GetOrchidService() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return OrchidService_;
}

IInvokerPtr TJobTracker::GetHeavyInvoker() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return ThreadPool_->GetInvoker();
}

void TJobTracker::ProfileHeartbeatRequest(const NProto::TReqHeartbeat* request)
{
    i64 totalOutputDataStatisticsSize = 0;
    i64 totalInputDataStatisticsSize = 0;
    i64 totalStatisticsYsonSize = 0;
    for (const auto& job : request->jobs()) {
        for (const auto& dataStatistics : job.output_data_statistics()) {
            totalOutputDataStatisticsSize += dataStatistics.ByteSizeLong();
        }
        if (job.has_total_input_data_statistics()) {
            totalInputDataStatisticsSize += job.total_input_data_statistics().ByteSizeLong();
        }
        totalStatisticsYsonSize += job.statistics().size();
    }

    HeartbeatProtoMessageBytes_.Increment(request->ByteSizeLong());
    HeartbeatTotalOutputDataStatisticsBytes_.Increment(totalOutputDataStatisticsSize);
    HeartbeatTotalInputDataStatisticsBytes_.Increment(totalInputDataStatisticsSize);
    HeartbeatTotalDataStatisticsBytes_.Increment(totalOutputDataStatisticsSize + totalInputDataStatisticsSize);
    HeartbeatStatisticsYsonBytes_.Increment(totalStatisticsYsonSize);
    HeartbeatCount_.Increment();
    ReceivedJobCount_.Increment(request->jobs_size());
}

void TJobTracker::AccountEnqueuedControllerEvent(int delta)
{
    auto newValue = EnqueuedControllerEventCount_.fetch_add(delta) + delta;
    HeartbeatEnqueuedControllerEvents_.Update(newValue);
}

void TJobTracker::ProfileHeartbeatProperties(const THeartbeatCounters& heartbeatCounters)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    ReceivedRunningJobCount_.Increment(heartbeatCounters.RunningJobCount);
    ReceivedStaleRunningJobCount_.Increment(heartbeatCounters.StaleRunningJobCount);
    ReceivedFinishedJobCount_.Increment(heartbeatCounters.FinishedJobCount);
    ReceivedDuplicatedFinishedJobCount_.Increment(heartbeatCounters.DuplicatedFinishedJobCount);
    ReceivedUnknownJobCount_.Increment(heartbeatCounters.UnknownJobCount);
    UnconfirmedJobCount_.Increment(heartbeatCounters.UnconfirmedJobCount);
    ConfirmedJobCount_.Increment(heartbeatCounters.ConfirmedJobCount);
    DisappearedFromNodeJobAbortCount_.Increment(heartbeatCounters.DisappearedFromNodeJobAbortCount);
    JobAbortRequestCount_.Increment(heartbeatCounters.JobAbortRequestCount);
    JobReleaseRequestCount_.Increment(heartbeatCounters.JobReleaseRequestCount);
    JobInterruptionRequestCount_.Increment(heartbeatCounters.JobInterruptionRequestCount);
    JobFailureRequestCount_.Increment(heartbeatCounters.JobFailureRequestCount);
    ThrottledRunningJobEventCount_.Increment(heartbeatCounters.ThrottledRunningJobEventCount);
    ThrottledHeartbeatCount_.Increment(heartbeatCounters.ThrottledRunningJobEventCount > 0);
    ThrottledOperationCount_.Increment(heartbeatCounters.ThrottledOperationCount);

    // Update statistics and result bytes with known_jobs tag
    for (auto isKnownJob : {true, false}) {
        int index = static_cast<int>(isKnownJob);

        for (auto jobStage : TEnumTraits<EJobStage>::GetDomainValues()) {
            auto statisticsBytes = heartbeatCounters.JobStatisticsMessageSizes[jobStage][index];
            HeartbeatStatisticsBytes_[jobStage][index].Increment(statisticsBytes);
        }

        auto resultBytes = heartbeatCounters.JobResultMessageSizes[index];
        HeartbeatJobResultBytes_[index].Increment(resultBytes);
    }
}

void TJobTracker::TOperationUpdatesProcessingContext::AddAllocationEvent(TSchedulerToAgentAllocationEvent&& event)
{
    if (auto* abortedEvent = std::get_if<TAbortedAllocationSummary>(&event.EventSummary)) {
        AbortedAllocations.push_back(std::move(*abortedEvent));
    } else {
        auto& finishedEvent = TAllocationInfo::GetEventOrCrash<TFinishedAllocationSummary>(GetPtr(event));
        FinishedAllocations.push_back(std::move(finishedEvent));
    }
}

IInvokerPtr TJobTracker::GetInvoker() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return JobTrackerQueue_->GetInvoker();
}

IInvokerPtr TJobTracker::TryGetCancelableInvoker() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return CancelableInvoker_.Acquire();
}

IInvokerPtr TJobTracker::GetCancelableInvoker() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto invoker = TryGetCancelableInvoker();
    YT_VERIFY(invoker);

    return invoker;
}

IInvokerPtr TJobTracker::GetCancelableInvokerOrThrow() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto invoker = TryGetCancelableInvoker();
    THROW_ERROR_EXCEPTION_IF(
        !invoker,
        NControllerAgent::EErrorCode::AgentDisconnected,
        "Job tracker disconnected");

    return invoker;
}

NYTree::IYPathServicePtr TJobTracker::CreateOrchidService() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto service = CreateCompositeMapService();

    service->AddChild("nodes", New<TJobTrackerNodeOrchidService>(this));

    service->AddChild("allocations", New<TJobTrackerAllocationOrchidService>(this));

    service->AddChild("jobs", New<TJobTrackerJobOrchidService>(this));

    service->AddChild("operations", New<TJobTrackerOperationOrchidService>(this));

    service->AddChild("inflight_settle_job_requests", New<TJobTrackerInflightSettleJobRequestsOrchidService>(this));

    return service->Via(GetInvoker());
}

void TJobTracker::DoUpdateConfig(const TControllerAgentConfigPtr& config)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    Config_ = config->JobTracker;
    JobEventsControllerQueue_ = config->JobEventsControllerQueue;

    ThreadPool_->SetThreadCount(Config_->HeavyInvokerThreadCount);
}

void TJobTracker::DoUpdateExecNodes(TRefCountedExecNodeDescriptorMapPtr newExecNodes)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    std::swap(newExecNodes, ExecNodes_);

    NRpc::TDispatcher::Get()->GetHeavyInvoker()->Invoke(
        BIND([oldExecNodesToDestroy = std::move(newExecNodes)] {}));
}

TJobTracker::THeartbeatProcessingResult TJobTracker::DoProcessHeartbeat(
    THeartbeatProcessingContext heartbeatProcessingContext)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    THROW_ERROR_EXCEPTION_IF(
        !IncarnationId_,
        NControllerAgent::EErrorCode::AgentDisconnected,
        "Controller agent disconnected");

    if (heartbeatProcessingContext.IncarnationId != IncarnationId_) {
        WrongIncarnationRequestCount_.Increment();
        THROW_ERROR_EXCEPTION(
            NControllerAgent::EErrorCode::IncarnationMismatch,
            "Controller agent incarnation mismatch: expected %v, got %v)",
            IncarnationId_,
            heartbeatProcessingContext.IncarnationId);
    }

    auto* request = &heartbeatProcessingContext.RpcContext->Request();

    TForbidContextSwitchGuard guard;

    auto& nodeInfo = UpdateOrRegisterNode(
        heartbeatProcessingContext.NodeId,
        heartbeatProcessingContext.NodeAddress);

    if (Config_->CheckNodeHeartbeatSequenceNumber && request->has_sequence_number()) {
        if (!nodeInfo.CheckHeartbeatSequenceNumber(request->sequence_number())) {
            StaleHeartbeatCount_.Increment();
        }
    }

    THeartbeatProcessingResult heartbeatProcessingResult{};
    THashMap<TOperationId, TOperationUpdatesProcessingContext> operationIdToUpdatesProcessingContext;
    operationIdToUpdatesProcessingContext.reserve(std::size(heartbeatProcessingContext.Request.GroupedJobSummaries));

    DoProcessJobInfosInHeartbeat(
        GetPtr(operationIdToUpdatesProcessingContext),
        GetPtr(nodeInfo),
        GetPtr(heartbeatProcessingContext),
        GetPtr(heartbeatProcessingResult));

    DoProcessAllocationsInHeartbeat(
        GetPtr(operationIdToUpdatesProcessingContext),
        GetPtr(nodeInfo),
        GetPtr(heartbeatProcessingContext),
        GetPtr(heartbeatProcessingResult));

    if (heartbeatProcessingContext.ClusterToNetworkBandwidthAvailability) {
        Bootstrap_->GetControllerAgent()->UpdateClusterToNetworkBandwidthAvailability(
            heartbeatProcessingContext.ClusterToNetworkBandwidthAvailability);
    }

    heartbeatProcessingResult.Context = std::move(heartbeatProcessingContext);

    ProcessOperationContexts(std::move(operationIdToUpdatesProcessingContext));

    return heartbeatProcessingResult;
}

void TJobTracker::DoProcessUnconfirmedJobsInHeartbeat(
    TNonNullPtr<THashMap<TOperationId, TOperationUpdatesProcessingContext>> operationIdToUpdatesProcessingContext,
    TNonNullPtr<TNodeInfo> nodeInfo,
    TNonNullPtr<THeartbeatProcessingContext> heartbeatProcessingContext,
    TNonNullPtr<THeartbeatProcessingResult> heartbeatProcessingResult)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto& heartbeatCounters = heartbeatProcessingResult->Counters;
    auto& nodeJobs = nodeInfo->Jobs;

    for (auto jobId : heartbeatProcessingContext->Request.UnconfirmedJobIds) {
        auto allocationIt = nodeJobs.Allocations.find(AllocationIdFromJobId(jobId));
        if (allocationIt == std::end(nodeJobs.Allocations)) {
            continue;
        }

        auto& allocation = allocationIt->second;

        if (allocation.HasRunningJob(jobId) && !allocation.GetRunningJob()->Confirmed) {
            auto operationId = allocation.OperationId;

            auto& context = AddOperationUpdatesProcessingContext(
                operationIdToUpdatesProcessingContext,
                heartbeatProcessingContext,
                heartbeatProcessingResult,
                operationId);

            const auto& Logger = context.OperationLogger;

            YT_TLOG_INFO("Job unconfirmed; aborting it")
                .With("JobId", jobId)
                .With("AllocationId", allocation.AllocationId);

            if (context.OperationController) {
                context.JobsToAbort.push_back(TJobToAbort{
                    .JobId = jobId,
                    .AbortReason = EAbortReason::Unconfirmed,
                });
            }

            allocation.EraseRunningJobOrCrash();

            if (auto allocationInfo = EraseAllocationIfNeeded(nodeJobs, allocationIt);
                allocationInfo && allocationInfo->GetPostponedEvent())
            {
                YT_TLOG_INFO("Processing postponed allocation event")
                    .With("AllocationId", allocationInfo->AllocationId)
                    .With("AllocationEvent", allocationInfo->GetPostponedEvent());

                if (context.OperationController) {
                    context.AddAllocationEvent(allocationInfo->ConsumePostponedEventOrCrash());
                }
            }
        }
    }

    heartbeatCounters.UnconfirmedJobCount = std::ssize(heartbeatProcessingContext->Request.UnconfirmedJobIds);
}

THashSet<TJobId> TJobTracker::DoProcessAbortedAndReleasedJobsInHeartbeat(
    TNonNullPtr<TNodeInfo> nodeInfo,
    TNonNullPtr<THeartbeatProcessingContext> heartbeatProcessingContext,
    TNonNullPtr<THeartbeatProcessingResult> heartbeatProcessingResult)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto* response = &heartbeatProcessingContext->RpcContext->Response();
    auto& heartbeatCounters = heartbeatProcessingResult->Counters;
    auto& nodeJobs = nodeInfo->Jobs;

    THashSet<TJobId> jobsToSkip;
    jobsToSkip.reserve(std::size(nodeJobs.JobsToAbort) + std::size(nodeJobs.JobsToRelease));

    for (const auto& [jobId, jobToAbort] : nodeJobs.JobsToAbort) {
        EmplaceOrCrash(jobsToSkip, jobId);

        YT_TLOG_INFO("Request node to abort job")
            .With("JobId", jobId)
            .With("AbortReason", jobToAbort.AbortReason)
            .With("RequestNewJob", jobToAbort.RequestNewJob);
        NProto::ToProto(
            response->add_jobs_to_abort(),
            jobToAbort);
        ++heartbeatCounters.JobAbortRequestCount;
    }

    nodeJobs.JobsToAbort.clear();

    {
        std::vector<TJobId> releasedJobs;
        releasedJobs.reserve(std::size(nodeJobs.JobsToRelease));
        for (const auto& [jobId, releaseFlags] : nodeJobs.JobsToRelease) {
            // NB(pogorelov): Sometimes we abort job and release it immediately. Node might release such jobs by itself, but it is less flexible.
            if (auto [it, inserted] = jobsToSkip.emplace(jobId); !inserted) {
                continue;
            }

            releasedJobs.push_back(jobId);

            YT_TLOG_INFO("Request node to remove job")
                .With("JobId", jobId)
                .With("ReleaseFlags", releaseFlags);
            ToProto(
                response->add_jobs_to_remove(),
                TJobToRelease{
                    .JobId = jobId,
                    .ReleaseFlags = releaseFlags,
                });
            ++heartbeatCounters.JobReleaseRequestCount;
        }

        for (auto jobId : releasedJobs) {
            EraseOrCrash(nodeJobs.JobsToRelease, jobId);
        }
    }

    return jobsToSkip;
}

void TJobTracker::DoProcessJobInfosInHeartbeat(
    TNonNullPtr<THashMap<TOperationId, TOperationUpdatesProcessingContext>> operationIdToUpdatesProcessingContext,
    TNonNullPtr<TNodeInfo> nodeInfo,
    TNonNullPtr<THeartbeatProcessingContext> heartbeatProcessingContext,
    TNonNullPtr<THeartbeatProcessingResult> heartbeatProcessingResult)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto* response = &heartbeatProcessingContext->RpcContext->Response();
    auto& heartbeatCounters = heartbeatProcessingResult->Counters;
    auto& nodeJobs = nodeInfo->Jobs;

    DoProcessUnconfirmedJobsInHeartbeat(
        operationIdToUpdatesProcessingContext,
        nodeInfo,
        heartbeatProcessingContext,
        heartbeatProcessingResult);

    auto jobsToSkip = DoProcessAbortedAndReleasedJobsInHeartbeat(
        nodeInfo,
        heartbeatProcessingContext,
        heartbeatProcessingResult);

    for (auto& [operationId, jobSummaries] : heartbeatProcessingContext->Request.GroupedJobSummaries) {
        auto traceContextGuard = CreateOperationTraceContextGuard(
            "ProcessJobSummaries",
            operationId);

        auto& operationUpdatesProcessingContext = AddOperationUpdatesProcessingContext(
            operationIdToUpdatesProcessingContext,
            heartbeatProcessingContext,
            heartbeatProcessingResult,
            operationId,
            /*createBarrier:*/ true);
        if (!operationUpdatesProcessingContext.OperationController) {
            continue;
        }

        operationUpdatesProcessingContext.JobSummaries.reserve(std::size(jobSummaries));
        operationUpdatesProcessingContext.JobsToAbort.reserve(
            std::size(nodeJobs.Allocations) +
            std::size(operationUpdatesProcessingContext.JobsToAbort));

        bool shouldSkipRunningJobEvents = operationUpdatesProcessingContext.OperationController->ShouldSkipRunningJobEvents();
        bool throttledAnyEvents = false;

        for (auto& jobSummary : jobSummaries) {
            auto jobId = jobSummary.JobSummary->Id;

            // Skip jobs that are already being aborted or released.
            if (jobsToSkip.contains(jobId)) {
                continue;
            }

            auto Logger = operationUpdatesProcessingContext.OperationLogger.WithTag("JobId", jobId);

            const auto newJobStage = JobStageFromJobState(jobSummary.JobSummary->State);

            auto increaseJobMessageSizes = [&] (bool isKnownJob) {
                int index = static_cast<int>(isKnownJob);
                heartbeatCounters.JobStatisticsMessageSizes[newJobStage][index] += jobSummary.ProtoStatisticsMessageBytes;
                heartbeatCounters.JobResultMessageSizes[index] += jobSummary.ProtoJobResultMessageBytes;
            };

            if (auto allocationIt = nodeJobs.Allocations.find(AllocationIdFromJobId(jobId));
                allocationIt != end(nodeJobs.Allocations))
            {
                auto& allocation = allocationIt->second;
                if (auto currentJobStage = allocation.GetJobStage(jobId)) {
                    bool wasJobEventThrottled = !HandleJobInfo(
                        allocationIt,
                        *currentJobStage,
                        GetPtr(operationUpdatesProcessingContext),
                        response,
                        GetPtr(jobSummary.JobSummary),
                        Logger,
                        GetPtr(heartbeatCounters),
                        shouldSkipRunningJobEvents);
                    throttledAnyEvents |= wasJobEventThrottled;

                    increaseJobMessageSizes(/*isKnownJob:*/ true);

                    // NB(pogorelov): We store jobs only if event is not throttled.
                    // (Actually, for now we never throttle finish jobs at all.)
                    if (!wasJobEventThrottled) {
                        YT_VERIFY(!operationUpdatesProcessingContext.ContextProcessedBarrier.IsEmpty());
                        if (!allocation.IsFinished() && newJobStage == EJobStage::Finished) {
                            allocation.SetNewJobSettlingBarrier(operationUpdatesProcessingContext.ContextProcessedBarrier);
                        }
                    }

                    continue;
                }
            }

            // Remove or abort unknown job.

            bool shouldAbortJob = newJobStage == EJobStage::Running;

            increaseJobMessageSizes(/*isKnownJob:*/ false);

            YT_TLOG_INFO("Requesting node to discard unknown job")
                .With("Action", shouldAbortJob ? "abort" : "remove")
                .With("JobState", jobSummary.JobSummary->State);

            ++heartbeatCounters.UnknownJobCount;

            if (shouldAbortJob) {
                ++heartbeatCounters.JobAbortRequestCount;
                NProto::ToProto(
                    response->add_jobs_to_abort(),
                    TJobToAbort{
                        .JobId = jobId,
                        .AbortReason = EAbortReason::JobNotKnown,
                    });
                ReportUnknownJobInArchive(jobId, operationId, nodeInfo->NodeAddress);
            } else {
                ++heartbeatCounters.JobReleaseRequestCount;
                ToProto(
                    response->add_jobs_to_remove(),
                    TJobToRelease{
                        .JobId = jobId,
                    });
            }
        }

        heartbeatCounters.ThrottledOperationCount += throttledAnyEvents;
    }

    for (const auto& storedJobInfo : heartbeatProcessingContext->Request.StoredJobs) {
        auto operationIt = RegisteredOperations_.find(storedJobInfo.OperationId);
        if (operationIt == end(RegisteredOperations_)) {
            ToProto(response->add_unknown_operation_ids(), storedJobInfo.OperationId);
            ++heartbeatCounters.UnknownOperationCount;
            continue;
        }

        if (auto& operationInfo = operationIt->second;
            !operationInfo.JobsReady)
        {
            YT_TLOG_INFO("Operation jobs are not ready yet; skip handling stored job")
                .With("JobId", storedJobInfo.JobId)
                .With("OperationId", storedJobInfo.OperationId);
            continue;
        }

        auto allocationIt = nodeJobs.Allocations.find(AllocationIdFromJobId(storedJobInfo.JobId));
        if (allocationIt != end(nodeJobs.Allocations) && allocationIt->second.HasJob(storedJobInfo.JobId)) {
            const auto& allocation = allocationIt->second;
            YT_TLOG_FATAL_IF(
                allocation.HasRunningJob(storedJobInfo.JobId) && allocation.GetRunningJob()->Confirmed,
                "Stored job confirmed but considered running")
                .With("JobId", storedJobInfo.JobId)
                .With("OperationId", storedJobInfo.OperationId);

            YT_TLOG_DEBUG("Node reported known stored job")
                .With("OperationId", storedJobInfo.OperationId)
                .With("JobId", storedJobInfo.JobId);
            ToProto(
                response->add_jobs_to_store(),
                TJobToStore{
                    .JobId = storedJobInfo.JobId,
                });
        } else {
            // Job is not running, tell the node to remove it.
            YT_TLOG_DEBUG("Node reported unknown stored job, requesting removal")
                .With("OperationId", storedJobInfo.OperationId)
                .With("JobId", storedJobInfo.JobId);
            ToProto(
                response->add_jobs_to_remove(),
                TJobToRelease{
                    .JobId = storedJobInfo.JobId,
                });
            ++heartbeatCounters.JobReleaseRequestCount;
        }
    }
}

void TJobTracker::DoProcessAllocationsInHeartbeat(
    TNonNullPtr<THashMap<TOperationId, TOperationUpdatesProcessingContext>> operationIdToUpdatesProcessingContext,
    TNonNullPtr<TNodeInfo> nodeInfo,
    TNonNullPtr<THeartbeatProcessingContext> heartbeatProcessingContext,
    TNonNullPtr<THeartbeatProcessingResult> heartbeatProcessingResult)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto* response = &heartbeatProcessingContext->RpcContext->Response();
    auto& heartbeatCounters = heartbeatProcessingResult->Counters;
    auto& nodeJobs = nodeInfo->Jobs;

    auto now = TInstant::Now();

    THashMap<TOperationInfo*, std::vector<TNodeJobs::TAllocationIterator>> operationInfoToAllocationsToTryToErase;
    for (auto allocationIt = begin(nodeJobs.Allocations); allocationIt != end(nodeJobs.Allocations); ++allocationIt) {
        auto& [allocationId, allocation] = *allocationIt;

        bool shouldTryErase = false;
        auto addAllocationToTryToErase = [&] (TNodeJobs::TAllocationIterator allocationIt, TOperationInfo* operationInfo) {
            if (!std::exchange(shouldTryErase, true)) {
                operationInfoToAllocationsToTryToErase[operationInfo].push_back(allocationIt);
            }
        };

        if (const auto& runningJob = allocation.GetRunningJob()) {
            // Check for jobs disappeared from nodes.
            [&, allocationId = allocationId, &allocation = allocation] {
                auto& jobInfo = *runningJob;

                //! Disapeared confirming jobs will be aborted in AbortUnconfirmedJobs.
                if (!jobInfo.Confirmed) {
                    return;
                }

                if (heartbeatProcessingContext->Request.AllocationIdsRunningOnNode.contains(allocationId)) {
                    return;
                }

                if (!jobInfo.DisappearedFromNodeSince) {
                    allocation.SetDisappearedFromNodeSince(now);
                    return;
                }

                if (now - jobInfo.DisappearedFromNodeSince < Config_->DurationBeforeJobConsideredDisappearedFromNode) {
                    return;
                }

                YT_TLOG_INFO("Job disappeared from node, aborting it")
                    .With("JobId", jobInfo.JobId)
                    .With("OperationId", allocation.OperationId)
                    .With("Since", jobInfo.DisappearedFromNodeSince);

                ++heartbeatCounters.DisappearedFromNodeJobAbortCount;

                auto& context = AddOperationUpdatesProcessingContext(
                    operationIdToUpdatesProcessingContext,
                    heartbeatProcessingContext,
                    heartbeatProcessingResult,
                    allocation.OperationId);

                context.JobsToAbort.push_back(TJobToAbort{
                    .JobId = jobInfo.JobId,
                    .AbortReason = EAbortReason::DisappearedFromNode,
                });

                allocation.EraseRunningJobOrCrash();

                if (allocation.GetPostponedEvent()) {
                    context.AddAllocationEvent(allocation.ConsumePostponedEventOrCrash());
                    addAllocationToTryToErase(allocationIt, context.OperationInfo);
                } else {
                    YT_TLOG_WARNING("Allocation without postponed event has disapeared from node, looks like heartbeats to scheduler are too slow")
                        .With("JobId", jobInfo.JobId)
                        .With("AllocationId", allocationId)
                        .With("OperationId", allocation.OperationId);
                }
            }();
        }

        if (const auto& runningJob = allocation.GetRunningJob();
            runningJob && !runningJob->Confirmed) {
            auto jobId = runningJob->JobId;

            YT_TLOG_DEBUG("Request node to confirm job")
                .With("JobId", jobId);
            ToProto(response->add_jobs_to_confirm(), TJobToConfirm{jobId});
        }

        if (const auto& postponedEvent = allocation.GetPostponedEvent()) {
            if (auto* abortedAllocationInfo = std::get_if<TAbortedAllocationSummary>(&postponedEvent->EventSummary)) {
                auto& context = AddOperationUpdatesProcessingContext(
                    operationIdToUpdatesProcessingContext,
                    heartbeatProcessingContext,
                    heartbeatProcessingResult,
                    allocation.OperationId);

                auto& Logger = context.OperationLogger;

                if (const auto& runningJob = allocation.GetRunningJob(); runningJob && runningJob->Confirmed) {
                    YT_TLOG_INFO("Aborting job since allocation aborted")
                        .With("JobId", runningJob->JobId)
                        .With("AllocationId", AllocationIdFromJobId(runningJob->JobId))
                        .With("AbortReason", abortedAllocationInfo->AbortReason);

                    context.JobsToAbort.push_back(TJobToAbort{
                        .JobId = runningJob->JobId,
                        .AbortReason = abortedAllocationInfo->AbortReason,
                    });

                    ToProto(
                        response->add_jobs_to_abort(),
                        TJobToAbort{
                            .JobId = runningJob->JobId,
                            .AbortReason = abortedAllocationInfo->AbortReason,
                        });

                    allocation.EraseRunningJobOrCrash();
                }

                if (auto& runningJob = allocation.GetRunningJob(); runningJob && !runningJob->Confirmed) {
                    YT_TLOG_DEBUG("Aborted allocation event postponed again since allocation has confirming jobs")
                        .With("AllocationId", allocationId);
                } else {
                    YT_TLOG_INFO("Processing postponed allocation abort")
                        .With("AllocationId", allocationId)
                        .With("AbortReason", abortedAllocationInfo->AbortReason);

                    YT_VERIFY(!allocation.GetRunningJob());

                    context.AbortedAllocations.push_back(allocation.ConsumePostponedEventOrCrash<TAbortedAllocationSummary>());
                    addAllocationToTryToErase(allocationIt, context.OperationInfo);
                }
            } else {
                if (const auto& runningJob = allocation.GetRunningJob()) {
                    YT_TLOG_DEBUG("Finished allocation event processing postponed again since allocation has running or confirming jobs")
                        .With("AllocationId", allocationId)
                        .With("JobId", runningJob->JobId)
                        .With("JobConfirmed", runningJob->Confirmed)
                        .With("OperationId", allocation.OperationId);
                } else {
                    auto& context = AddOperationUpdatesProcessingContext(
                        operationIdToUpdatesProcessingContext,
                        heartbeatProcessingContext,
                        heartbeatProcessingResult,
                        allocation.OperationId);
                    auto& Logger = context.OperationLogger;
                    YT_TLOG_INFO("Processing finished allocation event")
                        .With("AllocationId", allocationId);

                    context.FinishedAllocations.push_back(allocation.ConsumePostponedEventOrCrash<TFinishedAllocationSummary>());
                    addAllocationToTryToErase(allocationIt, context.OperationInfo);
                }
            }
        }

        YT_VERIFY(shouldTryErase || !allocation.ShouldBeRemoved());
    }

    for (const auto& [operationInfo, allocationIterators] : operationInfoToAllocationsToTryToErase) {
        for (auto allocationIt : allocationIterators) {
            auto allocationInfo = EraseAllocationIfNeeded(nodeJobs, allocationIt, operationInfo);

            YT_TLOG_FATAL_IF(allocationInfo && allocationInfo->GetPostponedEvent(), "Erased allocation had postponed allocation event")
                .With("AllocationId", allocationInfo->AllocationId)
                .With("Event", allocationInfo->GetPostponedEvent());
        }
    }
}

TJobTracker::TOperationUpdatesProcessingContext& TJobTracker::AddOperationUpdatesProcessingContext(
    TNonNullPtr<THashMap<TOperationId, TOperationUpdatesProcessingContext>> contexts,
    TNonNullPtr<THeartbeatProcessingContext> heartbeatProcessingContext,
    TNonNullPtr<THeartbeatProcessingResult> heartbeatProcessingResult,
    TOperationId operationId,
    bool createBarrier)
{
    auto* response = &heartbeatProcessingContext->RpcContext->Response();

    auto [it, inserted] = contexts->emplace(
        operationId,
        TOperationUpdatesProcessingContext{.OperationId = operationId,});

    auto& operationUpdatesProcessingContext = it->second;
    if (!inserted) {
        if (createBarrier && operationUpdatesProcessingContext.ContextProcessedBarrier.IsEmpty()) {
            operationUpdatesProcessingContext.ContextProcessedBarrier.Init();

            YT_TLOG_DEBUG("Added context processing barrier")
                .With("Barrier", operationUpdatesProcessingContext.ContextProcessedBarrier);
        }
        return operationUpdatesProcessingContext;
    }

    operationUpdatesProcessingContext.OperationLogger = heartbeatProcessingContext->Logger.WithTag("OperationId", operationId);

    const auto& Logger = operationUpdatesProcessingContext.OperationLogger;

    auto operationIt = RegisteredOperations_.find(operationId);
    if (operationIt == std::end(RegisteredOperations_)) {
        YT_TLOG_INFO("Operation is not registered at job tracker; skip handling job infos from node");

        ToProto(response->add_unknown_operation_ids(), operationId);

        ++heartbeatProcessingResult->Counters.UnknownOperationCount;

        return operationUpdatesProcessingContext;
    }

    auto& operationInfo = operationIt->second;

    operationUpdatesProcessingContext.OperationInfo = &operationInfo;

    if (!operationInfo.JobsReady) {
        YT_TLOG_INFO("Operation jobs are not ready yet; skip handling job infos from node");

        return operationUpdatesProcessingContext;
    }

    auto operationController = operationInfo.OperationController.Lock();
    if (!operationController) {
        YT_TLOG_INFO("Operation controller is already reset; skip handling job infos from node");

        return operationUpdatesProcessingContext;
    }

    operationUpdatesProcessingContext.OperationController = std::move(operationController);

    if (createBarrier) {
        operationUpdatesProcessingContext.ContextProcessedBarrier.Init();

        YT_TLOG_DEBUG("Created context processing barrier")
            .With("Barrier", operationUpdatesProcessingContext.ContextProcessedBarrier);
    }

    return operationUpdatesProcessingContext;
}

bool TJobTracker::HandleJobInfo(
    TNodeJobs::TAllocationIterator allocationIt,
    EJobStage currentJobStage,
    TNonNullPtr<TOperationUpdatesProcessingContext> operationUpdatesProcessingContext,
    TNonNullPtr<TCtxHeartbeat::TTypedResponse> response,
    TNonNullPtr<std::unique_ptr<TJobSummary>> jobSummary,
    const NLogging::TLogger& Logger,
    TNonNullPtr<THeartbeatCounters> heartbeatCounters,
    bool shouldSkipRunningJobEvents)
{
    switch (currentJobStage) {
        case EJobStage::Running:
            return HandleRunningJobInfo(
                allocationIt,
                operationUpdatesProcessingContext,
                response,
                jobSummary,
                Logger,
                heartbeatCounters,
                shouldSkipRunningJobEvents);
        case EJobStage::Finished:
            return HandleFinishedJobInfo(
                allocationIt,
                operationUpdatesProcessingContext,
                response,
                jobSummary,
                Logger,
                heartbeatCounters);
        default:
            YT_ABORT();
    }
}

bool TJobTracker::HandleRunningJobInfo(
    TNodeJobs::TAllocationIterator allocationIt,
    TNonNullPtr<TOperationUpdatesProcessingContext> operationUpdatesProcessingContext,
    TNonNullPtr<TCtxHeartbeat::TTypedResponse> response,
    TNonNullPtr<std::unique_ptr<TJobSummary>> jobSummary,
    const NLogging::TLogger& Logger,
    TNonNullPtr<THeartbeatCounters> heartbeatCounters,
    bool shouldSkipRunningJobEvents)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto& allocation = allocationIt->second;

    auto newJobStage = JobStageFromJobState((*jobSummary)->State);
    auto jobId = (*jobSummary)->Id;

    YT_VERIFY(allocation.GetRunningJob());

    const auto& runningJob = *allocation.GetRunningJob();

    if (allocation.ConfirmRunningJob()) {
        YT_TLOG_DEBUG("Job confirmed")
            .With("JobStage", newJobStage);

        ++heartbeatCounters->ConfirmedJobCount;
    }

    const auto& requestedActionInfo = runningJob.RequestedActionInfo;

    if (newJobStage == EJobStage::Running) {
        ++heartbeatCounters->RunningJobCount;

        if (const auto& postponedEvent = allocation.GetPostponedEvent();
            postponedEvent && std::holds_alternative<TAbortedAllocationSummary>(postponedEvent->EventSummary))
        {
            // NB(pogorelov): Such job will be aborted in DoProcessAllocationsInHeartbeat.
            return /*wasHandled*/ true;
        }

        Visit(
            requestedActionInfo,
            [] (TNoActionRequested) {},
            [&] (const TInterruptionRequestOptions& requestOptions) {
                ProcessInterruptionRequest(response, requestOptions, jobId, Logger, heartbeatCounters);
            },
            [&] (const TGracefulAbortRequestOptions& requestOptions) {
                ProcessGracefulAbortRequest(response, requestOptions, jobId, Logger, heartbeatCounters);
            });

        if (shouldSkipRunningJobEvents) {
            YT_TLOG_INFO("Skipping running job summary because operation controller invoker is overloaded");
            ++heartbeatCounters->ThrottledRunningJobEventCount;

            return /*wasHandled*/ false;
        }

        operationUpdatesProcessingContext->JobSummaries.push_back(std::move(*jobSummary));

        return /*wasHandled*/ true;
    }

    YT_VERIFY(newJobStage == EJobStage::Finished);

    ++heartbeatCounters->FinishedJobCount;

    Visit(
        requestedActionInfo,
        [&] (TNoActionRequested) {
            YT_TLOG_DEBUG("Received finished job info");
        },
        [&] (const TInterruptionRequestOptions& /*requestOptions*/) {
            YT_TLOG_DEBUG("Job is already finished; interruption request ignored");
        },
        [&] (const TGracefulAbortRequestOptions& /*requestOptions*/) {
            YT_TLOG_DEBUG("Job is already finished; graceful abort request ignored");
        });

    ToProto(
        response->add_jobs_to_store(),
        TJobToStore{
            .JobId = jobId,
        });

    allocation.FinishRunningJob();

    operationUpdatesProcessingContext->JobSummaries.push_back(std::move(*jobSummary));

    return /*wasHandled*/ true;
}

bool TJobTracker::HandleFinishedJobInfo(
    TNodeJobs::TAllocationIterator /*allocationIt*/,
    TNonNullPtr<TOperationUpdatesProcessingContext> /*operationUpdatesProcessingContext*/,
    TNonNullPtr<TCtxHeartbeat::TTypedResponse> response,
    TNonNullPtr<std::unique_ptr<TJobSummary>> jobSummary,
    const NLogging::TLogger& Logger,
    TNonNullPtr<THeartbeatCounters> heartbeatCounters)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto newJobStage = JobStageFromJobState((*jobSummary)->State);
    auto jobId = (*jobSummary)->Id;

    if (newJobStage < EJobStage::Finished) {
        ++heartbeatCounters->StaleRunningJobCount;

        YT_TLOG_DEBUG("Stale job info received")
            .With("CurrentJobStage", EJobStage::Finished)
            .With("ReceivedJobState", newJobStage);

        return /*wasHandled*/ true;
    }

    ++heartbeatCounters->DuplicatedFinishedJobCount;

    ToProto(
        response->add_jobs_to_store(),
        TJobToStore{
            .JobId = jobId,
        });

    YT_TLOG_DEBUG("Finished job info received again, do not process it in operation controller");

    return /*wasHandled*/ true;
}

void TJobTracker::ProcessInterruptionRequest(
    TNonNullPtr<TCtxHeartbeat::TTypedResponse> response,
    const TInterruptionRequestOptions& requestOptions,
    TJobId jobId,
    const NLogging::TLogger& Logger,
    TNonNullPtr<THeartbeatCounters> heartbeatCounters)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    YT_TLOG_INFO("Request node to interrupt job")
        .With("InterruptionReason", requestOptions.Reason)
        .With("InterruptionTimeout", requestOptions.Timeout);

    ++heartbeatCounters->JobInterruptionRequestCount;

    auto* protoJobToInterrupt = response->add_jobs_to_interrupt();
    ToProto(protoJobToInterrupt->mutable_job_id(), jobId);
    protoJobToInterrupt->set_timeout(ToProto(requestOptions.Timeout));
    protoJobToInterrupt->set_reason(ToProto(requestOptions.Reason));
}

void TJobTracker::ProcessGracefulAbortRequest(
    TNonNullPtr<TCtxHeartbeat::TTypedResponse> response,
    const TGracefulAbortRequestOptions& requestOptions,
    TJobId jobId,
    const NLogging::TLogger& Logger,
    TNonNullPtr<THeartbeatCounters> heartbeatCounters)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    YT_TLOG_INFO("Request node to gracefully abort job");

    ++heartbeatCounters->JobFailureRequestCount;

    NProto::ToProto(
        response->add_jobs_to_abort(),
        TJobToAbort{
            .JobId = jobId,
            .AbortReason = requestOptions.Reason,
            .Graceful = true,
        });
}

void TJobTracker::WaitForNewSettleJobBarrier(TAllocationInfo& allocationInfo, const NLogging::TLogger& Logger)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (const auto& newJobSettlingBarrier = allocationInfo.GetNewJobSettlingBarrier()) {
        YT_TLOG_DEBUG("Waiting for new job settling barrier")
            .With("Barrier", newJobSettlingBarrier);

        class TBarierAwaiter
        {
        public:
            TBarierAwaiter(TJobTracker& jobTracker, const TInBarrier& barrier, const NLogging::TLogger& Logger)
                : JobTracker_(jobTracker)
                , Barrier_(barrier)
                , Logger(Logger)
            { }

            void operator()()
            {
                YT_ASSERT_INVOKER_AFFINITY(JobTracker_.GetCancelableInvoker());

                AccountWaitingOnBarrier(/*created*/ true);

                Barrier_.Wait(
                    /*onCanceled*/ [jobTracker = &JobTracker_] (const TError& /*error*/) {
                        jobTracker->CancelledSettleJobRequestWaitingOnBarrierCount_.Increment();
                    },
                    Logger);
            }

            ~TBarierAwaiter()
            {
                // NB(pogorelov): Currently cancelable invokers have one crappy property:
                // when the invoker is canceled, stack objects destructors might be called from finalizer invoker.
                // So SettleJobRequestWaitingOnBarriersCount_ should be atomic.
                AccountWaitingOnBarrier(/*created*/ false);
            }

        private:
            TJobTracker& JobTracker_;
            // NB(pogorelov): Do not use in destructor.
            const TInBarrier& Barrier_;
            const NLogging::TLogger& Logger;

            void AccountWaitingOnBarrier(bool created)
            {
                if (created) {
                    JobTracker_.SettleJobRequestWaitingOnBarriersCount_.fetch_add(1, std::memory_order::relaxed);
                } else {
                    JobTracker_.SettleJobRequestWaitingOnBarriersCount_.fetch_sub(1, std::memory_order::relaxed);
                }
                JobTracker_.SettleJobRequestWaitingOnBarriers_.Update(JobTracker_.SettleJobRequestWaitingOnBarriersCount_);
            }
        };

        // NB(pogorelov): Wait for all previous job events related to this allocation are processed by controller.
        TBarierAwaiter(*this, *newJobSettlingBarrier, Logger)();
    }
}

void TJobTracker::DoRegisterOperation(
    TOperationId operationId,
    TWeakPtr<IOperationController> operationController)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    YT_TLOG_INFO("Registering operation")
        .With("OperationId", operationId);

    EmplaceOrCrash(
        RegisteredOperations_,
        operationId,
        TOperationInfo{
            .OperationId = operationId,
            .JobsReady = false,
            .OperationController = std::move(operationController)
        });
}

void TJobTracker::DoUnregisterOperation(TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    YT_TLOG_INFO("Unregistering operation")
        .With("OperationId", operationId);

    auto operationIt = GetIteratorOrCrash(RegisteredOperations_, operationId);
    YT_VERIFY(operationIt != std::end(RegisteredOperations_));

    auto& operation = operationIt->second;

    for (auto allocationId : operation.TrackedAllocationIds) {
        auto nodeId = NodeIdFromAllocationId(allocationId);

        auto& nodeInfo = GetOrCrash(RegisteredNodes_, nodeId);
        auto allocationIt = GetIteratorOrCrash(nodeInfo.Jobs.Allocations, allocationId);

        auto& allocation = allocationIt->second;
        YT_TLOG_FATAL_IF(!allocation.IsEmpty(), "Non empty allocation on allocation unregistration")
            .With("AllocationId", allocationId)
            .With("OperationId", operationId);

        nodeInfo.Jobs.Allocations.erase(allocationIt);
    }

    RegisteredOperations_.erase(operationIt);
}

void TJobTracker::DoRegisterAllocation(TStartedAllocationInfo allocationInfo, TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto nodeId = NodeIdFromAllocationId(allocationInfo.AllocationId);
    auto& nodeInfo = GetOrRegisterNode(nodeId, allocationInfo.NodeAddress);

    YT_TLOG_INFO("Allocation registered")
        .With("AllocationId", allocationInfo.AllocationId)
        .With("OperationId", operationId)
        .With("NodeId", nodeId)
        .With("NodeAddress", nodeInfo.NodeAddress);

    EmplaceOrCrash(
        nodeInfo.Jobs.Allocations,
        allocationInfo.AllocationId,
        TAllocationInfo(operationId, allocationInfo.AllocationId));

    auto& operationInfo = GetOrCrash(RegisteredOperations_, operationId);
    EmplaceOrCrash(operationInfo.TrackedAllocationIds, allocationInfo.AllocationId);
}

void TJobTracker::DoRegisterJob(TStartedJobInfo jobInfo, TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto nodeId = NodeIdFromJobId(jobInfo.JobId);
    auto* node = FindNodeInfo(nodeId);
    if (!node) {
        YT_TLOG_INFO("Trying to register job on unknown node; ignored")
            .With("JobId", jobInfo.JobId)
            .With("NodeId", nodeId)
            .With("NodeAddress", GetNodeAddressForLogging(nodeId));
        return;
    }

    auto* allocation = node->Jobs.FindAllocation(AllocationIdFromJobId(jobInfo.JobId));
    if (!allocation) {
        YT_TLOG_INFO("Trying to register job in unknown allocation; ignored")
            .With("JobId", jobInfo.JobId)
            .With("AllocationId", AllocationIdFromJobId(jobInfo.JobId))
            .With("NodeId", nodeId)
            .With("NodeAddress", node->NodeAddress);
        return;
    }

    if (allocation->IsFinished()) {
        YT_TLOG_INFO("Trying to register job in finished allocation; ignored")
            .With("JobId", jobInfo.JobId)
            .With("AllocationId", AllocationIdFromJobId(jobInfo.JobId))
            .With("NodeId", nodeId)
            .With("NodeAddress", node->NodeAddress);
        return;
    }

    YT_TLOG_FATAL_IF(allocation->GetRunningJob(), "Trying to register job in allocation that already has running job")
        .With("JobId", jobInfo.JobId)
        .With("PreviousJobId", allocation->GetRunningJob()->JobId)
        .With("AllocationId", AllocationIdFromJobId(jobInfo.JobId))
        .With("NodeId", nodeId)
        .With("NodeAddress", node->NodeAddress);

    YT_TLOG_INFO("Job registered")
        .With("JobId", jobInfo.JobId)
        .With("AllocationId", AllocationIdFromJobId(jobInfo.JobId))
        .With("OperationId", operationId)
        .With("NodeId", nodeId)
        .With("NodeAddress", node->NodeAddress);

    allocation->StartJob(
        jobInfo.JobId,
        /*confirmed*/ true);
}

void TJobTracker::DoSuspendOperation(TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto operationIt = RegisteredOperations_.find(operationId);
    if (operationIt == std::end(RegisteredOperations_)) {
        YT_TLOG_DEBUG("Suspend requested for operation that is not registered in job tracker, ignored")
            .With("OperationId", operationId);
        return;
    }

    auto& operationInfo = operationIt->second;
    bool wasSuspended = operationInfo.Suspended;
    operationInfo.Suspended = true;

    if (wasSuspended) {
        YT_TLOG_WARNING("Suspending operation already suspended in job tracker")
            .With("OperationId", operationId);
        return;
    }
    YT_TLOG_DEBUG("Operation suspended in job tracker")
        .With("OperationId", operationId);
}

void TJobTracker::DoResumeOperation(TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto operationIt = RegisteredOperations_.find(operationId);
    if (operationIt == std::end(RegisteredOperations_)) {
        YT_TLOG_DEBUG("Resume requested for operation that is not registered in job tracker, ignored")
            .With("OperationId", operationId);
        return;
    }

    auto& operationInfo = operationIt->second;

    bool wasSuspended = operationInfo.Suspended;
    operationInfo.Suspended = false;

    if (!wasSuspended) {
        YT_TLOG_WARNING("Resuming operation not suspended in job tracker")
            .With("OperationId", operationId);
        return;
    }
    YT_TLOG_DEBUG("Operation resumed in job tracker")
        .With("OperationId", operationId);
}

void TJobTracker::DoRevive(
    TOperationId operationId,
    std::vector<TStartedAllocationInfo> allocations,
    bool suspended)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    TForbidContextSwitchGuard guard;

    auto& operationInfo = GetOrCrash(RegisteredOperations_, operationId);

    operationInfo.JobsReady = true;
    operationInfo.Suspended = suspended;

    {
        int loggingJobSampleMaxSize = Config_->LoggingJobSampleSize;

        auto jobIdSample = CreateJobIdSampleForLogging(allocations, loggingJobSampleMaxSize);

        YT_TLOG_INFO("Reviving jobs")
            .With("OperationId", operationId)
            .With("JobCount", std::size(allocations))
            .With("JobIdSample", jobIdSample)
            .With("SampleMaxSize", loggingJobSampleMaxSize);
    }

    std::vector<TJobId> jobIds;
    jobIds.reserve(size(allocations));
    THashSet<TAllocationId> trackedAllocationIds;
    trackedAllocationIds.reserve(size(allocations));

    for (auto& allocationInfo : allocations) {
        auto nodeId = NodeIdFromAllocationId(allocationInfo.AllocationId);
        auto& nodeJobs = GetOrRegisterNode(nodeId, allocationInfo.NodeAddress, /*comesFromRevival*/ true).Jobs;

        auto allocationIt = EmplaceOrCrash(
            nodeJobs.Allocations,
            allocationInfo.AllocationId,
            TAllocationInfo(operationId, allocationInfo.AllocationId));

        auto& allocation = allocationIt->second;

        if (allocationInfo.StartedJobInfo) {
            auto jobId = allocationInfo.StartedJobInfo->JobId;
            allocation.StartJob(jobId, /*confirmed*/ false);

            jobIds.push_back(jobId);
        }

        EmplaceOrCrash(trackedAllocationIds, allocationInfo.AllocationId);
    }

    YT_TLOG_FATAL_IF(!std::empty(operationInfo.TrackedAllocationIds), "Reviving jobs of operation that already has allocations")
        .With("OperationId", operationId)
        .With("RegisteredJobIds", operationInfo.TrackedAllocationIds)
        .With("NewJobIds", jobIds);

    operationInfo.TrackedAllocationIds = std::move(trackedAllocationIds);

    TDelayedExecutor::Submit(
        BIND(
            &TJobTracker::AbortUnconfirmedJobs,
            MakeWeak(this),
            operationId,
            Passed(std::move(jobIds))),
        Config_->JobConfirmationTimeout,
        GetCancelableInvoker());
}

void TJobTracker::DoReleaseJobs(
    TOperationId operationId,
    const std::vector<TJobToRelease>& jobs)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (empty(jobs)) {
        return;
    }

    {
        int loggingJobSampleMaxSize = Config_->LoggingJobSampleSize;

        std::vector<TJobId> jobIdSample = CreateJobIdSampleForLogging(jobs, loggingJobSampleMaxSize);

        YT_TLOG_DEBUG("Add jobs to release")
            .With("OperationId", operationId)
            .With("JobCount", std::size(jobs))
            .With("JobIdSample", jobIdSample)
            .With("SampleMaxSize", loggingJobSampleMaxSize);
    }

    THashMap<TNodeId, THashMap<TAllocationId, std::vector<TJobToRelease>>> grouppedJobsToRelease;
    grouppedJobsToRelease.reserve(std::size(jobs));

    for (const auto& job : jobs) {
        auto nodeId = NodeIdFromJobId(job.JobId);
        auto allocationId = AllocationIdFromJobId(job.JobId);
        grouppedJobsToRelease[nodeId][allocationId].push_back(job);
    }

    TOperationUpdatesProcessingContext context{.OperationId = operationId,};
    context.OperationLogger = Logger().WithTag("OperationId", operationId);
    context.OperationInfo = &GetOrCrash(RegisteredOperations_, operationId);
    context.OperationController = context.OperationInfo->OperationController.Lock();

    for (const auto& [nodeId, allocationIdToJobsToRelease] : grouppedJobsToRelease) {
        auto* nodeInfo = FindNodeInfo(nodeId);
        if (!nodeInfo) {
            int releasedJobCount = 0;
            for (const auto& [_, jobsToRelease] : allocationIdToJobsToRelease) {
                releasedJobCount += std::ssize(jobsToRelease);
            }
            YT_TLOG_DEBUG("Skip jobs to release for node that is not connected")
                .With("OperationId", operationId)
                .With("NodeId", nodeId)
                .With("NodeAddress", GetNodeAddressForLogging(nodeId))
                .With("ReleasedJobCount", releasedJobCount);
            continue;
        }

        auto& nodeJobs = nodeInfo->Jobs;

        for (const auto& [allocationId, jobsToRelease] : allocationIdToJobsToRelease) {
            auto allocationIt = nodeJobs.Allocations.find(allocationId);

            bool jobErased = false;
            for (const auto& jobToRelease : jobsToRelease) {
                EmplaceOrCrash(nodeJobs.JobsToRelease, jobToRelease.JobId, jobToRelease.ReleaseFlags);

                if (allocationIt != end(nodeJobs.Allocations)) {
                    auto& allocation = allocationIt->second;
                    if (allocation.EraseFinishedJob(jobToRelease.JobId)) {
                        jobErased = true;
                    } else {
                        YT_VERIFY(!allocation.HasRunningJob(jobToRelease.JobId));
                    }
                }
            }

            if (allocationIt != end(nodeJobs.Allocations)) {
                auto& allocation = allocationIt->second;
                YT_VERIFY(allocation.OperationId == operationId);

                if (jobErased) {
                    // NB(pogorelov): No postponed allocation event expected here,
                    // since events are postponed only for allocations with running jobs.
                    auto allocationInfo = EraseAllocationIfNeeded(nodeJobs, allocationIt, context.OperationInfo);

                    if (allocationInfo && allocationInfo->GetPostponedEvent()) {
                        context.AddAllocationEvent(allocationInfo->ConsumePostponedEventOrCrash());
                    }
                }
            }
        }
    }

    ProcessOperationContext(std::move(context));
}

void TJobTracker::RequestJobAbortion(
    TJobId jobId,
    TOperationId operationId,
    EAbortReason reason,
    bool requestNewJob)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto nodeId = NodeIdFromJobId(jobId);

    auto* nodeInfo = FindNodeInfo(nodeId);
    if (!nodeInfo) {
        YT_TLOG_INFO("Node is not registered, skip job abortion request")
            .With("JobId", jobId)
            .With("NodeId", nodeId)
            .With("NodeAddress", GetNodeAddressForLogging(nodeId))
            .With("Reason", reason)
            .With("OperationId", operationId);
        return;
    }

    auto& nodeJobs = nodeInfo->Jobs;
    const auto& nodeAddress = nodeInfo->NodeAddress;

    TOperationUpdatesProcessingContext context{.OperationId = operationId,};
    context.OperationLogger = Logger().WithTag("OperationId", operationId);
    context.OperationInfo = &GetOrCrash(RegisteredOperations_, operationId);
    context.OperationController = context.OperationInfo->OperationController.Lock();

    auto& Logger = context.OperationLogger;

    if (auto allocationIt = nodeJobs.Allocations.find(AllocationIdFromJobId(jobId));
        allocationIt != end(nodeJobs.Allocations))
    {
        auto& allocation = allocationIt->second;
        if (allocation.HasJob(jobId)) {
            if (allocation.HasRunningJob(jobId)) {
                bool jobConfirmed = allocation.GetRunningJob()->Confirmed;
                allocation.EraseRunningJobOrCrash();
                YT_TLOG_INFO("Running job abort requested")
                    .With("AllocationId", AllocationIdFromJobId(jobId))
                    .With("JobId", jobId)
                    .With("JobConfirmed", jobConfirmed)
                    .With("AbortReason", reason)
                    .With("NodeId", nodeId)
                    .With("NodeAddress", nodeAddress);

                if (auto allocationInfo = EraseAllocationIfNeeded(nodeJobs, allocationIt);
                    allocationInfo && allocationInfo->GetPostponedEvent())
                {
                    YT_TLOG_INFO("Processing postponed allocation event")
                        .With("AllocationId", allocationInfo->AllocationId);

                    context.AddAllocationEvent(allocationInfo->ConsumePostponedEventOrCrash());
                }
            } else {
                YT_TLOG_DEBUG("Requested to abort already finished job")
                    .With("AllocationId", AllocationIdFromJobId(jobId))
                    .With("JobId", jobId);
            }
        } else {
            YT_TLOG_DEBUG("Requested to abort unknown job")
                .With("AllocationId", AllocationIdFromJobId(jobId))
                .With("JobId", jobId);
        }
    } else {
        YT_TLOG_DEBUG("Requested to abort job from unknown allocation")
            .With("AllocationId", AllocationIdFromJobId(jobId))
            .With("JobId", jobId);
    }

    // NB(pogorelov): AbortJobOnNode may be called twice on operation finishing.
    nodeJobs.JobsToAbort.emplace(
        jobId,
        TJobToAbort{
            .JobId = jobId,
            .AbortReason = reason,
            .RequestNewJob = requestNewJob,
        });
    ProcessOperationContext(std::move(context));
}

std::optional<TJobTracker::TAllocationInfo> TJobTracker::EraseAllocationIfNeeded(
    TNodeJobs& nodeJobs,
    THashMap<TAllocationId, TAllocationInfo>::iterator allocationIt,
    TOperationInfo* operationInfo)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto& [allocationId, allocation] = *allocationIt;

    auto operationId = allocation.OperationId;

    if (allocation.ShouldBeRemoved()) {
        YT_TLOG_INFO("Removing allocation")
            .With("OperationId", operationId)
            .With("AllocationId", allocationId)
            .With("PostponedEvent", allocation.GetPostponedEvent())
            .With("Barrier", allocation.GetNewJobSettlingBarrier());

        auto result = std::move(allocation);

        if (!operationInfo) {
            operationInfo = &GetOrCrash(RegisteredOperations_, operationId);
        }

        EraseOrCrash(operationInfo->TrackedAllocationIds, allocationId);
        nodeJobs.Allocations.erase(allocationIt);

        return result;
    }

    return std::nullopt;
}

template <class TAction>
void TJobTracker::TryRequestJobAction(
    TJobId jobId,
    TOperationId operationId,
    TAction action,
    TStringBuf actionName)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto nodeId = NodeIdFromJobId(jobId);

    auto* nodeInfo = FindNodeInfo(nodeId);
    if (!nodeInfo) {
        YT_TLOG_INFO("Node is not registered, skip action request")
            .With("ActionName", actionName)
            .With("JobId", jobId)
            .With("NodeId", nodeId)
            .With("NodeAddress", GetNodeAddressForLogging(nodeId))
            .With("OperationId", operationId);
        return;
    }

    auto& nodeJobs = nodeInfo->Jobs;
    const auto& nodeAddress = nodeInfo->NodeAddress;

    auto* allocation = nodeJobs.FindAllocation(jobId);

    if (allocation && allocation->HasRunningJob(jobId)) {
        YT_TLOG_INFO("Requesting action")
            .With("ActionName", actionName)
            .With("JobId", jobId)
            .With("JobConfirmed", allocation->GetRunningJob()->Confirmed)
            .With("OperationId", operationId)
            .With("NodeId", nodeId)
            .With("NodeAddress", nodeAddress);

        action(allocation->GetMutableRunningJobRequestedActionInfo());
    } else {
        YT_TLOG_DEBUG("Requesting action to job that is not running; ignored")
            .With("ActionName", actionName)
            .With("JobId", jobId)
            .With("OperationId", operationId)
            .With("NodeId", nodeId)
            .With("NodeAddress", nodeAddress);
    }
}

void TJobTracker::RequestJobInterruption(
    TJobId jobId,
    TOperationId operationId,
    EInterruptionReason reason,
    TDuration timeout)
{
    TryRequestJobAction(
        jobId,
        operationId,
        [&] (TRequestedActionInfo& requestedActionInfo) {
            DoRequestJobInterruption(requestedActionInfo, jobId, operationId, reason, timeout);
        },
        /*actionName*/ "interruption");
}

void TJobTracker::DoRequestJobInterruption(
    TRequestedActionInfo& requestedActionInfo,
    TJobId jobId,
    TOperationId operationId,
    NScheduler::EInterruptionReason reason,
    TDuration timeout)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    Visit(
        requestedActionInfo,
        [&] (TNoActionRequested) {
            requestedActionInfo = TInterruptionRequestOptions{
                .Reason = reason,
                .Timeout = timeout,
            };
        },
        [&] (const TInterruptionRequestOptions& requestOptions) {
            if (timeout < requestOptions.Timeout) {
                YT_TLOG_INFO("Updating interruption request")
                    .With("JobId", jobId)
                    .With("OperationId", operationId)
                    .With("OldTimeout", requestOptions.Timeout)
                    .With("OldReason", requestOptions.Reason)
                    .With("NewTimeout", timeout)
                    .With("NewReason", reason);

                requestedActionInfo = TInterruptionRequestOptions{
                    .Reason = reason,
                    .Timeout = timeout,
                };

                return;
            }

            YT_TLOG_DEBUG("Job interruption is already requested with lower timeout; skip new request")
                .With("JobId", jobId)
                .With("OperationId", operationId);
        },
        [&] (TGracefulAbortRequestOptions& /*requestOptions*/) {
            YT_TLOG_FATAL("Unexpected interruption request after graceful abort request")
                .With("JobId", jobId)
                .With("OperationId", operationId);
        });
}


void TJobTracker::RequestJobGracefulAbort(
    TJobId jobId,
    TOperationId operationId,
    EAbortReason reason)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    TryRequestJobAction(
        jobId,
        operationId,
        [&] (TRequestedActionInfo& requestedActionInfo) {
            DoRequestJobGracefulAbort(requestedActionInfo, jobId, operationId, reason);
        },
        /*actionName*/ "graceful abort");
}

void TJobTracker::DoRequestJobGracefulAbort(
    TRequestedActionInfo& requestedActionInfo,
    TJobId jobId,
    TOperationId operationId,
    EAbortReason reason)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    Visit(
        requestedActionInfo,
        [&] (TNoActionRequested) {
            requestedActionInfo = TGracefulAbortRequestOptions{
                .Reason = reason,
            };
        },
        [&] (const TInterruptionRequestOptions& /*requestOptions*/) {
            YT_TLOG_INFO("Request job graceful abort despite interruption request")
                .With("JobId", jobId)
                .With("OperationId", operationId);

            requestedActionInfo = TGracefulAbortRequestOptions{
                .Reason = reason,
            };
        },
        [&] (TGracefulAbortRequestOptions& /*requestOptions*/) { });
}

void TJobTracker::ReportUnknownJobInArchive(TJobId jobId, TOperationId operationId, const std::string& nodeAddress)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    JobReporter_->HandleJobReport(
        TControllerJobReport()
            .OperationId(operationId)
            .JobId(jobId)
            .Address(nodeAddress)
            .ControllerState(EJobState::Aborted));
}

TJobTracker::TNodeInfo& TJobTracker::GetOrRegisterNode(TNodeId nodeId, const std::string& nodeAddress, bool comesFromRevival)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (auto nodeIt = RegisteredNodes_.find(nodeId); nodeIt != std::end(RegisteredNodes_)) {
        return nodeIt->second;
    }

    return RegisterNode(nodeId, nodeAddress, comesFromRevival);
}

TJobTracker::TNodeInfo& TJobTracker::RegisterNode(TNodeId nodeId, const std::string& nodeAddress, bool comesFromRevival)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto registrationId = TGuid::Create();

    YT_TLOG_INFO("Register node")
        .With("NodeId", nodeId)
        .With("NodeAddress", nodeAddress)
        .With("RegistrationId", registrationId)
        .With("DisconnectionTimeout", comesFromRevival ? Config_->RevivalNodeDisconnectionTimeout : Config_->NodeDisconnectionTimeout);

    if (auto nodeIdIt = NodeAddressToNodeId_.find(nodeAddress); nodeIdIt != std::end(NodeAddressToNodeId_)) {
        auto oldNodeId = nodeIdIt->second;
        YT_TLOG_WARNING("Node with the same address is already registered, unregister old node and register new")
            .With("NodeAddress", nodeAddress)
            .With("NewNodeId", nodeId)
            .With("OldNodeId", nodeIdIt->second);

        UnregisterNode(oldNodeId, nodeAddress);
    }

    NodeRegistrationCount_.Increment();

    auto lease = TLeaseManager::CreateLease(
        comesFromRevival ? Config_->RevivalNodeDisconnectionTimeout : Config_->NodeDisconnectionTimeout,
        BIND_NO_PROPAGATE(&TJobTracker::OnNodeHeartbeatLeaseExpired, MakeWeak(this), registrationId, nodeId, nodeAddress)
            .Via(GetCancelableInvoker()));

    EmplaceOrCrash(NodeAddressToNodeId_, nodeAddress, nodeId);

    auto emplaceIt = EmplaceOrCrash(
        RegisteredNodes_,
        nodeId,
        TNodeInfo{
            .Jobs = {},
            .Lease = std::move(lease),
            .RegistrationId = registrationId,
            .NodeAddress = nodeAddress,
        });
    return emplaceIt->second;
}

TJobTracker::TNodeInfo& TJobTracker::UpdateOrRegisterNode(TNodeId nodeId, const std::string& nodeAddress)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (auto nodeIt = RegisteredNodes_.find(nodeId); nodeIt == std::end(RegisteredNodes_)) {
        return RegisterNode(nodeId, nodeAddress);
    } else {
        auto& nodeInfo = nodeIt->second;
        auto& savedAddress = nodeInfo.NodeAddress;
        if (savedAddress != nodeAddress) {
            YT_TLOG_WARNING("Node address has changed, unregister old node and register new")
                .With("OldAddress", savedAddress)
                .With("NewAddress", nodeAddress);

            UnregisterNode(nodeId, savedAddress);
            return RegisterNode(nodeId, nodeAddress);
        }

        YT_TLOG_DEBUG("Updating node lease")
            .With("NodeId", nodeId)
            .With("NodeAddress", nodeAddress)
            .With("RegistrationId", nodeInfo.RegistrationId)
            .With("DisconnectionTimeout", Config_->NodeDisconnectionTimeout);

        TLeaseManager::RenewLease(nodeInfo.Lease, Config_->NodeDisconnectionTimeout);

        return nodeIt->second;
    }
}

void TJobTracker::UnregisterNode(TNodeId nodeId, const std::string& nodeAddress, TGuid maybeNodeRegistrationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    TForbidContextSwitchGuard guard;

    auto nodeIt = RegisteredNodes_.find(nodeId);
    if (nodeIt == std::end(RegisteredNodes_)) {
        YT_TLOG_DEBUG("Node is already unregistered")
            .With("NodeId", nodeId)
            .With("NodeAddress", nodeAddress);

        return;
    }

    auto& nodeInfo = nodeIt->second;

    if (maybeNodeRegistrationId) {
        if (maybeNodeRegistrationId != nodeInfo.RegistrationId) {
            YT_TLOG_DEBUG("Node unregistration skipped because of registration id mismatch")
                .With("NodeId", nodeId)
                .With("OldRegistrationId", maybeNodeRegistrationId)
                .With("OldAddress", nodeAddress)
                .With("ActualRegistrationId", nodeInfo.RegistrationId)
                .With("ActualAddress", nodeInfo.NodeAddress);

            return;
        }
    }

    TLeaseManager::CloseLease(nodeInfo.Lease);

    auto& nodeJobs = nodeInfo.Jobs;
    YT_VERIFY(nodeAddress == nodeInfo.NodeAddress);

    YT_TLOG_INFO("Unregistering node")
        .With("NodeId", nodeId)
        .With("NodeAddress", nodeAddress)
        .With("RegistrationId", nodeInfo.RegistrationId);

    {
        THashMap<TOperationId, TOperationUpdatesProcessingContext> operationIdToContext;

        for (auto allocationIt = begin(nodeJobs.Allocations); !empty(nodeJobs.Allocations); allocationIt = begin(nodeJobs.Allocations)) {
            auto& [allocationId, allocation] = *allocationIt;

            auto [it, inserted] = operationIdToContext.emplace(allocation.OperationId, TOperationUpdatesProcessingContext{.OperationId = allocation.OperationId});
            if (inserted) {
                auto& context = it->second;
                context.OperationInfo = &GetOrCrash(RegisteredOperations_, allocation.OperationId);
                context.OperationLogger = Logger().WithTag("OperationId", allocation.OperationId);
                context.OperationController = context.OperationInfo->OperationController.Lock();
            }

            auto& context = it->second;
            const auto& Logger = context.OperationLogger;

            if (const auto& runningJob = allocation.GetRunningJob()) {
                auto jobId = runningJob->JobId;
                YT_TLOG_INFO("Aborting job since node is unregistering")
                    .With("AllocationId", AllocationIdFromJobId(jobId))
                    .With("JobId", jobId)
                    .With("JobConfirmed", runningJob->Confirmed)
                    .With("NodeId", nodeId)
                    .With("NodeAddress", nodeAddress);
                context.JobsToAbort.push_back(
                    TJobToAbort{
                        .JobId = jobId,
                        .AbortReason = EAbortReason::NodeOffline,
                    });
            }

            if (allocation.GetPostponedEvent()) {
                YT_TLOG_INFO("Processing postponed allocation event since node unregistered")
                    .With("AllocationId", allocationId)
                    .With("Event", allocation.GetPostponedEvent())
                    .With("NodeId", nodeId)
                    .With("NodeAddress", nodeAddress);
                context.AddAllocationEvent(allocation.ConsumePostponedEventOrCrash());
            } else {
                YT_TLOG_INFO("Aborting allocation since node unregistered")
                    .With("AllocationId", allocationId)
                    .With("Event", allocation.GetPostponedEvent())
                    .With("NodeId", nodeId)
                    .With("NodeAddress", nodeAddress);
                context.AbortedAllocations.push_back(
                    TAbortedAllocationSummary{
                        .OperationId = allocation.OperationId,
                        .Id = allocationId,
                        .FinishTime = TInstant::Now(),
                        .AbortReason = EAbortReason::NodeOffline,
                        .Error = TError("Node unregistered"),
                        .Scheduled = true,
                    });
            }

            FinishAllocationAndClearJobs(allocation);

            YT_VERIFY(EraseAllocationIfNeeded(nodeJobs, allocationIt));
        }

        ProcessOperationContexts(std::move(operationIdToContext));
    }

    NodeUnregistrationCount_.Increment();

    EraseOrCrash(NodeAddressToNodeId_, nodeAddress);

    RegisteredNodes_.erase(nodeIt);
}

TJobTracker::TNodeInfo* TJobTracker::FindNodeInfo(TNodeId nodeId)
{
    YT_VERIFY(nodeId);

    if (auto nodeIt = RegisteredNodes_.find(nodeId); nodeIt != std::end(RegisteredNodes_)) {
        return &nodeIt->second;
    }

    return nullptr;
}

// NB(pogorelov): Sometimes nodeId or address may change.
// So we use registrationId to prevent new node unregistration on old lease expiration (CloseLease is racy).
void TJobTracker::OnNodeHeartbeatLeaseExpired(TGuid registrationId, TNodeId nodeId, const std::string& nodeAddress)
{
    YT_TLOG_DEBUG("Node heartbeat lease expired, unregister node")
        .With("NodeId", nodeId)
        .With("NodeAddress", nodeAddress);

    UnregisterNode(nodeId, nodeAddress, registrationId);
}

void TJobTracker::ProcessAllocationEvents(
    TOperationId operationId,
    std::vector<TFinishedAllocationSummary> finishedAllocations,
    std::vector<TAbortedAllocationSummary> abortedAllocations)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (std::empty(abortedAllocations) && std::empty(finishedAllocations)) {
        return;
    }

    TOperationUpdatesProcessingContext context{.OperationId = operationId};
    context.OperationLogger = NControllerAgent::Logger().WithTag("OperationId", operationId);
    const auto& Logger = context.OperationLogger;

    auto logOperationIsNotRunningEvent = [&] (const auto& operationStatus) {
        YT_TLOG_INFO("Received allocation events of an operation that is not running; ignoring them")
            .With("OperationStatus", operationStatus)
            .With("IncarnationId", IncarnationId_)
            .With("FinishedAllocationCount", std::size(finishedAllocations))
            .With("AbortedAllocationCount", std::size(abortedAllocations));
    };

    auto operationIt = RegisteredOperations_.find(operationId);
    if (operationIt == std::end(RegisteredOperations_)) {
        logOperationIsNotRunningEvent("not running");

        return;
    }

    auto& operationInfo = operationIt->second;
    context.OperationInfo = &operationInfo;

    context.OperationController = operationInfo.OperationController.Lock();
    if (!context.OperationController) {
        logOperationIsNotRunningEvent("already finished");

        return;
    }

    YT_TLOG_FATAL_UNLESS(operationInfo.JobsReady, "Unexpected allocation events during revival")
        .With("IncarnationId", IncarnationId_)
        .With("AllocationIds", [&] {
            std::vector<TAllocationId> allocationIds;
            for (const auto& abortedAllocationSummary : abortedAllocations) {
                allocationIds.push_back(abortedAllocationSummary.Id);
            }

            for (const auto& finishedAllocationSummary : finishedAllocations) {
                allocationIds.push_back(finishedAllocationSummary.Id);
            }

            return allocationIds;
        }());

    // NB(pogorelov): We postpone non-empty allocation event processing until the next node heartbeat to not loose job result and respect job revival.
    ProcessFinishedAllocations(std::move(finishedAllocations), context);
    ProcessAbortedAllocations(std::move(abortedAllocations), context);

    ProcessOperationContext(std::move(context));
}

template <
    class TAllocationEvent,
    NMpl::CInvocable<void(
        TStringBuf reason,
        TAllocationEvent event,
        TJobTracker::TNodeInfo* nodeInfo,
        std::optional<TJobTracker::TNodeJobs::TAllocationIterator> maybeAllocationIterator)> TProcessEventCallback>
void TJobTracker::ProcessAllocationEvent(
    TAllocationEvent allocationEvent,
    const TProcessEventCallback& skipAllocationEvent,
    const NLogging::TLogger& Logger)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto allocationId = allocationEvent.Id;
    auto nodeId = NodeIdFromAllocationId(allocationId);

    auto* nodeInfo = FindNodeInfo(nodeId);
    if (!nodeInfo) {
        skipAllocationEvent("Node is not registered", std::move(allocationEvent), nullptr, std::nullopt);
        return;
    }

    auto allocationIt = nodeInfo->Jobs.Allocations.find(allocationEvent.Id);

    if (allocationIt == end(nodeInfo->Jobs.Allocations)) {
        skipAllocationEvent("Allocation is unknown", std::move(allocationEvent), nodeInfo, std::nullopt);
        return;
    }

    auto& allocation = allocationIt->second;

    FinishAllocation(allocation, TSchedulerToAgentAllocationEvent{std::move(allocationEvent)});

    if (!allocation.GetRunningJob()) {
        skipAllocationEvent("Event happened on empty allocation", allocation.template ConsumePostponedEventOrCrash<TAllocationEvent>(), nodeInfo, allocationIt);
        return;
    }

    YT_TLOG_INFO("Event happened to allocation on online node; postpone event processing until node heartbeat")
        .With("AllocationId", allocation.AllocationId)
        .With("NodeId", nodeId)
        .With("NodeAddress", GetNodeAddressForLogging(nodeId))
        .With("Event", allocation.GetPostponedEvent());
}

void TJobTracker::ProcessFinishedAllocations(
    std::vector<TFinishedAllocationSummary> finishedAllocations,
    TOperationUpdatesProcessingContext& operationUpdatesProcessingContext)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    const auto& Logger = operationUpdatesProcessingContext.OperationLogger;

    operationUpdatesProcessingContext.FinishedAllocations.reserve(std::size(finishedAllocations));

    for (auto& finishedAllocationSummary : finishedAllocations) {
        auto nodeId = NodeIdFromAllocationId(finishedAllocationSummary.Id);

        auto processAllocationEvent = [&] (
            TStringBuf message,
            TFinishedAllocationSummary event,
            TNodeInfo* nodeInfo,
            std::optional<TNodeJobs::TAllocationIterator> maybeAllocationIt)
        {
            YT_TLOG_INFO("Sending finished allocation event to operation controller")
                .With("Reason", message)
                .With("AllocationId", event.Id)
                .With("NodeId", nodeId)
                .With("NodeAddress", GetNodeAddressForLogging(nodeId));
            operationUpdatesProcessingContext.FinishedAllocations.push_back(std::move(event));

            if (nodeInfo && maybeAllocationIt) {
                auto allocationInfo = EraseAllocationIfNeeded(
                    nodeInfo->Jobs,
                    *maybeAllocationIt,
                    operationUpdatesProcessingContext.OperationInfo);
                YT_VERIFY(!allocationInfo || !allocationInfo->GetPostponedEvent());
            }
        };

        ProcessAllocationEvent(std::move(finishedAllocationSummary), processAllocationEvent, Logger);
    }
}

void TJobTracker::ProcessAbortedAllocations(
    std::vector<TAbortedAllocationSummary> abortedAllocations,
    TOperationUpdatesProcessingContext& operationUpdatesProcessingContext)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    const auto& Logger = operationUpdatesProcessingContext.OperationLogger;

    operationUpdatesProcessingContext.AbortedAllocations.reserve(std::size(abortedAllocations));

    for (auto& abortedAllocationSummary : abortedAllocations) {
        auto nodeId = NodeIdFromAllocationId(abortedAllocationSummary.Id);

        auto processAllocationEvent = [&] (
            TStringBuf message,
            TAbortedAllocationSummary event,
            TNodeInfo* nodeInfo,
            std::optional<TNodeJobs::TAllocationIterator> maybeAllocationIt)
        {
            YT_TLOG_INFO("Sending aborted allocation event to operation controller")
                .With("Reason", message)
                .With("AllocationId", event.Id)
                .With("NodeId", nodeId)
                .With("NodeAddress", GetNodeAddressForLogging(nodeId))
                .With("AbortReason", event.AbortReason)
                .With("AbortionError", event.Error);

            operationUpdatesProcessingContext.AbortedAllocations.push_back(std::move(event));

            if (nodeInfo && maybeAllocationIt) {
                auto allocationInfo = EraseAllocationIfNeeded(
                    nodeInfo->Jobs,
                    *maybeAllocationIt,
                    operationUpdatesProcessingContext.OperationInfo);

                YT_VERIFY(!allocationInfo || !allocationInfo->GetPostponedEvent());
            }
        };

        ProcessAllocationEvent(std::move(abortedAllocationSummary), processAllocationEvent, Logger);
    }
}

const std::string& TJobTracker::GetNodeAddressForLogging(TNodeId nodeId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (auto nodeIt = ExecNodes_->find(nodeId); nodeIt == std::end(*ExecNodes_)) {
        static const std::string NotReceivedAddress{"<address not received>"};
        return NotReceivedAddress;
    } else {
        return NNodeTrackerClient::GetDefaultAddress(nodeIt->second->Addresses);
    }
}

void TJobTracker::AbortUnconfirmedJobs(TOperationId operationId, std::vector<TJobId> jobs)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto operationIt = RegisteredOperations_.find(operationId);
    if (operationIt == end(RegisteredOperations_)) {
        YT_TLOG_DEBUG("Operation is already finished, skip unconfirmed jobs abortion")
            .With("OperationId", operationId);

        return;
    }

    THashMap<TOperationId, TOperationUpdatesProcessingContext> operationIdToContext;

    for (auto jobId : jobs) {
        auto nodeId = NodeIdFromJobId(jobId);

        auto* nodeInfo = FindNodeInfo(nodeId);
        if (!nodeInfo) {
            YT_TLOG_DEBUG("Node is already disconnected, skip unconfirmed jobs abortion")
                .With("JobId", jobId)
                .With("NodeId", nodeId)
                .With("NodeAddress", GetNodeAddressForLogging(nodeId));

            continue;
        }

        auto& nodeJobs = nodeInfo->Jobs;
        const auto& nodeAddress = nodeInfo->NodeAddress;

        auto allocationIt = nodeJobs.Allocations.find(AllocationIdFromJobId(jobId));
        if (allocationIt == end(nodeJobs.Allocations)) {
            continue;
        }

        auto& allocation = allocationIt->second;

        if (allocation.HasRunningJob(jobId) && !allocation.GetRunningJob()->Confirmed) {
            auto operationId = allocation.OperationId;

            allocation.EraseRunningJobOrCrash();

            // NB(pogorelov): Do not process postponed allocation event here, it will be processed in the next heartbeat.

            YT_TLOG_INFO("Job was not confirmed within timeout, abort it")
                .With("JobId", jobId)
                .With("OperationId", operationId)
                .With("NodeId", nodeId)
                .With("NodeAddress", nodeAddress);

            auto [it, inserted] = operationIdToContext.emplace(allocation.OperationId, TOperationUpdatesProcessingContext{.OperationId = allocation.OperationId});
            auto& context = it->second;
            if (inserted) {
                context.OperationInfo = &GetOrCrash(RegisteredOperations_, allocation.OperationId);
                context.OperationLogger = Logger().WithTag("OperationId", allocation.OperationId);
                context.OperationController = context.OperationInfo->OperationController.Lock();
            }

            context.JobsToAbort.push_back({
                .JobId = jobId,
                .AbortReason = EAbortReason::RevivalConfirmationTimeout,
            });

            if (auto allocationInfo = EraseAllocationIfNeeded(nodeJobs, allocationIt, context.OperationInfo);
                allocationInfo && allocationInfo->GetPostponedEvent())
            {
                context.AddAllocationEvent(allocationInfo->ConsumePostponedEventOrCrash());
            }
        }
    }

    ProcessOperationContexts(std::move(operationIdToContext));
}

void TJobTracker::ProcessOperationContext(TOperationUpdatesProcessingContext context)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    const auto& Logger = context.OperationLogger;

    if (!context.OperationInfo || !context.OperationController) {
        YT_TLOG_INFO("Operation is not running, skip event processing");

        return;
    }

    AccountEnqueuedControllerEvent(+1);
    // Raw pointer is OK since the job tracker never dies.
    auto discountGuard = Finally(std::bind(&TJobTracker::AccountEnqueuedControllerEvent, this, -1));
    auto* invoker = context.OperationController->GetCancelableInvoker(JobEventsControllerQueue_).Get();

    invoker->Invoke(
        BIND([
                operationUpdatesProcessingContext = std::move(context),
                discountGuard = std::move(discountGuard)
            ] () mutable {
                const auto& Logger = operationUpdatesProcessingContext.OperationLogger;

                if (!operationUpdatesProcessingContext.ContextProcessedBarrier.IsEmpty()) {
                    YT_TLOG_DEBUG("Releasing context processing barrier")
                        .With("Barrier", operationUpdatesProcessingContext.ContextProcessedBarrier);

                    operationUpdatesProcessingContext.ContextProcessedBarrier.Release();
                }

                for (auto& jobSummary : operationUpdatesProcessingContext.JobSummaries) {
                    YT_VERIFY(jobSummary);

                    auto jobId = jobSummary->Id;
                    auto jobState = jobSummary->State;

                    try {
                        operationUpdatesProcessingContext.OperationController->OnJobInfoReceivedFromNode(std::move(jobSummary));
                    } catch (const std::exception& ex) {
                        YT_TLOG_FATAL("Failed to process job info from node")
                            .With("JobId", jobId)
                            .With("JobState", jobState)
                            .With(ex);
                    }
                }

                for (const auto& jobToAbort : operationUpdatesProcessingContext.JobsToAbort) {
                    auto jobId = jobToAbort.JobId;
                    auto abortReason = jobToAbort.AbortReason;
                    try {
                        operationUpdatesProcessingContext.OperationController->AbortJobByJobTracker(
                            jobToAbort.JobId,
                            jobToAbort.AbortReason);
                    } catch (const std::exception& ex) {
                        YT_TLOG_FATAL("Failed to abort job in operation controller")
                            .With("JobId", jobId)
                            .With("AbortReason", abortReason)
                            .With(ex);
                    }
                }

                for (auto& abortedAllocation : operationUpdatesProcessingContext.AbortedAllocations) {
                    auto abortReason = abortedAllocation.AbortReason;
                    auto allocationId = abortedAllocation.Id;
                    try {
                        operationUpdatesProcessingContext.OperationController->OnAllocationAborted(
                            std::move(abortedAllocation));
                    } catch (const std::exception& ex) {
                        YT_TLOG_FATAL("Failed to abort allocation in operation controller")
                            .With("AllocationId", allocationId)
                            .With("AbortReason", abortReason)
                            .With(ex);
                    }
                }

                for (auto& finishedAllocation : operationUpdatesProcessingContext.FinishedAllocations) {
                    auto allocationId = finishedAllocation.Id;

                    try {
                        operationUpdatesProcessingContext.OperationController->OnAllocationFinished(
                            std::move(finishedAllocation));
                    } catch (const std::exception& ex) {
                        YT_TLOG_FATAL("Failed to process finished allocation in operation controller")
                            .With("AllocationId", allocationId)
                            .With(ex);
                    }
                }
            }));
}

void TJobTracker::ProcessOperationContexts(THashMap<TOperationId, TOperationUpdatesProcessingContext> contexts)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    for (auto& [operationId, operationUpdatesProcessingContext] : contexts) {
        ProcessOperationContext(std::move(operationUpdatesProcessingContext));
    }
}

void TJobTracker::CancelAllocationSettleJobRequests(TAllocationId allocationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (auto it = SettleJobRequestInfos_.find(allocationId); it != end(SettleJobRequestInfos_)) {
        for (auto& requestInfo : it->second) {
            requestInfo.second.RequestContext->Cancel();
        }
    }
}

// NB(pogorelov): FinishAndClearJobs() and FinishAllocation() will cancel barriers
// that is already set or canceled by CancelAllocationSettleJobRequests.
// But removing barrier cancelation from these methods would make code inconsistent.
void TJobTracker::FinishAllocationAndClearJobs(TAllocationInfo& allocationInfo)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    CancelAllocationSettleJobRequests(allocationInfo.AllocationId);

    allocationInfo.FinishAndClearJobs();
}
void TJobTracker::FinishAllocation(TAllocationInfo& allocationInfo, TSchedulerToAgentAllocationEvent&& event)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    CancelAllocationSettleJobRequests(allocationInfo.AllocationId);

    allocationInfo.Finish(std::move(event));
}

void TJobTracker::DoInitialize(IInvokerPtr cancelableInvoker)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    YT_TLOG_INFO("Initialize state");

    YT_VERIFY(!CancelableInvoker_.Exchange(cancelableInvoker));
}

void TJobTracker::SetIncarnationId(TIncarnationId incarnationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    YT_VERIFY(!IncarnationId_);

    YT_TLOG_INFO("Set new incarnation")
        .With("IncarnationId", incarnationId);

    IncarnationId_ = incarnationId;
}

void TJobTracker::DoCleanup()
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    YT_TLOG_INFO("Cleanup state");

    if (auto invoker = CancelableInvoker_.Exchange(IInvokerPtr{}); !invoker) {
        YT_TLOG_INFO("Job tracker is not initialized, skip cleanup");
        return;
    }

    IncarnationId_ = {};

    // No need to cancel leases.
    RegisteredNodes_.clear();

    NodeAddressToNodeId_.clear();

    RegisteredOperations_.clear();
}

////////////////////////////////////////////////////////////////////////////////

TJobTrackerOperationHandler::TJobTrackerOperationHandler(
    TJobTracker* jobTracker,
    IInvokerPtr cancelableInvoker,
    TOperationId operationId)
    : JobTracker_(jobTracker)
    , CancelableInvoker_(std::move(cancelableInvoker))
    , OperationId_(operationId)
    , TraceContext_(CreateTraceContextFromCurrent("JobTrackerOperationHandler"))
    , TraceContextFinishGuard_(TraceContext_)
{
    auto operationIdString = ToString(operationId);
    TraceContext_->SetAllocationTags({{OperationIdTag, operationIdString}});
    TraceContext_->AddProfilingTag(OperationIdTag, operationIdString);
}

void TJobTrackerOperationHandler::RegisterAllocation(TStartedAllocationInfo allocationInfo)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::DoRegisterAllocation,
        MakeStrong(JobTracker_),
        std::move(allocationInfo),
        OperationId_));
}

void TJobTrackerOperationHandler::RegisterJob(TStartedJobInfo jobInfo)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::DoRegisterJob,
        MakeStrong(JobTracker_),
        std::move(jobInfo),
        OperationId_));
}

void TJobTrackerOperationHandler::Revive(std::vector<TStartedAllocationInfo> allocations, bool suspended)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::DoRevive,
        MakeStrong(JobTracker_),
        OperationId_,
        std::move(allocations),
        suspended));
}

void TJobTrackerOperationHandler::SuspendOperation()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::DoSuspendOperation,
        MakeStrong(JobTracker_),
        OperationId_));
}

void TJobTrackerOperationHandler::ResumeOperation()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::DoResumeOperation,
        MakeStrong(JobTracker_),
        OperationId_));
}

void TJobTrackerOperationHandler::ReleaseJobs(std::vector<TJobToRelease> jobs)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::DoReleaseJobs,
        MakeStrong(JobTracker_),
        OperationId_,
        std::move(jobs)));
}

void TJobTrackerOperationHandler::RequestJobAbortion(
    TJobId jobId,
    EAbortReason reason,
    bool requestNewJob)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::RequestJobAbortion,
        MakeStrong(JobTracker_),
        jobId,
        OperationId_,
        reason,
        requestNewJob));
}

void TJobTrackerOperationHandler::RequestJobInterruption(
    TJobId jobId,
    EInterruptionReason reason,
    TDuration timeout)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::RequestJobInterruption,
        MakeStrong(JobTracker_),
        jobId,
        OperationId_,
        reason,
        timeout));
}

void TJobTrackerOperationHandler::RequestJobGracefulAbort(
    TJobId jobId,
    EAbortReason reason)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::RequestJobGracefulAbort,
        MakeStrong(JobTracker_),
        jobId,
        OperationId_,
        reason));
}

void TJobTrackerOperationHandler::ProcessAllocationEvents(
    std::vector<TFinishedAllocationSummary> finishedAllocations,
    std::vector<TAbortedAllocationSummary> abortedAllocations)
{
    auto guard = TCurrentTraceContextGuard(TraceContext_);

    CancelableInvoker_->Invoke(BIND(
        &TJobTracker::ProcessAllocationEvents,
        MakeStrong(JobTracker_),
        OperationId_,
        Passed(std::move(finishedAllocations)),
        Passed(std::move(abortedAllocations))));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NControllerAgent
