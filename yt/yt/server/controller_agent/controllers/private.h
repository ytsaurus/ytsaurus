#pragma once

#include <yt/yt/server/controller_agent/private.h>

#include <yt/yt/client/job_tracker_client/public.h>

namespace NYT::NControllerAgent::NControllers {

////////////////////////////////////////////////////////////////////////////////

struct THighThreadCountJobInfo
{
    NJobTrackerClient::TJobId JobId;
    i64 ThreadCount = 0;
    i64 Threshold = 0;

    PHOENIX_DECLARE_TYPE(THighThreadCountJobInfo, 0xfb21a9c1);
};

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EResourceOverdraftStatus,
    (None)
    (Once)
    (MultipleTimes)
);

DEFINE_ENUM(EPredecessorType,
    (None)
    (ResourceOverdraft)
);

DEFINE_ENUM(EChunkUnavailabilitySource,
    (Job)
    (Scraper)
);

DECLARE_REFCOUNTED_CLASS(TJobProfiler)
DECLARE_REFCOUNTED_CLASS(TScheduleJobProfiler)

class TOperationControllerBase;

struct TAllocation;
DECLARE_REFCOUNTED_STRUCT(TJoblet)
DECLARE_REFCOUNTED_STRUCT(TCompletedJob)

DECLARE_REFCOUNTED_CLASS(TTask)

DECLARE_REFCOUNTED_CLASS(TAutoMergeTask)

DECLARE_REFCOUNTED_STRUCT(ITaskHost)

DECLARE_REFCOUNTED_STRUCT(IAlertManager)
DECLARE_REFCOUNTED_STRUCT(IAlertManagerHost)

DECLARE_REFCOUNTED_STRUCT(IPushBasedShuffle)
DECLARE_REFCOUNTED_CLASS(TPushBasedShuffleJobSpecBuilder)

DECLARE_REFCOUNTED_CLASS(TDataBalancer)

DECLARE_REFCOUNTED_STRUCT(TInputTable)
DECLARE_REFCOUNTED_STRUCT(TOutputTable)
DECLARE_REFCOUNTED_STRUCT(TIntermediateTable)

DECLARE_REFCOUNTED_CLASS(TClusterResolver)
DECLARE_REFCOUNTED_CLASS(TInputTransactionManager)
DECLARE_REFCOUNTED_CLASS(TInputCluster)
DECLARE_REFCOUNTED_CLASS(TInputManager)
DECLARE_REFCOUNTED_STRUCT(IInputManagerHost)
DECLARE_REFCOUNTED_CLASS(TUnavailableChunksWatcher)
DECLARE_REFCOUNTED_CLASS(TCombiningSamplesFetcher)

DECLARE_REFCOUNTED_CLASS(TDataFlowGraph)
DECLARE_REFCOUNTED_CLASS(TLivePreview)

DECLARE_REFCOUNTED_STRUCT(TBriefJobStatistics)

DECLARE_REFCOUNTED_CLASS(TScheduleAllocationStatistics)

DECLARE_REFCOUNTED_CLASS(TJobExperimentBase)

DECLARE_REFCOUNTED_CLASS(TSpecManager)

YT_DEFINE_STRONG_TYPEDEF(TOperationIncarnation, std::string);

struct TOutputStreamDescriptor;
using TOutputStreamDescriptorPtr = TIntrusivePtr<TOutputStreamDescriptor>;

struct TInputStreamDescriptor;
using TInputStreamDescriptorPtr = TIntrusivePtr<TInputStreamDescriptor>;

class TAutoMergeDirector;
struct TJobNodeDescriptor;

struct IJobSplitter;

struct TJobStatisticsTags;
class TAggregatedJobStatistics;

struct TDataFlowGraphVisitor;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NControllerAgent::NControllers
