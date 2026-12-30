#pragma once

#include "public.h"

#include "batch_processor.h"

#include "profiling.h"

#include "server_context.h"
#include "state_store.h"

#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>
#include <yt/yt/flow/library/cpp/companion/proto/companion_service.pb.h>

#include "runtime_context.h"

#include <yt/yt/core/actions/public.h>

#include <yt/yt/library/profiling/sensor.h>

#include <string>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

//! Builds stream specs from the wire representation.
TStreamSpecsPtr BuildStreamSpecs(
    const google::protobuf::RepeatedPtrField<NProto::NCompanion::TStream>& protoStreams);

////////////////////////////////////////////////////////////////////////////////

//! Memoizes parsed stream specs by (stream id, spec id): source computations
//! resend the same per-batch override every epoch, and reusing the parsed spec
//! keeps schema pointers stable so the payload converter cache (keyed by
//! schema pointer) can hit instead of growing by one entry per epoch.
//! NB: Override spec ids are positional, renumbered from zero every batch, so
//! they carry no schema version; a hit is validated against the raw schema
//! bytes and re-parsed on mismatch (source schemas are data-derived and may
//! change under a live job).
class TStreamSpecCache
{
public:
    TStreamSpecsPtr Resolve(
        const google::protobuf::RepeatedPtrField<NProto::NCompanion::TStream>& protoStreams);

private:
    struct TEntry
    {
        TString SchemaBytes;
        TStreamSpecPtr Spec;
    };

    THashMap<std::pair<TStreamId, TStreamSpecId>, TEntry> Specs_;
};

////////////////////////////////////////////////////////////////////////////////

//! Companion-side view of a worker job: the parsed specs and stream registry
//! a batch of this job is processed against.
class TJob
    : public TRefCounted
{
public:
    //! |profiler| is passed to the hosted process function.
    TJob(
        TJobId jobId,
        TComputationId computationId,
        const NProto::NCompanion::TJobInfo& jobInfo,
        TResourceStorePtr resourceStore = nullptr,
        NProfiling::TProfiler profiler = {},
        TComputationCountersPtr counters = nullptr,
        TCompanionServerContextPtr serverContext = nullptr,
        TJobBatchProcessor batchProcessor = {});

    const TJobId& GetJobId() const;
    const TComputationId& GetComputationId() const;
    //! Partition carried by the job info; null when the job info carries none.
    const std::optional<TPartitionId>& GetPartitionId() const;

    //! Exact direct and transitive companion resources required by the job.
    const std::vector<NCompanion::TCompanionResourceInstanceReference>& GetCompanionResources() const;

    const TComputationSpecPtr& GetSpec() const;
    const TStreamSpecsPtr& GetStreamSpecs() const;
    const TComputationCountersPtr& GetCounters() const;

    //! Internal state names come from the transform shim parameters
    //! (|internal_states| inside the computation's parameters map).
    const THashSet<TStateName>& GetInternalStateNames() const;
    //! Keys of |external_state_managers| from the static spec.
    const THashSet<TStateName>& GetExternalStateNames() const;
    //! Keys of |external_state_joiners| from the static spec.
    const THashSet<TStateName>& GetJoinedStateNames() const;

    //! Finds missing resources and replaced instances before user code runs.
    //! Call on the same per-job invoker as ProcessBatch.
    std::vector<TResourceId> FindUnavailableResources() const;

    void ProfileRequestStates(const NProto::NCompanion::TReqProcessBatch& request) const;
    void ProfileResponseStates(const NProto::NCompanion::TResponseData& response) const;

    //! Runs one epoch batch through the hosted process function and fills the
    //! response data; the function is instantiated from the registry and
    //! initialized on first use. Returns false without processing when a
    //! required companion resource no longer matches its initialized instance
    //! (an in-band retryable condition). Not thread-safe: the companion
    //! service runs batches of one job id on the registry's per-job invoker.
    [[nodiscard]] bool ProcessBatch(
        const NProto::NCompanion::TReqProcessBatch& request,
        const TDynamicComputationSpecPtr& dynamicSpec,
        NProto::NCompanion::TResponseData* data,
        const std::vector<TSharedRef>& requestAttachments,
        std::vector<TSharedRef>* responseAttachments,
        TBatchCallbacksPtr callbacks = {});

private:
    friend class TJobRegistry;

    const TJobId JobId_;
    const TComputationId ComputationId_;
    const TResourceStorePtr ResourceStore_;
    const NProfiling::TProfiler Profiler_;
    const TComputationCountersPtr Counters_;
    //! Process-wide facilities of the hosting companion; null only when a test
    //! constructs the job directly.
    const TCompanionServerContextPtr ServerContext_;
    const TJobBatchProcessor BatchProcessor_;

    const std::string SpecYson_;
    TComputationSpecPtr Spec_;
    // Updated under the registry lock and snapshotted when acquiring a batch lease.
    TDynamicComputationSpecPtr DynamicSpec_;
    TStreamSpecsPtr StreamSpecs_;
    std::vector<NCompanion::TCompanionResourceInstanceReference> CompanionResources_;
    std::optional<TPartitionId> PartitionId_;

    THashSet<TStateName> InternalStateNames_;
    THashSet<TStateName> ExternalStateNames_;
    THashSet<TStateName> JoinedStateNames_;

    // The declaration sets above own the names used for wire lookups.
    using TStateMetricsMap = THashMap<std::string_view, TStateMetrics>;
    TStateMetricsMap RequestInternalStateMetrics_;
    TStateMetricsMap RequestExternalStateMetrics_;
    TStateMetricsMap RequestJoinedStateMetrics_;
    TStateMetricsMap ResponseInternalStateMetrics_;
    TStateMetricsMap ResponseExternalStateMetrics_;

    //! Per-job converter cache (mirrors the in-process worker's per-job
    //! scoping): entries are keyed by schema pointers and pinned for the
    //! cache's lifetime, so a process-global cache would grow forever.
    IPayloadConverterCachePtr ConverterCache_;
    //! Memoizes per-batch stream overrides so their schema pointers repeat.
    TStreamSpecCache OverrideSpecCache_;

    IRuntimeInitContextPtr InitContext_;
    TCompanionStateStorePtr StateStore_;
    IBatchProcessFunctionPtr BatchFunction_;
    //! Per-job runtime context, reused for batches without a stream override.
    TCompanionRuntimeContextPtr RuntimeContext_;
    const TThrottlerBindingPtr ThrottlerBinding_ = std::make_shared<TAtomicObject<TThrottlerAttempt>>();

    bool CanReconfigure(const TJob& other) const;

    [[nodiscard]] bool EnsureInitialized();
    TCompanionRuntimeContextPtr CreateRuntimeContext(
        const TStreamSpecsPtr& streamSpecs,
        NYTree::TYsonStructPtr parameters = nullptr) const;
    std::optional<THashMap<TResourceId, IResourcePtr>> AcquireRequiredResources() const;
    static void ProfileStates(
        const TStateMetricsMap& summaries,
        const google::protobuf::RepeatedPtrField<NProto::NCompanion::TState>& states);
};

DEFINE_REFCOUNTED_TYPE(TJob);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
