#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>

#include <yt/yt/flow/library/cpp/connectors/common/ordered_source_base.h>
#include <yt/yt/flow/library/cpp/connectors/common/source_controller_base.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/misc/backoff_strategy.h>

#include <library/cpp/yt/cpu_clock/public.h>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

struct TCompanionOrderedSourceParameters
    : public virtual TOrderedSourceBase::TParameters
{
    std::string ConnectorClass;
    NYTree::IMapNodePtr ConnectorParameters;
    std::vector<std::string> SourceIdentity;
    TDuration ListPartitionsPeriod;

    REGISTER_YSON_STRUCT(TCompanionOrderedSourceParameters);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TCompanionOrderedSourceControllerState
    : public NYTree::TYsonStruct
{
    std::optional<std::vector<int>> PartitionIndexes;

    REGISTER_YSON_STRUCT(TCompanionOrderedSourceControllerState);

    static void Register(TRegistrar registrar);
};

class TCompanionOrderedSourceController
    : public TSourceControllerBase
{
public:
    using TSourceControllerBase::TSourceControllerBase;
    YT_FLOW_EXTEND_PARAMETERS(TCompanionOrderedSourceParameters);

    ~TCompanionOrderedSourceController() override;

    void Init(IInitContextPtr initContext) final;
    std::optional<THashMap<TKey, NYTree::IMapNodePtr>> ListKeys() final;
    std::string GetSourceIdentity() const final;

private:
    TMutableStateClient<TCompanionOrderedSourceControllerState> State_;
    NConcurrency::TRetryingPeriodicExecutorPtr TopologyExecutor_;
};

DEFINE_REFCOUNTED_TYPE(TCompanionOrderedSourceController)

////////////////////////////////////////////////////////////////////////////////

class TCompanionOrderedSource
    : public TIntegerOffsetOrderedSourceBase
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TCompanionOrderedSourceParameters);
    using TSourceController = TCompanionOrderedSourceController;

    //! The adapter supports stable groups when the serving connector explicitly confirms replay stability.
    static constexpr bool ReplayStable = true;

    TCompanionOrderedSource(TSourceContextPtr context, TDynamicSourceContextPtr dynamicContext);

private:
    struct TPendingRead
    {
        TOrderedSourceReadRequest Request;
        TFuture<TCompanionOrderedSourceExecuteResponsePtr> FutureResponse;
    };

    const int PartitionIndex_;
    ICompanionClientPtr Client_;
    IStatusErrorStatePtr DescribeErrorState_;
    IStatusErrorStatePtr AdvanceErrorState_;
    IStatusErrorStatePtr ReadErrorState_;
    NConcurrency::TRetryingPeriodicExecutorPtr PartitionInfoExecutor_;
    TCancelable ReadOperation_;
    std::optional<TPendingRead> PendingRead_;
    std::optional<TOffset> ReplayTrimmedOffset_;
    NTableClient::TTableSchemaPtr ReadSchema_;
    NYson::TYsonString ReadSchemaBytes_;
    TBackoffStrategy ReadBackoff_;
    std::optional<TCpuInstant> ReadRetryDeadline_;
    //! As in the in-process queue source, the finite read barrier belongs to this instance.
    std::optional<std::string> ReadStartToken_;
    std::optional<i64> ConsumerOffset_;
    //! The highest read start offset reported by periodic partition updates or consumer advances.
    std::optional<i64> AvailableReadFrom_;
    i64 PersistedOffset_ = 0;
    bool Terminated_ = false;

    void DoInit() final;
    void DoTerminate() final;
    void DoReportPersistedOffset(TOffset offsetExclusive) final;
    TFuture<std::vector<TRecord>> DoReadNextBatch(
        const TMessageBatcherSettingsPtr& settings,
        TOffset nextOffset,
        std::optional<TOffset> offsetLimitExclusive) final;
    TFuture<std::vector<TRecord>> DoReadRange(
        const TMessageBatcherSettingsPtr& settings,
        TOffset nextOffset,
        TOffset endExclusive) final;
    TFuture<std::optional<TOffset>> DoFetchTrimmedOffset() final;

    TOrderedSourcePartitionInfo DescribePartition();
    TError TryUpdatePartitionInfo();
    TError TryAdvanceConsumer();
    TFuture<std::vector<TRecord>> ReadRecords(
        const TMessageBatcherSettingsPtr& settings,
        TOffset nextOffset,
        std::optional<TOffset> offsetLimitExclusive,
        bool wholeRange);
    std::vector<TRecord> ReadBatch(
        const TMessageBatcherSettingsPtr& settings,
        i64 nextOffset,
        std::optional<i64> offsetLimitExclusive,
        bool wholeRange,
        TInstant deadline);
    void CancelPendingRead(const TError& error);
    std::vector<TRecord> DecodeRead(
        const TOrderedSourceReadRequest& request,
        const TCompanionOrderedSourceExecuteResponse::TRead& batch,
        TMessageBatchLimiter* limiter);
};

DEFINE_REFCOUNTED_TYPE(TCompanionOrderedSource)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
