#pragma once

#include "read_state.h"
#include "source_public.h"
#include "source_spec.h"

#include <yt/yt/flow/library/cpp/connectors/common/ordered_source_base.h>
#include <yt/yt/flow/library/cpp/connectors/common/source_controller_base.h>

#include <yt/yt/flow/library/cpp/common/message_batcher.h>
#include <yt/yt/flow/library/cpp/common/registry.h>

#include <yt/yt/flow/library/cpp/resources/yt_client_factory.h>
#include <yt/yt/flow/library/cpp/status_profiler/public.h>

#include <yt/yt/client/api/table_reader.h>
#include <yt/yt/client/ypath/rich.h>
#include <yt/yt/core/ypath/public.h>

#include <yt/yt/client/complex_types/yson_format_conversion.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/client/queue_client/public.h>

#include <yt/yt/library/profiling/sensor.h>

#include <map>

namespace NYT::NFlow::NStaticTableConnector {

////////////////////////////////////////////////////////////////////////////////

struct TPartitionStatus
    : public virtual NYTree::TYsonStruct
{
    i64 CommittedOffsetExclusive{};

    REGISTER_YSON_STRUCT(TPartitionStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPartitionStatus);

////////////////////////////////////////////////////////////////////////////////

struct TPlannedRead
    : public NYTree::TYsonStructLite
{
    i64 EndOffset{};
    TReadRange Plan;

    REGISTER_YSON_STRUCT_LITE(TPlannedRead);

    static void Register(TRegistrar registrar);
};

struct TPlannedReads
    : public NYTree::TYsonStructLite
{
    // Filtering can publish a later row first, leaving gaps between intervals.
    std::map<i64, TPlannedRead> ByBeginOffset;

    const TPlannedRead* Find(i64 offset) const;
    i64 SkipPublished(i64 offset) const;
    void Add(i64 begin, i64 end, const TReadRange& plan);
    void Trim(i64 offset);

    REGISTER_YSON_STRUCT_LITE(TPlannedReads);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

class TSource
    : public TIntegerOffsetOrderedSourceBase
{
public:
    using TSourceController = TSourceController;

    YT_FLOW_EXTEND_PARAMETERS(TTableSourceParameters);
    YT_FLOW_EXTEND_DYNAMIC_PARAMETERS(TDynamicTableSourceParameters);
    YT_FLOW_EXTEND_DYNAMIC_PARTITION_SPEC(TDynamicTableSourcePartitionSpec);

public:
    TSource(
        TSourceContextPtr context,
        TDynamicSourceContextPtr dynamicContext);

    // Creates the converter used for V1 `any` columns. Such columns may carry any wire type
    // depending on how the table was written: String cells contain pre-serialized raw YSON bytes
    // (for example, written via the Python unstructured writer) and are emitted via OnRaw; other
    // native types are serialized with UnversionedValueToYson.
    static NComplexTypes::TYsonServerToClientConverter MakeAnyColumnConverter();

    // Single pass over nameTable × tableSchema.
    // Fills wireTypes[id] for each schema-declared column; leaves EValueType::Min for others.
    // Returns anyConverters: a converter for every schema-declared Any column (V1 any columns get
    // MakeAnyColumnConverter(); V3 complex types get CreateYsonServerToClientConverter).
    // Empty when |tableSchema| is null (weak schema).
    static THashMap<int, NComplexTypes::TYsonServerToClientConverter> InferTableSchema(
        const NTableClient::TNameTablePtr& nameTable,
        const NTableClient::TTableSchemaPtr& tableSchema,
        std::vector<NTableClient::EValueType>& wireTypes);

    // mappingIndex[nameTableIdx] == returnedSchemaColumnNumber.
    // |wireTypes|: pre-built by InferTableSchema; wireTypes[id] == EValueType::Min means "not in schema".
    // |anyConverters|: pre-built by InferTableSchema; cells for columns present in it are normalized
    //   to Any regardless of their physical wire type (Null cells are preserved as-is).
    static std::pair<NTableClient::TTableSchemaPtr, std::vector<int>> GetSchemaAndMappingIndex(
        const TSharedRange<NTableClient::TUnversionedRow>& unversionedRowRange,
        const NTableClient::TNameTablePtr& nameTable,
        const std::vector<NTableClient::EValueType>& wireTypes,
        const THashMap<int, NComplexTypes::TYsonServerToClientConverter>& anyConverters,
        const std::optional<std::string>& tableMetaColumn = std::nullopt);

    // Converts a cell to an Any cell using the provided converter.
    // If |converter| is non-null: calls the |converter| to produce named-format YSON in |ysonBuffer|.
    //   V3 complex types use CreateYsonServerToClientConverter (positional->named).
    //   V1 any columns use MakeAnyColumnConverter().
    // If |converter| is null (no schema info, e.g. weak schema): retypes to Any keeping bytes as-is.
    // |ysonBuffer| must remain alive as long as the returned value is in use.
    static NTableClient::TUnversionedValue ConvertCellToAny(
        const NTableClient::TUnversionedValue& cell,
        const NComplexTypes::TYsonServerToClientConverter* converter,
        TString& ysonBuffer);

    // Creates a throttler configuration that guarantees forward progress.
    static NConcurrency::TThroughputThrottlerConfigPtr CreateThrottlerConfig(
        double rowsPerSecond,
        TDuration throttlerPeriod);

    // Decides whether a pending reader creation or read stream must be given up on.
    // Returns the error to report; OK means "not ready yet, keep polling".
    static TError ClassifyPendingRead(
        const TFuture<void>& pendingRead,
        TDuration timeSinceReadProgress,
        TDuration readTimeout);

private:
    void AdjustInflight(const TInflightStreamTraverseDataPtr& inflight) final;

    void DoInitReplayState(const IInitContextPtr& initContext) final;
    void DoMarkPublished(const TOffset& offset) final;
    void DoSyncReplayState(const TOffset& persistedOffsetExclusive) final;

    void DoInit() final;
    void DoTerminate() final;

    void ReconfigureThrottler();

    // Reports |error| and discards the reader so that the next read recreates it.
    void DropReader(const TError& error);

    // Cancels the in-flight read (reader creation or ready event) and discards the reader.
    void CancelReader(const TError& error);

    TFuture<std::vector<TRecord>> DoReadNextBatch(
        const TMessageBatcherSettingsPtr& settings,
        TOffset nextOffset,
        std::optional<TOffset> offsetLimit) final;

    void DoReportPersistedOffset(TOffset offsetExclusive) final;

    NYTree::IMapNodePtr GetPartitionStatus() final;

    bool IsFinite() final;

protected:
    const NLogging::TLogger Logger;

private:
    const NProfiling::TCounter ReadRowsCounter_;
    const NProfiling::TGauge ReadRateLimitGauge_;

    IStatusErrorStatePtr ReadErrorState_;
    NApi::IClientPtr Client_;
    NConcurrency::IReconfigurableThroughputThrottlerPtr Throttler_;

    std::atomic<i64> PersistedOffsetExclusive_ = -1;
    TPlannedReads PendingPlannedReads_;
    TMutableStateClient<TPlannedReads> PublishedReads_;
    TFuture<NApi::ITableReaderPtr> ReaderFuture_;
    i64 CurrentOffset_ = 0;

    TInstant LastReadProgressInstant_ = TInstant::Zero();
};

DEFINE_REFCOUNTED_TYPE(TSource);

////////////////////////////////////////////////////////////////////////////////

using TLegacyReadRanges = THashMap<TRangeId, std::pair<i64, i64>>;

struct TSourceControllerTable
    : public virtual NYTree::TYsonStruct
{
    i64 Era{};

    // Path with cluster.
    NYPath::TRichYPath Path;

    i64 RowCount{};
    i64 ByteSize{};
    TSystemTimestamp EventTimestamp;
    TSystemTimestamp SystemTimestamp;

    // Position of this table's directory name within its (Era, EventTimestamp) group.
    i64 EventOrdinal{};

    TTableReadStatePtr ReadState;

    // COMPAT(mikari): keep old progress in sync for rollback.
    i64 LegacyDistributedRows{};
    TLegacyReadRanges LegacyDistributingRanges;

    void SetLimit(i64 limit, TSystemTimestamp now);
    bool CanSchedule() const;
    void ScheduleRange(TRangeId rangeId, i64 maxRowCount, double plannedRowsPerSecond);
    bool FinishRange(TRangeId rangeId);
    void SkipRemainingRows();

    i64 GetNotDistributedRows() const;

    std::string GetName() const;

    std::tuple<i64, TSystemTimestamp, i64> GetOrderingKey() const; // Era, EventTimestamp, EventOrdinal

    REGISTER_YSON_STRUCT(TSourceControllerTable);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSourceControllerTable);

i64 CalculateRemainingRowCount(
    const TSourceControllerTable& table,
    const THashMap<TRangeId, i64>& committedOffsets);

bool IsReadFinished(const TSourceControllerTable& table);

bool HasUnreportedRanges(
    const TTableReadState& state,
    const THashMap<TRangeId, i64>& committedOffsets);

TSystemTimestamp CalculateFutureTimestamp(
    const TSourceControllerTable& table,
    const THashMap<TRangeId, i64>& committedOffsets,
    TSystemTimestamp now);

////////////////////////////////////////////////////////////////////////////////

struct TClusterProgress
    : public NYTree::TYsonStruct
{
    // Cluster name -> stashed table.
    THashMap<std::string, TSourceControllerTablePtr> ByCluster;

    // Ordering key of the table this progress belongs to.
    i64 Era{};
    TSystemTimestamp EventTimestamp;
    i64 EventOrdinal{};

    REGISTER_YSON_STRUCT(TClusterProgress);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TClusterProgress);

struct TEventNameOrder
    : public NYTree::TYsonStruct
{
    TSystemTimestamp EventTimestamp;
    std::vector<std::string> Names;

    REGISTER_YSON_STRUCT(TEventNameOrder);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TEventNameOrder);

struct TSourceControllerState
    : public NYTree::TYsonStruct
{
    // At least one table discovering was completed.
    bool Inited{};

    // All tables with GetOrderingKey() < DistributingTable->GetOrderingKey() are considered as fully processed.
    TSourceControllerTablePtr DistributingTable;
    bool DistributionFinished{}; // Current table is processed or its processing was interrupted.

    i64 Era{};
    TInstant EraStartInstant;

    // Sizes of tables that are found, but not distributing or processed yet.
    i64 PendingCount{};
    i64 PendingBytes{};

    // For metrics of processed tables.
    i64 ProcessedTables{};
    i64 LostTables{};

    TEventNameOrderPtr EventNameOrder;

    TClusterProgressPtr ClusterProgress;

    // Tables whose ranges were abandoned mid-read
    std::vector<TSourceControllerTablePtr> PendingCleanupTables;

    TInstant ActiveClusterUnavailableSince;

    std::optional<i64> CutoverEra;
    std::optional<TSystemTimestamp> CutoverEventTimestamp;
    std::vector<std::string> CutoverProcessedTableNames;

    REGISTER_YSON_STRUCT(TSourceControllerState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSourceControllerState);

////////////////////////////////////////////////////////////////////////////////

struct TListedTables
{
    std::vector<TSourceControllerTablePtr> Tables;
    THashSet<std::string> UnavailableClusters;
};

////////////////////////////////////////////////////////////////////////////////

struct TFailoverDecision
{
    TSourceControllerTablePtr NewTable;
    std::string StashedCluster;
};

////////////////////////////////////////////////////////////////////////////////

class TSourceController
    : public TSourceControllerBase
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TTableSourceParameters);
    YT_FLOW_EXTEND_DYNAMIC_PARAMETERS(TDynamicTableSourceParameters);

    TSourceController(
        TSourceControllerContextPtr context,
        TDynamicSourceControllerContextPtr dynamicContext);

    void Init(IInitContextPtr initContext) final;
    void Sync() final;
    void Commit() final;

    void UpdatePartitionStatuses(const THashMap<TKey, TExtendedSourcePartitionStatusPtr>& statuses) override;
    void CheckDistributionFinished();

    void UpdateMetrics();
    std::optional<TSourceObservation> ObservePartitions(const THashSet<TKey>& ownedKeys) override;

    static TSystemTimestamp CalculateEventWatermark(
        TSystemTimestamp tableEventTimestamp,
        TSystemTimestamp now,
        bool isIdle,
        const std::optional<TDuration>& idleWatermarkDelay);

    static double GetDesiredRowsPerSecond(
        const TDynamicTableSourceParametersPtr& dynamicParameters,
        const TSourceControllerTable* distributingTable);

    static THashMap<TRangeId, NYTree::IMapNodePtr> DoDistributing(
        const TDynamicTableSourceParametersPtr& dynamicParameters,
        double desiredRangeRowsPerSecond,
        const THashMap<TRangeId, i64>& committedOffsetsExclusive,
        const TSourceControllerTablePtr& distributingTable,
        std::function<TRangeId()> rangeIdGenerator,
        TSystemTimestamp now);

    static THashMap<TRangeId, NYTree::IMapNodePtr> BuildPartitionSpecs(
        const TSourceControllerTablePtr& table,
        double totalRowsPerSecond,
        double rangeRowsPerSecond);

    static void FilterTables(
        std::vector<TSourceControllerTablePtr>& tables,
        const TDynamicTableSourceParametersPtr& dynamicSourceParameters,
        const TSourceControllerTablePtr& lastProcessingTable,
        const TEventNameOrderPtr& nameOrder = {},
        std::optional<i64> cutoverEra = {},
        std::optional<TSystemTimestamp> cutoverEventTimestamp = {},
        const std::vector<std::string>& cutoverProcessedTableNames = {});

    static double GetDesiredRangeRowsPerSecond(
        const TDynamicTableSourceParametersPtr& dynamicParameters,
        const TSourceControllerTable* distributingTable);

    static TSystemTimestamp ExtractTimestamp(
        const NYTree::INodePtr& node,
        const TTableTimestampLocatorSpecPtr& locator);

    static std::vector<std::string> GetRequiredTableAttributes(const TTableSourceParametersPtr& sourceSpec);

    static std::vector<TSourceControllerTablePtr> MakeTables(
        const std::vector<std::pair<NYPath::TRichYPath, NYTree::INodePtr>>& tablesInfo,
        const TTableSourceParametersPtr& sourceSpec,
        const TDynamicTableSourceParametersPtr& dynamicSourceSpec,
        const TSourceControllerTablePtr& lastProcessingTable,
        i64 era,
        const TEventNameOrderPtr& nameOrder = {},
        std::optional<i64> cutoverEra = {},
        std::optional<TSystemTimestamp> cutoverEventTimestamp = {},
        const std::vector<std::string>& cutoverProcessedTableNames = {});

    static bool IsTableLess(
        const TSourceControllerTablePtr& lhs,
        const TSourceControllerTablePtr& rhs);

    static bool IsSameTableKey(
        const TSourceControllerTablePtr& lhs,
        const TSourceControllerTablePtr& rhs);

    static void SortTables(
        std::vector<TSourceControllerTablePtr>& tables);

    static std::pair<NYPath::TRichYPath, NYTree::INodePtr> ResolveTable(
        const NApi::IClientPtr& client,
        const NYPath::TRichYPath& table,
        const std::vector<std::string>& attributes);

    static void AssignEventOrdinals(
        std::vector<TSourceControllerTablePtr>& tables,
        TSourceControllerState* state);

    static void UpdateControllerState(
        TSourceControllerState* state,
        const std::vector<TSourceControllerTablePtr>& tables,
        const NLogging::TLogger& publicLogger);

    static bool ApplyRestartInstantLogic(
        TSourceControllerState* state,
        TInstant restartInstant,
        const NLogging::TLogger& publicLogger);

    // Get all new tables with timestamp >= watermark.
    // Used to estimate lags. And to get some tables to process.
    // Needs some cache.
    // Returned tables are sorted by EventTimestamp.
    // Function overrides must be thread-safe.
    virtual TListedTables GetTables(
        const TTableSourceParametersPtr& sourceSpec,
        const TDynamicTableSourceParametersPtr& dynamicSourceSpec,
        i64 era,
        const TSourceControllerTablePtr& lastProcessingTable,
        const TEventNameOrderPtr& nameOrder,
        std::optional<i64> cutoverEra,
        std::optional<TSystemTimestamp> cutoverEventTimestamp,
        std::vector<std::string> cutoverProcessedTableNames);

    static std::vector<std::string> GetPathClusters(const NYPath::TRichYPath& path);

    static bool IsMultiCluster(const TTableSourceParametersPtr& sourceSpec);

    static std::vector<TSourceControllerTablePtr> MergeByName(
        const std::vector<std::vector<TSourceControllerTablePtr>>& perClusterActiveFirst);

    static TSourceControllerTablePtr FindReplicaServingCurrentTable(
        const std::vector<TSourceControllerTablePtr>& tables,
        const std::string& name);

    static TSourceControllerTablePtr MakeFailoverTable(
        const TSourceControllerTablePtr& current,
        const TSourceControllerTablePtr& serving,
        const TSourceControllerTablePtr& resumeFrom,
        TSystemTimestamp now,
        const TDynamicTableSourceParametersPtr& dynamicParameters);

    static std::optional<TFailoverDecision> DecideFailover(
        const TSourceControllerTablePtr& current,
        const TSourceControllerTablePtr& servingReplica,
        const THashMap<std::string, TSourceControllerTablePtr>& stash,
        const NLogging::TLogger& publicLogger,
        TSystemTimestamp now,
        const TDynamicTableSourceParametersPtr& dynamicParameters);

    static void StashRangesForCleanup(
        TSourceControllerState* state,
        const TSourceControllerTablePtr& table);

    static void ResetStashIfTableChanged(
        TSourceControllerState* state,
        const TSourceControllerTablePtr& current);

    static void EnsureCurrentPresent(
        std::vector<TSourceControllerTablePtr>& tables,
        const TSourceControllerTablePtr& current);

protected:
    TFutureStreamInflight BuildFutureInflight(TSystemTimestamp now) const;

private:
    bool CheckDistributingTable();

    void ReconcileDistributingTable(TListedTables listed);

    std::vector<TSourceControllerTablePtr> ListClusterTables(
        const std::string& cluster,
        const TTableSourceParametersPtr& sourceSpec,
        const TDynamicTableSourceParametersPtr& dynamicSourceSpec,
        i64 era,
        const TSourceControllerTablePtr& lastProcessingTable,
        const TEventNameOrderPtr& nameOrder,
        std::optional<i64> cutoverEra,
        std::optional<TSystemTimestamp> cutoverEventTimestamp,
        const std::vector<std::string>& cutoverProcessedTableNames);

    TListedTables GetSingleClusterTables(
        const TTableSourceParametersPtr& sourceSpec,
        const TDynamicTableSourceParametersPtr& dynamicSourceSpec,
        i64 era,
        const TSourceControllerTablePtr& lastProcessingTable,
        const TEventNameOrderPtr& nameOrder,
        std::optional<i64> cutoverEra,
        std::optional<TSystemTimestamp> cutoverEventTimestamp,
        const std::vector<std::string>& cutoverProcessedTableNames);

    TListedTables GetMultiClusterTables(
        const TTableSourceParametersPtr& sourceSpec,
        const TDynamicTableSourceParametersPtr& dynamicSourceSpec,
        i64 era,
        const TSourceControllerTablePtr& lastProcessingTable,
        const TEventNameOrderPtr& nameOrder,
        std::optional<i64> cutoverEra,
        std::optional<TSystemTimestamp> cutoverEventTimestamp,
        const std::vector<std::string>& cutoverProcessedTableNames);

private:
    IStatusErrorStatePtr CheckDistributingTableErrorState_;
    TMutableStateClient<TSourceControllerState> State_;
    THashMap<TRangeId, i64> CommittedOffsetsExclusive_;
    TFuture<TListedTables> TablesFuture_;

    struct TMetrics
    {
        TMetrics(NProfiling::TProfiler profiler);

        NProfiling::TGauge ProcessedTables;
        NProfiling::TGauge LostTables;
    } Metrics_;
};

////////////////////////////////////////////////////////////////////////////////

std::pair<i64, i64> GetRowIndexRange(const NYPath::TRichYPath& path);
void SetRowIndexRange(NYPath::TRichYPath& path, i64 lower, i64 upper);

TSystemTimestamp ComputePlannedTimestamp(
    i64 rowIndex,
    std::pair<i64, i64> rowIndexRange,
    TSystemTimestamp plannedTimestamp,
    TDuration plannedReadDuration);

// Compares path & cluster.
bool IsOneTable(NYPath::TRichYPath& a, NYPath::TRichYPath& b);

////////////////////////////////////////////////////////////////////////////////


} // namespace NYT::NFlow::NStaticTableConnector
