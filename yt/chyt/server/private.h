#pragma once

#include <yt/yt/core/logging/log.h>

#include <yt/yt/library/profiling/sensor.h>

#include <yt/yt/library/clickhouse_functions/public.h>

#include <yt/yt/ytlib/chunk_client/public.h>

#include <library/cpp/yt/misc/leaky_global.h>

#include <Common/COW.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>

#include <Interpreters/Context_fwd.h>

#include <Parsers/IAST_fwd.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

//! General-purpose logger for our code.
YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, ClickHouseYtLogger, "ClickHouseYT");
//! Logger which is used by ClickHouse native code.
YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, ClickHouseNativeLogger, "ClickHouseNative");
//! Root profiler for all metrics.
YT_DEFINE_LEAKY_GLOBAL(const NProfiling::TProfiler, ClickHouseProfiler, "/clickhouse");
//! Profiler for our own metrics.
YT_DEFINE_LEAKY_GLOBAL(const NProfiling::TProfiler, ClickHouseYtProfiler, ClickHouseProfiler().WithPrefix("/yt"));
//! Profiler exporting raw ClickHouse metrics.
YT_DEFINE_LEAKY_GLOBAL(const NProfiling::TProfiler, ClickHouseNativeProfiler, ClickHouseProfiler().WithPrefix("/native"));

DEFINE_ENUM(EServerExitCode,
    ((GracefulInterruption)    (  0))
    ((InterruptionTimedOut)    (100))
    ((InvokerLivenessChecker)  (101))
);

constexpr int SentinelMaxStringLength = 50;

constexpr int YqlOperationIdLength = 24;

constexpr int MaxSupportedCHDecimalPrecision = 76;

DEFINE_ENUM(ELowCardinalityMode,
    (None)
    (FromStatistics)
    (StringOnly)
    (All)
);

extern const std::string CacheUserName;
extern const std::string ChytSqlObjectsUserName;
extern const std::string DictionariesUserName;
extern const std::string InternalRemoteUserName;
extern const std::string InternalClusterName;

//! Contains the main attributes of the table that are used in CHYT, with the exception of schema and schema_id.
extern const std::vector<std::string> TableAttributesToFetch;
extern const std::string TableSchemaAttribute;
extern const std::string TableSchemaIdAttribute;

extern const std::string ParamTransactionId;

extern const std::string LowCardinalityTag;

//! Columns with the YT tz_* types tagged with this tag are represented in CH as
//! `Tuple(value <datetime type>, tz UInt16)` instead of a plain datetime type.
extern const std::string TzAsTupleTag;

////////////////////////////////////////////////////////////////////////////////

namespace NProto {

////////////////////////////////////////////////////////////////////////////////

class TSubquerySpec;
class TChytRequest;
class TSqlObjectInfo;
class TProgressValues;
class TQueryProgressValues;

////////////////////////////////////////////////////////////////////////////////

} // namespace NProto

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(IQueryExecution)

DECLARE_REFCOUNTED_STRUCT(TEngineConfig)
DECLARE_REFCOUNTED_STRUCT(TDictionarySourceYtConfig)
DECLARE_REFCOUNTED_STRUCT(TDictionarySourceConfig)
DECLARE_REFCOUNTED_STRUCT(TDictionaryConfig)
DECLARE_REFCOUNTED_STRUCT(TClickHouseServerBootstrapConfig)
DECLARE_REFCOUNTED_STRUCT(TClickHouseServerDynamicConfig)
DECLARE_REFCOUNTED_STRUCT(TUserConfig)
DECLARE_REFCOUNTED_STRUCT(TShowTablesConfig)
DECLARE_REFCOUNTED_STRUCT(TSubqueryConfig)
DECLARE_REFCOUNTED_STRUCT(TSystemLogConfig)
DECLARE_REFCOUNTED_STRUCT(TPocoInvalidCertificateHandlerConfig)
DECLARE_REFCOUNTED_STRUCT(TPocoOpenSslConfigEntry)
DECLARE_REFCOUNTED_STRUCT(TPocoOpenSslConfig)
DECLARE_REFCOUNTED_STRUCT(TQueryCacheConfig)
DECLARE_REFCOUNTED_STRUCT(TUserDefinedSqlObjectsStorageConfig)
DECLARE_REFCOUNTED_STRUCT(TCypressObjectRepositoryConfig)
DECLARE_REFCOUNTED_STRUCT(TBrokerReaderConfig)
DECLARE_REFCOUNTED_CLASS(TBrokerMetadataFetcher)
DECLARE_REFCOUNTED_STRUCT(TMaterializedViewsConfig)
DECLARE_REFCOUNTED_CLASS(TMaterializedViewCoordinator)
DECLARE_REFCOUNTED_STRUCT(TDictionaryAccessControlConfig)
DECLARE_REFCOUNTED_STRUCT(TSystemLogTableExporterConfig)
DECLARE_REFCOUNTED_STRUCT(TSystemLogTableExportersConfig)
DECLARE_REFCOUNTED_STRUCT(TMemoryWatchdogConfig)
DECLARE_REFCOUNTED_STRUCT(THealthCheckerConfig)
DECLARE_REFCOUNTED_CLASS(TQueryRegistry)
DECLARE_REFCOUNTED_CLASS(THealthChecker)
DECLARE_REFCOUNTED_STRUCT(TTable)
DECLARE_REFCOUNTED_CLASS(TQueryContext)
DECLARE_REFCOUNTED_STRUCT(TStorageContext)
DECLARE_REFCOUNTED_STRUCT(TClickHouseConfig)
DECLARE_REFCOUNTED_STRUCT(TYtConfig)
DECLARE_REFCOUNTED_STRUCT(TYtDynamicConfig)
DECLARE_REFCOUNTED_CLASS(TDynamicConfigManager)
DECLARE_REFCOUNTED_STRUCT(IClickHouseHost)
DECLARE_REFCOUNTED_STRUCT(IClickHouseServer)
DECLARE_REFCOUNTED_STRUCT(TQuerySettings)
DECLARE_REFCOUNTED_CLASS(THost)
DECLARE_REFCOUNTED_STRUCT(TLauncherConfig)
DECLARE_REFCOUNTED_STRUCT(TMemoryConfig)
DECLARE_REFCOUNTED_CLASS(TMemoryWatchdog)
DECLARE_REFCOUNTED_STRUCT(TCompositeSettings)
DECLARE_REFCOUNTED_STRUCT(TLowCardinalitySettings)
DECLARE_REFCOUNTED_STRUCT(TConversionSettings)
DECLARE_REFCOUNTED_STRUCT(TDynamicTableSettings)
DECLARE_REFCOUNTED_STRUCT(TTestingSettings)
DECLARE_REFCOUNTED_STRUCT(TExecutionSettings)
DECLARE_REFCOUNTED_CLASS(TClickHouseIndex)
DECLARE_REFCOUNTED_STRUCT(TGossipConfig)
DECLARE_REFCOUNTED_STRUCT(TInvokerLivenessCheckerConfig)
DECLARE_REFCOUNTED_STRUCT(TQueryRegistryConfig)
DECLARE_REFCOUNTED_STRUCT(TQuerySamplingConfig)
DECLARE_REFCOUNTED_STRUCT(TClickHouseTableConfig)
DECLARE_REFCOUNTED_STRUCT(TSerializableSpanContext)
DECLARE_REFCOUNTED_STRUCT(TSecondaryQueryHeader)
DECLARE_REFCOUNTED_CLASS(TInvokerLivenessChecker)
DECLARE_REFCOUNTED_STRUCT(TConcatTablesSettings)
DECLARE_REFCOUNTED_STRUCT(TCachingSettings)
DECLARE_REFCOUNTED_STRUCT(TListDirSettings)
DECLARE_REFCOUNTED_STRUCT(TPrewhereSettings)
DECLARE_REFCOUNTED_STRUCT(TReadPlanWithFilter)
DECLARE_REFCOUNTED_CLASS(TSecondaryQueryReadTaskPuller)
DECLARE_REFCOUNTED_CLASS(TSecondaryQueryReadTaskIterator)
DECLARE_REFCOUNTED_CLASS(TCypressObjectRepository)
DECLARE_REFCOUNTED_CLASS(TTableSchemaCache)
DECLARE_REFCOUNTED_CLASS(TCachedTableSchema)
DECLARE_REFCOUNTED_CLASS(TChunkSpecCache)
DECLARE_REFCOUNTED_STRUCT(IDictionaryAccessControl)
DECLARE_REFCOUNTED_STRUCT(TExecutionProfilingConfig)

struct TValue;
struct TSubquerySpec;
struct TQueryInput;
struct TSubquery;
struct TSecondaryQuery;
struct TQueryAnalysisResult;
class TClickHouseIndexBuilder;
struct TSqlObjectInfo;
struct TQueryFinishInfo;
struct TQueryProgressValues;
class TQueryProgress;
struct TMaterializedViewConfiguration;

struct IStorageDistributor;
using IStorageDistributorPtr = std::shared_ptr<IStorageDistributor>;

struct IUserDefinedSqlObjectsYTStorage;

using TSecondaryQueryReadDescriptors = std::vector<NChunkClient::TDataSliceDescriptor>;

////////////////////////////////////////////////////////////////////////////////

//! This enum corresponds to DB::ClientInfo::QueryKind.
DEFINE_ENUM(EQueryKind,
    ((NoQuery)        (0))
    ((InitialQuery)   (1))
    ((SecondaryQuery) (2))
);

//! This enum corresponds to DB::ClientInfo::Interface.
DEFINE_ENUM(EInterface,
    ((TCP)            (1))
    ((HTTP)           (2))
);

DEFINE_ENUM(EInstanceState,
    ((Active)         (0))
    ((Stopped)        (1))
);

DEFINE_ENUM(EQueryPhase,
    ((Start)          (0))
    ((Preparation)    (1))
    ((Execution)      (2))
    ((Finish)         (3))
);

DEFINE_ENUM(EDeducedStatementMode,
    ((In)             (0))
    ((DNF)            (1))
);

DEFINE_ENUM(EJoinPolicy,
    // Always execute join locally.
    // Both left and right tables will be read according to SelectPolicy.
    ((Local)             (0))
    // Distribute join in Initial Queries, but execute it locally in Secondary Queries
    // to avoid exponential number of the secondary queries.
    ((DistributeInitial) (1))
    // Always distribute join.
    ((Distribute)        (2))
);

DEFINE_ENUM(ESelectPolicy,
    // Always read tables on local node only.
    ((Local)             (0))
    // Distribute select in initial queries, but read tables locally in secondary queries.
    ((DistributeInitial) (1))
    // Always distribute select queries.
    ((Distribute)        (2))
);

DEFINE_ENUM(EDistributedInsertStage,
    // Never distribute.
    ((None)               (0))
    // Always distribute, even if aggregation is not completed.
    ((WithMergeableState) (1))
    // Distribute queries if aggregation can be done locally.
    // Limit/OrderBy statements are processed locally, but the whole result is not sorted
    // and can contain up to (instance count) * (N limit) rows.
    ((AfterAggregation)   (2))
    // Distribute only when query can be fully processed on workers.
    ((Complete)           (3))
);

// For concatYtTables.
DEFINE_ENUM(EMissingColumnMode,
    ((Throw)      (0))
    ((Drop)       (1))
    ((ReadAsNull) (2))
);

// For concatYtTables.
DEFINE_ENUM(ETypeMismatchMode,
    ((Throw)     (0))
    ((Drop)      (1))
    ((ReadAsAny) (2))
);

DEFINE_ENUM(EInvalidateCacheMode,
    ((None)  (0))
    ((Local) (1))
    ((Async) (2))
    ((Sync)  (3))
);

DEFINE_ENUM(ETableReadLockMode,
    // Snapshot lock for table is not acquired.
    ((None)       (0))
    // Table info is fetched after the snapshot lock is acquired.
    ((Sync)       (1))
    // In this mode we try to acquire locks asynchronously
    // without adding latency to most requests.
    // It doesn't guarantee full atomicity.
    ((BestEffort) (2))
);

DEFINE_ENUM(EStorageConflictResolveMode,
    ((Throw)    (0))
    ((Clique)   (1))
    ((YT)       (2) ("yt"))
);

DEFINE_ENUM(EMaterializedViewSourceType,
    (StaticTable)
    (TableRange)
    (Queue)
    (Query)
    (BrokerTopic)
);

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EPreliminaryCheckPermissionResult,
    (RowLevelAcePresent)
    (RowLevelAceNotPresent)
    (ResolveError)
);

////////////////////////////////////////////////////////////////////////////////

using TQueryId = TGuid;

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_ERROR_ENUM(
    ((SubqueryDataWeightLimitExceeded) (2900))
);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer

////////////////////////////////////////////////////////////////////////////////

namespace DB {

////////////////////////////////////////////////////////////////////////////////

// Forward declaration of all necessary ClickHouse classes and enum values.

namespace ErrorCodes {

////////////////////////////////////////////////////////////////////////////////

extern const int CANNOT_SELECT;
extern const int INCOMPATIBLE_COLUMNS;
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING;
extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
extern const int UNKNOWN_TYPE;
extern const int IP_ADDRESS_NOT_ALLOWED;
extern const int UNKNOWN_USER;
extern const int ILLEGAL_COLUMN;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int NO_SUCH_COLUMN_IN_TABLE;

////////////////////////////////////////////////////////////////////////////////

} // namespace ErrorCodes

////////////////////////////////////////////////////////////////////////////////

class AccessControl;
class ASTCreateQuery;
class Block;
class ColumnsDescription;
class Field;
class IDatabase;
class KeyCondition;
class NamesAndTypesList;
class Pipe;
class StorageFactory;
class VirtualColumnsDescription;
class ActionsDAG;

struct ASTTableExpression;
struct ProcessListForUserInfo;
struct QueryStatusInfo;
struct SelectQueryInfo;
struct Settings;
struct RefreshSchedule;
struct StorageID;

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

class IDataType;
using DataTypePtr = std::shared_ptr<const IDataType>;

class IColumn;
using ColumnPtr = COW<IColumn>::Ptr;
using MutableColumnPtr = COW<IColumn>::MutablePtr;

class StorageFactory;

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

struct PrewhereInfo;
using PrewhereInfoPtr = std::shared_ptr<PrewhereInfo>;

class IDatabase;
using DatabasePtr = std::shared_ptr<IDatabase>;

class IDictionarySource;
using DictionarySourcePtr = std::shared_ptr<IDictionarySource>;

// TODO(max42): get rid of this!
void registerStorageMemory(StorageFactory& factory);
void registerStorageBuffer(StorageFactory& factory);

////////////////////////////////////////////////////////////////////////////////

} // namespace DB

////////////////////////////////////////////////////////////////////////////////

namespace DBPoco::Util {

////////////////////////////////////////////////////////////////////////////////

class AbstractConfiguration;

////////////////////////////////////////////////////////////////////////////////

} // namespace DBPoco::Util

////////////////////////////////////////////////////////////////////////////////

namespace ProfileEvents {

////////////////////////////////////////////////////////////////////////////////

extern const Event Query;
extern const Event SelectQuery;
extern const Event InsertQuery;
extern const Event InsertedRows;
extern const Event InsertedBytes;
extern const Event ContextLock;
extern const Event RealTimeMicroseconds;
extern const Event UserTimeMicroseconds;
extern const Event SystemTimeMicroseconds;
extern const Event SoftPageFaults;
extern const Event HardPageFaults;
extern const Event OSIOWaitMicroseconds;
extern const Event OSCPUWaitMicroseconds;
extern const Event OSCPUVirtualTimeMicroseconds;
extern const Event OSReadChars;
extern const Event OSWriteChars;
extern const Event OSReadBytes;
extern const Event OSWriteBytes;


////////////////////////////////////////////////////////////////////////////////

} // namespace ProfileEvents

////////////////////////////////////////////////////////////////////////////////

namespace CurrentMetrics {

////////////////////////////////////////////////////////////////////////////////

extern const Metric Revision;
extern const Metric VersionInteger;
extern const Metric MemoryTracking;

////////////////////////////////////////////////////////////////////////////////

} // namespace CurrentMetrics

////////////////////////////////////////////////////////////////////////////////
