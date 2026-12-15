#include "query_tracker_proxy.h"

#include "config.h"
#include "helpers.h"
#include "profiler.h"
#include "search_index.h"
#include "spyt_engine.h"
#include "yql_engine.h"

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/cypress_client/cypress_ypath_proxy.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/query_tracker_client/records/query.record.h>
#include <yt/yt/ytlib/query_tracker_client/helpers.h>

#include <yt/yt/ytlib/yql_client/yql_service_proxy.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/chunk_client/data_statistics.h>

#include <yt/yt/client/query_client/query_builder.h>

#include <yt/yt/client/table_client/record_helpers.h>
#include <yt/yt/client/table_client/wire_protocol.h>

#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/rpc/response_keeper.h>
#include <yt/yt/core/rpc/roaming_channel.h>

#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/iterator/functools.h>

#include <contrib/libs/pfr/include/pfr/tuple_size.hpp>

namespace NYT::NQueryTracker {

using namespace NApi;
using namespace NChunkClient::NProto;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NLogging;
using namespace NObjectClient;
using namespace NQueryTrackerClient;
using namespace NQueryTrackerClient::NRecords;
using namespace NSecurityClient;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

static TLogger Logger("QueryTrackerProxy");

namespace NDetail {

constexpr int MaxAccessControlObjectsPerQuery = 10;

static const TYsonString EmptyMap = TYsonString(TString("{}"));

//! Lookup one of query tracker state tables by query id.
template <class TRecordDescriptor>
TFuture<typename TRecordDescriptor::TRecordPartial> LookupQueryTrackerRecord(
    TQueryId queryId,
    const IClientPtr& client,
    const NYPath::TYPath& tablePath,
    const std::string& tableKind,
    const std::optional<std::vector<std::string>>& lookupKeys,
    TTimestamp timestamp)
{
    auto rowBuffer = New<TRowBuffer>();
    const auto& nameTable = TRecordDescriptor::Get()->GetNameTable();

    TLookupRowsOptions lookupOptions;
    if (lookupKeys) {
        std::vector<int> columnIds;
        for (const auto& key : *lookupKeys) {
            if (auto columnId = nameTable->FindId(key)) {
                columnIds.push_back(*columnId);
            }
        }
        lookupOptions.ColumnFilter = TColumnFilter(columnIds);
    }
    lookupOptions.Timestamp = timestamp;
    lookupOptions.KeepMissingRows = true;
    std::vector keys{
        TActiveQueryKey{.QueryId = queryId}.ToKey(rowBuffer),
    };
    auto asyncLookupResult = client->LookupRows(
        tablePath,
        TRecordDescriptor::Get()->GetNameTable(),
        MakeSharedRange(std::move(keys), rowBuffer),
        lookupOptions);
    auto asyncRecord = asyncLookupResult.Apply(BIND([=] (const TUnversionedLookupRowsResult& result) {
        auto optionalRecords = ToOptionalRecords<typename TRecordDescriptor::TRecordPartial>(result.Rowset);
        YT_VERIFY(optionalRecords.size() == 1);
        if (!optionalRecords[0]) {
            THROW_ERROR_EXCEPTION("Query %v is not found in %Qv query table", queryId, tableKind);
        }
        return *optionalRecords[0];
    }));
    return asyncRecord;
};

ESecurityAction CheckQueryAccessControl(
    const std::string& user,
    const std::optional<TYsonString>& accessControlObjects,
    const std::string& queryAuthor,
    const IClientPtr& client,
    EPermission permission,
    const std::optional<std::string>& adminsGroup)
{
    if (user == queryAuthor) {
        return ESecurityAction::Allow;
    }

    return CheckAccessControl(
        user,
        accessControlObjects,
        client,
        permission,
        adminsGroup);
}

void ThrowAccessDeniedException(
    TQueryId queryId,
    EPermission permission,
    const std::string& user,
    const std::optional<TYsonString>& accessControlObjects,
    const std::string& queryAuthor)
{
    THROW_ERROR_EXCEPTION(NSecurityClient::EErrorCode::AuthorizationError,
        "Access denied to query %v due to missing %Qv permission",
        queryId,
        permission)
        .With("user", user)
        .With("access_control_objects", accessControlObjects)
        .With("query_author", queryAuthor);
}

//! Lookup a query in active_queries and finished_queries tables by query id.
TQuery LookupQuery(
    TQueryId queryId,
    const IClientPtr& client,
    const NYPath::TYPath& root,
    std::optional<std::vector<std::string>> lookupKeys,
    TTimestamp timestamp,
    const TLogger& logger,
    const IMapNodePtr& progressOptions = nullptr)
{
    bool progressRequested = !lookupKeys ||
        std::find(lookupKeys->begin(), lookupKeys->end(), "progress") != lookupKeys->end();
    bool clearEngine = false;

    if (progressRequested &&
        lookupKeys &&
        std::find(lookupKeys->begin(), lookupKeys->end(), "engine") == lookupKeys->end())
    {
        lookupKeys->emplace_back("engine");
        clearEngine = true;
    }

    auto asyncActiveRecord = LookupQueryTrackerRecord<TActiveQueryDescriptor>(
        queryId,
        client,
        root + "/active_queries",
        "active",
        lookupKeys,
        timestamp);
    auto asyncFinishedRecord = LookupQueryTrackerRecord<TFinishedQueryDescriptor>(
        queryId,
        client,
        root + "/finished_queries",
        "finished",
        lookupKeys,
        timestamp);

    auto error = WaitFor(AnySucceeded(std::vector{asyncActiveRecord.AsVoid(), asyncFinishedRecord.AsVoid()}));
    if (!error.IsOK()) {
        THROW_ERROR_EXCEPTION(NQueryTrackerClient::EErrorCode::QueryNotFound,
            "Query %v is not found neither in active nor in finished query tables",
            queryId)
            .With(error);
    }
    bool isActive = asyncActiveRecord.IsSet() && asyncActiveRecord.GetOrCrash().IsOK();
    bool isFinished = asyncFinishedRecord.IsSet() && asyncFinishedRecord.GetOrCrash().IsOK();
    YT_VERIFY(isActive || isFinished);
    if (isActive && isFinished) {
        const auto& Logger = logger;
        YT_TLOG_ALERT("Query is found in both active and finished query tables")
            .With("QueryId", queryId)
            .With("Timestamp", timestamp);
    }

    TQuery query;
    if (isActive) {
        query = PartialRecordToQuery(asyncActiveRecord.GetOrCrash().Value());
    } else {
        query = PartialRecordToQuery(asyncFinishedRecord.GetOrCrash().Value());
    }

    {
        if (progressRequested &&
            query.Progress == EmptyMap &&
            query.Engine && *query.Engine == EQueryEngine::Yql)
        {
            auto getYqlProgressFromParts = isActive
                ? GetYqlProgressFromParts<true>
                : GetYqlProgressFromParts<false>;
            query.Progress = getYqlProgressFromParts(
                queryId,
                client,
                root,
                timestamp,
                progressOptions);
        } else if (progressRequested && progressOptions && progressOptions->GetChildCount() > 0) {
            THROW_ERROR_EXCEPTION(
                "Query %v stores progress in compact form; progress_options are not supported for it",
                queryId);
        }
    }

    if (clearEngine) {
        query.Engine.reset();
    }

    return query;
}

void ValidateQueryPermissions(
    TQueryId queryId,
    const NYPath::TYPath& root,
    TTimestamp timestamp,
    const std::string& user,
    const IClientPtr& client,
    EPermission permission,
    const std::optional<std::string>& adminsGroup,
    const TLogger& logger)
{
    static const std::vector<std::string> lookupKeys{
        "user",
        "access_control_objects",
    };
    auto query = LookupQuery(queryId, client, root, lookupKeys, timestamp, logger);
    auto securityAction = CheckQueryAccessControl(
        user,
        query.AccessControlObjects,
        *query.User,
        client,
        permission,
        adminsGroup);

    if (securityAction == ESecurityAction::Deny) {
        ThrowAccessDeniedException(queryId, permission, user, query.AccessControlObjects, *query.User);
    }
}

void VerifyAllAccessControlObjectsExist(const std::vector<std::string>& accessControlObjects, const IClientPtr& client)
{
    TNodeExistsOptions nodeExistsOptions;
    nodeExistsOptions.ReadFrom = EMasterChannelKind::Cache;
    nodeExistsOptions.SuccessStalenessBound = TDuration::Minutes(1);

    std::vector<TFuture<bool>> futures;
    for (const auto& accessControlObject : accessControlObjects) {
        futures.push_back(client->NodeExists(Format("%v/%v", QueriesAcoNamespacePath, ToYPathLiteral(accessControlObject)), nodeExistsOptions)
            .Apply(BIND([accessControlObject] (const TErrorOr<bool>& rspOrError) {
                if (!rspOrError.IsOK()) {
                    THROW_ERROR_EXCEPTION("Failed to check whether access control object %Qv exists", accessControlObject)
                        .With(rspOrError);
                }

                if (!rspOrError.Value()) {
                    THROW_ERROR_EXCEPTION(NYTree::EErrorCode::ResolveError,
                        "Access control object %Qv does not exist",
                        accessControlObject);
                }

                return true;
            })));
    }

    WaitFor(AllSucceeded(futures))
        .ThrowOnError();
}

TColumnFilter GetQueryResultColumnFilter(bool useRawResult)
{
    const auto& idMapping = TFinishedQueryResultDescriptor::Get()->GetIdMapping();
    if (useRawResult) {
        return {
            idMapping.QueryId,
            idMapping.Index,
            idMapping.IsRawTruncated,
        };
    }

    return {
        idMapping.QueryId,
        idMapping.Index,
        idMapping.Schema,
        idMapping.Error,
        idMapping.IsTruncated,
        idMapping.FullResult,
        idMapping.DataStatistics,
    };
}

TColumnFilter ReadQueryResultColumnFilter(bool useRawResult)
{
    const auto& idMapping = TFinishedQueryResultDescriptor::Get()->GetIdMapping();
    if (useRawResult) {
        return {
            idMapping.QueryId,
            idMapping.Index,
            idMapping.RawResult,
        };
    }

    return {
        idMapping.QueryId,
        idMapping.Index,
        idMapping.Error,
        idMapping.Schema,
        idMapping.Rowset,
    };
}

TTableSchemaPtr CreateRawResultSchema()
{
    return New<TTableSchema>(std::vector{
        TColumnSchema("raw_result", OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Any))),
    });
}

IUnversionedRowsetPtr CreateRawResultRowset(const std::string& rawResult)
{
    auto rowBuffer = New<TRowBuffer>();
    auto row = rowBuffer->AllocateUnversioned(1);
    row[0] = rowBuffer->CaptureValue(MakeUnversionedAnyValue(rawResult));
    return CreateRowset(
        CreateRawResultSchema(),
        MakeSharedRange(std::vector<TUnversionedRow>{row}, rowBuffer));
}

IUnversionedRowsetPtr FilterRowsetColumns(IUnversionedRowsetPtr rowset, std::vector<std::string> columns)
{
    const auto& schema = rowset->GetSchema();
    const auto& rows = rowset->GetRows();
    auto rowBuffer = New<TRowBuffer>();
    auto nameTable = TNameTable::FromSchema(*schema);
    std::vector<int> columnIndexes;
    THashSet<int> columnIndexSet;
    for (const auto& column : columns) {
        if (auto id = nameTable->FindId(column); id && columnIndexSet.insert(*id).second) {
            columnIndexes.push_back(*id);
        }
    }
    TColumnFilter columnFilter(columnIndexes);

    std::vector<TUnversionedRow> newRows;
    newRows.reserve(rows.size());
    for (const auto& row : rows) {
        auto newRow = rowBuffer->AllocateUnversioned(columnIndexes.size());
        for (auto [newIndex, index] : Enumerate(columnIndexes)) {
            auto value = row[index];
            value.Id = newIndex;
            newRow[newIndex] = rowBuffer->CaptureValue(value);
        }
        newRows.emplace_back(newRow);
    }

    auto newSchema = schema->Filter(columnFilter);

    return CreateRowset(newSchema, MakeSharedRange(std::move(newRows), std::move(rowBuffer)));
}

std::optional<std::vector<std::string>> ValidateAccessControlObjects(
    const std::optional<std::string>& accessControlObject,
    const std::optional<std::vector<std::string>>& accessControlObjects)
{
    if (!accessControlObjects && !accessControlObject) {
        return std::nullopt;
    }

    if (accessControlObjects && accessControlObject) {
        THROW_ERROR_EXCEPTION("Only one of \"access_control_objects\", \"access_control_object\" should be specified");
    }

    if (accessControlObject) {
        return std::vector<std::string>({*accessControlObject});
    }

    if (accessControlObjects->size() > MaxAccessControlObjectsPerQuery) {
        THROW_ERROR_EXCEPTION(NQueryTrackerClient::EErrorCode::TooManyAcos,
            "Too many ACOs in query: limit is %v, actual count is %v",
                MaxAccessControlObjectsPerQuery,
                accessControlObjects->size());
    }
    return accessControlObjects;
}

TQueryId FindQueryStartedByMutation(
    const IClientPtr& client,
    const TYPath& root,
    const std::string& user,
    const TStartQueryOptions& options,
    TTimestamp timestamp)
{
    auto rowBuffer = New<TRowBuffer>();
    TLookupRowsOptions lookupOptions;
    lookupOptions.Timestamp = timestamp;
    lookupOptions.KeepMissingRows = true;
    std::vector keys{
        TQueryByUserAndMutationIdKey{.User = user, .MutationId = options.MutationId}.ToKey(rowBuffer),
    };
    auto asyncLookupResult = client->LookupRows(
        root + "/queries_by_user_and_mutation_id",
        TQueryByUserAndMutationIdDescriptor::Get()->GetNameTable(),
        MakeSharedRange(std::move(keys), rowBuffer),
        lookupOptions);
    auto rowset = WaitFor(asyncLookupResult)
        .ValueOrThrow()
        .Rowset;
    auto optionalRecords = ToOptionalRecords<TQueryByUserAndMutationId>(rowset);
    YT_VERIFY(optionalRecords.size() == 1);
    if (!optionalRecords[0]) {
        return {};
    }

    NRpc::ValidateRetry(options.MutationId, options.Retry);
    return optionalRecords[0]->QueryId;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NDetail

using namespace NDetail;

////////////////////////////////////////////////////////////////////////////////

TQueryTrackerProxy::TQueryTrackerProxy(
    IClientPtr stateClient,
    TYPath stateRoot,
    TQueryTrackerDynamicConfigPtr config,
    std::unordered_map<EQueryEngine, IProxyEngineProviderPtr> engineProviders,
    int expectedTablesVersion,
    std::optional<std::string> adminsGroup)
    : StateClient_(std::move(stateClient))
    , StateRoot_(std::move(stateRoot))
    , AdminsGroup_(std::move(adminsGroup))
    , DynamicConfig_(std::move(config))
    , EngineProviders_(std::move(engineProviders))
    , ExpectedTablesVersion_(expectedTablesVersion)
    , TimeBasedIndex_(CreateTimeBasedIndex(StateClient_, StateRoot_, AdminsGroup_))
    , TokenBasedIndex_(CreateTokenBasedIndex(StateClient_, StateRoot_, AdminsGroup_))
{ }

void TQueryTrackerProxy::Reconfigure(const TQueryTrackerDynamicConfigPtr& config)
{
    DynamicConfig_ = config;
}

TQueryId TQueryTrackerProxy::StartQuery(
    const TQueryId queryId,
    const EQueryEngine engine,
    const std::string& query,
    const TStartQueryOptions& options,
    const std::string& user)
{
    if (ssize(options.Files) > DynamicConfig_->ProxyConfig->MaxQueryFileCount) {
        THROW_ERROR_EXCEPTION("Too many files: limit is %v, actual count is %v",
            DynamicConfig_->ProxyConfig->MaxQueryFileCount,
            options.Files.size());
    }
    for (const auto& file : options.Files) {
        if (ssize(file->Name) > DynamicConfig_->ProxyConfig->MaxQueryFileNameSizeBytes) {
            THROW_ERROR_EXCEPTION("Too large file %v name: limit is %v, actual size is %v",
                file->Name,
                DynamicConfig_->ProxyConfig->MaxQueryFileNameSizeBytes,
                file->Name.size());
        }
        if (ssize(file->Content) > DynamicConfig_->ProxyConfig->MaxQueryFileContentSizeBytes) {
            THROW_ERROR_EXCEPTION("Too large file %v content: limit is %v, actual size is %v",
                file->Name,
                DynamicConfig_->ProxyConfig->MaxQueryFileContentSizeBytes,
                file->Content.size());
        }
    }

    bool isIndexed = true;
    if (options.Settings) {
        isIndexed = options.Settings->AsMap()->GetChildValueOrDefault("is_indexed", true);
        options.Settings->AsMap()->RemoveChild("is_indexed");
    }

    YT_TLOG_DEBUG("Starting query")
        .With("QueryId", queryId)
        .With("MutationId", options.MutationId)
        .With("Draft", options.Draft)
        .With("IsIndexed", isIndexed);

    auto rowBuffer = New<TRowBuffer>();
    auto transaction = WaitFor(StateClient_->StartTransaction(ETransactionType::Tablet, {}))
        .ValueOrThrow();

    if (options.MutationId) {
        if (auto startedQueryId = FindQueryStartedByMutation(StateClient_, StateRoot_, user, options, transaction->GetStartTimestamp())) {
            YT_TLOG_DEBUG("Query is already started by this mutation")
                .With("QueryId", startedQueryId)
                .With("MutationId", options.MutationId);
            return startedQueryId;
        }

        TQueryByUserAndMutationIdPartial mutationRecord{
            .Key = {.User = user, .MutationId = options.MutationId},
            .QueryId = queryId,
            .Ttl = DynamicConfig_->ProxyConfig->QueriesByMutationIdTtl.MilliSeconds(),
        };
        std::vector mutationRows{
            mutationRecord.ToUnversionedRow(rowBuffer, TQueryByUserAndMutationIdDescriptor::Get()->GetPartialIdMapping()),
        };
        transaction->WriteRows(
            StateRoot_ + "/queries_by_user_and_mutation_id",
            TQueryByUserAndMutationIdDescriptor::Get()->GetNameTable(),
            MakeSharedRange(std::move(mutationRows), rowBuffer));
    }

    auto accessControlObjects = ValidateAccessControlObjects(options.AccessControlObject, options.AccessControlObjects).value_or(std::vector<std::string>{});
    std::optional<THashSet<std::string>> userSubjects;
    if (!accessControlObjects.empty()) {
        userSubjects = GetUserSubjectsOrThrow(user, StateClient_);
    }
    VerifyAllAccessControlObjectsExist(accessControlObjects, StateClient_);

    auto annotations = options.Annotations ? ConvertToYsonString(options.Annotations) : EmptyMap;

    // Draft queries go directly to finished query tables (regular and ordered by start time),
    // non-draft queries go to the active query table.

    auto startTime = TInstant::Now();
    bool isTutorial = false;

    if (options.Annotations) {
        auto annotationsMap = options.Annotations->AsMap();
        if (annotationsMap->GetChildValueOrDefault("is_tutorial", false)) {
            if (!userSubjects) {
                userSubjects = TryGetUserSubjects(user, StateClient_);
            }
            if (!userSubjects || !HasQueryTrackerAdminAccess(*userSubjects, AdminsGroup_)) {
                YT_TLOG_DEBUG("Attempt to create a tutorial failed; user has no Query Tracker admin access")
                    .With("User", user);
                THROW_ERROR_EXCEPTION("Users without Query Tracker admin access cannot create tutorial queries. To create one contact your cluster administrator");
            }
            if (!options.Draft) {
                THROW_ERROR_EXCEPTION("Tutorials should be in draft state");
            }

            isTutorial = true;
        }
    }

    if (options.Draft) {
        std::string filterFactors;
        {
            static_assert(TFinishedQueryDescriptor::FieldCount == 19);
            TFinishedQueryPartial newRecord{
                .Key = {.QueryId = queryId},
                .Engine = engine,
                .Query = query,
                .Files = ConvertToYsonString(options.Files),
                .Settings = options.Settings ? ConvertToYsonString(options.Settings) : EmptyMap,
                .User = user,
                .AccessControlObjects = ConvertToYsonString(accessControlObjects),
                .StartTime = startTime,
                .State = EQueryState::Draft,
                .Progress = CompressedEmptyMap,
                .Annotations = annotations,
                .Secrets = ConvertToYsonString(options.Secrets),
                .IsIndexed = isIndexed,
                .IsTutorial = isTutorial,
            };
            if (!isIndexed) {
                if (auto ttl = GetConfigByEngine(DynamicConfig_, engine)->NotIndexedQueriesTtl) {
                    newRecord.Ttl = ttl->MilliSeconds();
                }
            }

            filterFactors = GetFilterFactors(newRecord);
            std::vector rows{
                newRecord.ToUnversionedRow(rowBuffer, TFinishedQueryDescriptor::Get()->GetPartialIdMapping()),
            };
            transaction->WriteRows(
                StateRoot_ + "/finished_queries",
                TFinishedQueryDescriptor::Get()->GetNameTable(),
                MakeSharedRange(std::move(rows), rowBuffer));

            auto query = PartialRecordToQuery(newRecord);
            if (isIndexed) {
                TimeBasedIndex_->AddQuery(query, transaction);
                if (!isTutorial) {
                    TokenBasedIndex_->AddQuery(query, transaction);
                }
            }
        }
    } else {
        static_assert(TActiveQueryDescriptor::FieldCount == 23);

        TActiveQueryPartial newRecord{
            .Key = {.QueryId = queryId},
            .Engine = engine,
            .Query = query,
            .Files = ConvertToYsonString(options.Files),
            .Settings = options.Settings ? ConvertToYsonString(options.Settings) : EmptyMap,
            .User = user,
            .AccessControlObjects = ConvertToYsonString(accessControlObjects),
            .StartTime = startTime,
            .State = EQueryState::Pending,
            .Incarnation = -1,
            .Progress = CompressedEmptyMap,
            .Annotations = annotations,
            .Secrets = ConvertToYsonString(options.Secrets),
            .IsIndexed = isIndexed,
            .IsTutorial = isTutorial,
        };
        newRecord.FilterFactors = GetFilterFactors(newRecord);
        std::vector rows{
            newRecord.ToUnversionedRow(rowBuffer, TActiveQueryDescriptor::Get()->GetPartialIdMapping()),
        };
        transaction->WriteRows(
            StateRoot_ + "/active_queries",
            TActiveQueryDescriptor::Get()->GetNameTable(),
            MakeSharedRange(std::move(rows), rowBuffer));

        auto query = PartialRecordToQuery(newRecord);
        if (isIndexed) {
            TimeBasedIndex_->AddQuery(query, transaction);
            YT_VERIFY(!isTutorial);
            TokenBasedIndex_->AddQuery(query, transaction);
        }
    }

    // Forces the use of two-phase commit protocol.
    // Disables single-phase optimization due to an issue (YT-25550).
    TTransactionCommitOptions commitOptions{
        .Force2PC = true,
    };

    auto commitError = WaitFor(transaction->Commit(commitOptions));
    if (options.MutationId && commitError.FindMatching(NTabletClient::EErrorCode::TransactionLockConflict)) {
        if (auto startedQueryId = FindQueryStartedByMutation(StateClient_, StateRoot_, user, options, SyncLastCommittedTimestamp)) {
            return startedQueryId;
        }
    }
    commitError.ThrowOnError();

    return queryId;
}

void TQueryTrackerProxy::AbortQuery(
    const TQueryId queryId,
    const TAbortQueryOptions& options,
    const std::string& user)
{
    auto abortError = TError(
        "Query was aborted by user %Qv%v",
        user,
        options.AbortMessage ? Format(" with message %Qv", *options.AbortMessage) : TString());

    TActiveQueryPartial newRecord{
        .Key = {.QueryId = queryId},
        .State = EQueryState::Aborting,
        .FinishTime = TInstant::Now(),
        .AbortRequest = ConvertToYsonString(abortError),
    };
    auto rowBuffer = New<TRowBuffer>();
    std::vector rows{
        newRecord.ToUnversionedRow(rowBuffer, TActiveQueryDescriptor::Get()->GetPartialIdMapping()),
    };
    auto transaction = WaitFor(StateClient_->StartTransaction(ETransactionType::Tablet, {}))
        .ValueOrThrow();

    ValidateQueryPermissions(
        queryId,
        StateRoot_,
        transaction->GetStartTimestamp(),
        user,
        StateClient_,
        EPermission::Administer,
        AdminsGroup_,
        Logger);

    YT_TLOG_DEBUG("Aborting query")
        .With("QueryId", queryId)
        .With("AbortMessage", options.AbortMessage);

    TActiveQuery record;
    {
        const auto& idMapping = TActiveQueryDescriptor::Get()->GetIdMapping();
        TLookupRowsOptions options;
        options.Timestamp = transaction->GetStartTimestamp();
        options.ColumnFilter = {idMapping.State, idMapping.Engine, idMapping.AssignedTracker, idMapping.ExecutionStartTime};
        options.KeepMissingRows = true;
        TActiveQueryKey key{.QueryId = queryId};
        std::vector keys{
            key.ToKey(rowBuffer),
        };
        auto asyncLookupResult = StateClient_->LookupRows(
            StateRoot_ + "/active_queries",
            TActiveQueryDescriptor::Get()->GetNameTable(),
            MakeSharedRange(std::move(keys), rowBuffer),
            options);
        auto rowset = WaitFor(asyncLookupResult)
            .ValueOrThrow()
            .Rowset;
        auto optionalRecords = ToOptionalRecords<TActiveQuery>(rowset);
        YT_VERIFY(optionalRecords.size() == 1);
        if (!optionalRecords[0]) {
            THROW_ERROR_EXCEPTION(
                NQueryTrackerClient::EErrorCode::QueryNotFound,
                "Query %v not found or is not running",
                queryId);
        }
        record = *optionalRecords[0];
        if (record.State != EQueryState::Pending && record.State != EQueryState::Running) {
            THROW_ERROR_EXCEPTION("Cannot abort query %v which is in state %Qlv",
                queryId,
                record.State);
        }
    }

    transaction->WriteRows(
        StateRoot_ + "/active_queries",
        TActiveQueryDescriptor::Get()->GetNameTable(),
        MakeSharedRange(std::move(rows), std::move(rowBuffer)));

    auto error = WaitFor(transaction->Commit());
    if (!error.IsOK()) {
        if (error.FindMatching(NTabletClient::EErrorCode::TransactionLockConflict)) {
            // TODO(max42): retry such errors automatically?
            THROW_ERROR_EXCEPTION("Cannot abort query because its state is being changed at the moment; please try again")
                .With(error);
        }
        THROW_ERROR error;
    }

    {
        // Save profile counter.
        auto now = TInstant::Now();
        auto time = now - record.StartTime;
        if (record.State == EQueryState::Running) {
            time = now - *record.ExecutionStartTime;
        }

        auto& stateTimeGauge = GetOrCreateProfilingCounter<TStateTimeProfilingCounter>(
            QueryTrackerProfiler,
            ProfilingTagsFromActiveQueryRecord(record))->StateTime;
        stateTimeGauge.Update(time);
    }
}

TQueryResult TQueryTrackerProxy::GetQueryResult(
    const TQueryId queryId,
    const i64 resultIndex,
    const TGetQueryResultOptions& options,
    const std::string& user)
{
    auto timestamp = WaitFor(StateClient_->GetTimestampProvider()->GenerateTimestamps())
        .ValueOrThrow();

    YT_TLOG_DEBUG("Getting query result")
        .With("QueryId", queryId)
        .With("ResultIndex", resultIndex)
        .With("UseRawResult", options.UseRawResult);

    TQueryResult queryResult;
    {
        auto rowBuffer = New<TRowBuffer>();
        TLookupRowsOptions lookupOptions;
        lookupOptions.KeepMissingRows = true;
        lookupOptions.ColumnFilter = GetQueryResultColumnFilter(options.UseRawResult);

        ValidateQueryPermissions(
            queryId,
            StateRoot_,
            timestamp,
            user,
            StateClient_,
            EPermission::Read,
            AdminsGroup_,
            Logger);

        TFinishedQueryResultKey key{.QueryId = queryId, .Index = resultIndex};
        std::vector keys{
            key.ToKey(rowBuffer),
        };
        auto asyncLookupResult = StateClient_->LookupRows(
            StateRoot_ + "/finished_query_results",
            TFinishedQueryResultDescriptor::Get()->GetNameTable(),
            MakeSharedRange(std::move(keys), rowBuffer),
            lookupOptions);
        auto rowset = WaitFor(asyncLookupResult)
            .ValueOrThrow()
            .Rowset;
        auto optionalRecords = ToOptionalRecords<TFinishedQueryResult>(rowset);
        YT_VERIFY(optionalRecords.size() == 1);
        if (!optionalRecords[0]) {
            THROW_ERROR_EXCEPTION(
                NQueryTrackerClient::EErrorCode::QueryResultNotFound,
                "Query %v result %v not found or is expired",
                queryId,
                resultIndex);
        }
        const auto& record = *optionalRecords[0];

        queryResult.Id = queryId;
        queryResult.ResultIndex = resultIndex;
        if (options.UseRawResult) {
            queryResult.IsTruncated = record.IsRawTruncated;
            queryResult.Schema = CreateRawResultSchema();
            return queryResult;
        }
        auto schemaNode = record.Schema ? ConvertToNode(*record.Schema) : nullptr;
        queryResult.Schema = schemaNode && schemaNode->GetType() == ENodeType::List ? ConvertTo<TTableSchemaPtr>(schemaNode) : nullptr;
        queryResult.Error = record.Error;
        queryResult.IsTruncated = record.IsTruncated;
        queryResult.FullResult = record.FullResult ? *record.FullResult : NYson::TYsonString();
        queryResult.DataStatistics = ConvertTo<TDataStatistics>(record.DataStatistics);
    }

    return queryResult;
}

IUnversionedRowsetPtr TQueryTrackerProxy::ReadQueryResult(
    const TQueryId queryId,
    const i64 resultIndex,
    const TReadQueryResultOptions& options,
    const std::string& user)
{
    YT_TLOG_DEBUG("Reading query result")
        .With("QueryId", queryId)
        .With("ResultIndex", resultIndex)
        .With("UseRawResult", options.UseRawResult)
        .With("LowerRowIndex", options.LowerRowIndex)
        .With("UpperRowIndex", options.UpperRowIndex);

    auto timestamp = WaitFor(StateClient_->GetTimestampProvider()->GenerateTimestamps())
        .ValueOrThrow();

    TTableSchemaPtr schema;
    TSharedRange<TUnversionedRow> rows;
    {
        auto rowBuffer = New<TRowBuffer>();
        TLookupRowsOptions lookupOptions;
        lookupOptions.KeepMissingRows = true;
        lookupOptions.ColumnFilter = ReadQueryResultColumnFilter(options.UseRawResult);

        ValidateQueryPermissions(
            queryId,
            StateRoot_,
            timestamp,
            user,
            StateClient_,
            EPermission::Read,
            AdminsGroup_,
            Logger);

        TFinishedQueryResultKey key{.QueryId = queryId, .Index = resultIndex};
        std::vector keys{
            key.ToKey(rowBuffer),
        };
        auto asyncLookupResult = StateClient_->LookupRows(
            StateRoot_ + "/finished_query_results",
            TFinishedQueryResultDescriptor::Get()->GetNameTable(),
            MakeSharedRange(std::move(keys), rowBuffer),
            lookupOptions);
        auto rowset = WaitFor(asyncLookupResult)
            .ValueOrThrow()
            .Rowset;
        auto optionalRecords = ToOptionalRecords<TFinishedQueryResult>(rowset);
        YT_VERIFY(optionalRecords.size() == 1);
        if (!optionalRecords[0]) {
            THROW_ERROR_EXCEPTION(
                NQueryTrackerClient::EErrorCode::QueryResultNotFound,
                "Query %v result %v not found or is expired",
                queryId,
                resultIndex);
        }
        const auto& record = *optionalRecords[0];
        if (options.UseRawResult) {
            if (!record.RawResult) {
                THROW_ERROR_EXCEPTION(
                    NQueryTrackerClient::EErrorCode::QueryResultNotFound,
                    "Query %v result %v raw result is missing",
                    queryId,
                    resultIndex);
            }
            auto rawRowset = CreateRawResultRowset(*record.RawResult);
            schema = rawRowset->GetSchema();
            rows = rawRowset->GetRows();
        } else {
            if (!record.Error.IsOK()) {
                THROW_ERROR record.Error;
            }
            if (!record.Rowset) {
                // This should not normally happen, but better this than abort.
                THROW_ERROR_EXCEPTION(
                    NQueryTrackerClient::EErrorCode::QueryResultNotFound,
                    "Query %v result %v rowset is missing",
                    queryId,
                    resultIndex);
            }
            schema = ConvertTo<TTableSchemaPtr>(record.Schema);
            auto wireReader = CreateWireProtocolReader(TSharedRef::FromString(*record.Rowset));
            auto schemaData = IWireProtocolReader::GetSchemaData(*schema);
            rows = wireReader->ReadSchemafulRowset(schemaData, /*captureValues*/ true);
        }
    }

    {
        auto lowerRowIndex = options.LowerRowIndex.value_or(0);
        lowerRowIndex = std::clamp<i64>(lowerRowIndex, 0, rows.size());
        auto upperRowIndex = options.UpperRowIndex.value_or(rows.size());
        upperRowIndex = std::clamp<i64>(upperRowIndex, lowerRowIndex, rows.size());
        rows = rows.Slice(lowerRowIndex, upperRowIndex);
    }

    auto rowset = CreateRowset(std::move(schema), std::move(rows));
    if (options.Columns) {
        rowset = FilterRowsetColumns(rowset, *options.Columns);
    }
    return rowset;
}

TQuery TQueryTrackerProxy::GetQuery(
    const TQueryId queryId,
    const TGetQueryOptions& options,
    const std::string& user)
{
    auto timestamp = options.Timestamp != NullTimestamp
        ? options.Timestamp
        : WaitFor(StateClient_->GetTimestampProvider()->GenerateTimestamps())
            .ValueOrThrow();

    YT_TLOG_DEBUG("Getting query")
        .With("QueryId", queryId)
        .With("Timestamp", timestamp)
        .With("Attributes", options.Attributes)
        .With("ProgressOptions", ConvertToYsonString(options.ProgressOptions));

    options.Attributes.ValidateKeysOnly();

    ValidateQueryPermissions(
        queryId,
        StateRoot_,
        timestamp,
        user,
        StateClient_,
        EPermission::Use,
        AdminsGroup_,
        Logger);

    auto lookupKeys = options.Attributes ? std::make_optional(options.Attributes.Keys()) : std::nullopt;
    bool hasProgressOptions = options.ProgressOptions && options.ProgressOptions->GetChildCount() > 0;
    if (hasProgressOptions && !options.Attributes.AdmitsKeySlow("progress")) {
        THROW_ERROR_EXCEPTION(
            "Non-empty progress_options require the %Qv attribute to be requested",
            "progress");
    }

    auto query = LookupQuery(
        queryId,
        StateClient_,
        StateRoot_,
        lookupKeys,
        timestamp,
        Logger,
        options.ProgressOptions);

    if (!lookupKeys || std::find(lookupKeys->begin(), lookupKeys->end(), "access_control_object") != lookupKeys->end()) {
        ConvertAcoToOldFormat(query);
    }

    return query;
}

TListQueriesResult TQueryTrackerProxy::ListQueries(
    const TListQueriesOptions& options,
    const std::string& user)
{
    YT_TLOG_DEBUG("Listing queries")
        .With("State", options.StateFilter)
        .With("CursorDirection", options.CursorDirection)
        .With("FromTime", options.FromTime)
        .With("ToTime", options.ToTime)
        .With("CursorTime", options.CursorTime)
        .With("Substr", options.SubstrFilter)
        .With("User", options.UserFilter)
        .With("Engine", options.EngineFilter)
        .With("Limit", options.Limit)
        .With("Attributes", options.Attributes)
        .With("TutorialFilter", options.TutorialFilter)
        .With("SearchByTokenPrefix", options.SearchByTokenPrefix)
        .With("UseFullTextSearch", options.UseFullTextSearch);

    if (options.SubstrFilter && !options.SubstrFilter->empty() && options.UseFullTextSearch) {
        return TokenBasedIndex_->ListQueries(options, user);
    } else {
        return TimeBasedIndex_->ListQueries(options, user);
    }
}

void TQueryTrackerProxy::AlterQuery(
    const TQueryId queryId,
    const TAlterQueryOptions& options,
    const std::string& user)
{
    auto transaction = WaitFor(StateClient_->StartTransaction(ETransactionType::Tablet, {}))
        .ValueOrThrow();

    auto timestamp = transaction->GetStartTimestamp();

    ValidateQueryPermissions(
        queryId,
        StateRoot_,
        timestamp,
        user,
        StateClient_,
        EPermission::Administer,
        AdminsGroup_,
        Logger);

    static const std::vector<std::string> lookupKeys{
        "query_id",
        "state",
        "start_time",
        "finish_time",
        "user",
        "query",
        "files",
        "access_control_objects",
        "engine",
        "settings",
        "annotations",
        "is_indexed",
        "is_tutorial",
    };

    auto query = LookupQuery(queryId, StateClient_, StateRoot_, lookupKeys, timestamp, Logger);
    auto isTutorial = query.OtherAttributes ? query.OtherAttributes->Get("is_tutorial", false) : false;
    auto isTutorialChanged = false;

    auto accessControlObjects = ValidateAccessControlObjects(options.AccessControlObject, options.AccessControlObjects);
    std::optional<THashSet<std::string>> userSubjects;
    if (accessControlObjects && !accessControlObjects->empty()) {
        userSubjects = GetUserSubjectsOrThrow(user, StateClient_);
    }

    if (options.Annotations) {
        auto annotationsMap = options.Annotations->AsMap();
        if (annotationsMap->GetChildValueOrDefault("is_tutorial", false) != isTutorial) {
            if (!userSubjects) {
                userSubjects = TryGetUserSubjects(user, StateClient_);
            }
            if (!userSubjects || !HasQueryTrackerAdminAccess(*userSubjects, AdminsGroup_)) {
                THROW_ERROR_EXCEPTION("Users without Query Tracker admin access cannot change tutorial flag. To change one contact your cluster administrator");
            }
            if (*query.State != EQueryState::Draft) {
                THROW_ERROR_EXCEPTION("Tutorials should be in draft state");
            }

            isTutorialChanged = true;
            isTutorial = !isTutorial;
        }
    }

    YT_TLOG_DEBUG("Altering query")
        .With("QueryId", queryId)
        .With("State", *query.State)
        .With("HasAnnotations", static_cast<bool>(options.Annotations))
        .With("HasAccessControlObjects", static_cast<bool>(accessControlObjects));

    if (!options.Annotations && !accessControlObjects) {
        WaitFor(transaction->Commit())
            .ThrowOnError();
        return;
    }

    if (accessControlObjects) {
        VerifyAllAccessControlObjectsExist(*accessControlObjects, StateClient_);
    }

    if (IsFinishedState(*query.State)) {
        auto rowBuffer = New<TRowBuffer>();
        {
            TFinishedQueryPartial record{
                .Key = {.QueryId = queryId},
                .AccessControlObjects = query.AccessControlObjects ? query.AccessControlObjects : TYsonString(TString("[]")),
                .Annotations = query.Annotations ? query.Annotations : EmptyMap,
            };
            if (options.Annotations) {
                record.Annotations = ConvertToYsonString(options.Annotations);
            }
            if (accessControlObjects) {
                record.AccessControlObjects = ConvertToYsonString(accessControlObjects);
            }
            record.IsTutorial = isTutorial;

            std::vector rows{
                record.ToUnversionedRow(rowBuffer, TFinishedQueryDescriptor::Get()->GetPartialIdMapping()),
            };
            transaction->WriteRows(
                StateRoot_ + "/finished_queries",
                TFinishedQueryDescriptor::Get()->GetNameTable(),
                MakeSharedRange(std::move(rows), rowBuffer));

            if (query.IsIndexed && query.IsIndexed.value()) {
                TUpdateQueryOptions indexUpdateQueryOptions{
                    .NewAnnotations = options.Annotations,
                    .NewAccessControlObjects = accessControlObjects
                };

                if (isTutorialChanged) {
                    // isTutorial is key column in all indexes, so we should remove all previous entries
                    TimeBasedIndex_->RemoveQuery(query, transaction);
                    if (isTutorial) {
                        TokenBasedIndex_->RemoveQuery(query, transaction);
                    }

                    if (accessControlObjects) {
                        query.AccessControlObjects = ConvertToYsonString(accessControlObjects);
                    }
                    if (options.Annotations) {
                        query.Annotations = ConvertToYsonString(options.Annotations);
                    }
                    if (!query.OtherAttributes) {
                        query.OtherAttributes = {};
                    }
                    query.OtherAttributes->Set("is_tutorial", isTutorial);

                    TimeBasedIndex_->AddQuery(query, transaction);
                    if (!isTutorial) {
                        TokenBasedIndex_->AddQuery(query, transaction);
                    }
                } else {
                    TimeBasedIndex_->UpdateQuery(
                        query,
                        indexUpdateQueryOptions,
                        transaction
                    );

                    if (!isTutorial) {
                        TokenBasedIndex_->UpdateQuery(
                            query,
                            indexUpdateQueryOptions,
                            transaction
                        );
                    }
                }
            }
        }
    } else {
        auto rowBuffer = New<TRowBuffer>();
        {
            TActiveQueryPartial record{
                .Key = {.QueryId = queryId},
                .Query = query.Query,
                .AccessControlObjects = query.AccessControlObjects ? query.AccessControlObjects : TYsonString(TString("[]")),
                .Annotations = query.Annotations ? query.Annotations : EmptyMap,
            };
            if (options.Annotations) {
                record.Annotations = ConvertToYsonString(options.Annotations);
            }
            if (accessControlObjects) {
                record.AccessControlObjects = ConvertToYsonString(accessControlObjects);
            }
            record.FilterFactors = GetFilterFactors(record);

            std::vector rows{
                record.ToUnversionedRow(rowBuffer, TActiveQueryDescriptor::Get()->GetPartialIdMapping()),
            };
            transaction->WriteRows(
                StateRoot_ + "/active_queries",
                TActiveQueryDescriptor::Get()->GetNameTable(),
                MakeSharedRange(std::move(rows), rowBuffer));

            TUpdateQueryOptions indexUpdateOptions{
                .NewAnnotations = options.Annotations,
                .NewAccessControlObjects = accessControlObjects
            };

            TimeBasedIndex_->UpdateQuery(
                query,
                indexUpdateOptions,
                transaction
            );

            YT_VERIFY(!isTutorialChanged);
            if (!isTutorial) {
                TokenBasedIndex_->UpdateQuery(
                    query,
                    indexUpdateOptions,
                    transaction
                );
            }
        }
    }

    // Forces the use of two-phase commit protocol.
    // Disables single-phase optimization due to an issue (YT-25550).
    TTransactionCommitOptions commitOptions{
        .Force2PC = true,
    };

    WaitFor(transaction->Commit(commitOptions))
        .ThrowOnError();
}

TGetQueryTrackerInfoResult TQueryTrackerProxy::GetQueryTrackerInfo(
    const TGetQueryTrackerInfoOptions& options)
{
    YT_TLOG_DEBUG("Getting query tracker information")
        .With("Attributes", options.Attributes);

    auto settingsMap = options.Settings ? options.Settings->AsMap() : ConvertToNode(EmptyMap)->AsMap();

    auto attributes = options.Attributes;

    attributes.ValidateKeysOnly();

    std::string clusterName = "";

    if (attributes.AdmitsKeySlow("cluster_name")) {
        YT_TLOG_DEBUG("Getting cluster name");
        clusterName = WaitFor(StateClient_->GetClusterName())
            .ValueOrDefault("")
            .value_or("");
    }

    TNodeExistsOptions nodeExistsOptions;
    nodeExistsOptions.ReadFrom = EMasterChannelKind::Cache;
    nodeExistsOptions.SuccessStalenessBound = TDuration::Minutes(1);

    TYsonString supportedFeatures = EmptyMap;
    if (attributes.AdmitsKeySlow("supported_features")) {
        // These features are guaranteed to be deployed before or with this code.
        supportedFeatures = BuildYsonStringFluently()
            .BeginMap()
                .Item("access_control").Value(true)
                .Item("multiple_aco").Value(true)
                .Item("new_search").Value(true)
                .Item("not_indexing").Value(true)
                .Item("declare_params").Value(true)
                .Item("tutorials").Value(true)
                .Item("progress_v2").Value(true)
            .EndMap();
    }

    std::vector<std::string> accessControlObjects;
    if (attributes.AdmitsKeySlow("access_control_objects")) {
        YT_TLOG_DEBUG("Getting access control objects");
        TListNodeOptions listOptions;
        listOptions.ReadFrom = EMasterChannelKind::Cache;
        listOptions.SuccessStalenessBound = TDuration::Minutes(1);
        auto allAcos = WaitFor(StateClient_->ListNode(QueriesAcoNamespacePath, listOptions))
            .ValueOrThrow();
        accessControlObjects = ConvertTo<std::vector<std::string>>(allAcos);
    }

    std::vector<std::string> clusters;
    if (attributes.AdmitsKeySlow("clusters")) {
        YT_TLOG_DEBUG("Getting list of available clusters");
        TListNodeOptions listOptions;
        listOptions.ReadFrom = EMasterChannelKind::Cache;
        listOptions.SuccessStalenessBound = TDuration::Minutes(1);
        auto clustersYson = WaitFor(StateClient_->ListNode("//sys/clusters", listOptions))
            .ValueOrThrow();
        clusters = ConvertTo<std::vector<std::string>>(clustersYson);
    }

    auto enginesInfoMap = ConvertToNode(EmptyMap)->AsMap();
    if (attributes.AdmitsKeySlow("engines_info")) {
        for (const auto& provider : EngineProviders_) {
            std::string engineName = FormatEnum(provider.first);
            try {
                auto engineInfo = provider.second->GetEngineInfo(settingsMap);
                if (engineInfo) {
                    enginesInfoMap->AddChild(engineName, ConvertToNode(engineInfo));
                }
            } catch (const std::exception& ex) {
                YT_TLOG_ERROR("Failed to get engine info")
                    .With("Engine", engineName)
                    .With(ex);
            }
        }
    }

    auto enginesInfo = ConvertToYsonString(enginesInfoMap);

    return TGetQueryTrackerInfoResult{
        .QueryTrackerStage = options.QueryTrackerStage,
        .ClusterName = std::move(clusterName),
        .SupportedFeatures = std::move(supportedFeatures),
        .AccessControlObjects = std::move(accessControlObjects),
        .Clusters = std::move(clusters),
        .EnginesInfo = std::move(enginesInfo),
        .ExpectedTablesVersion = ExpectedTablesVersion_,
    };
}

TGetQueryDeclaredParametersInfoResult TQueryTrackerProxy::GetQueryDeclaredParametersInfo(
    const TGetQueryDeclaredParametersInfoOptions& options)
{
    static const TYsonString EmptyMap = TYsonString(TString("{}"));
    auto parameters = EmptyMap;
    if (EngineProviders_.contains(options.Engine)) {
        auto engineParameters = EngineProviders_[options.Engine]->GetDeclaredParametersInfo(
            options.Query,
            options.Settings ? ConvertToYsonString(options.Settings) : EmptyMap);
        if (engineParameters) {
            parameters = engineParameters;
        }
    }
    return TGetQueryDeclaredParametersInfoResult{
        .Parameters = parameters,
    };
}


////////////////////////////////////////////////////////////////////////////////

TQueryTrackerProxyPtr CreateQueryTrackerProxy(
    IClientPtr stateClient,
    TYPath stateRoot,
    TQueryTrackerDynamicConfigPtr config,
    std::unordered_map<EQueryEngine, IProxyEngineProviderPtr> engineProviders,
    int expectedTablesVersion,
    std::optional<std::string> adminsGroup)
{
    return New<TQueryTrackerProxy>(
        std::move(stateClient),
        std::move(stateRoot),
        std::move(config),
        std::move(engineProviders),
        expectedTablesVersion,
        std::move(adminsGroup));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryTracker
