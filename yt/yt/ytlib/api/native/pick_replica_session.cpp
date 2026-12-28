#include "pick_replica_session.h"
#include "chaos_helpers.h"
#include "config.h"
#include "connection.h"
#include "private.h"
#include "table_replica_synchronicity_cache.h"
#include "tablet_helpers.h"

#include <yt/yt/ytlib/chaos_client/banned_replica_tracker.h>

#include <yt/yt/client/tablet_client/table_mount_cache.h>

namespace NYT::NApi::NNative {

using namespace NChaosClient;
using namespace NConcurrency;
using namespace NLogging;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NQueryClient;

using NYTree::EErrorCode::ResolveError;

using TClusterScoreMap = THashMap<std::string, TTimestamp>;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ApiLogger;

////////////////////////////////////////////////////////////////////////////////

template <class TCallback>
void TraverseQueryTables(NAst::TQuery* query, TCallback onTableDescriptor)
{
    if (query->WithIndex) {
        onTableDescriptor(*query->WithIndex, /*index*/ true);
    }

    Visit(query->FromClause,
        [&] (NAst::TTableDescriptor& table) {
            onTableDescriptor(table, false);
        },
        [&] (NAst::TQueryAstHeadPtr& subquery) {
            TraverseQueryTables(&subquery->Ast, onTableDescriptor);
        },
        [] (const NAst::TExpressionList& /*expression*/) {
            THROW_ERROR_EXCEPTION("Unexpected expression in from clause");
        },
        [&] (NAst::TUnionAllClause& unionAll) {
            for (const auto& subquery : unionAll.Subqueries) {
                TraverseQueryTables(&subquery->Ast, onTableDescriptor);
            }
        });

    for (auto& join : query->Joins) {
        if (auto* tableJoin = std::get_if<NAst::TJoin>(&join)) {
            onTableDescriptor(tableJoin->Table, false);
        }
    }
}

bool IsChaos(const TTableMountInfoPtr& tableInfo)
{
    return static_cast<bool>(tableInfo->ReplicationCardId);
}

std::vector<TFuture<TTableMountInfoPtr>> GetQueryTableInfos(
    NAst::TQuery* query,
    const ITableMountCachePtr& cache,
    bool omitIndex,
    bool allowMissingIndex)
{
    std::vector<TFuture<TTableMountInfoPtr>> asyncTableInfos;

    TraverseQueryTables(query, [&] (NAst::TTableDescriptor& table, bool index) {
        if (index && omitIndex) {
            return;
        }

        auto future = cache->GetTableInfo(table.Path);

        if (index && allowMissingIndex) {
            future = future.Apply(BIND([] (const TErrorOr<TTableMountInfoPtr>& errorOrMountInfo) {
                if (!errorOrMountInfo.IsOK() && errorOrMountInfo.FindMatching(ResolveError)) {
                    return TErrorOr(TTableMountInfoPtr());
                } else {
                    return errorOrMountInfo;
                }
            }));
        }

        asyncTableInfos.push_back(std::move(future));
    });

    return asyncTableInfos;
}

std::vector<NAst::TTableHint> GetQueryTableHints(NAst::TQuery* query)
{
    std::vector<NAst::TTableHint> hints;

    TraverseQueryTables(query, [&] (NAst::TTableDescriptor& table, bool index) {
        if (index) {
            return;
        }

        hints.push_back(table.Hint);
    });

    return hints;
}

std::vector<IBannedReplicaTrackerPtr> GetBannedReplicaTrackers(
    const IConnectionPtr& connection,
    TRange<TTableMountInfoPtr> tableInfos)
{
    std::vector<IBannedReplicaTrackerPtr> bannedReplicaTrackers(tableInfos.size());
    const auto& bannedReplicaTrackerCache = connection->GetBannedReplicaTrackerCache();

    for (int index = 0; index < std::ssize(tableInfos); ++index) {
        if (IsChaos(tableInfos[index])) {
            bannedReplicaTrackers[index] = bannedReplicaTrackerCache->GetTracker(tableInfos[index]->TableId);
        }
    }

    return bannedReplicaTrackers;
}

void PatchQuery(NAst::TQuery* query, const TReplicaSynchronicityList& replicas)
{
    int tableIndex = 0;
    TraverseQueryTables(query, [&] (NAst::TTableDescriptor& table, bool index) {
        if (index) {
            return;
        }
        YT_VERIFY(tableIndex < std::ssize(replicas));
        table.Path = replicas[tableIndex++].ReplicaInfo->ReplicaPath;
    });
}

////////////////////////////////////////////////////////////////////////////////

TSelectRowsOptionsBase::TExpectedTableSchemas MakeChaosExpectedSchemas(
    TRange<TTableMountInfoPtr> mountInfos,
    TRange<TReplicaSynchronicity> replicaStatuses)
{
    YT_VERIFY(mountInfos.size() == replicaStatuses.size());

    TSelectRowsOptionsBase::TExpectedTableSchemas expectedSchemas;
    for (int index = 0; index < std::ssize(mountInfos); ++index) {
        if (IsChaos(mountInfos[index])) {
            expectedSchemas[replicaStatuses[index].ReplicaInfo->ReplicaPath] =
                mountInfos[index]->Schemas[ETableSchemaKind::Primary];
        }
    }

    return expectedSchemas;
}

bool CheckReplicated(
    TRange<TTableMountInfoPtr> tableInfos,
    EReplicaConsistency replicaConsistency)
{
    bool someReplicated = false;
    bool someNotReplicated = false;
    for (const auto& tableInfo : tableInfos) {
        if (tableInfo->IsReplicationLog()) {
            THROW_ERROR_EXCEPTION("Replication log table is not supported for this type of query");
        }
        if (tableInfo->IsReplicated() ||
            tableInfo->IsChaosReplicated() ||
            (IsChaos(tableInfo) && replicaConsistency == EReplicaConsistency::Sync))
        {
            someReplicated = true;
        } else {
            someNotReplicated = true;
        }
    }

    if (someReplicated && someNotReplicated) {
        THROW_ERROR_EXCEPTION("Query involves both replicated and non-replicated tables");
    }

    return someReplicated;
}

bool IsReplicaSyncEnough(
    bool requireSyncReplica,
    const TReplicaSynchronicity& replicaStatus,
    TTimestamp userTimestamp)
{
    return !requireSyncReplica ||
        replicaStatus.IsInSync ||
        IsTimestampInSync(userTimestamp, replicaStatus.MinReplicationTimestamp);
}

std::string PickRandomCluster(TRange<std::string> clusterNames)
{
    YT_VERIFY(!clusterNames.empty());
    return clusterNames[RandomNumber<size_t>(clusterNames.size())];
}

////////////////////////////////////////////////////////////////////////////////

class TPickReplicaSession
    : public IPickReplicaSession
{
public:
    TPickReplicaSession() = default;

    TPickReplicaSession(
        std::vector<TReplicaSynchronicityList> replicas,
        NAst::TQuery* query,
        std::vector<TTableMountInfoPtr> tableInfos,
        std::vector<NAst::TTableHint> tableHints,
        std::vector<IBannedReplicaTrackerPtr> bannedReplicaTrackers,
        const IConnectionPtr& connection,
        TTimestamp timestamp,
        const TSelectRowsOptionsBase& baseOptions);

    TResult Execute(TExecuteCallback callback) override;

    bool IsFallbackRequired() const override;

private:
    const bool IsFallbackRequired_ = false;
    const std::vector<TReplicaSynchronicityList> Replicas_;
    NAst::TQuery* const AstQuery_ = nullptr;
    const std::vector<TTableMountInfoPtr> TableInfos_;
    const std::vector<NAst::TTableHint> TableHints_;
    const std::vector<IBannedReplicaTrackerPtr> BannedReplicaTrackers_;
    const IConnectionPtr Connection_;
    const TTimestamp Timestamp_ = NullTimestamp;
    TSelectRowsOptionsBase BaseOptions_;

    // Returns a map without scores.
    TClusterScoreMap PickViableClusters(const TConnectionDynamicConfigPtr& config) const;
    std::pair<std::string, TReplicaSynchronicityList> PickClusterAndReplicas(TClusterScoreMap viableClusters) const;
};

TPickReplicaSession::TPickReplicaSession(
    std::vector<TReplicaSynchronicityList> replicas,
    NAst::TQuery* query,
    std::vector<TTableMountInfoPtr> tableInfos,
    std::vector<NAst::TTableHint> tableHints,
    std::vector<IBannedReplicaTrackerPtr> bannedReplicaTrackers,
    const IConnectionPtr& connection,
    TTimestamp timestamp,
    const TSelectRowsOptionsBase& baseOptions)
    : IsFallbackRequired_(true)
    , Replicas_(std::move(replicas))
    , AstQuery_(query)
    , TableInfos_(std::move(tableInfos))
    , TableHints_(std::move(tableHints))
    , BannedReplicaTrackers_(std::move(bannedReplicaTrackers))
    , Connection_(std::move(connection))
    , Timestamp_(timestamp)
    , BaseOptions_(baseOptions)
{ }

TPickReplicaSession::TResult TPickReplicaSession::Execute(
    TExecuteCallback callback)
{
    BaseOptions_.ReplicaConsistency = EReplicaConsistency::None;

    const auto config = Connection_->GetConfig();
    auto replicaFallbackRetryCount = config->ReplicaFallbackRetryCount;
    THashMap<TTableReplicaId, int> replicaIdToTableIndex;
    int retryCountLimit = 0;
    for (int index = 0; index < std::ssize(TableInfos_); ++index) {
        const auto& tableInfo = TableInfos_[index];
        if (IsChaos(tableInfo)) {
            retryCountLimit = std::max(retryCountLimit, replicaFallbackRetryCount);
            for (const auto& replica : Replicas_[index]) {
                replicaIdToTableIndex[replica.ReplicaInfo->ReplicaId] = index;
            }
        }
    }

    TError error;
    for (int retryCount = 0; retryCount <= retryCountLimit; ++retryCount) {
        std::string cluster;
        TReplicaSynchronicityList replicas;
        try {
            std::tie(cluster, replicas) = PickClusterAndReplicas(PickViableClusters(config));

            YT_TLOG_DEBUG("Fallback to replicas")
                .With("Cluster", cluster)
                .With("Replicas", replicas)
                .With("Attempt", retryCount);

            PatchQuery(AstQuery_, replicas);

            auto queryString = NAst::FormatQuery(*AstQuery_);
            BaseOptions_.ExpectedTableSchemas = MakeChaosExpectedSchemas(TableInfos_, replicas);
            return callback(cluster, queryString, BaseOptions_);
        } catch (const TErrorException& ex) {

            YT_TLOG_DEBUG("Fallback to replicas failed")
                .With("Attempt", retryCount)
                .With(ex);

            error = ex.Error();
            if (!cluster.empty()) {
                error.Add("replica_cluster", cluster);
            }

            if (replicas.empty()) {
                break;
            }

            if (auto banDirective = TReplicaBanDirective::FromError(error);
                banDirective.Mode == EBanMode::Replica &&
                banDirective.ReplicaId &&
                std::ranges::any_of(replicas, [&] (const TReplicaSynchronicity& replica) {
                    return replica.ReplicaInfo->ReplicaId == banDirective.ReplicaId;
                }))
            {
                if (auto it = replicaIdToTableIndex.find(banDirective.ReplicaId)) {
                    BannedReplicaTrackers_[it->second]->BanReplica(banDirective.ReplicaId, error.Truncate());
                }
            }
        }
    }

    error.ThrowOnError();

    YT_ABORT();
}

bool TPickReplicaSession::IsFallbackRequired() const
{
    return IsFallbackRequired_;
}

TClusterScoreMap TPickReplicaSession::PickViableClusters(
    const TConnectionDynamicConfigPtr& config) const
{
    TClusterScoreMap viableClusters;

    auto updateViableClusters = [&, first=true] (const TClusterScoreMap& filter) mutable {
        if (first) {
            viableClusters = filter;
            first = false;
        } else {
            TClusterScoreMap intersection;
            for (auto& [cluster, _] : viableClusters) {
                if (filter.contains(cluster)) {
                    intersection[cluster] = {};
                }
            }
            viableClusters = std::move(intersection);
        }
    };

    auto getViableClusters = [&] (
        const TReplicaSynchronicityList& replicas,
        const IBannedReplicaTrackerPtr& bannedReplicaTracker,
        std::vector<TTableReplicaId>& bannedReplicaIds,
        bool requireSyncReplica)
    {
        TClusterScoreMap clusters;

        for (const auto& replica : replicas) {
            if (bannedReplicaTracker &&
                bannedReplicaTracker->IsReplicaBanned(replica.ReplicaInfo->ReplicaId))
            {
                bannedReplicaIds.push_back(replica.ReplicaInfo->ReplicaId);
                continue;
            }

            if (config->BannedInSyncReplicaClusters.contains(replica.ReplicaInfo->ClusterName)) {
                bannedReplicaIds.push_back(replica.ReplicaInfo->ReplicaId);
                continue;
            }

            if (IsReplicaSyncEnough(requireSyncReplica, replica, Timestamp_)) {
                clusters[replica.ReplicaInfo->ClusterName] = {};
            }
        }

        return clusters;
    };

    std::vector<TTableReplicaId> flatBannedReplicaIds;
    std::vector<TError> flatReplicaErrors;

    for (int index = 0; index < std::ssize(TableInfos_); ++index) {
        std::vector<TTableReplicaId> bannedReplicaIds;
        std::vector<TError> replicaErrors;

        auto tableViableClusters = getViableClusters(
            Replicas_[index],
            BannedReplicaTrackers_[index],
            bannedReplicaIds,
            TableHints_[index].RequireSyncReplica);

        if (tableViableClusters.empty()) {
            for (auto id : bannedReplicaIds) {
                if (BannedReplicaTrackers_[index]) {
                    if (auto error = BannedReplicaTrackers_[index]->GetReplicaError(id);
                        !error.IsOK())
                    {
                        replicaErrors.push_back(std::move(error));
                    }
                }
            }

            auto error = TError(
                NTabletClient::EErrorCode::NoInSyncReplicas,
                "No cluster contains in-sync replicas for table %v",
                TableInfos_[index]->Path)
                .With("banned_replicas", bannedReplicaIds);

            *error.MutableInnerErrors() = std::move(replicaErrors);

            THROW_ERROR error;
        }

        std::move(bannedReplicaIds.begin(), bannedReplicaIds.end(), std::back_inserter(flatBannedReplicaIds));
        std::move(replicaErrors.begin(), replicaErrors.end(), std::back_inserter(flatReplicaErrors));

        updateViableClusters(tableViableClusters);
    }

    if (viableClusters.empty()) {
        auto error = TError(
            NTabletClient::EErrorCode::NoInSyncReplicas,
            "No single cluster contains in-sync replicas for all involved tables %v",
            MakeFormattableView(TableInfos_, [] (TStringBuilderBase* builder, const TTableMountInfoPtr& tableInfo) {
                builder->AppendString(tableInfo->Path);
            }))
            .With("banned_replicas", flatBannedReplicaIds);

        *error.MutableInnerErrors() = std::move(flatReplicaErrors);

        THROW_ERROR error;
    }

    if (!config->PreferredInSyncReplicaClusters.empty()) {
        TClusterScoreMap preferredClusters;
        for (const auto& clusterAndScore : viableClusters) {
            if (config->PreferredInSyncReplicaClusters.contains(clusterAndScore.first)) {
                preferredClusters.insert(clusterAndScore);
            }
        }

        if (!preferredClusters.empty()) {
            viableClusters = std::move(preferredClusters);
        }
    }

    YT_TLOG_DEBUG("Picked viable clusters")
        .With("Clusters", viableClusters);

    return viableClusters;
}

std::pair<std::string, TReplicaSynchronicityList> TPickReplicaSession::PickClusterAndReplicas(
    TClusterScoreMap viableClusters) const
{
    if (viableClusters.empty()) {
        THROW_ERROR_EXCEPTION(NTabletClient::EErrorCode::NoInSyncReplicas, "Not a single viable cluster found");
    }

    for (int index = 0; index < std::ssize(TableInfos_); ++index) {
        if (!TableHints_[index].RequireSyncReplica) {
            THashMap<std::string, TTimestamp> tableScores;
            for (const auto& replicas : Replicas_[index]) {
                if (!viableClusters.contains(replicas.ReplicaInfo->ClusterName)) {
                    continue;
                }
                auto& clusterScore = tableScores[replicas.ReplicaInfo->ClusterName];
                clusterScore = std::max(clusterScore, replicas.MinReplicationTimestamp);
            }

            for (const auto& [cluster, bestScore] : tableScores) {
                GetOrCrash(viableClusters, cluster).Underlying() += bestScore.Underlying();
            }
        }
    }

    auto bestScore = NullTimestamp;
    std::vector<std::string> topScoringClusters;
    for (const auto& [_, score] : viableClusters) {
        if (score > bestScore) {
            bestScore = score;
        }
    }
    for (const auto& [cluster, score] : viableClusters) {
        if (score == bestScore) {
            topScoringClusters.push_back(cluster);
        }
    }

    auto cluster = PickRandomCluster(topScoringClusters);

    TReplicaSynchronicityList replicas;
    for (int index = 0; index < std::ssize(Replicas_); ++index) {
        const auto requireSyncReplica = TableHints_[index].RequireSyncReplica;
        const auto userTimestamp = Timestamp_;

        auto isGoodReplica = [&] (const TReplicaSynchronicity& replica) {
            return IsReplicaSyncEnough(requireSyncReplica, replica, userTimestamp) &&
                replica.ReplicaInfo->ClusterName == cluster;
        };

        ui32 topScoringReplicaCount = 0;
        auto bestScore = NullTimestamp;
        for (const auto& replica : Replicas_[index] | std::ranges::views::filter(isGoodReplica)) {
            if (replica.MinReplicationTimestamp >= bestScore) {
                if (replica.MinReplicationTimestamp == bestScore) {
                    topScoringReplicaCount++;
                } else {
                    topScoringReplicaCount = 1;
                    bestScore = replica.MinReplicationTimestamp;
                }
            }
        }

        YT_VERIFY(topScoringReplicaCount > 0);

        int randomReplicaIndex = RandomNumber<ui32>(topScoringReplicaCount);
        int topScoringReplicaIndex = 0;
        for (const auto& replica : Replicas_[index] | std::ranges::views::filter(isGoodReplica)) {
            if (replica.MinReplicationTimestamp == bestScore &&
                (topScoringReplicaIndex++ == randomReplicaIndex))
            {
                replicas.push_back(replica);
                break;
            }
        }
    }

    return {std::move(cluster), std::move(replicas)};
}

////////////////////////////////////////////////////////////////////////////////

IPickReplicaSessionPtr CreatePickReplicaSession(
    NAst::TQuery* query,
    const IConnectionPtr& connection,
    const ITableMountCachePtr& mountCache,
    const ITableReplicaSynchronicityCachePtr& replicaSynchronicityCache,
    const TSelectRowsOptionsBase& options,
    TTimestamp timestamp)
{
    auto tableInfos = WaitForFast(AllSucceeded(GetQueryTableInfos(query, mountCache, /*omitIndex*/ true)))
        .ValueOrThrow();
    auto tableHints = GetQueryTableHints(query);

    auto bannedReplicaTrackers = GetBannedReplicaTrackers(connection, tableInfos);

    if (!CheckReplicated(tableInfos, options.ReplicaConsistency)) {
        return New<TPickReplicaSession>();
    }

    std::vector<TFuture<TReplicaSynchronicityList>> futureReplicas;
    futureReplicas.reserve(tableInfos.size());
    if (options.CachedSyncReplicasTimeout) {
        auto deadline = TInstant::Now() - *options.CachedSyncReplicasTimeout;
        for (int index = 0; index < std::ssize(tableInfos); ++index) {
            const auto& table = tableInfos[index];
            const auto& hint = tableHints[index];
            futureReplicas.push_back(replicaSynchronicityCache
                ->GetReplicaSynchronicities(
                    connection,
                    table,
                    deadline,
                    options,
                    !hint.RequireSyncReplica));
        }
    } else {
        for (int index = 0; index < std::ssize(tableInfos); ++index) {
            const auto& table = tableInfos[index];
            const auto& hint = tableHints[index];
            futureReplicas.push_back(FetchReplicaSynchronicities(
                connection,
                table,
                options,
                !hint.RequireSyncReplica));
        }
    }

    auto replicas = WaitFor(AllSucceeded(std::move(futureReplicas)))
        .ValueOrThrow();

    YT_TLOG_DEBUG("Picking replicas")
        .With("TablePaths", MakeFormattableView(tableInfos, [] (TStringBuilderBase* builder, const TTableMountInfoPtr& tableInfo) {
            builder->AppendString(tableInfo->Path);
        }))
        .With("RequireSyncReplicas", MakeFormattableView(tableHints, [] (TStringBuilderBase* builder, const NAst::TTableHint& tableHint) {
            builder->AppendFormat("%v", tableHint.RequireSyncReplica);
        }))
        .With("ReplicaSynchronicities", replicas)
        .With("Timestamp", timestamp);

    return New<TPickReplicaSession>(
        std::move(replicas),
        query,
        std::move(tableInfos),
        std::move(tableHints),
        std::move(bannedReplicaTrackers),
        connection,
        timestamp,
        options);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NNative
