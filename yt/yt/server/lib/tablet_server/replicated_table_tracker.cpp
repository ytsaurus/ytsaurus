#include "replicated_table_tracker.h"

#include "config.h"

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/replicated_table_tracker_client/proto/replicated_table_tracker_client.pb.h>

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/misc/async_expiring_cache.h>
#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/sync_expiring_cache.h>

#include <yt/yt/core/yson/string.h>
#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/ypath_client.h>
#include <yt/yt/core/ytree/virtual.h>

#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NTabletServer {

using namespace NConcurrency;
using namespace NTabletClient;
using namespace NYson;
using namespace NYPath;
using namespace NYTree;
using namespace NTableClient;
using namespace NCypressClient;
using namespace NApi;
using namespace NObjectClient;
using namespace NTracing;
using namespace NProfiling;
using namespace NServer;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

static YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, Logger, "ReplicatedTableTracker");

////////////////////////////////////////////////////////////////////////////////

void FormatValue(
    TStringBuilderBase* builder,
    const TChangeReplicaModeCommand& command,
    TStringBuf /*spec*/)
{
    builder->AppendFormat("{ReplicaId: %v, TargetMode: %v}",
        command.ReplicaId,
        command.TargetMode);
}

DEFINE_ENUM(EReplicaModeChangeInitiator,
    (Tracker)
    (User)
);

struct TChangeReplicaModeInfo
    : public TChangeReplicaModeCommand
{
    EReplicaModeChangeInitiator ChangeInitiator = EReplicaModeChangeInitiator::Tracker;
    std::optional<ETableReplicaMode> PreviousMode;
    std::optional<TInstant> RequestedAt;
    std::string Reason;
    TError HealthError;

    TChangeReplicaModeInfo(TTableReplicaId replicaId, ETableReplicaMode targetMode)
        : TChangeReplicaModeCommand{
            .ReplicaId = replicaId,
            .TargetMode = targetMode,
        }
    { }

    friend void Serialize(const TChangeReplicaModeInfo& change, IYsonConsumer* consumer)
    {
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("initiator").Value(change.ChangeInitiator)
                .Item("previous_mode").Value(change.PreviousMode)
                .Item("target_mode").Value(change.TargetMode)
                .Item("requested_at").Value(change.RequestedAt)
                .Item("reason").Value(change.Reason)
                .Item("health_error").Value(change.HealthError)
            .EndMap();
    }
};

struct TReplicaDiagnostics
{
    TError CurrentError = TError("Not initialized yet");
    std::optional<TChangeReplicaModeInfo> LastModeChange;
};

struct TReplicaFamilyDiagnostics
{
    THashSet<std::string> Clusters;
    THashSet<std::string> GoodClusters;

    int TrackedReplicaCount = 0;
    int GoodReplicaCount = 0;
};

template <class TTable, class TReplicaList>
struct TTableDiagnostics
{
    const TTable* Table = nullptr;
    TReplicaList TrackedReplicas;
    TEnumIndexedArray<ETableReplicaContentType, std::optional<TReplicaFamilyDiagnostics>> ReplicaFamilies;
};

////////////////////////////////////////////////////////////////////////////////

void ToProto(
    NReplicatedTableTrackerClient::NProto::TReplicatedTableData* protoTableData,
    const TReplicatedTableData& tableData)
{
    ToProto(protoTableData->mutable_table_id(), tableData.Id);
    protoTableData->set_table_options(ToProto(ConvertToYsonString(tableData.Options)));
}

void FromProto(
    TReplicatedTableData* tableData,
    const NReplicatedTableTrackerClient::NProto::TReplicatedTableData& protoTableData)
{
    tableData->Id = FromProto<TTableId>(protoTableData.table_id());
    tableData->Options = ConvertTo<TReplicatedTableOptionsPtr>(TYsonString(protoTableData.table_options()));
}

void ToProto(
    NReplicatedTableTrackerClient::NProto::TReplicaData* protoReplicaData,
    const TReplicaData& replicaData)
{
    ToProto(protoReplicaData->mutable_table_id(), replicaData.TableId);
    ToProto(protoReplicaData->mutable_replica_id(), replicaData.Id);
    protoReplicaData->set_mode(ToProto(replicaData.Mode));
    protoReplicaData->set_enabled(replicaData.Enabled);
    protoReplicaData->set_cluster_name(ToProto(replicaData.ClusterName));
    protoReplicaData->set_table_path(replicaData.TablePath);
    protoReplicaData->set_tracking_enabled(replicaData.TrackingEnabled);
    protoReplicaData->set_content_type(ToProto(replicaData.ContentType));
    protoReplicaData->set_last_mode_change_initiated_by_tracker(replicaData.ModeChangeInitiatedByTracker);
}

void FromProto(
    TReplicaData* replicaData,
    const NReplicatedTableTrackerClient::NProto::TReplicaData& protoReplicaData)
{
    replicaData->TableId = FromProto<TTableId>(protoReplicaData.table_id());
    replicaData->Id = FromProto<TTableReplicaId>(protoReplicaData.replica_id());
    replicaData->Mode = FromProto<ETableReplicaMode>(protoReplicaData.mode());
    replicaData->Enabled = protoReplicaData.enabled();
    replicaData->ClusterName = protoReplicaData.cluster_name();
    replicaData->TablePath = protoReplicaData.table_path();
    replicaData->TrackingEnabled = protoReplicaData.tracking_enabled();
    replicaData->ContentType = FromProto<ETableReplicaContentType>(protoReplicaData.content_type());
    replicaData->ModeChangeInitiatedByTracker = protoReplicaData.last_mode_change_initiated_by_tracker();
}

void ToProto(
    NReplicatedTableTrackerClient::NProto::TTableCollocationData* protoCollocationData,
    const TTableCollocationData& collocationData)
{
    ToProto(protoCollocationData->mutable_collocation_id(), collocationData.Id);
    for (auto tableId : collocationData.TableIds) {
        ToProto(protoCollocationData->add_table_ids(), tableId);
    }
    protoCollocationData->set_options(ToProto(ConvertToYsonString(collocationData.Options)));
}

void FromProto(
    TTableCollocationData* collocationData,
    const NReplicatedTableTrackerClient::NProto::TTableCollocationData& protoCollocationData)
{
    collocationData->Id = FromProto<TTableCollocationId>(protoCollocationData.collocation_id());
    collocationData->TableIds.reserve(protoCollocationData.table_ids_size());
    for (auto protoTableId : protoCollocationData.table_ids()) {
        collocationData->TableIds.push_back(FromProto<TTableId>(protoTableId));
    }
    // COMPAT(akozhikhov).
    if (protoCollocationData.has_options()) {
        collocationData->Options = ConvertTo<TReplicationCollocationOptionsPtr>(TYsonString(protoCollocationData.options()));
    }
}

void ToProto(
    NReplicatedTableTrackerClient::NProto::TReplicatedTableTrackerSnapshot* protoTrackerSnapshot,
    const TReplicatedTableTrackerSnapshot& trackerSnapshot)
{
    for (const auto& tableData : trackerSnapshot.ReplicatedTables) {
        ToProto(
            protoTrackerSnapshot->add_replicated_table_data_list(),
            tableData);
    }
    for (const auto& replicaData : trackerSnapshot.Replicas) {
        ToProto(
            protoTrackerSnapshot->add_replica_data_list(),
            replicaData);
    }
    for (const auto& collocationData : trackerSnapshot.Collocations) {
        ToProto(
            protoTrackerSnapshot->add_collocation_data_list(),
            collocationData);
    }
}

void FromProto(
    TReplicatedTableTrackerSnapshot* trackerSnapshot,
    const NReplicatedTableTrackerClient::NProto::TReplicatedTableTrackerSnapshot& protoTrackerSnapshot)
{
    for (const auto& protoTableData : protoTrackerSnapshot.replicated_table_data_list()) {
        FromProto(
            &trackerSnapshot->ReplicatedTables.emplace_back(),
            protoTableData);
    }
    for (const auto& protoReplicaData : protoTrackerSnapshot.replica_data_list()) {
        FromProto(
            &trackerSnapshot->Replicas.emplace_back(),
            protoReplicaData);
    }
    for (const auto& protoCollocationData : protoTrackerSnapshot.collocation_data_list()) {
        FromProto(
            &trackerSnapshot->Collocations.emplace_back(),
            protoCollocationData);
    }
}

void ToProto(
    NReplicatedTableTrackerClient::NProto::TChangeReplicaModeCommand* protoCommand,
    const TChangeReplicaModeCommand& command)
{
    ToProto(protoCommand->mutable_replica_id(), command.ReplicaId);
    protoCommand->set_target_mode(ToProto(command.TargetMode));
}

void FromProto(
    TChangeReplicaModeCommand* command,
    const NReplicatedTableTrackerClient::NProto::TChangeReplicaModeCommand& protoCommand)
{
    command->ReplicaId = FromProto<TTableReplicaId>(protoCommand.replica_id());
    command->TargetMode = FromProto<ETableReplicaMode>(protoCommand.target_mode());
}

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TClusterClientCache)

class TClusterClientCache
    : public TRefCounted
{
public:
    TClusterClientCache(
        IReplicatedTableTrackerHostPtr host,
        TDuration expirationTime,
        IInvokerPtr rttInvoker)
        : Host_(std::move(host))
        , Underlying_(New<TUnderlying>(
            expirationTime,
            std::move(rttInvoker)))
    { }

    TErrorOr<NApi::IClientPtr> TryGet(const std::string& clusterName)
    {
        return Underlying_->GetOrPut(
            clusterName,
            [&] () -> TErrorOr<NApi::IClientPtr> {
                YT_TLOG_DEBUG("Creating cached client")
                    .With("Cluster", clusterName);

                if (auto client = Host_->CreateClusterClient(clusterName)) {
                    return client;
                }

                return TError("No client is available");
            });
    }

private:
    const IReplicatedTableTrackerHostPtr Host_;
    using TUnderlying = TSyncExpiringCache<std::string, TErrorOr<NApi::IClientPtr>>;
    const TIntrusivePtr<TUnderlying> Underlying_;
};

DEFINE_REFCOUNTED_TYPE(TClusterClientCache)

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TClusterLivenessCheckCache)

class TClusterLivenessCheckCache
    : public TAsyncExpiringCache<std::string, void>
{
public:
    TClusterLivenessCheckCache(
        TAsyncExpiringCacheConfigPtr config,
        TClusterClientCachePtr clusterClientCache)
        : TAsyncExpiringCache(
            std::move(config),
            NRpc::TDispatcher::Get()->GetHeavyInvoker(),
            Logger().WithTag("Cache", "ClusterLivenessCheck"))
        , ClusterClientCache_(std::move(clusterClientCache))
    { }

protected:
    TFuture<void> DoGet(
        const std::string& key,
        bool /*isPeriodicUpdate*/) noexcept override
    {
        auto clientOrError = ClusterClientCache_->TryGet(key);
        if (!clientOrError.IsOK()) {
            return MakeFuture(TError(clientOrError));
        }

        NApi::TCheckClusterLivenessOptions options{
            .CheckCypressRoot = true,
            .CheckSecondaryMasterCells = true,
        };
        return clientOrError.Value()->CheckClusterLiveness(options)
            .Apply(BIND([=] (const TError& result) {
                THROW_ERROR_EXCEPTION_IF_FAILED(result, "Error checking cluster %Qv liveness",
                    key);
            }));
    }

private:
    const TClusterClientCachePtr ClusterClientCache_;
};

DEFINE_REFCOUNTED_TYPE(TClusterLivenessCheckCache)

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TClusterIncomingReplicationCheckCache)

class TClusterIncomingReplicationCheckCache
    : public TAsyncExpiringCache<std::string, void>
{
public:
    TClusterIncomingReplicationCheckCache(
        TAsyncExpiringCacheConfigPtr config,
        TClusterClientCachePtr clusterClientCache)
        : TAsyncExpiringCache(
            std::move(config),
            NRpc::TDispatcher::Get()->GetHeavyInvoker(),
            Logger().WithTag("Cache", "ClusterIncomingReplicationCheck"))
        , ClusterClientCache_(std::move(clusterClientCache))
    { }

protected:
    TFuture<void> DoGet(
        const std::string& key,
        bool /*isPeriodicUpdate*/) noexcept override
    {
        auto clientOrError = ClusterClientCache_->TryGet(key);
        if (!clientOrError.IsOK()) {
            return MakeFuture(TError(clientOrError));
        }

        return clientOrError.Value()->GetNode(
            "//sys/@config/tablet_manager/replicated_table_tracker/replicator_hint/enable_incoming_replication")
            .Apply(BIND([=] (const TErrorOr<TYsonString>& resultOrError) {
                if (!resultOrError.IsOK()) {
                    // COMPAT(akozhikhov).
                    if (resultOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
                        return;
                    }
                    THROW_ERROR_EXCEPTION("Failed to check whether incoming replication to cluster %Qv is enabled",
                        key)
                        .With(TError(resultOrError));
                }
                if (!ConvertTo<bool>(resultOrError.Value())) {
                    THROW_ERROR_EXCEPTION("Replica cluster %Qv incoming replication is disabled",
                        key);
                }
            }));
    }

private:
    const TClusterClientCachePtr ClusterClientCache_;
};

DEFINE_REFCOUNTED_TYPE(TClusterIncomingReplicationCheckCache)

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TClusterSafeModeCheckCache)

class TClusterSafeModeCheckCache
    : public TAsyncExpiringCache<std::string, void>
{
public:
    TClusterSafeModeCheckCache(
        TAsyncExpiringCacheConfigPtr config,
        TClusterClientCachePtr clusterClientCache)
        : TAsyncExpiringCache(
            std::move(config),
            NRpc::TDispatcher::Get()->GetHeavyInvoker(),
            Logger().WithTag("Cache", "ClusterSafeModeCheck"))
        , ClusterClientCache_(std::move(clusterClientCache))
    { }

protected:
    TFuture<void> DoGet(
        const std::string& key,
        bool /*isPeriodicUpdate*/) noexcept override
    {
        auto clientOrError = ClusterClientCache_->TryGet(key);
        if (!clientOrError.IsOK()) {
            return MakeFuture(TError(clientOrError));
        }

        return clientOrError.Value()->GetNode("//sys/@config/enable_safe_mode")
            .Apply(BIND([=] (const TErrorOr<TYsonString>& error) {
                THROW_ERROR_EXCEPTION_IF_FAILED(
                    error,
                    "Error getting @enable_safe_mode attribute for cluster %Qv",
                    key);
                if (ConvertTo<bool>(error.Value())) {
                    THROW_ERROR_EXCEPTION("Safe mode is enabled for cluster %Qv",
                        key);
                }
            }));
    }

private:
    const TClusterClientCachePtr ClusterClientCache_;
};

DEFINE_REFCOUNTED_TYPE(TClusterSafeModeCheckCache)

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(THydraReadOnlyCheckCache)

class THydraReadOnlyCheckCache
    : public TAsyncExpiringCache<std::string, void>
{
public:
    THydraReadOnlyCheckCache(
        TAsyncExpiringCacheConfigPtr config,
        TClusterClientCachePtr clusterClientCache)
        : TAsyncExpiringCache(
            std::move(config),
            NRpc::TDispatcher::Get()->GetHeavyInvoker(),
            Logger().WithTag("Cache", "HydraReadOnlyCheck"))
        , ClusterClientCache_(std::move(clusterClientCache))
    { }

protected:
    TFuture<void> DoGet(
        const std::string& key,
        bool /*isPeriodicUpdate*/) noexcept override
    {
        auto clientOrError = ClusterClientCache_->TryGet(key);
        if (!clientOrError.IsOK()) {
            return MakeFuture(TError(clientOrError));
        }

        return clientOrError.Value()->GetNode("//sys/@hydra_read_only")
            .Apply(BIND([=] (const TErrorOr<TYsonString>& error) {
                THROW_ERROR_EXCEPTION_IF_FAILED(
                    error,
                    "Error getting @hydra_read_only attribute for cluster %Qv",
                    key);
                if (ConvertTo<bool>(error.Value())) {
                    THROW_ERROR_EXCEPTION("Hydra read only mode is activated for cluster %Qv",
                        key);
                }
            }));
    }

private:
    const TClusterClientCachePtr ClusterClientCache_;
};

DEFINE_REFCOUNTED_TYPE(THydraReadOnlyCheckCache)

////////////////////////////////////////////////////////////////////////////////

struct TBundleHealthKey
{
    std::string ClusterKey;
    std::string BundleName;

    bool operator==(const TBundleHealthKey& other) const
    {
        return ClusterKey == other.ClusterKey &&
            BundleName == other.BundleName;
    }

    operator size_t() const
    {
        return MultiHash(
            ClusterKey,
            BundleName);
    }
};

void FormatValue(TStringBuilderBase* builder, const TBundleHealthKey& key, TStringBuf /*spec*/)
{
    builder->AppendFormat("%v@%v",
        key.BundleName,
        key.ClusterKey);
}

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TNewBundleHealthCache)

class TNewBundleHealthCache
    : public TAsyncExpiringCache<TBundleHealthKey, void>
{
public:
    TNewBundleHealthCache(
        TAsyncExpiringCacheConfigPtr config,
        TClusterClientCachePtr clusterClientCache)
        : TAsyncExpiringCache(
            std::move(config),
            NRpc::TDispatcher::Get()->GetHeavyInvoker(),
            Logger().WithTag("Cache", "BundleHealth"))
        , ClusterClientCache_(std::move(clusterClientCache))
    { }

protected:
    TFuture<void> DoGet(
        const TBundleHealthKey& key,
        bool /*isPeriodicUpdate*/) noexcept override
    {
        auto clientOrError = ClusterClientCache_->TryGet(key.ClusterKey);
        if (!clientOrError.IsOK()) {
            return MakeFuture(TError(clientOrError));
        }

        NApi::TCheckClusterLivenessOptions options{
            .CheckTabletCellBundle = key.BundleName,
        };
        return clientOrError.Value()->CheckClusterLiveness(options);
    }

private:
    const TClusterClientCachePtr ClusterClientCache_;
};

DEFINE_REFCOUNTED_TYPE(TNewBundleHealthCache)

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EReplicaState,
    (GoodSync)
    (BadSync)
    (GoodAsync)
    (BadAsync)
);

ETableReplicaMode GetReplicaModeFromState(EReplicaState state)
{
    switch (state) {
        // TODO(akozhikhov): Support SyncToAsync and AsyncToSync for Chaos.
        case EReplicaState::GoodSync:
        case EReplicaState::BadSync:
            return ETableReplicaMode::Sync;
        case EReplicaState::GoodAsync:
        case EReplicaState::BadAsync:
            return ETableReplicaMode::Async;
        default:
            YT_ABORT();
    }
}

bool IsReplicaStateGood(EReplicaState state)
{
    switch (state) {
        // TODO(akozhikhov): Support SyncToAsync and AsyncToSync for Chaos.
        case EReplicaState::GoodSync:
        case EReplicaState::GoodAsync:
            return true;
        case EReplicaState::BadSync:
        case EReplicaState::BadAsync:
            return false;
        default:
            YT_ABORT();
    }
}

////////////////////////////////////////////////////////////////////////////////

class TNewReplicatedTableTracker
    : public IReplicatedTableTracker
{
public:
    TNewReplicatedTableTracker(
        IReplicatedTableTrackerHostPtr host,
        TDynamicReplicatedTableTrackerConfigPtr config,
        TProfiler profiler)
        : Host_(std::move(host))
        , RttThread_(New<TActionQueue>("NewRtt"))
        , RttInvoker_(RttThread_->GetInvoker())
        , Profiler_(std::move(profiler))
        , OrchidService_(CreateOrchidService())
        , Config_(std::move(config))
        , ClusterClientCache_(New<TClusterClientCache>(
            Host_,
            Config_->ClientExpirationTime,
            RttInvoker_))
        , ClusterLivenessChecker_(Config_->ClusterStateCache, ClusterClientCache_)
        , ClusterSafeModeChecker_(Config_->ClusterStateCache, ClusterClientCache_)
        , HydraReadOnlyChecker_(Config_->ClusterStateCache, ClusterClientCache_)
        , ClusterIncomingReplicationChecker_(Config_->ClusterStateCache, ClusterClientCache_)
        , BundleHealthChecker_(Config_->BundleHealthCache, ClusterClientCache_)
    {
        YT_TLOG_INFO("Replicated table tracker created")
            .With("Config", ConvertToYsonString(Config_, EYsonFormat::Text));

        MaxActionQueueSize_.store(Config_->MaxActionQueueSize);

        Host_->SubscribeReplicatedTableCreated(BIND_NO_PROPAGATE(
            &TNewReplicatedTableTracker::OnReplicatedTableCreated,
            MakeWeak(this)));
        Host_->SubscribeReplicatedTableDestroyed(BIND_NO_PROPAGATE(
            &TNewReplicatedTableTracker::OnReplicatedTableDestroyed,
            MakeWeak(this)));

        Host_->SubscribeReplicationCollocationCreated(BIND_NO_PROPAGATE(
            &TNewReplicatedTableTracker::OnReplicationCollocationCreated,
            MakeWeak(this)));
        Host_->SubscribeReplicationCollocationDestroyed(BIND_NO_PROPAGATE(
            &TNewReplicatedTableTracker::OnReplicationCollocationDestroyed,
            MakeWeak(this)));

        Host_->SubscribeReplicaCreated(BIND_NO_PROPAGATE(
            &TNewReplicatedTableTracker::OnReplicaCreated,
            MakeWeak(this)));
        Host_->SubscribeReplicaDestroyed(BIND_NO_PROPAGATE(
            &TNewReplicatedTableTracker::OnReplicaDestroyed,
            MakeWeak(this)));
    }

    void EnableTracking() override
    {
        TrackingEnabled_.store(true);
    }

    void DisableTracking() override
    {
        TrackingEnabled_.store(false);
    }

    void Initialize() override
    {
        // NB: RTT should always load from snapshot first (and not enqueue any actions till that).
        RequestLoadingFromSnapshot();

        if (!Initialized_.exchange(true)) {
            ScheduleTrackerIteration();
        }
    }

    void RequestLoadingFromSnapshot() override
    {
        auto guard = Guard(ActionQueueLock_);
        RequestLoadingFromSnapshot(guard);
    }

    int GetIterationCount() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return IterationCount_;
    }

    void IncrementIterationCount()
    {
        ++IterationCount_;
    }

    TError CheckClusterState(const std::string& key)
    {
        if (auto error = ClusterLivenessChecker_.Get(key); !error.IsOK()) {
            return error;
        }
        if (auto error = ClusterSafeModeChecker_.Get(key); !error.IsOK()) {
            return error;
        }
        if (auto error = HydraReadOnlyChecker_.Get(key); !error.IsOK()) {
            return error;
        }
        if (auto error = ClusterIncomingReplicationChecker_.Get(key); !error.IsOK()) {
            return error;
        }

        return {};
    }

    TError CheckBundleHealth(const TBundleHealthKey& key)
    {
        return BundleHealthChecker_.Get(key);
    }

    bool IsReplicaClusterBanned(const std::string& clusterName) const
    {
        return Config_->ReplicatorHint->BannedReplicaClusters.contains(clusterName);
    }

    const TProfiler& GetProfiler() const
    {
        return Profiler_;
    }

    const TDynamicReplicatedTableTrackerConfigPtr& GetConfig() const
    {
        return Config_;
    }

    class TReplicatedTable;

    class TReplica
    {
    public:
        TReplica(
            TNewReplicatedTableTracker* const tableTracker,
            TReplicatedTable* const replicatedTable,
            TReplicaData data)
            : TableTracker_(tableTracker)
            , ReplicatedTable_(replicatedTable)
            , Id_(data.Id)
            , ClusterName_(std::move(data.ClusterName))
            , ContentType_(data.ContentType)
            , TablePath_(std::move(data.TablePath))
            , Enabled_(data.Enabled)
            , TrackingEnabled_(data.TrackingEnabled)
        {
            YT_VERIFY(ReplicatedTable_);

            State_ = data.Mode == ETableReplicaMode::Sync
                ? EReplicaState::BadSync
                : EReplicaState::BadAsync;
        }

        void UpdateReplicaState()
        {
            auto clientOrError = TableTracker_->ClusterClientCache_->TryGet(ClusterName_);
            if (!clientOrError.IsOK()) {
                OnCheckFailed(clientOrError);
                return;
            }

            const auto& client = clientOrError.Value();

            if (TableTracker_->IsReplicaClusterBanned(ClusterName_)) {
                OnCheckFailed(TError("Replica cluster is banned"));
                return;
            }

            if (auto error = TableTracker_->CheckClusterState(ClusterName_);
                !error.IsOK() && !WarmingUp_)
            {
                OnCheckFailed(error);
                return;
            }

            if (!WarmingUp_) {
                if (!ReplicaLagTime_) {
                    OnCheckFailed(TError("Replica lag time is unknown"));
                    return;
                }
                if (*ReplicaLagTime_ > ReplicatedTable_->GetOptions()->SyncReplicaLagThreshold) {
                    OnCheckFailed(TError("Replica lag time %v exceeds threshold %v",
                        *ReplicaLagTime_,
                        ReplicatedTable_->GetOptions()->SyncReplicaLagThreshold));
                    return;
                }
            }

            if (auto error = CheckBundleHealth(client);
                !error.IsOK() && !WarmingUp_)
            {
                OnCheckFailed(error);
                return;
            }

            if (auto error = CheckTableAttributes(client);
                !error.IsOK() && !WarmingUp_)
            {
                OnCheckFailed(error);
                return;
            }

            if (!WarmingUp_) {
                OnCheckSucceeded();
            } else {
                WarmingUp_ = false;
            }
        }

        TReplicatedTable* GetReplicatedTable() const
        {
            return ReplicatedTable_;
        }

        EReplicaState GetState() const
        {
            return State_;
        }

        TTableReplicaId GetId() const
        {
            return Id_;
        }

        const std::string& GetClusterName() const
        {
            return ClusterName_;
        }

        ETableReplicaContentType GetContentType() const
        {
            return ContentType_;
        }

        void SetTablePath(TYPath tablePath)
        {
            TablePath_ = std::move(tablePath);
        }

        void SetMode(ETableReplicaMode mode, bool initiatedByTracker)
        {
            auto oldState = State_;
            auto oldMode = GetReplicaModeFromState(oldState);
            if (mode != oldMode) {
                auto& lastModeChange = Diagnostics_.LastModeChange;

                // NB: When user explicitly changes replica modes, we reset the historical
                // data kept for diagnostics as it becomes uninformative.
                if (!initiatedByTracker ||
                    !lastModeChange ||
                    lastModeChange->ChangeInitiator != EReplicaModeChangeInitiator::Tracker)
                {
                    lastModeChange.emplace(Id_, mode);
                    lastModeChange->PreviousMode = oldMode;
                }

                lastModeChange->ChangeInitiator = initiatedByTracker
                    ? EReplicaModeChangeInitiator::Tracker
                    : EReplicaModeChangeInitiator::User;
            }

            ChangeState(IsReplicaStateGood(oldState), mode);
        }

        void SetEnabled(bool enabled)
        {
            Enabled_ = enabled;
        }

        void SetTrackingPolicy(bool enableTracking)
        {
            TrackingEnabled_ = enableTracking;
        }

        bool ShouldTrack() const
        {
            return Enabled_ && TrackingEnabled_;
        }

        std::optional<TDuration> GetReplicaLagTime() const
        {
            return ReplicaLagTime_;
        }

        void SetReplicaLagTime(std::optional<TDuration> replicaLagTime, TInstant now)
        {
            if (!replicaLagTime) {
                ReplicaLagTime_ = std::nullopt;
                LastReplicaLagTimeUpdate_ = std::nullopt;
                YT_TLOG_DEBUG("Replica lag time is zero")
                    .With("ReplicaId", Id_);
                return;
            }

            TDuration cappedReplicaLagTime = *replicaLagTime;
            if (LastReplicaLagTimeUpdate_) {
                TDuration replicaLagTimeThreshold = ReplicaLagTime_
                    ? *ReplicaLagTime_ + (now - *LastReplicaLagTimeUpdate_)
                    : TDuration::Max();
                cappedReplicaLagTime = std::min(*replicaLagTime, replicaLagTimeThreshold);
            }

            ReplicaLagTime_ = cappedReplicaLagTime;
            LastReplicaLagTimeUpdate_ = now;

            YT_TLOG_DEBUG("Set replica lag time")
                .With("ReplicaId", Id_)
                .With("LagTime", *replicaLagTime)
                .With("CappedLagTime", cappedReplicaLagTime);
        }

        const TCounter& GetReplicaModeSwitchCounter() const
        {
            return ReplicaModeSwitchCounter_;
        }

        const TChangeReplicaModeInfo& OnModeChangeRequested(
            ETableReplicaMode targetMode,
            bool inducedByPreferredList)
        {
            bool healthFailure = targetMode == ETableReplicaMode::Async && !IsReplicaStateGood(State_);

            TChangeReplicaModeInfo changeModeInfo(Id_, targetMode);

            changeModeInfo.PreviousMode = GetReplicaModeFromState(State_);
            changeModeInfo.RequestedAt = TInstant::Now();
            changeModeInfo.Reason = healthFailure
                ? "Replica health check failed"
                : inducedByPreferredList
                    ? "Selecting replicas from preferred sync replica clusters"
                    : "Adjusting the set of synchronous replicas";
            changeModeInfo.HealthError = healthFailure ? Diagnostics_.CurrentError : TError();

            Diagnostics_.LastModeChange = std::move(changeModeInfo);

            return *Diagnostics_.LastModeChange;
        }

        std::vector<TError> GetReplicaAlerts() const
        {
            std::vector<TError> alerts;
            if (TableTracker_->IsTrackingEnabled() && !Diagnostics_.CurrentError.IsOK()) {
                alerts.push_back(TError("Replica tracking failed")
                    .With(Diagnostics_.CurrentError)
                    .With("replica_id", Id_));
            }

            return alerts;
        }

        void BuildOrchid(IYsonConsumer* consumer, const std::vector<TError>& alerts) const
        {
            BuildYsonFluently(consumer)
                .BeginMap()
                    .Item("table_id").Value(ReplicatedTable_->GetId())
                    .Item("cluster_name").Value(ClusterName_)
                    .Item("table_path").Value(TablePath_)
                    .Item("content_type").Value(ContentType_)
                    .Item("state").Value(State_)
                    .Item("warming_up").Value(WarmingUp_)
                    .Item("lag_time").Value(ReplicaLagTime_)
                    .Item("last_lag_time_update").Value(LastReplicaLagTimeUpdate_)
                    .Item("current_error").Value(Diagnostics_.CurrentError)
                    .Item("last_mode_change").Value(Diagnostics_.LastModeChange)
                    .Item("alerts").Value(alerts)
                .EndMap();
        }

    private:
        TNewReplicatedTableTracker* const TableTracker_;

        TReplicatedTable* ReplicatedTable_;

        const TTableReplicaId Id_;
        const std::string ClusterName_;
        const ETableReplicaContentType ContentType_;

        TYPath TablePath_;
        bool Enabled_;
        bool TrackingEnabled_;
        EReplicaState State_;
        std::optional<TDuration> ReplicaLagTime_;
        // NB: This variable is added to tackle problem with lag computation in case of rare writes to tablet.
        // Right after such writes current instant may be much larger than previous replication timestamp.
        std::optional<TInstant> LastReplicaLagTimeUpdate_;

        TFuture<std::string> BundleNameFuture_ = MakeFuture<std::string>(
            TError("Bundle name has not been fetched yet"));
        TErrorOr<std::string> CurrentBundleName_ = BundleNameFuture_.GetOrCrash();
        TInstant LastBundleNameUpdateTime_ = TInstant::Zero();
        i64 IterationsWithoutAcceptableBundleHealth_ = 0;

        TFuture<TYsonString> TableAttributesFuture_ = MakeFuture<TYsonString>(
            TError("Table attributes have not been fetched yet"));
        TErrorOr<TYsonString> CurrentTableAttributes_;
        TInstant LastCompletePreloadTime_ = TInstant::Zero();

        bool WarmingUp_ = true;

        TReplicaDiagnostics Diagnostics_;

        TCounter ReplicaModeSwitchCounter_;


        TError CheckBundleHealth(const NApi::IClientPtr& client)
        {
            auto bundleNameOrError = GetBundleName(client);
            if (!bundleNameOrError.IsOK()) {
                return bundleNameOrError;
            }

            auto bundleHealthOrError = TableTracker_->CheckBundleHealth({ClusterName_, bundleNameOrError.Value()});
            if (!bundleHealthOrError.IsOK()) {
                if (++IterationsWithoutAcceptableBundleHealth_ >
                    TableTracker_->GetConfig()->MaxIterationsWithoutAcceptableBundleHealth)
                {
                    return TError("Tablet cell bundle health check failed for %v times in a row",
                        IterationsWithoutAcceptableBundleHealth_)
                        .With(bundleHealthOrError);
                }
            } else {
                IterationsWithoutAcceptableBundleHealth_ = 0;
            }

            return {};
        }

        TErrorOr<std::string> GetBundleName(const NApi::IClientPtr& client)
        {
            auto now = NProfiling::GetInstant();

            if (!BundleNameFuture_.IsSet()) {
                return CurrentBundleName_;
            }

            auto interval = BundleNameFuture_.GetOrCrash().IsOK()
                ? ReplicatedTable_->GetOptions()->TabletCellBundleNameTtl
                : ReplicatedTable_->GetOptions()->RetryOnFailureInterval;

            if (LastBundleNameUpdateTime_ + interval < now) {
                LastBundleNameUpdateTime_ = now;
                CurrentBundleName_ = BundleNameFuture_.GetOrCrash();
                BundleNameFuture_ = client->GetNode(TablePath_ + "/@tablet_cell_bundle")
                    .Apply(BIND([] (const TErrorOr<TYsonString>& bundleNameOrError) {
                        THROW_ERROR_EXCEPTION_IF_FAILED(bundleNameOrError,
                            "Error getting table bundle name");
                        return ConvertTo<std::string>(bundleNameOrError.Value());
                    }));

                if (CurrentBundleName_.IsOK()) {
                    ReplicaModeSwitchCounter_ = TableTracker_->GetProfiler()
                        .WithSparse()
                        .WithTag("tablet_cell_bundle", CurrentBundleName_.Value())
                        .WithTag("table_path", TablePath_)
                        .WithTag("replica_cluster", ClusterName_)
                        .Counter("/replica_mode_switch_count");
                }

                return CurrentBundleName_;
            }

            return BundleNameFuture_.GetOrCrash();
        }

        TError CheckTableAttributes(const NApi::IClientPtr& client)
        {
            auto checkPreloadState = ReplicatedTable_->GetOptions()->EnablePreloadStateCheck;

            if (TableAttributesFuture_.IsSet()) {
                CurrentTableAttributes_ = TableAttributesFuture_.GetOrCrash();

                std::vector<IAttributeDictionary::TKey> keys;
                if (checkPreloadState) {
                    keys.push_back("preload_state");
                }

                TGetNodeOptions options;
                options.Attributes = TAttributeFilter(std::move(keys));
                TableAttributesFuture_ = client->GetNode(TablePath_, options);
            }

            if (!CurrentTableAttributes_.IsOK()) {
                return CurrentTableAttributes_;
            }

            if (checkPreloadState) {
                if (auto result = CurrentTableAttributes_.Value()) {
                    auto node = ConvertToNode(result);
                    if (auto preloadState = node->Attributes().Find<NTabletNode::EStorePreloadState>("preload_state")) {
                        auto now = TInstant::Now();
                        if (*preloadState == NTabletNode::EStorePreloadState::Complete) {
                            LastCompletePreloadTime_ = now;
                        }
                        auto incompletePreloadStateDuration = now - LastCompletePreloadTime_;
                        if (incompletePreloadStateDuration > ReplicatedTable_->GetOptions()->IncompletePreloadGracePeriod) {
                            return TError("Table preload is not complete for %v, actual state is %Qlv",
                                incompletePreloadStateDuration,
                                *preloadState);
                        }
                    }
                }
            }

            return CurrentTableAttributes_;
        }

        void OnCheckFailed(const TError& error)
        {
            Diagnostics_.CurrentError = error.Truncate();

            auto oldState = State_;
            ChangeState(/*good*/ false, GetReplicaModeFromState(oldState));

            YT_TLOG_DEBUG("Table replica check failed")
                .With("ReplicaId", Id_)
                .With("OldState", oldState)
                .With("NewState", State_)
                .With(error);
        }

        void OnCheckSucceeded()
        {
            Diagnostics_.CurrentError = TError();

            auto oldState = State_;
            ChangeState(/*good*/ true, GetReplicaModeFromState(oldState));

            if (oldState != State_) {
                YT_TLOG_DEBUG("Table replica check succeeded")
                    .With("ReplicaId", Id_)
                    .With("OldState", oldState)
                    .With("NewState", State_);
            }
        }

        void ChangeState(bool good, ETableReplicaMode mode)
        {
            if (good) {
                switch (mode) {
                    case ETableReplicaMode::Sync:
                        State_ = EReplicaState::GoodSync;
                        break;
                    case ETableReplicaMode::Async:
                        State_ = EReplicaState::GoodAsync;
                        break;
                    default:
                        YT_ABORT();
                }
            } else {
                switch (mode) {
                    case ETableReplicaMode::Sync:
                        State_ = EReplicaState::BadSync;
                        break;
                    case ETableReplicaMode::Async:
                        State_ = EReplicaState::BadAsync;
                        break;
                    default:
                        YT_ABORT();
                }
            }
        }
    };

    TReplica* GetReplica(TTableReplicaId replicaId)
    {
        YT_VERIFY(IsTableReplicaType(TypeFromId(replicaId)));
        return &GetOrCrash(IdToReplica_, replicaId);
    }

    TReplica* FindReplica(TTableReplicaId replicaId)
    {
        auto it = IdToReplica_.find(replicaId);
        return it == IdToReplica_.end()
            ? nullptr
            : &it->second;
    }

    struct TReplicaIdFormatter
    {
        void operator()(TStringBuilderBase *builder, const TReplica* replica) const
        {
            FormatValue(builder, replica->GetId(), TStringBuf());
        }
    };

    using TReplicaList = TCompactVector<TReplica*, TypicalTableReplicaCount>;
    using TReplicasByState = TEnumIndexedArray<EReplicaState, TReplicaList>;

    class TReplicatedTable
    {
    public:
        TReplicatedTable(
            TNewReplicatedTableTracker* tableTracker,
            TReplicatedTableData data)
            : TableTracker_(tableTracker)
            , Id_(data.Id)
            , Options_(std::move(data.Options))
            , CollocationId_(NullObjectId)
        { }

        const TReplicatedTableOptionsPtr& GetOptions() const
        {
            return Options_;
        }

        THashSet<std::string> GetPreferredSyncReplicaClusters() const
        {
            // Priority from highest to lowest: global cluster option, collocation option, table option.

            const auto& globalPreferredClusters =
                TableTracker_->GetConfig()->ReplicatorHint->PreferredSyncReplicaClusters;
            if (!globalPreferredClusters.empty()) {
                return globalPreferredClusters;
            }

            if (CollocationId_ != NullObjectId) {
                const auto& collocation = GetOrCrash(TableTracker_->IdToCollocation_, CollocationId_);
                if (const auto& collocationPreferredClusters = collocation.Options->PreferredSyncReplicaClusters) {
                    return THashSet<std::string>(
                        collocationPreferredClusters->begin(),
                        collocationPreferredClusters->end());
                }
            }

            if (Options_->PreferredSyncReplicaClusters) {
                return THashSet<std::string>(
                    Options_->PreferredSyncReplicaClusters->begin(),
                    Options_->PreferredSyncReplicaClusters->end());
            }

            return {};
        }

        TTableId GetId() const
        {
            return Id_;
        }

        void SetOptions(TReplicatedTableOptionsPtr options)
        {
            Options_ = std::move(options);
        }

        void UpdatePreferredSyncReplicaClusters(const THashSet<std::string>& preferredSyncReplicaClusters)
        {
            if (LastPreferredSyncReplicaClusters_ == preferredSyncReplicaClusters) {
                return;
            }

            YT_TLOG_DEBUG("Effective preferred sync replica clusters changed; resetting switch cooldown")
                .With("TableId", Id_)
                .With("OldClusters", LastPreferredSyncReplicaClusters_)
                .With("NewClusters", preferredSyncReplicaClusters);

            LastPreferredSyncReplicaClusters_ = preferredSyncReplicaClusters;
            for (auto contentType : TEnumTraits<ETableReplicaContentType>::GetDomainValues()) {
                LastPreferredSyncReplicaSwitchTimes_[contentType] = TInstant::Zero();
            }
        }

        bool IsPreferredSyncReplicaSwitchAllowed(ETableReplicaContentType contentType, TInstant now) const
        {
            return now >= GetPreferredSyncReplicaSwitchAllowedAt(contentType);
        }

        TInstant GetPreferredSyncReplicaSwitchAllowedAt(ETableReplicaContentType contentType) const
        {
            return LastPreferredSyncReplicaSwitchTimes_[contentType] +
                TableTracker_->GetConfig()->PreferredSyncReplicaSwitchCooldown;
        }

        void OnPreferredSyncReplicaSwitch(ETableReplicaContentType contentType, TInstant now)
        {
            LastPreferredSyncReplicaSwitchTimes_[contentType] = now;
        }

        void UpdateReplicaStates()
        {
            for (auto replicaId : ReplicaIds_) {
                auto* replica = TableTracker_->GetReplica(replicaId);
                if (replica->ShouldTrack()) {
                    replica->UpdateReplicaState();
                }
            }
        }

        TTableCollocationId GetCollocationId() const
        {
            return CollocationId_;
        }

        void SetCollocationId(TTableCollocationId collocationId)
        {
            CollocationId_ = collocationId;
        }

        TReplicaList GetTrackedReplicas(std::optional<ETableReplicaContentType> contentType) const
        {
            TReplicaList replicas;
            for (auto replicaId : ReplicaIds_) {
                auto* replica = TableTracker_->GetReplica(replicaId);
                if (replica->ShouldTrack() && (!contentType || contentType == replica->GetContentType())) {
                    replicas.push_back(replica);
                }
            }

            return replicas;
        }

        TReplicasByState GroupReplicasByTargetState(ETableReplicaContentType contentType)
        {
            auto trackedReplicas = GetTrackedReplicas(contentType);
            if (trackedReplicas.empty()) {
                return {};
            }

            TReplicasByState replicasByState;
            for (auto* replica : trackedReplicas) {
                replicasByState[replica->GetState()].push_back(replica);
            }

            i64 minSyncReplicaCount;
            i64 maxSyncReplicaCount;
            std::tie(minSyncReplicaCount, maxSyncReplicaCount) = Options_->GetEffectiveMinMaxReplicaCount(
                contentType,
                std::ssize(trackedReplicas));

            // Replicas with larger lag go first.
            Sort(
                replicasByState[EReplicaState::GoodAsync],
                [] (const auto* leftReplica, const auto* rightReplica) {
                    YT_VERIFY(leftReplica->GetReplicaLagTime() && rightReplica->GetReplicaLagTime());
                    return leftReplica->GetReplicaLagTime() > rightReplica->GetReplicaLagTime();
                });

            auto changeReplicaState = [&] (EReplicaState from, EReplicaState to) {
                auto* replica = replicasByState[from].back();
                replicasByState[from].pop_back();
                replicasByState[to].push_back(replica);
            };

            i64 currentSyncReplicaCount = std::min(maxSyncReplicaCount, std::ssize(replicasByState[EReplicaState::GoodSync]));
            while (currentSyncReplicaCount < maxSyncReplicaCount && !replicasByState[EReplicaState::GoodAsync].empty()) {
                changeReplicaState(EReplicaState::GoodAsync, EReplicaState::GoodSync);
                ++currentSyncReplicaCount;
            }

            i64 untouchedBadSyncReplicaCount = std::max(0L, minSyncReplicaCount - currentSyncReplicaCount);
            while (untouchedBadSyncReplicaCount < std::ssize(replicasByState[EReplicaState::BadSync])) {
                changeReplicaState(EReplicaState::BadSync, EReplicaState::BadAsync);
            }

            while (maxSyncReplicaCount < std::ssize(replicasByState[EReplicaState::GoodSync])) {
                changeReplicaState(EReplicaState::GoodSync, EReplicaState::GoodAsync);
            }

            YT_TLOG_DEBUG("Grouped replicas by target state")
                .With("TableId", Id_)
                .With("ContentType", contentType)
                .With("GoodSync", MakeFormattableView(replicasByState[EReplicaState::GoodSync], TReplicaIdFormatter()))
                .With("BadSync", MakeFormattableView(replicasByState[EReplicaState::BadSync], TReplicaIdFormatter()))
                .With("GoodAsync", MakeFormattableView(replicasByState[EReplicaState::GoodAsync], TReplicaIdFormatter()))
                .With("BadAsync", MakeFormattableView(replicasByState[EReplicaState::BadAsync], TReplicaIdFormatter()));

            return replicasByState;
        }

        THashSet<TTableReplicaId>* GetReplicaIds()
        {
            return &ReplicaIds_;
        }

        bool IsReadyForDeletion() const
        {
            return ReplicaIds_.empty() && Destroyed_;
        }

        void MarkDestroyed()
        {
            YT_VERIFY(!std::exchange(Destroyed_, true));
        }

    private:
        TNewReplicatedTableTracker* const TableTracker_;

        const TTableId Id_;

        TReplicatedTableOptionsPtr Options_;

        TTableCollocationId CollocationId_;
        THashSet<TTableReplicaId> ReplicaIds_;

        THashSet<std::string> LastPreferredSyncReplicaClusters_;
        TEnumIndexedArray<ETableReplicaContentType, TInstant> LastPreferredSyncReplicaSwitchTimes_;

        bool Destroyed_ = false;
    };

private:
    using TTableDiagnostics = NTabletServer::TTableDiagnostics<TReplicatedTable, TReplicaList>;

    struct TTrackedTableOrchidTraits
    {
        using TId = TTableId;

        static auto GetBuilder()
        {
            return &TNewReplicatedTableTracker::BuildTableOrchid;
        }

        static const auto& GetMap(const TNewReplicatedTableTracker& owner)
        {
            return owner.IdToTable_;
        }
    };

    struct TTrackedCollocationOrchidTraits
    {
        using TId = TTableCollocationId;

        static auto GetBuilder()
        {
            return &TNewReplicatedTableTracker::BuildCollocationOrchid;
        }

        static const auto& GetMap(const TNewReplicatedTableTracker& owner)
        {
            return owner.IdToCollocation_;
        }
    };

    template <class TTraits>
    class TTrackedObjectOrchidService
        : public TVirtualMapBase
    {
    public:
        explicit TTrackedObjectOrchidService(TWeakPtr<TNewReplicatedTableTracker> owner)
            : Owner_(std::move(owner))
        { }

        std::vector<std::string> GetKeys(i64 limit) const override
        {
            std::vector<std::string> keys;
            if (auto owner = Owner_.Lock()) {
                const auto& map = TTraits::GetMap(*owner);

                keys.reserve(std::min(limit, std::ssize(map)));
                for (const auto& [id, _] : map) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }

                    keys.push_back(ToString(id));
                }
            }

            return keys;
        }

        i64 GetSize() const override
        {
            if (auto owner = Owner_.Lock()) {
                return std::ssize(TTraits::GetMap(*owner));
            }

            return 0;
        }

        IYPathServicePtr FindItemService(const std::string& key) const override
        {
            if (auto owner = Owner_.Lock()) {
                typename TTraits::TId id;
                if (!TTraits::TId::FromString(key, &id)) {
                    return nullptr;
                }

                if (TTraits::GetMap(*owner).contains(id)) {
                    return ConvertToNode(BIND(TTraits::GetBuilder(), owner, id));
                }
            }

            return nullptr;
        }

    private:
        const TWeakPtr<TNewReplicatedTableTracker> Owner_;
    };

    const IReplicatedTableTrackerHostPtr Host_;

    const TActionQueuePtr RttThread_;
    const IInvokerPtr RttInvoker_;
    const TProfiler Profiler_;
    const ICompositeMapServicePtr OrchidService_;

    std::atomic<bool> Initialized_ = false;
    std::atomic<bool> TrackingEnabled_ = false;
    std::atomic<int> IterationCount_ = 0;

    TDynamicReplicatedTableTrackerConfigPtr Config_;

    std::atomic<i64> MaxActionQueueSize_;
    YT_DECLARE_SPIN_LOCK(TSpinLock, ActionQueueLock_);
    std::deque<TClosure> ActionQueue_;

    struct TTableCollocation
    {
        THashSet<TTableId> TableIds;
        TReplicationCollocationOptionsPtr Options;
    };

    THashMap<TTableId, TReplicatedTable> IdToTable_;
    THashMap<TTableReplicaId, TReplica> IdToReplica_;
    THashMap<TTableCollocationId, TTableCollocation> IdToCollocation_;

    const TClusterClientCachePtr ClusterClientCache_;

    template <typename TCache>
    class TCacheSynchronousAdapter
    {
    public:
        using TKey = typename TCache::KeyType;
        using TValue = typename TCache::ValueType;

        TCacheSynchronousAdapter(
            TAsyncExpiringCacheConfigPtr config,
            TClusterClientCachePtr clusterClientCache)
            : Cache_(New<TCache>(
                std::move(config),
                std::move(clusterClientCache)))
        { }

        TErrorOr<TValue> Get(const TKey& key)
        {
            auto& state = States_[key];

            if (state.Future.IsSet()) {
                state.CurrentError = state.Future.GetOrCrash();
                state.Future = Cache_->Get(key);
            }

            return state.CurrentError;
        }

        void Reconfigure(const TAsyncExpiringCacheConfigPtr& config) const
        {
            Cache_->Reconfigure(config);
        }

    private:
        struct TState
        {
            TFuture<TValue> Future = MakeFuture<TValue>(TError("No result yet"));
            TErrorOr<TValue> CurrentError;
        };

        const TIntrusivePtr<TCache> Cache_;

        THashMap<TKey, TState> States_;
    };

    TCacheSynchronousAdapter<TClusterLivenessCheckCache> ClusterLivenessChecker_;
    TCacheSynchronousAdapter<TClusterSafeModeCheckCache> ClusterSafeModeChecker_;
    TCacheSynchronousAdapter<THydraReadOnlyCheckCache> HydraReadOnlyChecker_;
    TCacheSynchronousAdapter<TClusterIncomingReplicationCheckCache> ClusterIncomingReplicationChecker_;

    TCacheSynchronousAdapter<TNewBundleHealthCache> BundleHealthChecker_;

    TFuture<TReplicaLagTimes> ReplicaLagTimesFuture_ = MakeFuture<TReplicaLagTimes>(TError("No result yet"));
    TErrorOr<TReplicaLagTimes> ReplicaLagTimesOrError_;

    TError ModeChangeError_;


    void ScheduleTrackerIteration()
    {
        TDelayedExecutor::Submit(
            BIND(&TNewReplicatedTableTracker::RunTrackerIteration, MakeWeak(this))
                .Via(RttInvoker_),
            Config_->CheckPeriod);
    }

    void RunTrackerIteration()
    {
        IncrementIterationCount();

        if (!AreNodesEqual(ConvertToNode(Config_), ConvertToNode(Host_->GetConfig()))) {
            ApplyConfigChange(Host_->GetConfig());
        }

        if (!UseNewReplicatedTableTracker(Config_)) {
            YT_TLOG_DEBUG("New replicated table tracker is disabled");
            ScheduleTrackerIteration();
            return;
        }

        {
            TTraceContextGuard traceContextGuard(TTraceContext::NewRoot("NewRtt"));

            try {
                DrainActionQueue();

                if (IsTrackingEnabled()) {
                    UpdateReplicaLagTimes();
                    UpdateReplicaStates();
                    UpdateReplicaModes();
                } else {
                    YT_TLOG_INFO("Replicated table tracker is disabled");
                }
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Replicated table tracker iteration failed")
                    .With(ex);
            }
        }

        ScheduleTrackerIteration();
    }

    void DrainActionQueue()
    {
        while (true) {
            auto guard = Guard(ActionQueueLock_);

            if (Host_->LoadingFromSnapshotRequested()) {
                ActionQueue_.clear();
                guard.Release();

                YT_TLOG_DEBUG("Replicated table tracker started loading from snapshot");

                // NB: RTT thread is blocked intentionally here.
                auto snapshot = Host_->GetSnapshot()
                    .BlockingGet()
                    .ValueOrThrow();
                DoLoadFromSnapshot(std::move(snapshot));

                YT_TLOG_DEBUG("Replicated table tracker finished loading from snapshot");

                continue;
            }

            if (ActionQueue_.empty()) {
                break;
            }

            auto action = std::move(ActionQueue_.front());
            ActionQueue_.pop_front();
            guard.Release();

            action();
        }
    }

    void UpdateReplicaStates()
    {
        int trackedTableCount = 0;
        for (auto& [_, table] : IdToTable_) {
            if (!table.GetOptions()->EnableReplicatedTableTracker) {
                continue;
            }
            table.UpdateReplicaStates();
            ++trackedTableCount;
        }

        YT_TLOG_DEBUG("Replicated table tracker check iteration finished")
            .With("TrackedTableCount", trackedTableCount)
            .With("TableCount", IdToTable_.size());
    }

    struct TReplicaFamily
    {
        TTableId TableId;
        ETableReplicaContentType ContentType;

        bool operator==(const TReplicaFamily& other) const
        {
            return TableId == other.TableId && ContentType == other.ContentType;
        }

        operator size_t() const
        {
            return MultiHash(TableId, ContentType);
        }
    };

    void UpdateReplicaModes()
    {
        std::vector<TChangeReplicaModeCommand> commands;

        THashMap<TReplicaFamily, TReplicasByState> replicaFamilyToReplicasByState;
        for (auto& [tableId, table] : IdToTable_) {
            if (!table.GetOptions()->EnableReplicatedTableTracker) {
                continue;
            }

            for (auto contentType : TEnumTraits<ETableReplicaContentType>::GetDomainValues()) {
                auto replicasByState = table.GroupReplicasByTargetState(contentType);
                bool hasReplicas = false;
                for (const auto& replicas : replicasByState) {
                    if (!replicas.empty()) {
                        hasReplicas = true;
                        break;
                    }
                }

                // Tables without tracked replicas of this content type must not clear the collocation's common replica clusters.
                if (!hasReplicas) {
                    continue;
                }

                EmplaceOrCrash(
                    replicaFamilyToReplicasByState,
                    TReplicaFamily{
                        .TableId = tableId,
                        .ContentType = contentType,
                    },
                    std::move(replicasByState));
            }
        }

        THashMap<ETableReplicaContentType, THashMap<TTableCollocationId, THashMap<std::string, int>>> collocationIdToClusterPriorities;
        for (const auto& [collocationId, collocation] : IdToCollocation_) {
            for (auto contentType : TEnumTraits<ETableReplicaContentType>::GetDomainValues()) {
                std::optional<THashSet<std::string>> goodReplicaClusters;
                THashMap<std::string, int> goodSyncReplicaCounts;

                for (auto tableId : collocation.TableIds) {
                    auto it = replicaFamilyToReplicasByState.find(TReplicaFamily{
                        .TableId = tableId,
                        .ContentType = contentType,
                    });

                    if (it != replicaFamilyToReplicasByState.end()) {
                        THashSet<std::string> tableGoodReplicaClusters;

                        for (auto* replica : it->second[EReplicaState::GoodSync]) {
                            tableGoodReplicaClusters.insert(replica->GetClusterName());
                            ++goodSyncReplicaCounts[replica->GetClusterName()];
                        }
                        for (auto* replica : it->second[EReplicaState::GoodAsync]) {
                            tableGoodReplicaClusters.insert(replica->GetClusterName());
                        }

                        UpdateCommonReplicaClusters(&goodReplicaClusters, tableGoodReplicaClusters);
                    }
                }

                YT_TLOG_DEBUG("Identified good clusters for collocation")
                    .With("CollocationId", collocationId)
                    .With("ContentType", contentType)
                    .With("GoodClusters", goodReplicaClusters)
                    .With("GoodSyncReplicaCounts", goodSyncReplicaCounts);

                auto it = EmplaceOrCrash(
                    collocationIdToClusterPriorities[contentType],
                    collocationId,
                    THashMap<std::string, int>());
                if (goodReplicaClusters) {
                    for (const auto& clusterName : *goodReplicaClusters) {
                        it->second[clusterName] = 1 + goodSyncReplicaCounts[clusterName];
                    }
                }
            }
        }

        auto now = TInstant::Now();

        THashSet<TReplicaFamily> replicaFamiliesWithSwitchInducesByPreferredList;

        for (auto& [replicaFamily, replicasByState] : replicaFamilyToReplicasByState) {
            auto& table = GetOrCrash(IdToTable_, replicaFamily.TableId);

            auto preferredReplicas = table.GetPreferredSyncReplicaClusters();
            table.UpdatePreferredSyncReplicaClusters(preferredReplicas);
            auto isPreferredSyncReplicaSwitchAllowed = table.IsPreferredSyncReplicaSwitchAllowed(
                replicaFamily.ContentType,
                now);

            THashMap<std::string, int> goodReplicaPriorities;
            if (table.GetCollocationId() == NullObjectId) {
                for (auto* replica : replicasByState[EReplicaState::GoodAsync]) {
                    goodReplicaPriorities[replica->GetClusterName()] = 1;
                }
                for (auto* replica : replicasByState[EReplicaState::GoodSync]) {
                    goodReplicaPriorities[replica->GetClusterName()] = 2;
                }
            } else {
                goodReplicaPriorities = GetOrCrash(
                    collocationIdToClusterPriorities[replicaFamily.ContentType],
                    table.GetCollocationId());
            }

            auto commandGenerationResult = GenerateCommandsForTable(
                &replicasByState,
                isPreferredSyncReplicaSwitchAllowed
                    ? preferredReplicas
                    : THashSet<std::string>{},
                goodReplicaPriorities);

            YT_TLOG_DEBUG_UNLESS(commandGenerationResult.Commands.empty(),
                "Generated replica mode change commands")
                .With("TableId", replicaFamily.TableId)
                .With("ContentType", replicaFamily.ContentType)
                .With("CollocationId", table.GetCollocationId())
                .With("PreferredReplicas", preferredReplicas)
                .With("IsSwitchInducedByPreferredList", commandGenerationResult.IsSwitchInducedByPreferredList)
                .With("Commands", commandGenerationResult.Commands)
                .With("IsPreferredSyncReplicaSwitchAllowed", isPreferredSyncReplicaSwitchAllowed);

            // Any switch in collocation induced by preferred list affects whole collocation.
            if (commandGenerationResult.IsSwitchInducedByPreferredList) {
                if (table.GetCollocationId() == NullObjectId) {
                    replicaFamiliesWithSwitchInducesByPreferredList.insert(replicaFamily);
                } else {
                    const auto& collocation = GetOrCrash(IdToCollocation_, table.GetCollocationId());
                    for (auto tableId : collocation.TableIds) {
                        if (IdToTable_.contains(tableId)) {
                            replicaFamiliesWithSwitchInducesByPreferredList.insert(TReplicaFamily{
                                .TableId = tableId,
                                .ContentType = replicaFamily.ContentType,
                            });
                        }
                    }
                }
            }

            std::move(
                commandGenerationResult.Commands.begin(),
                commandGenerationResult.Commands.end(),
                std::back_inserter(commands));
        }

        YT_TLOG_DEBUG("Replicated table tracker replica mode update iteration finished")
            .With("UpdateCommandCount", commands.size());

        if (commands.empty()) {
            ModeChangeError_ = TError();
            return;
        }

        std::vector<TTableReplicaId> replicaIds;
        replicaIds.reserve(commands.size());
        for (const auto& command : commands) {
            replicaIds.push_back(command.ReplicaId);
        }

        Host_->ApplyChangeReplicaModeCommands(std::move(commands)).Subscribe(BIND(
            &TNewReplicatedTableTracker::OnReplicaModeChangeCommandsApplied,
            MakeStrong(this),
            std::move(replicaIds),
            std::move(replicaFamiliesWithSwitchInducesByPreferredList))
            .Via(RttInvoker_));
    }

    void OnReplicaModeChangeCommandsApplied(
        const std::vector<TTableReplicaId>& replicaIds,
        const THashSet<TReplicaFamily>& replicaFamiliesWithSwitchInducesByPreferredList,
        const TErrorOr<TApplyChangeReplicaCommandResults>& resultsOrError)
    {
        if (resultsOrError.IsOK()) {
            YT_VERIFY(resultsOrError.Value().size() == replicaIds.size());
        }

        TError modeChangeError(resultsOrError);
        if (!resultsOrError.IsOK()) {
            YT_TLOG_ERROR("Failed to apply change replica mode commands")
                .With(resultsOrError);
        } else {
            std::vector<TError> errors;
            const auto& results = resultsOrError.Value();
            for (int index = 0; index < std::ssize(results); ++index) {
                const auto& commandResultOrError = results[index];
                if (!commandResultOrError.IsOK()) {
                    YT_TLOG_ERROR("Failed to apply change replica mode command")
                        .With("CommandIndex", index)
                        .With(commandResultOrError);
                    errors.push_back(TError(commandResultOrError)
                        .With("replica_id", replicaIds[index]));
                }
            }

            if (!errors.empty()) {
                modeChangeError = TError("Some replica mode changes failed")
                    .With(std::move(errors));
            }
        }

        ModeChangeError_ = modeChangeError.Truncate();

        if (!modeChangeError.IsOK()) {
            return;
        }

        // In case of any failure we skip these updates below for every replica family.
        // This robust way is enough because any partial errors are highly unlikely.
        auto now = TInstant::Now();
        for (const auto& replicaFamily : replicaFamiliesWithSwitchInducesByPreferredList) {
            if (auto* table = FindTable(replicaFamily.TableId)) {
                table->OnPreferredSyncReplicaSwitch(replicaFamily.ContentType, now);
            }
        }

        YT_TLOG_DEBUG("Successfully applied change replica mode commands")
            .With("CommandCount", resultsOrError.Value().size())
            .With("PreferredReplicaSwitchFamilyCount", replicaFamiliesWithSwitchInducesByPreferredList.size());
    }

    struct TCommandGenerationResult
    {
        std::vector<TChangeReplicaModeCommand> Commands;

        bool IsSwitchInducedByPreferredList;
    };

    TCommandGenerationResult GenerateCommandsForTable(
        TReplicasByState* replicasByState,
        const THashSet<std::string>& preferredReplicas,
        const THashMap<std::string, int>& goodReplicaPriorities)
    {
        auto prioritizeReplicas = [&] (
            TReplicasByState* currentReplicaByState,
            const THashSet<std::string>& currentPreferredReplicas)
        {
            auto& syncReplicas = (*currentReplicaByState)[EReplicaState::GoodSync];
            auto& asyncReplicas = (*currentReplicaByState)[EReplicaState::GoodAsync];
            auto syncReplicaCount = syncReplicas.size();

            if (syncReplicas.empty() || asyncReplicas.empty()) {
                return;
            }

            // Prefer good clusters from the preferred list, then clusters with more good sync replicas.
            // Break ties by cluster name so that all tables in a collocation make the same choice.
            auto getPriority = [&] (auto* replica) {
                int result = 0;
                bool preferred = false;

                auto it = goodReplicaPriorities.find(replica->GetClusterName());
                if (it != goodReplicaPriorities.end()) {
                    result = it->second;
                    preferred = currentPreferredReplicas.contains(replica->GetClusterName());
                }

                return std::tuple(preferred, result, replica->GetClusterName());
            };

            SortBy(syncReplicas, getPriority);
            SortBy(asyncReplicas, getPriority);

            TReplicaList newSyncReplicas;
            TReplicaList newAsyncReplicas;

            while (!syncReplicas.empty() || !asyncReplicas.empty()) {
                TReplicaList* oldReplicas;
                if (syncReplicas.empty()) {
                    oldReplicas = &asyncReplicas;
                } else if (asyncReplicas.empty()) {
                    oldReplicas = &syncReplicas;
                } else if (getPriority(syncReplicas.back()) >= getPriority(asyncReplicas.back())) {
                    oldReplicas = &syncReplicas;
                } else {
                    oldReplicas = &asyncReplicas;
                }

                TReplicaList* newReplicas = newSyncReplicas.size() < syncReplicaCount
                    ? &newSyncReplicas
                    : &newAsyncReplicas;

                newReplicas->push_back(oldReplicas->back());
                oldReplicas->pop_back();
            }

            syncReplicas = std::move(newSyncReplicas);
            asyncReplicas = std::move(newAsyncReplicas);
        };

        // Need these only in case preferred replica switch is allowed.
        THashSet<TTableReplicaId> syncReplicaIds;
        THashSet<TTableReplicaId> syncReplicaIdsWithoutPreferred;
        if (preferredReplicas.empty()) {
            prioritizeReplicas(replicasByState, {});
        } else {
            auto replicasByStateWithoutPreferred = *replicasByState;
            prioritizeReplicas(&replicasByStateWithoutPreferred, {});

            prioritizeReplicas(replicasByState, preferredReplicas);

            auto getSyncReplicaIds = [] (const TReplicasByState& currentReplicaByState) {
                THashSet<TTableReplicaId> syncReplicaIds;
                for (auto* replica : currentReplicaByState[EReplicaState::GoodSync]) {
                    syncReplicaIds.insert(replica->GetId());
                }
                return syncReplicaIds;
            };

            syncReplicaIds = getSyncReplicaIds(*replicasByState);
            syncReplicaIdsWithoutPreferred = getSyncReplicaIds(replicasByStateWithoutPreferred);
        }

        TCommandGenerationResult result;
        result.IsSwitchInducedByPreferredList = true;

        for (auto state : TEnumTraits<EReplicaState>::GetDomainValues()) {
            for (auto* replica : (*replicasByState)[state]) {
                auto currentMode = GetReplicaModeFromState(replica->GetState());
                auto targetMode = GetReplicaModeFromState(state);
                if (currentMode != targetMode) {
                    // Look for any replica with mode switched due to any reason except preferred.
                    bool inducedByPreferredList =
                        syncReplicaIds.contains(replica->GetId()) !=
                        syncReplicaIdsWithoutPreferred.contains(replica->GetId());

                    if (!inducedByPreferredList) {
                        result.IsSwitchInducedByPreferredList = false;
                    }

                    result.Commands.push_back(replica->OnModeChangeRequested(
                        targetMode,
                        inducedByPreferredList));

                    replica->GetReplicaModeSwitchCounter().Increment();
                }
            }
        }

        if (result.Commands.empty()) {
            result.IsSwitchInducedByPreferredList = false;
        }

        return result;
    }

    void UpdateReplicaLagTimes()
    {
        if (ReplicaLagTimesFuture_.IsSet()) {
            ReplicaLagTimesOrError_ = ReplicaLagTimesFuture_.GetOrCrash();
            ReplicaLagTimesFuture_ = Host_->ComputeReplicaLagTimes(GetKeys(IdToReplica_));
        }

        if (!ReplicaLagTimesOrError_.IsOK()) {
            YT_TLOG_ERROR("Failed to compute replica lag times")
                .With(ReplicaLagTimesOrError_);
            return;
        }

        int updateCount = 0;
        auto now = TInstant::Now();
        for (auto [replicaId, lagTime] : ReplicaLagTimesOrError_.Value()) {
            auto it = IdToReplica_.find(replicaId);
            if (it != IdToReplica_.end()) {
                ++updateCount;
                it->second.SetReplicaLagTime(lagTime, now);
            }
        }

        YT_TLOG_DEBUG("Successfully updated replica lag times")
            .With("RequestedReplicaCount", IdToReplica_.size())
            .With("UpdatedReplicaCount", updateCount);
    }

    TReplicatedTable* GetTable(TTableId tableId)
    {
        YT_VERIFY(IsReplicatedTableType(TypeFromId(tableId)));
        return &GetOrCrash(IdToTable_, tableId);
    }

    TReplicatedTable* FindTable(TTableId tableId)
    {
        auto it = IdToTable_.find(tableId);
        return it == IdToTable_.end()
            ? nullptr
            : &it->second;
    }

    template <typename TAction>
    void EnqueueAction(TAction action)
    {
        if (!Initialized_.load()) {
            return;
        }

        auto guard = Guard(ActionQueueLock_);

        if (Host_->LoadingFromSnapshotRequested()) {
            return;
        }

        if (std::ssize(ActionQueue_) >= MaxActionQueueSize_.load()) {
            RequestLoadingFromSnapshot(guard);
            guard.Release();
            YT_TLOG_WARNING("Action queue is reset due to overflow")
                .With("MaxActionQueueSize", MaxActionQueueSize_.load());
            return;
        }

        ActionQueue_.push_back(std::move(action));
    }

    void OnReplicatedTableCreated(TReplicatedTableData data)
    {
        EnqueueAction(BIND([=, this, this_ = MakeStrong(this), data = std::move(data)] {
            auto tableId = data.Id;

            YT_VERIFY(IsReplicatedTableType(TypeFromId(tableId)));

            auto it = IdToTable_.find(tableId);
            if (it == IdToTable_.end()) {
                YT_TLOG_DEBUG("Replicated table created")
                    .With("TableId", tableId)
                    .With("Options", ConvertToYsonString(data.Options, EYsonFormat::Text).AsStringBuf());

                auto it = EmplaceOrCrash(
                    IdToTable_,
                    tableId,
                    TReplicatedTable(this, std::move(data)));

                std::optional<TTableCollocationId> tableCollocationId;
                for (const auto& [collocationId, collocation] : IdToCollocation_) {
                    if (collocation.TableIds.contains(tableId)) {
                        YT_VERIFY(!tableCollocationId);
                        tableCollocationId = collocationId;
                    }
                }

                if (tableCollocationId) {
                    it->second.SetCollocationId(*tableCollocationId);
                }
            } else {
                YT_TLOG_DEBUG("Replicated table updated")
                    .With("TableId", tableId)
                    .With("Options", ConvertToYsonString(data.Options, EYsonFormat::Text).AsStringBuf());

                it->second.SetOptions(std::move(data.Options));
            }
        }));
    }

    void OnReplicatedTableDestroyed(TTableId tableId)
    {
        EnqueueAction(BIND([=, this, this_ = MakeStrong(this)] {
            YT_TLOG_DEBUG("Replicated table destroyed")
                .With("TableId", tableId);

            auto* table = GetTable(tableId);
            if (table->GetCollocationId() != NullObjectId) {
                auto& collocation = GetOrCrash(IdToCollocation_, table->GetCollocationId());
                EraseOrCrash(collocation.TableIds, tableId);
                table->SetCollocationId(NullObjectId);
            }

            table->MarkDestroyed();
            if (table->IsReadyForDeletion()) {
                EraseOrCrash(IdToTable_, tableId);
            }
        }));
    }

    void OnReplicaCreated(TReplicaData data)
    {
        EnqueueAction(BIND([=, this, this_ = MakeStrong(this), data = std::move(data)] {
            auto tableId = data.TableId;
            auto replicaId = data.Id;

            auto replicaType = TypeFromId(replicaId);
            YT_VERIFY(IsTableReplicaType(replicaType));

            switch (replicaType) {
                case EObjectType::TableReplica:
                    YT_VERIFY(data.ContentType == ETableReplicaContentType::Data);
                    break;
                case EObjectType::ChaosTableReplica:
                    YT_VERIFY(data.ContentType == ETableReplicaContentType::Data ||
                        data.ContentType == ETableReplicaContentType::Queue);
                    break;
                default:
                    YT_ABORT();
            }

            auto* table = GetTable(tableId);

            auto replicaTags = NLogging::TLoggingTagList()
                .With("TableId", tableId)
                .With("ReplicaId", replicaId)
                .With("Mode", data.Mode)
                .With("Enabled", data.Enabled)
                .With("ClusterName", data.ClusterName)
                .With("TablePath", data.TablePath)
                .With("ContentType", data.ContentType)
                .With("TrackingEnabled", data.TrackingEnabled);

            auto it = IdToReplica_.find(replicaId);
            if (it == IdToReplica_.end()) {
                YT_TLOG_DEBUG("Table replica created")
                    .With(replicaTags);

                EmplaceOrCrash(
                    IdToReplica_,
                    replicaId,
                    TReplica(this, table, std::move(data)));
                EmplaceOrCrash(*table->GetReplicaIds(), replicaId);
            } else {
                YT_TLOG_DEBUG("Table replica updated")
                    .With(replicaTags);

                it->second.SetMode(data.Mode, data.ModeChangeInitiatedByTracker);
                it->second.SetEnabled(data.Enabled);
                it->second.SetTrackingPolicy(data.TrackingEnabled);
                it->second.SetTablePath(std::move(data.TablePath));
            }
        }));
    }

    void OnReplicaDestroyed(TTableReplicaId replicaId)
    {
        EnqueueAction(BIND([=, this, this_ = MakeStrong(this)] {
            YT_TLOG_DEBUG("Table replica destroyed")
                .With("ReplicaId", replicaId);

            YT_VERIFY(IsTableReplicaType(TypeFromId(replicaId)));

            if (auto* replica = FindReplica(replicaId)) {
                if (auto* replicatedTable = replica->GetReplicatedTable()) {
                    YT_VERIFY(IdToTable_.contains(replicatedTable->GetId()));
                    EraseOrCrash(*replicatedTable->GetReplicaIds(), replicaId);
                    if (replicatedTable->IsReadyForDeletion()) {
                        EraseOrCrash(IdToTable_, replicatedTable->GetId());
                    }
                }
                EraseOrCrash(IdToReplica_, replicaId);
            }
        }));
    }

    void OnReplicationCollocationCreated(TTableCollocationData data)
    {
        EnqueueAction(BIND([=, this, this_ = MakeStrong(this), data = std::move(data)] () mutable {
            YT_TLOG_DEBUG("Replication collocation created")
                .With("CollocationId", data.Id)
                .With("TableIds", data.TableIds)
                .With("Options", ConvertToYsonString(data.Options, EYsonFormat::Text).AsStringBuf());

            YT_VERIFY(IsCollocationType(TypeFromId(data.Id)));

            auto [it, _] = IdToCollocation_.try_emplace(data.Id);
            for (auto tableId : it->second.TableIds) {
                if (auto* table = FindTable(tableId)) {
                    table->SetCollocationId(NullObjectId);
                }
            }

            it->second.TableIds.clear();

            for (auto tableId : data.TableIds) {
                EmplaceOrCrash(it->second.TableIds, tableId);
                if (auto* table = FindTable(tableId)) {
                    table->SetCollocationId(data.Id);
                }
            }

            YT_VERIFY(data.Options);
            it->second.Options = std::move(data.Options);
        }));
    }

    void OnReplicationCollocationDestroyed(TTableCollocationId collocationId)
    {
        EnqueueAction(BIND([=, this, this_ = MakeStrong(this)] {
            YT_TLOG_DEBUG("Replication collocation destroyed")
                .With("CollocationId", collocationId);

            YT_VERIFY(IsCollocationType(TypeFromId(collocationId)));

            const auto& collocation = GetOrCrash(IdToCollocation_, collocationId);
            for (auto tableId : collocation.TableIds) {
                if (auto* table = FindTable(tableId)) {
                    table->SetCollocationId(NullObjectId);
                }
            }

            EraseOrCrash(IdToCollocation_, collocationId);
        }));
    }

    void ApplyConfigChange(TDynamicReplicatedTableTrackerConfigPtr config)
    {
        YT_TLOG_DEBUG("Applying config change")
            .With("NewConfig", ConvertToYsonString(config, EYsonFormat::Text));

        if (UseNewReplicatedTableTracker(Config_) != UseNewReplicatedTableTracker(config)) {
            YT_TLOG_DEBUG("New replicated table tracker is turned on; will load state from snapshot");
            RequestLoadingFromSnapshot();
        }

        Config_ = std::move(config);

        ClusterLivenessChecker_.Reconfigure(Config_->ClusterStateCache);
        ClusterSafeModeChecker_.Reconfigure(Config_->ClusterStateCache);
        HydraReadOnlyChecker_.Reconfigure(Config_->ClusterStateCache);
        ClusterIncomingReplicationChecker_.Reconfigure(Config_->ClusterStateCache);
        BundleHealthChecker_.Reconfigure(Config_->BundleHealthCache);

        MaxActionQueueSize_.store(Config_->MaxActionQueueSize);
    }

    void RequestLoadingFromSnapshot(const TGuard<TSpinLock>& /*guard*/)
    {
        Host_->RequestLoadingFromSnapshot();
        ActionQueue_.clear();
    }

    void DoLoadFromSnapshot(TReplicatedTableTrackerSnapshot snapshot)
    {
        ModeChangeError_ = TError();

        IdToTable_.clear();
        IdToReplica_.clear();
        IdToCollocation_.clear();

        for (auto& tableData : snapshot.ReplicatedTables) {
            auto tableId = tableData.Id;
            EmplaceOrCrash(
                IdToTable_,
                tableId,
                TReplicatedTable(this, std::move(tableData)));
        }

        for (auto& replicaData : snapshot.Replicas) {
            auto tableId = replicaData.TableId;
            YT_VERIFY(IsReplicatedTableType(TypeFromId(tableId)));
            auto replicaId = replicaData.Id;
            YT_VERIFY(IsTableReplicaType(TypeFromId(replicaId)));

            auto* table = GetTable(tableId);
            EmplaceOrCrash(
                IdToReplica_,
                replicaId,
                TReplica(this, table, std::move(replicaData)));
            EmplaceOrCrash(*table->GetReplicaIds(), replicaId);
        }

        for (auto& collocationData : snapshot.Collocations) {
            auto collocationId = collocationData.Id;
            YT_VERIFY(IsCollocationType(TypeFromId(collocationId)));

            auto it = EmplaceOrCrash(IdToCollocation_, collocationId, TTableCollocation{});
            for (auto tableId : collocationData.TableIds) {
                EmplaceOrCrash(it->second.TableIds, tableId);
                if (auto* table = FindTable(tableId)) {
                    table->SetCollocationId(collocationId);
                }
            }
            YT_VERIFY(collocationData.Options);
            it->second.Options = std::move(collocationData.Options);
        }
    }

    bool UseNewReplicatedTableTracker(const TDynamicReplicatedTableTrackerConfigPtr& config) const
    {
        return Host_->AlwaysUseNewReplicatedTableTracker() || config->UseNewReplicatedTableTracker;
    }

    bool IsTrackingEnabled() const
    {
        return Initialized_.load() &&
            TrackingEnabled_.load() &&
            UseNewReplicatedTableTracker(Config_) &&
            Config_->EnableReplicatedTableTracker;
    }

    IYPathServicePtr GetOrchidService() const override
    {
        return OrchidService_;
    }

    static void UpdateCommonReplicaClusters(
        std::optional<THashSet<std::string>>* commonClusters,
        const THashSet<std::string>& clusters)
    {
        if (!*commonClusters) {
            *commonClusters = clusters;
            return;
        }

        auto& result = **commonClusters;
        for (auto it = result.begin(); it != result.end();) {
            auto nextIt = std::next(it);
            if (!clusters.contains(*it)) {
                result.erase(it);
            }
            it = nextIt;
        }
    }

    TTableDiagnostics CollectTableDiagnostics(const TReplicatedTable& table) const
    {
        TTableDiagnostics result{ .Table = &table };
        if (!table.GetOptions()->EnableReplicatedTableTracker) {
            return result;
        }

        // NB: Ordinary replicated tables always have a data family. Chaos tables may be queue-only.
        if (TypeFromId(table.GetId()) == EObjectType::ReplicatedTable) {
            result.ReplicaFamilies[ETableReplicaContentType::Data].emplace();
        }

        result.TrackedReplicas = table.GetTrackedReplicas(/*contentType*/ std::nullopt);
        for (auto* replica : result.TrackedReplicas) {
            auto& family = result.ReplicaFamilies[replica->GetContentType()];
            if (!family) {
                family.emplace();
            }

            family->Clusters.insert(replica->GetClusterName());
            ++family->TrackedReplicaCount;

            if (IsReplicaStateGood(replica->GetState())) {
                family->GoodClusters.insert(replica->GetClusterName());
                ++family->GoodReplicaCount;
            }
        }

        return result;
    }

    std::vector<TTableDiagnostics> CollectCollocationDiagnostics(TTableCollocationId collocationId) const
    {
        const auto& collocation = GetOrCrash(IdToCollocation_, collocationId);

        std::vector<TTableDiagnostics> tables;
        tables.reserve(collocation.TableIds.size());
        for (auto tableId : collocation.TableIds) {
            if (auto it = IdToTable_.find(tableId); it != IdToTable_.end()) {
                tables.push_back(CollectTableDiagnostics(it->second));
            }
        }

        SortBy(tables, [] (const auto& diagnostics) { return diagnostics.Table->GetId(); });

        return tables;
    }

    std::vector<TError> ConstructCollocationAlerts(
        TTableCollocationId collocationId,
        const std::vector<TTableDiagnostics>& tables) const
    {
        if (!IsTrackingEnabled() || tables.empty()) {
            return {};
        }

        auto* referenceTable = tables.front().Table;
        auto preferredClusters = referenceTable->GetPreferredSyncReplicaClusters();
        auto trackingEnabled = referenceTable->GetOptions()->EnableReplicatedTableTracker;

        std::vector<TTableId> preferredClustersMismatchTableIds;
        std::vector<TTableId> trackingEnablementMismatchTableIds;
        for (const auto& diagnostics : tables) {
            auto* table = diagnostics.Table;
            if (table->GetPreferredSyncReplicaClusters() != preferredClusters) {
                preferredClustersMismatchTableIds.push_back(table->GetId());
            }
            if (table->GetOptions()->EnableReplicatedTableTracker != trackingEnabled) {
                trackingEnablementMismatchTableIds.push_back(table->GetId());
            }
        }

        std::vector<TError> alerts;
        if (!preferredClustersMismatchTableIds.empty()) {
            alerts.push_back(TError("Collocated tables have different effective preferred sync replica clusters")
                .With("collocation_id", collocationId)
                .With("reference_table_id", referenceTable->GetId())
                .With("reference_preferred_sync_replica_clusters", preferredClusters)
                .With("mismatching_table_ids", preferredClustersMismatchTableIds));
        }
        if (!trackingEnablementMismatchTableIds.empty()) {
            alerts.push_back(TError("Collocated tables have different replicated table tracker enablement")
                .With("collocation_id", collocationId)
                .With("reference_table_id", referenceTable->GetId())
                .With("reference_tracking_enabled", trackingEnabled)
                .With("mismatching_table_ids", trackingEnablementMismatchTableIds));
        }

        for (auto contentType : TEnumTraits<ETableReplicaContentType>::GetDomainValues()) {
            THashSet<std::string> clusters;
            std::optional<THashSet<std::string>> commonGoodClusters;
            std::vector<TTableId> participatingTableIds;
            for (const auto& diagnostics : tables) {
                const auto& family = diagnostics.ReplicaFamilies[contentType];
                if (!family) {
                    continue;
                }

                clusters.insert(family->Clusters.begin(), family->Clusters.end());
                if (family->TrackedReplicaCount > 0) {
                    UpdateCommonReplicaClusters(&commonGoodClusters, family->GoodClusters);
                    participatingTableIds.push_back(diagnostics.Table->GetId());
                }
            }

            if (participatingTableIds.size() > 1 && commonGoodClusters->empty()) {
                alerts.push_back(TError("Collocated tables have no common healthy replica cluster")
                    .With("collocation_id", collocationId)
                    .With("content_type", contentType)
                    .With("table_ids", participatingTableIds));
            }

            for (const auto& cluster : clusters) {
                std::vector<TTableId> missingTableIds;
                for (const auto& diagnostics : tables) {
                    const auto& family = diagnostics.ReplicaFamilies[contentType];
                    if (family && !family->Clusters.contains(cluster)) {
                        missingTableIds.push_back(diagnostics.Table->GetId());
                    }
                }

                if (!missingTableIds.empty()) {
                    alerts.push_back(TError(
                        "Replica cluster does not cover all participating collocated tables")
                        .With("collocation_id", collocationId)
                        .With("content_type", contentType)
                        .With("cluster_name", cluster)
                        .With("missing_table_ids", missingTableIds));
                }
            }
        }

        return alerts;
    }

    std::vector<TError> ConstructTableAlerts(const TTableDiagnostics& diagnostics) const
    {
        const auto& table = *diagnostics.Table;
        if (!IsTrackingEnabled() || !table.GetOptions()->EnableReplicatedTableTracker) {
            return {};
        }

        std::vector<TError> alerts;

        if (diagnostics.TrackedReplicas.empty()) {
            alerts.push_back(TError("Replicated table tracker is enabled but the table has no tracked replicas")
                .With("table_id", table.GetId()));
        }

        auto preferredClusters = table.GetPreferredSyncReplicaClusters();
        for (auto contentType : TEnumTraits<ETableReplicaContentType>::GetDomainValues()) {
            const auto& family = diagnostics.ReplicaFamilies[contentType];
            if (!family) {
                continue;
            }

            if (family->TrackedReplicaCount > 0) {
                auto minCount = std::get<0>(table.GetOptions()->GetEffectiveMinMaxReplicaCount(
                    contentType,
                    family->TrackedReplicaCount));
                if (minCount > family->TrackedReplicaCount) {
                    alerts.push_back(TError("Too few tracked replicas to satisfy the minimum sync replica count")
                        .With("table_id", table.GetId())
                        .With("content_type", contentType)
                        .With("min_sync_replica_count", minCount)
                        .With("tracked_replica_count", family->TrackedReplicaCount));
                } else if (minCount > family->GoodReplicaCount) {
                    alerts.push_back(TError("Too few healthy replicas to satisfy the minimum sync replica count")
                        .With("table_id", table.GetId())
                        .With("content_type", contentType)
                        .With("min_sync_replica_count", minCount)
                        .With("healthy_replica_count", family->GoodReplicaCount));
                }
            }

            std::vector<std::string> clustersWithoutActiveReplicas;
            clustersWithoutActiveReplicas.reserve(preferredClusters.size());
            for (const auto& cluster : preferredClusters) {
                if (!family->Clusters.contains(cluster)) {
                    clustersWithoutActiveReplicas.push_back(cluster);
                }
            }

            if (!clustersWithoutActiveReplicas.empty()) {
                alerts.push_back(TError("Preferred sync replica clusters have no active replicas")
                    .With("table_id", table.GetId())
                    .With("content_type", contentType)
                    .With("preferred_sync_replica_clusters", preferredClusters)
                    .With("clusters_without_active_replicas", clustersWithoutActiveReplicas));
            }
        }

        return alerts;
    }

    std::vector<TError> ConstructTrackerAlerts() const
    {
        if (!IsTrackingEnabled()) {
            return {};
        }

        std::vector<TError> alerts;

        if (!ReplicaLagTimesOrError_.IsOK()) {
            alerts.push_back(TError("Failed to refresh replica lag times")
                .With(TError(ReplicaLagTimesOrError_).Truncate()));
        }
        if (!ModeChangeError_.IsOK()) {
            alerts.push_back(TError("Failed to apply replica mode changes")
                .With(ModeChangeError_));
        }

        return alerts;
    }

    void BuildTableOrchid(TTableId tableId, IYsonConsumer* consumer) const
    {
        const auto& table = GetOrCrash(IdToTable_, tableId);

        auto collocationId = table.GetCollocationId();
        auto tables = collocationId == NullObjectId
            ? std::vector<TTableDiagnostics>{CollectTableDiagnostics(table)}
            : CollectCollocationDiagnostics(collocationId);

        auto it = std::find_if(tables.begin(), tables.end(), [&] (const auto& diagnostics) {
            return diagnostics.Table->GetId() == tableId;
        });
        YT_VERIFY(it != tables.end());
        const auto& diagnostics = *it;

        auto alerts = ConstructTableAlerts(diagnostics);
        if (collocationId != NullObjectId) {
            auto collocationAlerts = ConstructCollocationAlerts(collocationId, tables);
            alerts.insert(alerts.end(), collocationAlerts.begin(), collocationAlerts.end());
        }

        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("options").Value(table.GetOptions())
                .Item("collocation_id").Value(collocationId)
                .Item("tracked_replicas").DoMap([&] (TFluentMap fluent) {
                    for (auto* replica : diagnostics.TrackedReplicas) {
                        auto replicaAlerts = replica->GetReplicaAlerts();
                        fluent.Item(ToString(replica->GetId())).Do([&] (TFluentAny fluent) {
                            replica->BuildOrchid(fluent.GetConsumer(), replicaAlerts);
                        });

                        alerts.insert(alerts.end(), replicaAlerts.begin(), replicaAlerts.end());
                    }
                })
                .Item("effective_preferred_sync_replica_clusters").Value(table.GetPreferredSyncReplicaClusters())
                .Item("preferred_sync_replica_switch").DoMap([&] (TFluentMap fluent) {
                    auto now = TInstant::Now();
                    for (auto contentType : TEnumTraits<ETableReplicaContentType>::GetDomainValues()) {
                        const auto& family = diagnostics.ReplicaFamilies[contentType];
                        if (!family || family->TrackedReplicaCount == 0) {
                            continue;
                        }

                        fluent.Item(FormatEnum(contentType)).BeginMap()
                            .Item("cooldown_active").Value(
                                !table.IsPreferredSyncReplicaSwitchAllowed(contentType, now))
                            .Item("allowed_at").Value(
                                table.GetPreferredSyncReplicaSwitchAllowedAt(contentType))
                        .EndMap();
                    }
                })
                .Item("alerts").Value(alerts)
            .EndMap();
    }

    void BuildCollocationOrchid(TTableCollocationId collocationId, IYsonConsumer* consumer) const
    {
        const auto& collocation = GetOrCrash(IdToCollocation_, collocationId);
        auto tables = CollectCollocationDiagnostics(collocationId);

        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("table_ids").Value(collocation.TableIds)
                .Item("options").Value(collocation.Options)
                .Item("alerts").Value(ConstructCollocationAlerts(collocationId, tables))
            .EndMap();
    }

    ICompositeMapServicePtr CreateOrchidService()
    {
        return CreateCompositeMapService()
            ->SetOpaque(true)
            ->AddChild("tracker", IYPathService::FromMethod(&TNewReplicatedTableTracker::BuildTrackerOrchid,
                MakeWeak(this))
                ->Via(RttInvoker_))
            ->AddChild("tables", New<TTrackedObjectOrchidService<TTrackedTableOrchidTraits>>(
                MakeWeak(this))
                ->Via(RttInvoker_))
            ->AddChild("collocations", New<TTrackedObjectOrchidService<TTrackedCollocationOrchidTraits>>(
                MakeWeak(this))
                ->Via(RttInvoker_));
    }

    void BuildTrackerOrchid(IYsonConsumer* consumer) const
    {
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("leading").Value(TrackingEnabled_.load())
                .Item("iteration_count").Value(IterationCount_)
                .Item("tracking_enabled").Value(IsTrackingEnabled())
                .Item("alerts").Value(ConstructTrackerAlerts())
            .EndMap();
    }
};

////////////////////////////////////////////////////////////////////////////////

IReplicatedTableTrackerPtr CreateReplicatedTableTracker(
    IReplicatedTableTrackerHostPtr host,
    TDynamicReplicatedTableTrackerConfigPtr config,
    TProfiler profiler)
{
    return New<TNewReplicatedTableTracker>(
        std::move(host),
        std::move(config),
        std::move(profiler));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletServer
