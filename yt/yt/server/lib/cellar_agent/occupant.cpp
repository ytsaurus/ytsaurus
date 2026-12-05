#include "occupant.h"

#include "bootstrap_proxy.h"
#include "helpers.h"
#include "occupier.h"
#include "private.h"

#include <yt/yt/server/lib/election/alien_cell_peer_channel_factory.h>
#include <yt/yt/server/lib/election/election_manager.h>
#include <yt/yt/server/lib/election/election_manager_thunk.h>
#include <yt/yt/server/lib/election/distributed_election_manager.h>

#include <yt/yt/server/lib/hive/avenue_directory.h>
#include <yt/yt/server/lib/hive/hive_manager.h>

#include <yt/yt/server/lib/hydra/composite_automaton.h>
#include <yt/yt/server/lib/hydra/changelog_store_factory_thunk.h>
#include <yt/yt/server/lib/hydra/changelog.h>
#include <yt/yt/server/lib/hydra/config.h>
#include <yt/yt/server/lib/hydra/hydra_manager.h>
#include <yt/yt/server/lib/hydra/hydra_service.h>
#include <yt/yt/server/lib/hydra/local_snapshot_store.h>
#include <yt/yt/server/lib/hydra/remote_changelog_store.h>
#include <yt/yt/server/lib/hydra/remote_snapshot_store.h>
#include <yt/yt/server/lib/hydra/snapshot_store_thunk.h>
#include <yt/yt/server/lib/hydra/snapshot.h>
#include <yt/yt/server/lib/hydra/distributed_hydra_manager.h>
#include <yt/yt/server/lib/hydra/dry_run_hydra_manager.h>
#include <yt/yt/server/lib/hydra/serialize.h>
#include <yt/yt/server/lib/hydra/mutation_context.h>

#include <yt/yt/server/lib/lease_server/lease_manager.h>

#include <yt/yt/server/lib/transaction_supervisor/transaction_supervisor.h>
#include <yt/yt/server/lib/transaction_supervisor/transaction_participant_provider.h>

#include <yt/yt/server/lib/misc/profiling_helpers.h>
#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/ytlib/election/cell_manager.h>

#include <yt/yt/ytlib/hive/cell_directory.h>
#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>

#include <yt/yt/ytlib/tablet_client/config.h>

#include <yt/yt/ytlib/transaction_client/remote_cluster_timestamp_provider.h>

#include <yt/yt/client/api/connection.h>
#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/core/concurrency/fair_share_action_queue.h>
#include <yt/yt/core/concurrency/scheduler.h>
#include <yt/yt/core/concurrency/thread_affinity.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/misc/duration_moving_average.h>
#include <yt/yt/core/misc/expiration_verifier.h>

#include <yt/yt/core/bus/tcp/dispatcher.h>

#include <yt/yt/core/rpc/response_keeper.h>
#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/helpers.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

namespace NYT::NCellarAgent {

using namespace NApi;
using namespace NCellarNodeTrackerClient::NProto;
using namespace NConcurrency;
using namespace NElection;
using namespace NHiveClient;
using namespace NHiveServer;
using namespace NHydra;
using namespace NLeaseServer;
using namespace NObjectClient;
using namespace NRpc;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NTransactionSupervisor;
using namespace NYTree;
using namespace NYson;
using namespace NServer;

using NHydra::EPeerState;

////////////////////////////////////////////////////////////////////////////////

static const auto& Profiler = CellarAgentProfiler;

////////////////////////////////////////////////////////////////////////////////

static constexpr auto DefaultWrittenBytesMovingAverageWindow = TDuration::Minutes(1);

////////////////////////////////////////////////////////////////////////////////

class TJournalWritesObserver
    : public IJournalWritesObserver
{
public:
    TJournalWritesObserver(IThroughputThrottlerPtr changelogOutThrottler, NProfiling::TProfiler profiler)
        : ChangelogOutThrottler_(std::move(changelogOutThrottler))
        , Profiler(profiler.WithPrefix("/changelog_medium_usage"))
        , PayloadWrittenBytesCounter_(profiler.Counter("/payload_written_bytes_counter"))
        , PayloadWrittenBytesMovingAverage_(profiler.Gauge("/payload_written_bytes_moving_average"))
        , MediaWrittenBytesCounter_(profiler.Counter("/media_written_bytes_counter"))
        , MediaWrittenBytesMovingAverage_(profiler.Gauge("/media_written_bytes_moving_average"))
        , EstimatedInBytesCounter_(profiler.Counter("/estimated_in_bytes_counter"))
        , EstimatedOutBytesCounter_(profiler.Counter("/estimated_out_bytes_counter"))
    { }

    void RegisterPayloadWrite(i64 payload) override
    {
        double averagePayloadBytes;

        {
            auto guard = Guard(WrittenBytesLock_);

            PayloadWrittenBytes_.UpdateAt(GetInstant(), payload);
            averagePayloadBytes = PayloadWrittenBytes_.GetAverage();
            TotalPayloadWrittenBytes_ += payload;
        }

        PayloadWrittenBytesCounter_.Increment(payload);
        PayloadWrittenBytesMovingAverage_.Update(averagePayloadBytes);
    }

    void RegisterJournalWrite(i64 journalWrittenBytes, i64 mediaWrittenBytes) override
    {
        double averageMediaBytes;

        {
            auto guard = Guard(WrittenBytesLock_);

            MediaWrittenBytes_.UpdateAt(GetInstant(), mediaWrittenBytes);
            averageMediaBytes = MediaWrittenBytes_.GetAverage();
            TotalMediaWrittenBytes_ += mediaWrittenBytes;
        }

        MediaWrittenBytesCounter_.Increment(mediaWrittenBytes);
        MediaWrittenBytesMovingAverage_.Update(averageMediaBytes);

        if (ChangelogOutThrottler_ && EnableChangelogNetworkUsageAccounting_.load(std::memory_order::relaxed)) {
            ChangelogOutThrottler_->Acquire(journalWrittenBytes);
        }
    }

    i64 EstimateMediaBytes(i64 payloadBytes) const
    {
        static constexpr auto AccumulatedStatisticsThreshold = 1_MBs;
        static constexpr auto MovingAverageStatisticsThreshold = 10_KBs;

        double averagePayloadBytes, averageMediaBytes;
        double totalPayloadBytes, totalMediaBytes;

        {
            auto guard = Guard(WrittenBytesLock_);

            averagePayloadBytes = PayloadWrittenBytes_.GetAverage();
            averageMediaBytes = MediaWrittenBytes_.GetAverage();

            totalPayloadBytes = TotalPayloadWrittenBytes_;
            totalMediaBytes = TotalMediaWrittenBytes_;
        }

        PayloadWrittenBytesMovingAverage_.Update(averagePayloadBytes);
        MediaWrittenBytesMovingAverage_.Update(averageMediaBytes);

        if (totalPayloadBytes < AccumulatedStatisticsThreshold || totalMediaBytes < AccumulatedStatisticsThreshold) {
            return payloadBytes;
        }

        // Using total statistics if moving averages are too small. Also prevents division by zero
        if (averagePayloadBytes < MovingAverageStatisticsThreshold || averageMediaBytes < MovingAverageStatisticsThreshold) {
            averagePayloadBytes = totalPayloadBytes;
            averageMediaBytes = totalMediaBytes;
        }

        auto results = static_cast<i64>(averageMediaBytes * payloadBytes / averagePayloadBytes);

        EstimatedInBytesCounter_.Increment(payloadBytes);
        EstimatedOutBytesCounter_.Increment(results);

        return results;
    }

    void Reconfigure(const NHydra::TDynamicDistributedHydraManagerConfigPtr& dynamicConfig)
    {
        EnableChangelogNetworkUsageAccounting_.store(
            dynamicConfig->EnableChangelogNetworkUsageAccounting.value_or(false),
            std::memory_order::relaxed);

        auto guard = Guard(WrittenBytesLock_);
        auto newWindow = dynamicConfig->ChangelogThrottlingStatisticsMovingAverageWindow;
        if (WrittenBytesMovingAverageWindow_ != newWindow) {
            WrittenBytesMovingAverageWindow_ = newWindow;

            auto window = WrittenBytesMovingAverageWindow_.value_or(DefaultWrittenBytesMovingAverageWindow);
            PayloadWrittenBytes_.SetWindow(window);
            MediaWrittenBytes_.SetWindow(window);
        }
    }

private:
    const IThroughputThrottlerPtr ChangelogOutThrottler_;
    NProfiling::TProfiler Profiler;
    NProfiling::TCounter PayloadWrittenBytesCounter_;
    NProfiling::TGauge PayloadWrittenBytesMovingAverage_;
    NProfiling::TCounter MediaWrittenBytesCounter_;
    NProfiling::TGauge MediaWrittenBytesMovingAverage_;

    NProfiling::TCounter EstimatedInBytesCounter_;
    NProfiling::TCounter EstimatedOutBytesCounter_;

    i64 TotalPayloadWrittenBytes_ = 0;
    i64 TotalMediaWrittenBytes_ = 0;

    YT_DECLARE_SPIN_LOCK(TSpinLock, WrittenBytesLock_);
    std::optional<TDuration> WrittenBytesMovingAverageWindow_;
    mutable TAverageDurationMovingAverage PayloadWrittenBytes_{DefaultWrittenBytesMovingAverageWindow};
    mutable TAverageDurationMovingAverage MediaWrittenBytes_{DefaultWrittenBytesMovingAverageWindow};

    std::atomic<bool> EnableChangelogNetworkUsageAccounting_ = false;
};

DEFINE_REFCOUNTED_TYPE(TJournalWritesObserver);

////////////////////////////////////////////////////////////////////////////////

class TCellarOccupant
    : public ICellarOccupant
{
public:
    TCellarOccupant(
        TCellarOccupantConfigPtr config,
        ICellarBootstrapProxyPtr bootstrap,
        int index,
        const TCreateCellSlotInfo& createInfo,
        ICellarOccupierPtr occupier)
        : Config_(config)
        , Bootstrap_(bootstrap)
        , Occupier_(std::move(occupier))
        , Index_(index)
        , PeerId_(createInfo.peer_id())
        , CellDescriptor_(FromProto<TCellId>(createInfo.cell_id()))
        , CellId_(CellDescriptor_.CellId)
        , CellBundleName_(createInfo.cell_bundle())
        , Options_(ConvertTo<TTabletCellOptionsPtr>(TYsonString(createInfo.options())))
        , Logger(MakeLogger())
        , JournalWritesObserver_(New<TJournalWritesObserver>(
            bootstrap->GetChangelogOutThrottler(),
            Occupier_.Acquire()->GetProfiler()))
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(GetOccupier()->GetOccupierAutomatonInvoker(), AutomatonThread);
    }

    ICellarOccupierPtr GetOccupier() const override
    {
        return Occupier_.Acquire();
    }

    int GetIndex() const override
    {
        return Index_;
    }

    TCellId GetCellId() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return CellId_;
    }

    EPeerState GetControlState() const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (Finalizing_) {
            YT_TLOG_DEBUG("Peer is finalized")
                .With("CellId", GetCellId())
                .With("State", EPeerState::Stopped);
            return EPeerState::Stopped;
        }

        if (auto hydraManager = GetHydraManager()) {
            return hydraManager->GetControlState();
        }

        if (Initialized_) {
            YT_TLOG_DEBUG("Peer is not initialized yet")
                .With("CellId", GetCellId())
                .With("State", EPeerState::Stopped);
            return EPeerState::Stopped;
        }

        return EPeerState::None;
    }

    EPeerState GetAutomatonState() const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto hydraManager = GetHydraManager();
        return hydraManager ? hydraManager->GetAutomatonState() : EPeerState::None;
    }

    int GetPeerId() const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return PeerId_;
    }

    const TCellDescriptor& GetCellDescriptor() const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return CellDescriptor_;
    }

    int GetConfigVersion() const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return ConfigVersion_;
    }

    const IDistributedHydraManagerPtr GetHydraManager() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return HydraManager_.Acquire();
    }

    const IResponseKeeperPtr& GetResponseKeeper() const override
    {
        return ResponseKeeper_;
    }

    const TCompositeAutomatonPtr& GetAutomaton() const override
    {
        return Automaton_;
    }

    const IHiveManagerPtr& GetHiveManager() const override
    {
        return HiveManager_;
    }

    const TSimpleAvenueDirectoryPtr& GetAvenueDirectory() const override
    {
        return AvenueDirectory_;
    }

    const ITimestampProviderPtr& GetTimestampProvider() const override
    {
        return TimestampProvider_;
    }

    const ITransactionSupervisorPtr& GetTransactionSupervisor() const override
    {
        return TransactionSupervisor_;
    }

    const ILeaseManagerPtr& GetLeaseManager() const override
    {
        return LeaseManager_;
    }

    TMailboxHandle GetMasterMailbox() const override
    {
        // Create master mailbox lazily.
        auto masterCellId = Bootstrap_->GetCellId();
        return HiveManager_->GetOrCreateCellMailbox(masterCellId);
    }

    TObjectId GenerateId(EObjectType type) const override
    {
        auto* mutationContext = GetCurrentMutationContext();

        TVersion version = mutationContext->GetVersion();

        // COMPAT(h0pless): HydraLogicalRecordId.
        constexpr int ChaosReignHydraLogicalRecordId = 300301;
        constexpr int TabletReignHydraLogicalRecordId = 101401;
        auto mutationReign = mutationContext->Request().Reign;
        if (IsChaosReign(mutationReign) && mutationReign < ChaosReignHydraLogicalRecordId) {
            version = mutationContext->GetPhysicalVersion();
        } else if (IsTabletReign(mutationReign) && mutationReign < TabletReignHydraLogicalRecordId) {
            version = mutationContext->GetPhysicalVersion();
        }

        auto random = mutationContext->RandomGenerator()->Generate<ui64>();
        auto cellId = GetCellId();
        return TObjectId(
            random ^ cellId.Parts32[0],
            (cellId.Parts32[1] & 0xffff0000) + static_cast<int>(type),
            version.RecordId,
            version.SegmentId);
    }

    void Initialize() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);
        YT_VERIFY(!Initialized_);

        Initialized_ = true;

        YT_TLOG_INFO("Cellar occupant initialized");
    }

    bool CanConfigure() const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return Initialized_ && !Finalizing_;
    }

    TSnapshotOutThrottlerProvider GetSnapshotOutThrottlerProvider() const
    {
        return [this, weakThis = MakeWeak(this)] () -> IThroughputThrottlerPtr {
            if (auto strongThis = weakThis.Lock(); strongThis && EnableSnapshotNetworkThrottling_) {
                return Bootstrap_->GetSnapshotOutThrottler();
            }

            return NConcurrency::GetUnlimitedThrottler();
        };
    }

    void ConfigureSnapshotStore(NNative::IConnectionPtr connection)
    {
        auto snapshotClient = connection->CreateNativeClient(NNative::TClientOptions::FromUser(NSecurityClient::TabletCellSnapshotterUserName));
        auto snapshotStore = Config_->Snapshots;
        switch (snapshotStore->StoreType) {
            case ESnapshotStoreType::Remote : {
                auto remoteSnapshotStore = ConvertTo<TRemoteSnapshotStoreConfigPtr>(snapshotStore);
                auto snapshotStore = CreateRemoteSnapshotStore(
                    remoteSnapshotStore,
                    Options_,
                    GetStoresPath() + "/snapshots",
                    snapshotClient,
                    PrerequisiteTransaction_ ? PrerequisiteTransaction_->GetId() : NullTransactionId,
                    GetSnapshotOutThrottlerProvider());
                SnapshotStoreThunk_->SetUnderlying(snapshotStore);
                break;
            }

            case ESnapshotStoreType::Local : {
                SnapshotLocalIOQueue_ = New<TActionQueue>("SnapshotIO");
                auto localSnapshotStore = ConvertTo<TLocalSnapshotStoreConfigPtr>(snapshotStore);
                auto snapshotStoreFuture = CreateLocalSnapshotStore(
                    localSnapshotStore,
                    SnapshotLocalIOQueue_->GetInvoker());
                auto snapshotStore = WaitFor(snapshotStoreFuture)
                    .ValueOrThrow();

                SnapshotStoreThunk_->SetUnderlying(snapshotStore);
                break;
            }

            default:
                YT_ABORT();
        }
    }

    void Configure(const TConfigureCellSlotInfo& configureInfo) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);
        YT_VERIFY(CanConfigure());

        auto occupier = GetOccupier();
        auto client = Bootstrap_->GetClient();

        CellDescriptor_ = FromProto<TCellDescriptor>(configureInfo.cell_descriptor());
        YT_VERIFY(CellId_ == CellDescriptor_.CellId);

        // COMPAT(savrus)
        ConfigVersion_ = configureInfo.has_config_version()
            ? configureInfo.config_version()
            : CellDescriptor_.ConfigVersion;

        if (configureInfo.has_peer_id()) {
            int peerId = configureInfo.peer_id();
            if (PeerId_ != peerId) {
                YT_TLOG_DEBUG("Peer id updated")
                    .With("OldPeerId", PeerId_)
                    .With("NewPeerId", peerId);

                PeerId_ = peerId;

                // Logger has peer_id tag so should be updated.
                Logger = MakeLogger();
            }
        }

        if (configureInfo.has_options()) {
            YT_TLOG_DEBUG("Dynamic cell options updated")
                .With("Options", ConvertToYsonString(TYsonString(configureInfo.options()), EYsonFormat::Text).AsStringBuf());
            Options_ = ConvertTo<TTabletCellOptionsPtr>(TYsonString(configureInfo.options()));
        }

        TDistributedHydraManagerDynamicOptions hydraManagerDynamicOptions{
            .AbandonLeaderLeaseDuringRecovery = configureInfo.abandon_leader_lease_during_recovery(),
        };

        auto newPrerequisiteTransactionId = FromProto<TTransactionId>(configureInfo.prerequisite_transaction_id());
        if (newPrerequisiteTransactionId != PrerequisiteTransactionId_) {
            YT_TLOG_INFO("Prerequisite transaction updated")
                .With("OldTransactionId", PrerequisiteTransactionId_)
                .With("NewTransactionId", newPrerequisiteTransactionId);
            PrerequisiteTransactionId_ = newPrerequisiteTransactionId;
            if (ElectionManager_) {
                YT_UNUSED_FUTURE(ElectionManager_->Abandon(TError("Cell slot reconfigured")));
            }
        }

        PrerequisiteTransaction_.Reset();
        // NB: Prerequisite transaction is only attached by leaders.
        if (PrerequisiteTransactionId_ && CellDescriptor_.Peers[PeerId_].GetVoting()) {
            TTransactionAttachOptions attachOptions;
            attachOptions.Ping = false;
            PrerequisiteTransaction_ = client->AttachTransaction(PrerequisiteTransactionId_, attachOptions);
            YT_TLOG_INFO("Prerequisite transaction attached")
                .With("TransactionId", PrerequisiteTransactionId_);
        }

        // COMPAT(akozhikhov)
        auto connection = Bootstrap_->GetClient()->GetNativeConnection();

        ConfigureSnapshotStore(connection);

        auto changelogClient = connection->CreateNativeClient(NNative::TClientOptions::FromUser(NSecurityClient::TabletCellChangeloggerUserName));

        auto changelogProfiler = occupier->GetProfiler()
            .WithPrefix("/remote_changelog")
            // TODO(babenko): replace with optional
            .WithRequiredTag("tablet_cell_bundle", !CellBundleName_.empty() ? CellBundleName_ : "<unknown-cell-bundle>")
            .WithTag("medium", Options_->ChangelogPrimaryMedium)
            .WithTag("cell_id", ToString(CellDescriptor_.CellId), -1);
        TJournalWriterPerformanceCounters performanceCounters{changelogProfiler};
        performanceCounters.JournalWritesObserver = JournalWritesObserver_;

        ChangelogStoreFactory_ = CreateRemoteChangelogStoreFactory(
            Config_->Changelogs,
            Options_,
            GetStoresPath() + "/changelogs",
            changelogClient,
            Bootstrap_->GetResourceLimitsManager(),
            PrerequisiteTransaction_ ? PrerequisiteTransaction_->GetId() : NullTransactionId,
            std::move(performanceCounters));
        ChangelogStoreFactoryThunk_->SetUnderlying(ChangelogStoreFactory_);

        bool independent = Options_->IndependentPeers;
        if (independent) {
            connection->GetCellDirectory()->ReconfigureCell(CellDescriptor_);
        }

        const auto& channelFactory = connection->GetChannelFactory();
        auto alienChannelFactory = CreateAlienCellPeerChannelFactory(
            connection->GetCellDirectory(),
            connection->GetClusterDirectory());

        auto cellConfig = CellDescriptor_.ToConfig(Bootstrap_->GetLocalNetworks());
        CellManager_ = New<TCellManager>(
            cellConfig,
            channelFactory,
            alienChannelFactory,
            PeerId_);

        if (auto slotHydraManager = GetHydraManager()) {
            slotHydraManager->SetDynamicOptions(hydraManagerDynamicOptions);
            ElectionManager_->ReconfigureCell(CellManager_);

            YT_TLOG_INFO("Cellar occupant reconfigured")
                .With("ConfigVersion", CellDescriptor_.ConfigVersion);
        } else {
            Automaton_ = occupier->CreateAutomaton();

            ResponseKeeper_ = CreateResponseKeeper(
                Config_->ResponseKeeper,
                occupier->GetOccupierAutomatonInvoker(),
                Logger,
                Profiler());

            auto rpcServer = Bootstrap_->GetRpcServer();

            TDistributedHydraManagerOptions hydraManagerOptions{
                .UseFork = false,
                .EnableObserverPersistence = independent,
                .ResponseKeeper = ResponseKeeper_,
                .EnableLocalHostSanitizing = false,
                .ReportReignChange = true,
            };

            IDistributedHydraManagerPtr hydraManager;
            if (Config_->EnableDryRun) {
                hydraManagerOptions.UseFork = false;

                auto dryRunHydraManager = NHydra::CreateDryRunHydraManager(
                    Config_->HydraManager,
                    Bootstrap_->GetControlInvoker(),
                    occupier->GetMutationAutomatonInvoker(),
                    Automaton_,
                    SnapshotStoreThunk_,
                    hydraManagerOptions,
                    CellManager_);
                hydraManager = StaticPointerCast<IDistributedHydraManager>(dryRunHydraManager);
            } else {
                hydraManager = NHydra::CreateDistributedHydraManager(
                    Config_->HydraManager,
                    Bootstrap_->GetControlInvoker(),
                    occupier->GetMutationAutomatonInvoker(),
                    Automaton_,
                    rpcServer,
                    ElectionManagerThunk_,
                    GetCellId(),
                    CellManager_->GetTotalPeerCount(),
                    ChangelogStoreFactoryThunk_,
                    SnapshotStoreThunk_,
                    Bootstrap_->GetNativeAuthenticator(),
                    hydraManagerOptions,
                    hydraManagerDynamicOptions);
            }
            HydraManager_.Store(hydraManager);

            if (!independent) {
                hydraManager->SubscribeLeaderLeaseCheck(
                    BIND(&TCellarOccupant::OnLeaderLeaseCheckThunk, MakeWeak(this))
                        .AsyncVia(Bootstrap_->GetControlInvoker()));
            }

            auto onRecoveryComplete = BIND_NO_PROPAGATE(&TCellarOccupant::OnRecoveryComplete, MakeWeak(this));
            hydraManager->SubscribeControlFollowerRecoveryComplete(onRecoveryComplete);
            hydraManager->SubscribeControlLeaderRecoveryComplete(onRecoveryComplete);

            hydraManager->SubscribePrerequisiteTransactionAborted(
                BIND_NO_PROPAGATE(&TCellarOccupant::OnPrerequisiteTransactionAborted, MakeWeak(this)));

            ElectionManager_ = CreateDistributedElectionManager(
                Config_->ElectionManager,
                CellManager_,
                Bootstrap_->GetControlInvoker(),
                hydraManager->GetElectionCallbacks(),
                rpcServer,
                Bootstrap_->GetNativeAuthenticator());
            ElectionManager_->Initialize();

            ElectionManagerThunk_->SetUnderlying(ElectionManager_);

            AvenueDirectory_ = New<TSimpleAvenueDirectory>();

            HiveManager_ = CreateHiveManager(
                Config_->HiveManager,
                connection->GetCellDirectory(),
                connection->GetMasterCellDirectory(),
                AvenueDirectory_,
                GetCellId(),
                occupier->GetOccupierAutomatonInvoker(),
                hydraManager,
                Automaton_,
                CreateHydraManagerUpstreamSynchronizer(hydraManager),
                Bootstrap_->GetNativeAuthenticator());

            LeaseManager_ = CreateLeaseManager(
                Config_->LeaseManager,
                hydraManager,
                Automaton_,
                HiveManager_,
                occupier->GetOccupierAutomatonInvoker(),
                GetCellId(),
                CreateHydraManagerUpstreamSynchronizer(hydraManager),
                Bootstrap_->GetNativeAuthenticator());

            auto clockClusterTag = Options_->ClockClusterTag != InvalidCellTag
                ? Options_->ClockClusterTag
                : connection->GetClusterTag();
            ConfigureTimestampProvider(clockClusterTag);

            occupier->Configure(hydraManager);

            connection->GetClusterDirectorySynchronizer()->Start();

            TransactionSupervisor_ = CreateTransactionSupervisor(
                Config_->TransactionSupervisor,
                occupier->GetOccupierAutomatonInvoker(),
                hydraManager,
                Automaton_,
                ResponseKeeper_,
                occupier->GetOccupierTransactionManager(),
                GetCellId(),
                clockClusterTag,
                GetTimestampProvider(),
                {
                    CreateTransactionParticipantProvider(connection),
                    CreateTransactionParticipantProvider(connection->GetClusterDirectory())
                },
                Bootstrap_->GetNativeAuthenticator());

            occupier->Initialize();

            hydraManager->Initialize();

            for (const auto& service : TransactionSupervisor_->GetRpcServices()) {
                rpcServer->RegisterService(service);
            }
            rpcServer->RegisterService(HiveManager_->GetRpcService());
            rpcServer->RegisterService(LeaseManager_->GetRpcService());

            occupier->RegisterRpcServices();

            OrchidService_ = occupier->PopulateOrchidService(CreateOrchidService())
                ->Via(Bootstrap_->GetControlInvoker());

            YT_TLOG_INFO("Cellar occupant configured")
                .With("ConfigVersion", CellDescriptor_.ConfigVersion);
        }
    }

    TDynamicTabletCellOptionsPtr GetDynamicOptions() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DynamicOptions_.Acquire();
    }

    int GetDynamicConfigVersion() const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return DynamicConfigVersion_;
    }

    void UpdateDynamicConfig(const TUpdateCellSlotInfo& updateInfo) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto updateVersion = updateInfo.dynamic_config_version();

        if (DynamicConfigVersion_ >= updateVersion) {
            YT_TLOG_DEBUG("Received outdated dynamic config update")
                .With("DynamicConfigVersion", DynamicConfigVersion_)
                .With("UpdateVersion", updateVersion);
            return;
        }

        try {
            TDynamicTabletCellOptionsPtr dynamicOptions;

            if (updateInfo.has_dynamic_options()) {
                dynamicOptions = New<TDynamicTabletCellOptions>();
                dynamicOptions->SetUnrecognizedStrategy(EUnrecognizedStrategy::KeepRecursive);
                dynamicOptions->Load(ConvertTo<INodePtr>(TYsonString(updateInfo.dynamic_options())));

                auto unrecognizedOptions = dynamicOptions->GetRecursiveUnrecognized();
                if (unrecognizedOptions->GetChildCount() > 0) {
                    UnrecognizedOptionsAlert_ = TError("Found unrecognized parameters in dynamic tablet cell options")
                        .With("unrecognized_options", unrecognizedOptions);
                } else {
                    UnrecognizedOptionsAlert_ = {};
                }
            }

            DynamicConfigVersion_ = updateInfo.dynamic_config_version();
            DynamicOptions_.Store(std::move(dynamicOptions));

            YT_TLOG_DEBUG("Updated dynamic config")
                .With("DynamicConfigVersion", DynamicConfigVersion_);
        } catch (const std::exception& ex) {
            // TODO(savrus): Write this to cell errors once we have them.
            YT_TLOG_ERROR("Error while updating dynamic config")
                .With(ex);
        }
    }

    void Reconfigure(TCellarDynamicConfigPtr dynamicConfig) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        JournalWritesObserver_->Reconfigure(dynamicConfig->HydraManager);
        EnableSnapshotNetworkThrottling_.store(dynamicConfig->HydraManager->EnableSnapshotNetworkThrottling.value_or(false));

        if (CanConfigure()) {
            if (const auto& hydraManager = HydraManager_.Acquire()) {
                hydraManager->Reconfigure(dynamicConfig->HydraManager);
            }
            if (ChangelogStoreFactory_) {
                try {
                    ChangelogStoreFactory_->Reconfigure(dynamicConfig->Changelogs);
                } catch (const std::exception& ex) {
                    YT_TLOG_ERROR("Error while reconfiguring changelog store factory")
                        .With(ex);
                }
            }
            if (LeaseManager_) {
                LeaseManager_->Reconfigure(dynamicConfig->LeaseManager);
            }
        }
    }

    TFuture<void> Finalize() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (Finalizing_) {
            return FinalizeResult_;
        }

        YT_TLOG_INFO("Finalizing cellar occupant");

        Finalizing_ = true;

        GetOccupier()->Stop();

        FinalizeResult_ = BIND(&TCellarOccupant::DoFinalize, MakeStrong(this))
            .AsyncVia(Bootstrap_->GetControlInvoker())
            .Run();

        return FinalizeResult_;
    }

    const IYPathServicePtr& GetOrchidService() const override
    {
        return OrchidService_;
    }

    const std::string& GetCellBundleName() const override
    {
        return CellBundleName_;
    }

    const TTabletCellOptionsPtr& GetOptions() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Options_;
    }

    void PopulateAlerts(std::vector<TError>* alerts) const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (!UnrecognizedOptionsAlert_.IsOK()) {
            alerts->push_back(UnrecognizedOptionsAlert_);
        }
    }

    const IInvokerPtr& GetSnapshotLocalIOInvoker() const override
    {
        return SnapshotLocalIOQueue_->GetInvoker();
    }

    i64 EstimateChangelogMediumBytes(i64 payload) const override
    {
        return JournalWritesObserver_->EstimateMediaBytes(payload);
    }

    void AccountChangelogPayloadBytes(i64 payloadBytes) override
    {
        JournalWritesObserver_->RegisterPayloadWrite(payloadBytes);
    }

private:
    const TCellarOccupantConfigPtr Config_;
    const ICellarBootstrapProxyPtr Bootstrap_;
    TAtomicIntrusivePtr<ICellarOccupier> Occupier_;
    const int Index_;

    const TElectionManagerThunkPtr ElectionManagerThunk_ = New<TElectionManagerThunk>();
    const TSnapshotStoreThunkPtr SnapshotStoreThunk_ = New<TSnapshotStoreThunk>();
    const TChangelogStoreFactoryThunkPtr ChangelogStoreFactoryThunk_ = New<TChangelogStoreFactoryThunk>();

    int PeerId_;
    TCellDescriptor CellDescriptor_;
    // Can be accessed from any thread so is stored separately from CellDescriptor_.
    const TCellId CellId_;
    int ConfigVersion_ = 0;

    const std::string CellBundleName_;

    TAtomicIntrusivePtr<TDynamicTabletCellOptions> DynamicOptions_{New<TDynamicTabletCellOptions>()};
    int DynamicConfigVersion_ = -1;

    TTabletCellOptionsPtr Options_;

    TTransactionId PrerequisiteTransactionId_;
    ITransactionPtr PrerequisiteTransaction_;  // only created for leaders

    TCellManagerPtr CellManager_;

    IElectionManagerPtr ElectionManager_;

    TAtomicIntrusivePtr<IDistributedHydraManager> HydraManager_;

    IResponseKeeperPtr ResponseKeeper_;

    IHiveManagerPtr HiveManager_;

    TSimpleAvenueDirectoryPtr AvenueDirectory_;

    ITimestampProviderPtr TimestampProvider_;

    ITransactionSupervisorPtr TransactionSupervisor_;

    ILeaseManagerPtr LeaseManager_;

    TCompositeAutomatonPtr Automaton_;

    bool Initialized_ = false;
    bool Finalizing_ = false;
    TFuture<void> FinalizeResult_;

    IYPathServicePtr OrchidService_;

    TError UnrecognizedOptionsAlert_;

    NConcurrency::TActionQueuePtr SnapshotLocalIOQueue_;

    NLogging::TLogger Logger;

    DECLARE_THREAD_AFFINITY_SLOT(ControlThread);
    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    const TIntrusivePtr<TJournalWritesObserver> JournalWritesObserver_;
    IChangelogStoreFactoryPtr ChangelogStoreFactory_;
    std::atomic<bool> EnableSnapshotNetworkThrottling_ = false;

    TYPath GetStoresPath()
    {
        TStringBuilder builder;
        builder.AppendString(GetCellHydraPersistencePath(GetCellId()));
        if (Options_->IndependentPeers) {
            builder.AppendFormat("/%v", PeerId_);
        }
        return builder.Flush();
    }

    ICompositeMapServicePtr CreateOrchidService()
    {
        return CreateCompositeMapService()
            ->AddAttribute(EInternedAttributeKey::Opaque, BIND([] (IYsonConsumer* consumer) {
                    BuildYsonFluently(consumer)
                        .Value(true);
                }))
            ->AddChild("state", IYPathService::FromMethod(
                &TCellarOccupant::GetControlState,
                MakeWeak(this)))
            ->AddChild("hydra", IYPathService::FromMethod(
                &TCellarOccupant::GetHydraMonitoring,
                MakeWeak(this)))
            ->AddChild("config_version", IYPathService::FromMethod(
                &TCellarOccupant::GetConfigVersion,
                MakeWeak(this)))
            ->AddChild("dynamic_options", IYPathService::FromMethod(
                &TCellarOccupant::GetDynamicOptions,
                MakeWeak(this)))
            ->AddChild("dynamic_config_version", IYPathService::FromMethod(
                &TCellarOccupant::GetDynamicConfigVersion,
                MakeWeak(this)))
            ->AddChild("prerequisite_transaction_id", IYPathService::FromMethod(
                &TCellarOccupant::GetPrerequisiteTransactionId,
                MakeWeak(this)))
            ->AddChild("options", IYPathService::FromMethod(
                &TCellarOccupant::GetOptions,
                MakeWeak(this)))
            ->AddChild("hive", HiveManager_->GetOrchidService())
            ->AddChild("transaction_supervisor", TransactionSupervisor_->GetOrchidService())
            ->AddChild("lease_manager", LeaseManager_->GetOrchidService());
    }

    void GetHydraMonitoring(IYsonConsumer* consumer) const
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (auto hydraManager = GetHydraManager()) {
            hydraManager->GetMonitoringProducer().Run(consumer);
        } else {
            BuildYsonFluently(consumer)
                .Entity();
        }
    }

    TTransactionId GetPrerequisiteTransactionId() const
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return PrerequisiteTransactionId_;
    }

    static TFuture<void> OnLeaderLeaseCheckThunk(const TWeakPtr<TCellarOccupant>& weakThis)
    {
        auto this_ = weakThis.Lock();
        return this_ ? this_->OnLeaderLeaseCheck() : OKFuture;
    }

    TFuture<void> OnLeaderLeaseCheck()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (PrerequisiteTransaction_) {
            YT_TLOG_DEBUG("Checking prerequisite transaction");
            TPrerequisitePingOptions options{
                .EnableRetries = true
            };
            return PrerequisiteTransaction_->Ping(options);
        } else {
            return MakeFuture<void>(TError("No prerequisite transaction is attached"));
        }
    }

    void DoFinalize()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        VerifyEventualExpiration(std::exchange(CellManager_, nullptr), Logger);

        // Stop everything and release the references to break cycles.
        if (auto hydraManager = GetHydraManager()) {
            WaitFor(hydraManager->Finalize())
                .ThrowOnError();
        }
        // Null the member only now -- after Finalize has taken the automaton out of
        // Leading -- so "Leading => HydraManager_ is non-null" holds and guarded-invoker
        // callers never observe a null manager; then verify it expires.
        VerifyEventualExpiration(HydraManager_.Exchange(nullptr), Logger);

        if (ElectionManager_) {
            ElectionManager_->Finalize();
        }
        VerifyEventualExpiration(std::exchange(ElectionManager_, nullptr), Logger);

        ResponseKeeper_.Reset();

        WaitFor(BIND(&TCellarOccupant::DoFinalizeAutomaton, MakeStrong(this))
            .AsyncVia(GetOccupier()->GetOccupierAutomatonInvoker())
            .Run())
            .ThrowOnError();

        GetOccupier()->Finalize();

        VerifyEventualExpiration(Occupier_.Exchange(nullptr), Logger);
    }

    void DoFinalizeAutomaton()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto rpcServer = Bootstrap_->GetRpcServer();

        if (TransactionSupervisor_) {
            for (const auto& service : TransactionSupervisor_->GetRpcServices()) {
                rpcServer->UnregisterService(service);
            }
        }
        VerifyEventualExpiration(std::exchange(TransactionSupervisor_, nullptr), Logger);

        if (HiveManager_) {
            rpcServer->UnregisterService(HiveManager_->GetRpcService());
        }
        VerifyEventualExpiration(std::exchange(HiveManager_, nullptr), Logger);

        if (LeaseManager_) {
            rpcServer->UnregisterService(LeaseManager_->GetRpcService());
        }
        VerifyEventualExpiration(std::exchange(LeaseManager_, nullptr), Logger);

        VerifyEventualExpiration(std::exchange(Automaton_, nullptr), Logger);
    }

    void OnRecoveryComplete()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        // Notify masters about recovery completion as soon as possible via out-of-order heartbeat.
        Bootstrap_->ScheduleCellarHeartbeat();
    }

    void OnPrerequisiteTransactionAborted()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        // Get a new prerequisite transaction id from master as soon as possible via out-of-order heartbeat.
        Bootstrap_->ScheduleCellarHeartbeat();
    }

    void ConfigureTimestampProvider(TCellTag clockClusterTag)
    {
        const auto& connection = Bootstrap_->GetClient()->GetNativeConnection();

        YT_TLOG_INFO("Configure cell timestamp provider")
            .With("ClockClusterTag", clockClusterTag)
            .With("ClusterTag", connection->GetClusterTag());

        TimestampProvider_ = clockClusterTag == connection->GetClusterTag()
            ? connection->GetTimestampProvider()
            : CreateRemoteClusterTimestampProvider(connection, clockClusterTag, Logger);
    }

    NLogging::TLogger MakeLogger() const
    {
        return CellarAgentLogger()
            .WithTag("CellId", CellDescriptor_.CellId)
            .WithTag("PeerId", PeerId_);
    }
};

////////////////////////////////////////////////////////////////////////////////

ICellarOccupantPtr CreateCellarOccupant(
    int index,
    TCellarOccupantConfigPtr config,
    ICellarBootstrapProxyPtr bootstrap,
    const TCreateCellSlotInfo& createInfo,
    ICellarOccupierPtr occupier)
{
    return New<TCellarOccupant>(
        std::move(config),
        std::move(bootstrap),
        index,
        createInfo,
        std::move(occupier));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellarAgent
