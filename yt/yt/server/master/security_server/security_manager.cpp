#include "security_manager.h"

#include "private.h"
#include "account.h"
#include "account_proxy.h"
#include "account_resource_usage_lease.h"
#include "account_resource_usage_lease_proxy.h"
#include "acl.h"
#include "config.h"
#include "group.h"
#include "group_proxy.h"
#include "network_project.h"
#include "network_project_proxy.h"
#include "proxy_role.h"
#include "proxy_role_proxy.h"
#include "request_tracker.h"
#include "user.h"
#include "user_proxy.h"
#include "ace_iterator.h"
#include "user_activity_tracker.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/master_cell_group.h>
#include <yt/yt/server/master/cell_master/master_cell_group_manager.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>
#include <yt/yt/server/master/cell_master/serialize.h>
#include <yt/yt/server/master/cell_master/config.h>

#include <yt/yt/server/master/chunk_server/chunk.h>
#include <yt/yt/server/master/chunk_server/chunk_list.h>
#include <yt/yt/server/master/chunk_server/chunk_manager.h>
#include <yt/yt/server/master/chunk_server/chunk_requisition.h>
#include <yt/yt/server/master/chunk_server/chunk_view.h>
#include <yt/yt/server/master/chunk_server/dynamic_store.h>
#include <yt/yt/server/master/chunk_server/medium_base.h>

#include <yt/yt/server/master/cypress_server/node.h>
#include <yt/yt/server/master/cypress_server/cypress_manager.h>
#include <yt/yt/server/master/cypress_server/shard.h>

#include <yt/yt/server/master/incumbent_server/incumbent_detail.h>
#include <yt/yt/server/master/incumbent_server/incumbent_manager.h>

#include <yt/yt/server/master/object_server/helpers.h>
#include <yt/yt/server/master/object_server/map_object_type_handler.h>
#include <yt/yt/server/master/object_server/map_object.h>
#include <yt/yt/server/master/object_server/object_manager.h>
#include <yt/yt/server/master/object_server/type_handler_detail.h>

#include <yt/yt/server/master/sequoia_server/ground_update_queue_manager.h>

#include <yt/yt/server/master/security_server/proto/security_manager.pb.h>

#include <yt/yt/server/master/table_server/master_table_schema.h>
#include <yt/yt/server/master/table_server/table_manager.h>
#include <yt/yt/server/master/table_server/table_node.h>

#include <yt/yt/server/master/tablet_server/tablet.h>

#include <yt/yt/server/master/transaction_server/transaction.h>

#include <yt/yt/server/lib/hive/hive_manager.h>

#include <yt/yt/server/lib/hydra/composite_automaton.h>
#include <yt/yt/server/lib/hydra/entity_map.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/server/lib/security_server/detailed_master_memory.h>
#include <yt/yt/server/lib/security_server/helpers.h>

#include <yt/yt/ytlib/security_client/group_ypath_proxy.h>

#include <yt/yt/ytlib/sequoia_client/records/acls.record.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/security_client/helpers.h>

#include <yt/yt/core/concurrency/fls.h>
#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/misc/intern_registry.h>

#include <yt/yt/core/logging/fluent_log.h>

#include <yt/yt/core/ypath/token.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <yt/yt/library/profiling/producer.h>

#include <library/cpp/yt/string/raw_formatter.h>

#include <algorithm>
#include <optional>

namespace NYT::NSecurityServer {

using namespace NCellMaster;
using namespace NChunkClient;
using namespace NChunkServer;
using namespace NConcurrency;
using namespace NCypressServer;
using namespace NHiveServer;
using namespace NHydra;
using namespace NIncumbentServer;
using namespace NLogging;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NObjectServer;
using namespace NProfiling;
using namespace NSecurityClient;
using namespace NSequoiaServer;
using namespace NSequoiaClient;
using namespace NServer;
using namespace NTableServer;
using namespace NTransactionServer;
using namespace NYPath;
using namespace NYson;
using namespace NYTProf;
using namespace NYTree;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = SecurityServerLogger;
static TFlsSlot<TUser*> AuthenticatedUserSlot;

namespace {

bool IsPermissionValidationSuppressed()
{
    return IsHiveMutation();
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TSecurityManager;

////////////////////////////////////////////////////////////////////////////////

TAuthenticatedUserGuard::TAuthenticatedUserGuard(
    ISecurityManagerPtr securityManager,
    TUser* user)
{
    if (!user) {
        return;
    }

    User_ = user;
    securityManager->SetAuthenticatedUser(user);
    SecurityManager_ = std::move(securityManager);

    AuthenticationIdentity_ = NRpc::TAuthenticationIdentity(user->GetName());
    AuthenticationIdentityGuard_ = NRpc::TCurrentAuthenticationIdentityGuard(&AuthenticationIdentity_);
    CpuProfilerTagGuard_ = TCpuProfilerTagGuard(SecurityManager_->GetUserCpuProfilerTag(User_));
}

TAuthenticatedUserGuard::TAuthenticatedUserGuard(
    ISecurityManagerPtr securityManager,
    const NRpc::TAuthenticationIdentity& identity)
{
    User_ = securityManager->GetUserByNameOrThrow(identity.User, true /*activeLifeStageOnly*/);
    securityManager->SetAuthenticatedUser(User_);
    SecurityManager_ = std::move(securityManager);

    AuthenticationIdentity_ = identity;
    AuthenticationIdentityGuard_ = NRpc::TCurrentAuthenticationIdentityGuard(&AuthenticationIdentity_);
    CpuProfilerTagGuard_ = TCpuProfilerTagGuard(SecurityManager_->GetUserCpuProfilerTag(User_));
}

TAuthenticatedUserGuard::TAuthenticatedUserGuard(
    ISecurityManagerPtr securityManager)
    : TAuthenticatedUserGuard(
        std::move(securityManager),
        NRpc::GetCurrentAuthenticationIdentity())
{ }

TAuthenticatedUserGuard::~TAuthenticatedUserGuard()
{
    if (SecurityManager_) {
        SecurityManager_->ResetAuthenticatedUser();
    }
}

TUser* TAuthenticatedUserGuard::GetUser() const
{
    return User_;
}

////////////////////////////////////////////////////////////////////////////////

class TAccountTypeHandler
    : public TNonversionedMapObjectTypeHandlerBase<TAccount>
{
public:
    explicit TAccountTypeHandler(TSecurityManager* owner);

    ETypeFlags GetFlags() const override
    {
        return
            TBase::GetFlags() |
            ETypeFlags::ReplicateCreate |
            ETypeFlags::ReplicateDestroy |
            ETypeFlags::ReplicateAttributes |
            ETypeFlags::TwoPhaseCreation |
            ETypeFlags::TwoPhaseRemoval;
    }

    EObjectType GetType() const override
    {
        return EObjectType::Account;
    }

    TObject* CreateObject(
        TObjectId hintId,
        IAttributeDictionary* attributes) override;

    std::optional<TObject*> FindObjectByAttributes(
        const NYTree::IAttributeDictionary* attributes) override;

    void RegisterName(const std::string& name, TAccount* account) noexcept override;
    void UnregisterName(const std::string& name, TAccount* account) noexcept override;

    TYPath GetRootPath(const TAccount* rootAccount) const override;

protected:
    TCellTagSet DoGetReplicationCellTags(const TAccount* /*account*/) override
    {
        return TNonversionedMapObjectTypeHandlerBase<TAccount>::AllSecondaryCellTags();
    }

    void ValidateObjectName(const std::string& name) override
    {
        TNonversionedMapObjectTypeHandlerBase<TAccount>::ValidateObjectName(name);

        CheckObjectName(name)
            .ThrowOnError();
    }

private:
    using TBase = TNonversionedMapObjectTypeHandlerBase<TAccount>;

    TSecurityManager* const Owner_;

    std::optional<int> GetDepthLimit() const override
    {
        return AccountTreeDepthLimit;
    }

    std::optional<int> GetSubtreeSizeLimit() const override;

    TProxyPtr GetMapObjectProxy(TAccount* account) override;

    void DoZombifyObject(TAccount* account) override;
};

////////////////////////////////////////////////////////////////////////////////

class TAccountResourceUsageLeaseTypeHandler
    : public TObjectTypeHandlerWithMapBase<TAccountResourceUsageLease>
{
public:
    explicit TAccountResourceUsageLeaseTypeHandler(TSecurityManager* owner);

    ETypeFlags GetFlags() const override
    {
        return
            ETypeFlags::Creatable |
            ETypeFlags::Removable;
    }

    TObject* CreateObject(
        TObjectId hintId,
        IAttributeDictionary* attributes) override;

    EObjectType GetType() const override
    {
        return EObjectType::AccountResourceUsageLease;
    }

private:
    using TBase = TObjectTypeHandlerWithMapBase<TAccountResourceUsageLease>;

    TSecurityManager* const Owner_;

    IObjectProxyPtr DoGetProxy(
        TAccountResourceUsageLease* accountResourceUsageLease,
        TTransaction* /*transaction*/) override
    {
        return CreateAccountResourceUsageLeaseProxy(Bootstrap_, &Metadata_, accountResourceUsageLease);
    }

    void DoZombifyObject(TAccountResourceUsageLease* accountResourceUsageLease) override;
};

////////////////////////////////////////////////////////////////////////////////

class TUserTypeHandler
    : public TObjectTypeHandlerWithMapBase<TUser>
{
public:
    explicit TUserTypeHandler(TSecurityManager* owner);

    ETypeFlags GetFlags() const override
    {
        return
            ETypeFlags::ReplicateCreate |
            ETypeFlags::ReplicateDestroy |
            ETypeFlags::ReplicateAttributes |
            ETypeFlags::Creatable |
            ETypeFlags::Removable |
            ETypeFlags::TwoPhaseCreation |
            ETypeFlags::TwoPhaseRemoval;
    }

    TCellTagSet DoGetReplicationCellTags(const TUser* /*object*/) override
    {
        return AllSecondaryCellTags();
    }

    EObjectType GetType() const override
    {
        return EObjectType::User;
    }

    TObject* CreateObject(
        TObjectId hintId,
        IAttributeDictionary* attributes) override;

    std::optional<TObject*> FindObjectByAttributes(
        const NYTree::IAttributeDictionary* attributes) override;

private:
    TSecurityManager* const Owner_;

    TAccessControlDescriptor* DoFindAcd(TUser* user) override
    {
        return &user->Acd();
    }

    IObjectProxyPtr DoGetProxy(TUser* user, TTransaction* transaction) override;
    void DoZombifyObject(TUser* user) override;
};

////////////////////////////////////////////////////////////////////////////////

class TGroupTypeHandler
    : public TObjectTypeHandlerWithMapBase<TGroup>
{
public:
    explicit TGroupTypeHandler(TSecurityManager* owner);

    ETypeFlags GetFlags() const override
    {
        return
            ETypeFlags::ReplicateCreate |
            ETypeFlags::ReplicateDestroy |
            ETypeFlags::ReplicateAttributes |
            ETypeFlags::Creatable |
            ETypeFlags::Removable;
    }

    EObjectType GetType() const override
    {
        return EObjectType::Group;
    }

    TObject* CreateObject(
        TObjectId hintId,
        IAttributeDictionary* attributes) override;

    std::optional<TObject*> FindObjectByAttributes(
        const NYTree::IAttributeDictionary* attributes) override;

private:
    TSecurityManager* const Owner_;

    TCellTagSet DoGetReplicationCellTags(const TGroup* /*group*/) override
    {
        return AllSecondaryCellTags();
    }

    TAccessControlDescriptor* DoFindAcd(TGroup* group) override
    {
        return &group->Acd();
    }

    IObjectProxyPtr DoGetProxy(TGroup* group, TTransaction* transaction) override;
    void DoZombifyObject(TGroup* group) override;
};

////////////////////////////////////////////////////////////////////////////////

class TNetworkProjectTypeHandler
    : public TObjectTypeHandlerWithMapBase<TNetworkProject>
{
public:
    explicit TNetworkProjectTypeHandler(TSecurityManager* owner);

    ETypeFlags GetFlags() const override
    {
        return
            ETypeFlags::Creatable |
            ETypeFlags::Removable;
    }

    EObjectType GetType() const override
    {
        return EObjectType::NetworkProject;
    }

    TObject* CreateObject(
        TObjectId hintId,
        IAttributeDictionary* attributes) override;

    TAccessControlDescriptor* DoFindAcd(TNetworkProject* networkProject) override
    {
        return &networkProject->Acd();
    }

private:
    TSecurityManager* const Owner_;

    IObjectProxyPtr DoGetProxy(TNetworkProject* networkProject, TTransaction* transaction) override;
    void DoZombifyObject(TNetworkProject* networkProject) override;
};

////////////////////////////////////////////////////////////////////////////////

class TProxyRoleTypeHandler
    : public TObjectTypeHandlerWithMapBase<TProxyRole>
{
public:
    explicit TProxyRoleTypeHandler(TSecurityManager* owner);

    ETypeFlags GetFlags() const override
    {
        return
            ETypeFlags::Creatable |
            ETypeFlags::Removable;
    }

    EObjectType GetType() const override
    {
        return EObjectType::ProxyRole;
    }

    TObject* CreateObject(
        TObjectId hintId,
        IAttributeDictionary* attributes) override;

    TAccessControlDescriptor* DoFindAcd(TProxyRole* proxyRole) override
    {
        return &proxyRole->Acd();
    }

private:
    TSecurityManager* const Owner_;

    IObjectProxyPtr DoGetProxy(TProxyRole* proxyRoles, TTransaction* transaction) override;
    void DoZombifyObject(TProxyRole* proxyRole) override;
};

////////////////////////////////////////////////////////////////////////////////

class TSecurityManager
    : public ISecurityManager
    , public TMasterAutomatonPart
    , public TShardedIncumbentBase
{
public:
    explicit TSecurityManager(TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, EAutomatonThreadQueue::SecurityManager)
        , TShardedIncumbentBase(
            bootstrap->GetIncumbentManager(),
            EIncumbentType::SecurityManager)
        , UserActivityTracker_(CreateUserActivityTracker(bootstrap))
        , RequestTracker_(New<TRequestTracker>(Bootstrap_->GetConfig()->SecurityManager->UserThrottler, bootstrap))
        , BufferedProducer_(New<TBufferedProducer>())
    {
        RegisterLoader(
            "SecurityManager.Keys",
            BIND_NO_PROPAGATE(&TSecurityManager::LoadKeys, Unretained(this)));
        RegisterLoader(
            "SecurityManager.Values",
            BIND_NO_PROPAGATE(&TSecurityManager::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "SecurityManager.Keys",
            BIND_NO_PROPAGATE(&TSecurityManager::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "SecurityManager.Values",
            BIND_NO_PROPAGATE(&TSecurityManager::SaveValues, Unretained(this)));

        auto cellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();

        RootAccountId_ = MakeWellKnownId(EObjectType::Account, cellTag, 0xfffffffffffffffb);
        SysAccountId_ = MakeWellKnownId(EObjectType::Account, cellTag, 0xffffffffffffffff);
        TmpAccountId_ = MakeWellKnownId(EObjectType::Account, cellTag, 0xfffffffffffffffe);
        IntermediateAccountId_ = MakeWellKnownId(EObjectType::Account, cellTag, 0xfffffffffffffffd);
        SequoiaAccountId_ = MakeWellKnownId(EObjectType::Account, cellTag, 0xfffffffffffffffa);

        EveryoneGroupId_ = MakeWellKnownId(EObjectType::Group, cellTag, 0xffffffffffffffff);
        UsersGroupId_ = MakeWellKnownId(EObjectType::Group, cellTag, 0xfffffffffffffffe);
        SuperusersGroupId_ = MakeWellKnownId(EObjectType::Group, cellTag, 0xfffffffffffffffd);
        AdminsGroupId_ = MakeWellKnownId(EObjectType::Group, cellTag, 0xfffffffffffffffc);

        const auto& incumbentManager = Bootstrap_->GetIncumbentManager();
        incumbentManager->RegisterIncumbent(this);

        RegisterMethod(BIND_NO_PROPAGATE(&TSecurityManager::HydraSendAccountStatisticsGossip, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TSecurityManager::HydraSetAccountStatistics, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TSecurityManager::HydraRecomputeMembershipClosure, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TSecurityManager::HydraUpdateAccountMasterMemoryUsage, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TSecurityManager::HydraUpdateUserActivityStatistics, Unretained(this)));
    }

    void Initialize() override
    {
        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TSecurityManager::OnDynamicConfigChanged, MakeWeak(this)));

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->SubscribeTransactionCommitted(BIND_NO_PROPAGATE(
            &TSecurityManager::OnTransactionFinished,
            MakeStrong(this)));
        transactionManager->SubscribeTransactionAborted(BIND_NO_PROPAGATE(
            &TSecurityManager::OnTransactionFinished,
            MakeStrong(this)));

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RegisterHandler(New<TAccountTypeHandler>(this));
        objectManager->RegisterHandler(New<TAccountResourceUsageLeaseTypeHandler>(this));
        objectManager->RegisterHandler(New<TUserTypeHandler>(this));
        objectManager->RegisterHandler(New<TGroupTypeHandler>(this));
        objectManager->RegisterHandler(New<TNetworkProjectTypeHandler>(this));
        objectManager->RegisterHandler(New<TProxyRoleTypeHandler>(this));

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            multicellManager->SubscribeReplicateKeysToSecondaryMaster(
                BIND_NO_PROPAGATE(&TSecurityManager::OnReplicateKeysToSecondaryMaster, MakeWeak(this)));
            multicellManager->SubscribeReplicateValuesToSecondaryMaster(
                BIND_NO_PROPAGATE(&TSecurityManager::OnReplicateValuesToSecondaryMaster, MakeWeak(this)));
            multicellManager->SubscribeSecondaryMasterRegisteredAtPrimary(
                BIND_NO_PROPAGATE(&TSecurityManager::OnSecondaryMasterRegisteredAtPrimary, MakeWeak(this)));
        }

        AccountProfilingProducers_.reserve(AccountProfilingProducerCount);
        for (auto i = 0; i < AccountProfilingProducerCount; ++i) {
            const auto& producer = AccountProfilingProducers_.emplace_back(New<TBufferedProducer>());
            producer->SetEnabled(false);
            AccountProfiler()
                .WithGlobal()
                .WithDefaultDisabled()
                .WithProducerRemoveSupport()
                .AddProducer("", producer);
        }

        auto perCellPermissionValidationProfiler = SecurityProfiler()
            .WithSparse()
            .WithDefaultDisabled();
        CheckPermissionTimeCounter_ = perCellPermissionValidationProfiler
            .TimeCounter("/check_permission_cumulative_time");
        AclIterationTimeCounter_ = perCellPermissionValidationProfiler
            .TimeCounter("/acl_iteration_cumulative_time");

        SecurityProfiler()
            .WithGlobal()
            .WithTag("cell_tag", ToString(Bootstrap_->GetMulticellManager()->GetCellTag()))
            .AddProducer("", BufferedProducer_);
    }

    void OnAccountsProfiling()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        MaybeToggleAccountsProfiling();
        if (!AccountsProfilingEnabled_) {
            return;
        }

        std::vector<TSensorBuffer> buffers(std::ssize(AccountProfilingProducers_));
        auto bufferForAccount = [&] (TAccount* account) -> TSensorBuffer& {
            // NB: always mapping an account to the same bucket isn't strictly
            // necessary while using WithProducerRemoveSupport but it doesn't hurt.
            auto bufferIndex = account->GetProfilingBucketIndex() % std::ssize(buffers);
            return buffers[bufferIndex];
        };

        const auto& chunkManager = Bootstrap_->GetChunkManager();

        static constexpr int FormatterBufferSize = 1024;
        TRawFormatter<FormatterBufferSize> formatter;

        auto addLimitGauges = [&] (
            TSensorBuffer& buffer,
            const TClusterResourceLimits& limits,
            std::string_view prefix,
            bool includeLimitToSensorName)
        {
            auto formatFullSensorName = [&] (std::string_view baseName) -> TStringBuf
            {
                formatter.Reset();

                formatter.AppendString(prefix);
                formatter.AppendChar('/');
                formatter.AppendString(baseName);
                if (includeLimitToSensorName) {
                    formatter.AppendString("_limit");
                }
                if (baseName == "disk_space" || baseName == "tablet_static_memory") {
                    formatter.AppendString("_in_gb");
                }

                return TStringBuf(formatter.GetData(), formatter.GetBytesWritten());
            };

            buffer.AddGauge(formatFullSensorName("node_count"), limits.GetNodeCount().UnsafeToUnderlying());
            buffer.AddGauge(formatFullSensorName("chunk_count"), limits.GetChunkCount().UnsafeToUnderlying());
            buffer.AddGauge(formatFullSensorName("tablet_count"), limits.GetTabletCount().UnsafeToUnderlying());
            buffer.AddGauge(formatFullSensorName("tablet_static_memory"), limits.GetTabletStaticMemory().UnsafeToUnderlying());

            for (auto [mediumIndex, diskSpaceLimit] : limits.DiskSpace()) {
                const auto* medium = chunkManager->FindMediumByIndex(mediumIndex);
                if (!IsObjectAlive(medium)) {
                    continue;
                }

                TWithTagGuard guard(&buffer, "medium", medium->GetName());
                buffer.AddGauge(formatFullSensorName("disk_space"), diskSpaceLimit.UnsafeToUnderlying() / static_cast<double>(1_GB));
            }

            const auto& masterMemoryLimits = limits.MasterMemory();
            buffer.AddGauge(formatFullSensorName("total_master_memory"), masterMemoryLimits.Total.UnsafeToUnderlying());
            buffer.AddGauge(formatFullSensorName("chunk_host_master_memory"), masterMemoryLimits.ChunkHost.UnsafeToUnderlying());
            for (auto [cellTag, limit] : masterMemoryLimits.PerCell) {
                TWithTagGuard guard(&buffer, "cell_tag", ToString(cellTag));
                buffer.AddGauge(formatFullSensorName("per_cell_master_memory"), limit.UnsafeToUnderlying());
            }
        };

        if (auto* rootAccount = GetRootAccount(); IsShardActive(rootAccount->GetShardIndex())) {
            auto& buffer = bufferForAccount(rootAccount);
            auto topmostAccountLimits = rootAccount->ComputeTotalChildrenLimits();
            addLimitGauges(buffer, topmostAccountLimits, "/total_allocated_limits", /* includeLimitToSensorName */ false);
        }

        for (const auto& [shardIndex, accounts] : IncumbentShardIndexToAccountsForProfiling_) {
            if (!IsShardActive(shardIndex)) {
                continue;
            }

            for (auto* account : accounts) {
                auto& buffer = bufferForAccount(account);

                TWithTagGuard accountTag(&buffer, "account", account->GetName());

                addLimitGauges(
                    buffer,
                    account->GetResourceLimits(),
                    /* prefix */ "",
                    /* includeLimitToSensorName */ true);

                const auto& statistics = account->GetStatistics();
                buffer.AddGauge("/node_count", statistics.CommittedResourceUsage.GetNodeCount());
                buffer.AddGauge("/total_node_count", statistics.ResourceUsage.GetNodeCount());
                buffer.AddGauge("/chunk_count", statistics.ResourceUsage.GetChunkCount());

                auto profileDetailed = [&] (i64 usage, i64 committedUsage, std::string name)  {
                    {
                        TWithTagGuard guard(&buffer, "status", "committed");
                        buffer.AddGauge(name, committedUsage);
                    }
                    {
                        TWithTagGuard guard(&buffer, "status", "uncommitted");
                        buffer.AddGauge(name, std::max(static_cast<i64>(0), usage - committedUsage));
                    }
                };

                profileDetailed(
                    statistics.ResourceUsage.GetNodeCount(),
                    statistics.CommittedResourceUsage.GetNodeCount(),
                    "/detailed_node_count");
                profileDetailed(
                    statistics.ResourceUsage.GetChunkCount(),
                    statistics.CommittedResourceUsage.GetChunkCount(),
                    "/detailed_chunk_count");

                TCompactVector<int, 4> additionalMediumIndexes;
                for (auto [mediumIndex, _] : account->GetResourceLimits().DiskSpace()) {
                    additionalMediumIndexes.push_back(mediumIndex);
                }
                auto diskSpace = statistics.ResourceUsage.GetPatchedDiskSpace(
                    chunkManager,
                    additionalMediumIndexes);
                auto committedDiskSpace = statistics.CommittedResourceUsage.GetPatchedDiskSpace(
                    chunkManager,
                    additionalMediumIndexes);

                for (auto [medium, space] : diskSpace) {
                    if (!IsObjectAlive(medium)) {
                        continue;
                    }
                    TWithTagGuard guard(&buffer, "medium", medium->GetName());
                    buffer.AddGauge("/disk_space_in_gb", static_cast<double>(space) / 1_GB);
                    auto committedIt = std::find_if(
                        committedDiskSpace.begin(),
                        committedDiskSpace.end(),
                        [index = medium->GetIndex()] (const auto& pair) {return pair.first->GetIndex() == index;});
                    if (committedIt != committedDiskSpace.end()) {
                        profileDetailed(space / static_cast<double>(1_GB), committedIt->second / static_cast<double>(1_GB), "/detailed_disk_space_in_gb");
                    }
                }

                buffer.AddGauge("/tablet_static_memory_in_gb", statistics.ResourceUsage.GetTabletStaticMemory());

                profileDetailed(
                    statistics.ResourceUsage.GetTabletStaticMemory(),
                    statistics.CommittedResourceUsage.GetTabletStaticMemory(),
                    "/detailed_tablet_static_memory_in_gb");

                buffer.AddGauge("/tablet_count", statistics.ResourceUsage.GetTabletCount());
                profileDetailed(
                    statistics.ResourceUsage.GetTabletCount(),
                    statistics.CommittedResourceUsage.GetTabletCount(),
                    "/detailed_tablet_count");

                const auto& multicellStatistics = account->CellToStatistics();
                for (const auto& [cellTag, cellStatistics] : multicellStatistics) {
                    TWithTagGuard guard(&buffer, "cell_tag", ToString(cellTag));
                    auto usage = cellStatistics.ResourceUsage;
                    auto committedUsage = cellStatistics.CommittedResourceUsage;

                    buffer.AddGauge("/master_memory", usage.GetTotalMasterMemory());

                    if (GetDynamicConfig()->EnableDetailedMasterMemoryProfiling) {
                        for (auto memoryType : TEnumTraits<EMasterMemoryType>::GetDomainValues()) {
                            TWithTagGuard guard(&buffer, "type", Format("%lv", memoryType));
                            profileDetailed(
                                usage.DetailedMasterMemory()[memoryType],
                                committedUsage.DetailedMasterMemory()[memoryType],
                                "/detailed_master_memory");
                        }
                    }
                }
            }
        }

        YT_ASSERT(std::ssize(buffers) == std::ssize(AccountProfilingProducers_));

        for (auto i = 0; i < std::ssize(AccountProfilingProducers_); ++i) {
            AccountProfilingProducers_[i]->Update(std::move(buffers[i]));
        }
    }


    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Account, TAccount);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(AccountResourceUsageLease, TAccountResourceUsageLease);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(User, TUser);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Group, TGroup);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(NetworkProject, TNetworkProject);


    TAccount* CreateAccount(TObjectId hintId = NullObjectId) override
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::Account, hintId);
        return DoCreateAccount(id);
    }

    void DestroyAccount(TAccount* account)
    {
        auto& accounts = IncumbentShardIndexToAccountsForProfiling_[account->GetShardIndex()];
        // Destroying accounts is rare, so O(n) deletion should be OK.
        auto it = std::remove(accounts.begin(), accounts.end(), account);
        accounts.erase(it, accounts.end());

        RemoveBackupConfigForAccount(account);

        auto usageDelta = -account->LocalStatistics().ResourceUsage;
        auto committedUsageDelta = -account->LocalStatistics().CommittedResourceUsage;
        const auto statisticsDelta = TAccountStatistics(usageDelta, committedUsageDelta);
        ChargeAccountAncestry(
            account,
            [&] (TAccount* account) {
                IncreaseLocalAndClusterAccountStatistics(account, statisticsDelta);
            });
    }

    TAccount* GetAccountOrThrow(TAccountId id, bool activeLifeStageOnly) override
    {
        auto* account = FindAccount(id);
        if (!IsObjectAlive(account)) {
            THROW_ERROR_EXCEPTION(
                NSecurityClient::EErrorCode::NoSuchAccount,
                "No such account %v",
                id);
        }

        if (activeLifeStageOnly) {
            ValidateObjectActive(account);
        }

        return account;
    }

    TAccount* DoFindAccountByName(const std::string& name, bool throwOnInvalidId)
    {
        auto* account = Visit(ParseObjectNameOrId(name),
            [&] (TStringBuf accountName) {
                return GetOrDefault(AccountNameMap_, accountName, nullptr);
            },
            [&] (TObjectId id) -> TAccount* {
                if (TypeFromId(id) != EObjectType::Account) {
                    if (throwOnInvalidId) {
                        THROW_ERROR_EXCEPTION("Invalid account id")
                            .With("account_id", id);
                    }
                    return nullptr;
                }
                return AccountMap_.Find(id);
            },
            [&] (TError error) -> TAccount* {
                if (throwOnInvalidId) {
                    THROW_ERROR error;
                }
                return nullptr;
            });

        return IsObjectAlive(account) ? account : nullptr;
    }

    TAccount* FindAccountByName(const std::string& name, bool activeLifeStageOnly) override
    {
        auto* account = DoFindAccountByName(name, /*throwOnInvalidId*/ false);
        if (!account) {
            return account;
        }

        if (activeLifeStageOnly) {
            return IsObjectActive(account) ? account : nullptr;
        } else {
            return account;
        }
    }

    TAccount* GetAccountByNameOrThrow(const std::string& name, bool activeLifeStageOnly) override
    {
        auto* account = DoFindAccountByName(name, /*throwOnInvalidId*/ true);
        if (!account) {
            THROW_ERROR_EXCEPTION(
                NSecurityClient::EErrorCode::NoSuchAccount,
                "No such account %Qv",
                name);
        }

        if (activeLifeStageOnly) {
            ValidateObjectActive(account);
        }

        return account;
    }

    void RegisterAccountName(const std::string& name, TAccount* account) noexcept
    {
        YT_VERIFY(account);
        EmplaceOrCrash(AccountNameMap_, name, account);
    }

    void UnregisterAccountName(const std::string& name) noexcept
    {
        EraseOrCrash(AccountNameMap_, name);
    }

    TAccount* GetRootAccount() override
    {
        return GetBuiltin(RootAccount_);
    }

    TAccount* GetSysAccount() override
    {
        return GetBuiltin(SysAccount_);
    }

    TAccount* GetTmpAccount() override
    {
        return GetBuiltin(TmpAccount_);
    }

    TAccount* GetIntermediateAccount() override
    {
        return GetBuiltin(IntermediateAccount_);
    }

    template <class... TArgs>
    void ThrowWithDetailedViolatedResources(
        const TClusterResourceLimits& limits, const TClusterResourceLimits& usage, TFormatString<TArgs...> format, TArgs&&... args)
    {
        auto violatedResources = limits.GetViolatedBy(usage);

        TStringStream output;
        TBufferedYsonWriter writer(&output, EYsonFormat::Binary);
        SerializeViolatedClusterResourceLimitsInCompactFormat(violatedResources, &writer, Bootstrap_);
        writer.Flush();

        THROW_ERROR_EXCEPTION(format, std::forward<TArgs>(args)...)
            .With("violated_resources", TYsonString(output.Str()));
    }

    void ThrowInvalidResourceLimitsChange(
        const std::string& accountName,
        const TViolatedClusterResourceLimits& violated)
    {
        TStringStream output;
        TBufferedYsonWriter writer(&output, EYsonFormat::Binary);
        SerializeViolatedClusterResourceLimitsInCompactFormat(violated, &writer, Bootstrap_);
        writer.Flush();

        THROW_ERROR_EXCEPTION(
            "Failed to change resource limits for account %Qv: "
            "either invalid infinity-related operation or just an integer overflow occurred",
            accountName)
            .With("violated_resources", TYsonString(output.Str()));
    }

    TClusterResourceLimits ComputeAccountTotalChildrenLimitsForValidation(
        TAccount* account,
        TMasterCellGroupId groupId)
    {
        auto totalChildrenLimits = account->ComputeTotalChildrenLimits(groupId);
        if (!GetDynamicConfig()->EnableMasterMemoryUsageAccountOvercommitValidation) {
            totalChildrenLimits.SetMasterMemory(TMasterMemoryLimits::Zero());
        }
        return totalChildrenLimits;
    }

    bool IsAccountOvercommitted(TAccount* account)
    {
        for (const auto& [groupId, limits] : account->CellGroupToResourceLimits()) {
            if (limits.IsViolatedBy(ComputeAccountTotalChildrenLimitsForValidation(account, groupId))) {
                return true;
            }
        }
        return false;
    }

    template <class... TArgs>
    void ThrowAccountOvercommitted(TAccount* account, TFormatString<TArgs...> format, TArgs&&... args)
    {
        for (const auto& [groupId, limits] : SortHashMapByKeys(account->CellGroupToResourceLimits())) {
            auto childrenLimits = ComputeAccountTotalChildrenLimitsForValidation(account, groupId);
            if (limits.IsViolatedBy(childrenLimits)) {
                ThrowWithDetailedViolatedResources(limits, childrenLimits, format, std::forward<TArgs>(args)...);
            }
        }
        YT_ABORT();
    }

    void ValidateResourceLimits(TAccount* account, const TCellGroupToResourceLimits& oldResourceLimits)
    {
        if (!Bootstrap_->IsPrimaryMaster()) {
            return;
        }

        for (const auto& [groupId, newLimits] : SortHashMapByKeys(account->CellGroupToResourceLimits())) {
            auto oldLimitsIt = oldResourceLimits.find(groupId);
            const bool isNewGroup = oldLimitsIt == oldResourceLimits.end();

            if (isNewGroup || newLimits.IsViolatedBy(oldLimitsIt->second)) {
                for (const auto& [key, child] : SortHashMapByKeys(account->KeyToChild())) {
                    const auto& childResourceLimits = child->CellGroupToResourceLimits();
                    auto childLimitsIt = childResourceLimits.find(groupId);
                    if (childLimitsIt != childResourceLimits.end() && newLimits.IsViolatedBy(childLimitsIt->second)) {
                        ThrowWithDetailedViolatedResources(
                            newLimits,
                            childLimitsIt->second,
                            "Failed to change resource limits for account %Qv: "
                            "the limit cannot be below that of its child account %Qv",
                            account->GetName(),
                            child->GetName());
                    }
                }
                if (!account->GetAllowChildrenLimitOvercommit() && IsAccountOvercommitted(account)) {
                    ThrowAccountOvercommitted(
                        account,
                        "Failed to change resource limits for account %Qv: "
                        "the limit cannot be below the sum of its children limits",
                        account->GetName());
                }
            }
            if (isNewGroup || oldLimitsIt->second.IsViolatedBy(newLimits)) {
                if (auto parent = account->GetParent()) {
                    const auto& parentResourceLimits = parent->CellGroupToResourceLimits();
                    auto parentLimitsIt = parentResourceLimits.find(groupId);
                    if (parentLimitsIt == parentResourceLimits.end()) {
                        continue;
                    }
                    if (parentLimitsIt->second.IsViolatedBy(newLimits)) {
                        ThrowWithDetailedViolatedResources(
                            parentLimitsIt->second,
                            newLimits,
                            "Failed to change resource limits for account %Qv: "
                            "the limit cannot be above that of its parent %Qv",
                            account->GetName(),
                            parent->GetName());
                    }
                    if (!parent->GetAllowChildrenLimitOvercommit() && IsAccountOvercommitted(parent)) {
                        ThrowAccountOvercommitted(
                            parent,
                            "Failed to change resource limits for account %Qv: "
                            "the change would overcommit its parent %Qv",
                            account->GetName(),
                            parent->GetName());
                    }
                }
            }
        }
    }

    class TAccountModificationGuard
    {
    public:
        struct TModification
        {
            const TCellGroupToResourceLimits* ResourceLimits = nullptr;
            TAccount* ChildToAttach = nullptr;
            bool RollbackNeeded = true;
        };

        TAccountModificationGuard(TAccount* account, TModification modification)
            : Account_(account)
            , AttachedChild_(modification.ChildToAttach)
            , UncaughtExceptionCount_(std::uncaught_exceptions())
            , RollbackNeeded_(modification.RollbackNeeded)
        {
            if (modification.ResourceLimits) {
                ResourceLimitsBackup_ = std::exchange(Account_->CellGroupToResourceLimits(), *modification.ResourceLimits);
            }

            if (AttachedChild_) {
                ParentBackup_ = AttachedChild_->GetParent();
                Account_->AttachChild(AttachedChild_->GetName(), AttachedChild_);
            }
        }

        ~TAccountModificationGuard() noexcept
        {
            // Check if this guard was moved out.
            if (!Account_) {
                return;
            }

            if (std::uncaught_exceptions() == UncaughtExceptionCount_ && !RollbackNeeded_) {
                return;
            }

            if (AttachedChild_) {
                Account_->DetachChild(AttachedChild_);
                if (ParentBackup_) {
                    ParentBackup_->AttachChild(AttachedChild_->GetName(), AttachedChild_);
                }
            }

            if (ResourceLimitsBackup_) {
                Account_->CellGroupToResourceLimits() = std::move(*ResourceLimitsBackup_);
            }
        }

        TAccountModificationGuard(const TAccountModificationGuard&) = delete;
        TAccountModificationGuard& operator=(const TAccountModificationGuard&) = delete;

        TAccountModificationGuard(TAccountModificationGuard&& that) noexcept
        {
            MoveFrom(std::move(that));
        }

        TAccountModificationGuard& operator=(TAccountModificationGuard&& that) noexcept
        {
            if (this != &that) {
                MoveFrom(std::move(that));
            }

            return *this;
        }

        const TCellGroupToResourceLimits& GetOldResourceLimits() const
        {
            return ResourceLimitsBackup_.value();
        }

    private:
        TAccount* Account_ = nullptr;
        std::optional<TCellGroupToResourceLimits> ResourceLimitsBackup_;
        TAccount* AttachedChild_ = nullptr;
        TAccount* ParentBackup_ = nullptr;
        int UncaughtExceptionCount_ = 0;
        bool RollbackNeeded_ = false;

        void MoveFrom(TAccountModificationGuard&& that) noexcept
        {
            Account_ = std::exchange(that.Account_, nullptr);
            ResourceLimitsBackup_ = std::exchange(that.ResourceLimitsBackup_, std::nullopt);
            AttachedChild_ = std::exchange(that.AttachedChild_, nullptr);
            ParentBackup_ = std::exchange(that.ParentBackup_, nullptr);
            UncaughtExceptionCount_ = std::exchange(that.UncaughtExceptionCount_, 0);
            RollbackNeeded_ = std::exchange(that.RollbackNeeded_, false);
        }
    };

    void TrySetResourceLimits(TAccount* account, const TCellGroupToResourceLimits& resourceLimits) override
    {
        TAccountModificationGuard guard(account, {.ResourceLimits = &resourceLimits, .RollbackNeeded = false});
        ValidateResourceLimits(account, guard.GetOldResourceLimits());
    }

    void TrySetResourceLimits(TAccount* account, const TClusterResourceLimits& resourceLimits)
    {
        TrySetResourceLimits(account, TCellGroupToResourceLimits{{account->GetUniversumGroupId(), resourceLimits}});
    }

    void OnMasterCellGroupChanged(TMasterCellGroup* group) override
    {
        for (auto* account : GetValuesSortedByKey(AccountMap_)) {
            if (!IsObjectAlive(group)) {
                account->CellGroupToStatistics().erase(group->GetId());
            } else if (Bootstrap_->IsPrimaryMaster()) {
                account->RecomputeGroupStatistics(group);
            } else {
                account->CellGroupToStatistics().erase(group->GetId());
                if (group->Contains(Bootstrap_->GetMulticellManager()->GetCellTag())) {
                    account->CellGroupToStatistics()[group->GetId()] = account->LocalStatistics();
                }
            }
            AddStatisticsUpdateToGossipQueue(account);
        }
    }

    void TransferAccountResources(
        TAccount* srcAccount,
        TAccount* dstAccount,
        const TCellGroupToResourceLimits& resourceDelta) override
    {
        YT_VERIFY(srcAccount);
        YT_VERIFY(dstAccount);

        TCompactVector<std::optional<TAccountModificationGuard>, 4> backup;
        // NB: Std::vector destruction order is unspecified.
        auto destroyModificationGuards = Finally([&] {
            for (auto it = backup.rbegin(); it != backup.rend(); ++it) {
                it->reset();
            }
        });

        try {
            auto* lcaAccount = FindMapObjectLCA(srcAccount, dstAccount);
            if (!lcaAccount) {
                YT_TLOG_ALERT("Two accounts do not have a common ancestor")
                    .With("AccountIds", std::vector({srcAccount->GetId(), dstAccount->GetId()}));
                THROW_ERROR_EXCEPTION("Accounts do not have a common ancestor");
            }

            for (auto* account = srcAccount; account != lcaAccount; account = account->GetParent()) {
                ValidatePermission(account, EPermission::Write);
            }
            for (auto* account = dstAccount; account != lcaAccount; account = account->GetParent()) {
                ValidatePermission(account, EPermission::Write);
            }

            auto tryChangeLimits = [&] (
                TAccount* account,
                const TCellGroupToResourceLimits& delta,
                const TClusterResourceLimits::TModification& modification)
            {
                auto newLimits = account->CellGroupToResourceLimits();

                for (const auto& [groupId, groupDelta] : SortHashMapByKeys(delta)) {
                    if (groupDelta.IsZeroDelta()) {
                        continue;
                    }

                    auto limitsIt = newLimits.find(groupId);
                    if (limitsIt == newLimits.end()) {
                        if (account != srcAccount && account != dstAccount) {
                            continue;
                        }
                        THROW_ERROR_EXCEPTION(
                            "Account %Qv has no explicit resource limits for master cell group %v",
                            account->GetName(),
                            groupId);
                    }
                    auto& limits = limitsIt->second;
                    if (auto failed = (limits.*modification.Check)(groupDelta)) {
                        ThrowInvalidResourceLimitsChange(account->GetName(), *failed);
                    }
                    (limits.*modification.Do)(groupDelta);
                }

                const auto& guard = backup.emplace_back(TAccountModificationGuard(
                    account,
                    TAccountModificationGuard::TModification{
                        .ResourceLimits = &newLimits,
                        .RollbackNeeded = false,
                    }));

                ValidateResourceLimits(account, guard->GetOldResourceLimits());
            };

            for (auto* account = srcAccount; account != lcaAccount; account = account->GetParent()) {
                tryChangeLimits(account, resourceDelta, TClusterResourceLimits::DecreasingModification);
            }

            TCompactVector<TAccount*, 4> dstAncestors;
            for (auto* account = dstAccount; account != lcaAccount; account = account->GetParent()) {
                dstAncestors.push_back(account);
            }
            std::reverse(dstAncestors.begin(), dstAncestors.end());
            for (auto* account : dstAncestors) {
                tryChangeLimits(account, resourceDelta, TClusterResourceLimits::IncreasingModification);
            }
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Failed to transfer resources from account %Qv to account %Qv",
                srcAccount->GetName(),
                dstAccount->GetName())
                .With(ex);
        }
    }

    void UpdateChunkSchemaMasterMemoryUsage(const TChunk* chunk, const TChunkRequisition& requisition, i64 delta) override
    {
        auto* schema = chunk->Schema().Get();
        if (delta == 0 || !schema) {
            return;
        }

        for (const auto& entry : requisition.AllEntries()) {
            auto account = entry.Account;
            if (!IsObjectAlive(account)) {
                continue;
            }

            UpdateMasterMemoryUsage(schema, account, delta);
        }
    }

    void UpdateResourceUsage(const TChunk* chunk, const TChunkRequisition& requisition, i64 delta) override
    {
        YT_VERIFY(chunk->IsNative());
        YT_VERIFY(chunk->IsDiskSizeFinal());

        ComputeChunkResourceDelta(
            chunk,
            requisition,
            delta,
            [&] (TAccount* account, int mediumIndex, i64 chunkCount, i64 diskSpace, i64 chunkMasterMemory, bool committed) {
                account->DetailedMasterMemoryUsage()[EMasterMemoryType::Chunks] += chunkMasterMemory;

                auto statisticsDelta = TAccountStatistics();
                statisticsDelta.ResourceUsage.SetChunkCount(chunkCount);
                statisticsDelta.ResourceUsage.AddToMediumDiskSpace(mediumIndex, diskSpace);
                if (committed) {
                    statisticsDelta.CommittedResourceUsage.SetChunkCount(chunkCount);
                    statisticsDelta.CommittedResourceUsage.AddToMediumDiskSpace(mediumIndex, diskSpace);
                }

                IncreaseLocalAndClusterAccountStatistics(account, statisticsDelta);
            });
    }

    void UpdateAccountResourceUsageLease(
        TAccountResourceUsageLease* accountResourceUsageLease,
        const TClusterResources& resources) override
    {
        auto* account = accountResourceUsageLease->Account().Get();
        auto transaction = accountResourceUsageLease->GetTransaction();

        if (resources.GetNodeCount() > 0) {
            THROW_ERROR_EXCEPTION(
                "Account resource usage lease update supports only disk resources, but \"node_count\" is specified");
        }
        if (resources.GetChunkCount() > 0) {
            THROW_ERROR_EXCEPTION(
                "Account resource usage lease update supports only disk resources, but \"chunk_count\" is specified");
        }
        if (resources.GetTabletCount() > 0) {
            THROW_ERROR_EXCEPTION(
                "Account resource usage lease update supports only disk resources, but \"tablet_count\" is specified");
        }
        if (resources.GetTabletStaticMemory() > 0) {
            THROW_ERROR_EXCEPTION(
                "Account resource usage lease update supports only disk resources, but \"tablet_static_memory\" is specified");
        }

        ValidatePermission(account, EPermission::Use);
        ValidatePermission(transaction, EPermission::Write);

        auto resourcesDelta = resources - accountResourceUsageLease->Resources();

        ValidateResourceUsageIncrease(account, resourcesDelta, /*allowRootAccount*/ true);

        DoUpdateAccountResourceUsageLease(accountResourceUsageLease, resources);
    }

    void RegisterBackupConfigForAccount(TAccount* account)
    {
        if (!account->GetBackupConfig()) {
            return;
        }
        try {
            account->GetBackupConfig()->Validate(Bootstrap_);
            auto backupAccountId = account->GetBackupConfig()->BackupAccountId;
            InsertOrCrash(BackupSourceAccountsMap_[backupAccountId], account->GetId());
        } catch (const std::exception& ex) {
            YT_TLOG_ALERT("Invalid backup config for account")
                .With("AccountId", account->GetId())
                .With(ex);
        }
    }

    void UpdateBackupConfigForAccount(TAccount* account, TAccountBackupConfig backupConfig) override
    {
        RemoveBackupConfigForAccount(account);
        account->SetBackupConfig(std::move(backupConfig));
        RegisterBackupConfigForAccount(account);
    }

    void RemoveBackupConfigForAccount(TAccount* account) override
    {
        if (!account->GetBackupConfig()) {
            return;
        }

        auto oldBackupAccountId = account->GetBackupConfig()->BackupAccountId;
        auto oldBackupAccount = FindAccount(oldBackupAccountId);
        if (!oldBackupAccount) {
            YT_TLOG_ALERT("Account had invalid backup account")
                .With("AccountId", account->GetId())
                .With("BackupAccountId", oldBackupAccountId);
        }
        auto it = BackupSourceAccountsMap_.find(oldBackupAccountId);
        if (it == BackupSourceAccountsMap_.end()) {
            YT_TLOG_ALERT("Account that was used as backup account has no entry in BackupSourceAccountsMap")
                .With("BackupAccountId", oldBackupAccountId);
        } else {
            it->second.erase(account->GetId());
            if (it->second.empty()) {
                BackupSourceAccountsMap_.erase(it);
            }
        }

        account->SetBackupConfig(std::nullopt);
    }

    std::vector<std::string> GetBackupSourceAccountNames(const TAccount* account) const override
    {
        auto it = BackupSourceAccountsMap_.find(account->GetId());
        if (it == BackupSourceAccountsMap_.end()) {
            return {};
        }
        std::vector<std::string> result;
        for (const auto& sourceAccountId : it->second) {
            auto sourceAccount = FindAccount(sourceAccountId);
            if (!sourceAccount) {
                YT_TLOG_ALERT("Invalid account is used as backup source account")
                    .With("BackupSourceAccountId", sourceAccountId)
                    .With("BackupAccountId", account->GetId());
                continue;
            }
            if (!IsObjectActive(sourceAccount)) {
                YT_TLOG_ALERT("Non active account is used as backup source account")
                    .With("BackupSourceAccountId", sourceAccountId)
                    .With("BackupAccountId", account->GetId());
                continue;
            }
            result.push_back(sourceAccount->GetName());
        }
        return result;
    }

    void ValidateAccountRemoval(const TAccount* account) const override
    {
        auto it = BackupSourceAccountsMap_.find(account->GetId());
        if (it != BackupSourceAccountsMap_.end()) {
            THROW_ERROR_EXCEPTION("Account is used as backup account for %v accounts", it->second.size());
        }
    }

    void UpdateTransactionResourceUsage(
        const TChunk* chunk,
        const TChunkRequisition& requisition,
        i64 delta) override
    {
        YT_ASSERT(chunk->IsStaged());
        YT_ASSERT(chunk->IsDiskSizeFinal());

        auto stagingTransaction = chunk->GetStagingTransaction();

        auto chargeTransaction = [&] (TAccount* account, int mediumIndex, i64 chunkCount, i64 diskSpace, i64 /*chunkMasterMemoryUsage*/, bool /*committed*/) {
            auto* transactionUsage = GetTransactionAccountUsage(stagingTransaction, account);
            transactionUsage->AddToMediumDiskSpace(mediumIndex, diskSpace);
            transactionUsage->SetChunkCount(transactionUsage->GetChunkCount() + chunkCount);
        };

        ComputeChunkResourceDelta(chunk, requisition, delta, chargeTransaction);
    }

    void ResetMasterMemoryUsage(TCypressNode* node)
    {
        auto* account = node->Account().Get();
        YT_VERIFY(IsObjectAlive(account));

        auto chargedMasterMemoryUsage = ChargeMasterMemoryUsage(
            account,
            TDetailedMasterMemory(),
            node->ChargedDetailedMasterMemoryUsage());
        YT_ASSERT(chargedMasterMemoryUsage == TDetailedMasterMemory());
        node->ChargedDetailedMasterMemoryUsage() = chargedMasterMemoryUsage;

        auto nodeType = node->GetType();
        if (IsSchemafulType(nodeType)) {
            // NB: This may also be a replicated table.
            const auto& cypressManager = Bootstrap_->GetCypressManager();
            const auto& handler = cypressManager->FindHandler(nodeType);
            if (auto* schema = handler->FindSchema(node)) {
                UpdateMasterMemoryUsage(schema, account, -1);
            }
        }
    }

    void UpdateMasterMemoryUsage(TCypressNode* node, bool accountChanged) override
    {
        auto* account = node->Account().Get();
        if (!account) {
            return;
        }

        YT_VERIFY(IsObjectAlive(account));

        const auto& cypressManager = Bootstrap_->GetCypressManager();
        const auto& typeHandler = cypressManager->GetHandler(node);
        auto detailedMasterMemoryUsage = node->GetDetailedMasterMemoryUsage();
        auto staticMasterMemoryUsage = typeHandler->GetStaticMasterMemoryUsage();
        detailedMasterMemoryUsage[EMasterMemoryType::Nodes] += staticMasterMemoryUsage;

        auto chargedMasterMemoryUsage = ChargeMasterMemoryUsage(
            account,
            detailedMasterMemoryUsage,
            node->ChargedDetailedMasterMemoryUsage());
        YT_ASSERT(chargedMasterMemoryUsage == detailedMasterMemoryUsage);
        node->ChargedDetailedMasterMemoryUsage() = chargedMasterMemoryUsage;

        auto nodeType = node->GetType();
        if (accountChanged && IsSchemafulType(nodeType)) {
            // NB: This may also be a replicated table.
            const auto& cypressManager = Bootstrap_->GetCypressManager();
            const auto& handler = cypressManager->FindHandler(nodeType);
            if (auto* schema = handler->FindSchema(node)) {
                UpdateMasterMemoryUsage(schema, account, 1);
            }
        }
    }

    void DecreaseMasterMemoryUsage(TMasterTableSchema* schema, TAccount* account, int delta)
    {
        YT_VERIFY(IsObjectAlive(account));

        // See IncreaseMasterMemoryUsage.
        if (account->GetLifeStage() >= EObjectLifeStage::RemovalPreCommitted) {
            return;
        }

        if (schema->UnrefBy(account, delta)) {
            TDetailedMasterMemory currentMasterMemoryUsage; // Leaving empty.

            TDetailedMasterMemory chargedMasterMemoryUsage;
            chargedMasterMemoryUsage[EMasterMemoryType::Schemas] += schema->GetChargedMasterMemoryUsage(account);

            chargedMasterMemoryUsage = ChargeMasterMemoryUsage(account, currentMasterMemoryUsage, chargedMasterMemoryUsage);
            YT_ASSERT(chargedMasterMemoryUsage == currentMasterMemoryUsage);

            schema->SetChargedMasterMemoryUsage(
                account,
                chargedMasterMemoryUsage[EMasterMemoryType::Schemas]);
        }
    }

    void IncreaseMasterMemoryUsage(TMasterTableSchema* schema, TAccount* account, int delta, bool recomputingMasterMemory = false)
    {
        YT_VERIFY(IsObjectAlive(account));

        // This is a bit fragile and merits some explanation.
        //
        // Accounts are removed in a two-phase way. This means that an account
        // may be, strictly speaking, alive (have positive reference counter)
        // but not active (have life stage >= RemovalStarted). The question is:
        // when should the RefBy below be allowed to strong-ref the account and
        // when shouldn't it be?
        //
        // Ideally, we would've liked to forbid strong-referencing an account
        // the moment its removal starts. But that would break ref-unref balance
        // (we may ref an account while it's still active and then fail to
        // perform the corresponding unref once it no longer is).
        //
        // On the other hand, allowing to ref an account regardless of its life
        // stage also leads to trouble. There's a very useful alert that checks
        // that, upon the end of the two-phase removal protocol, the account has
        // zero reference counter (see TObjectManager::DoRemoveObject). It would
        // be a bad (and dangerous) idea to disable that alert.
        //
        // (One particular way of getting here with an account in the process
        // removal is requisition updates. By their nature, these updates are
        // asynchronous, and they may be triggered by events having nothing to
        // do with the account in question. An account may just happen to be
        // mentioned by the requisition being updated.)
        //
        // The trick, then, is to come up with a deterministic criterion for
        // starting to ignore an account here. The check below works because an
        // account only enters the RemovalPreCommitted life stage when it's ref
        // counter gets to 1. From that moment on, it should not be
        // strong-referenced again and we should ignore it here.
        if (account->GetLifeStage() >= EObjectLifeStage::RemovalPreCommitted) {
            return;
        }

        if (recomputingMasterMemory || schema->RefBy(account, delta)) {
            TDetailedMasterMemory currentMasterMemoryUsage;
            currentMasterMemoryUsage[EMasterMemoryType::Schemas] += schema->GetMasterMemoryUsage(account);

            TDetailedMasterMemory chargedMasterMemoryUsage;
            chargedMasterMemoryUsage[EMasterMemoryType::Schemas] += schema->GetChargedMasterMemoryUsage(account);

            chargedMasterMemoryUsage = ChargeMasterMemoryUsage(account, currentMasterMemoryUsage, chargedMasterMemoryUsage);
            YT_ASSERT(chargedMasterMemoryUsage == currentMasterMemoryUsage);
            schema->SetChargedMasterMemoryUsage(
                account,
                chargedMasterMemoryUsage[EMasterMemoryType::Schemas]);
        }
    }

    void UpdateMasterMemoryUsage(TMasterTableSchema* schema, TAccount* account, int delta) override
    {
        if (delta == 0 || !schema) {
            return;
        }

        if (delta > 0) {
            IncreaseMasterMemoryUsage(schema, account, delta);
        } else {
            DecreaseMasterMemoryUsage(schema, account, -delta);
        }
    }

    [[nodiscard]] TDetailedMasterMemory ChargeMasterMemoryUsage(
        TAccount* account,
        const TDetailedMasterMemory& currentDetailedMasterMemoryUsage,
        const TDetailedMasterMemory& chargedDetailedMasterMemoryUsage)
    {
        auto delta = currentDetailedMasterMemoryUsage - chargedDetailedMasterMemoryUsage;
        YT_TLOG_TRACE("Updating master memory usage")
            .With("Account", account->GetName())
            .With("MasterMemoryUsage", account->DetailedMasterMemoryUsage())
            .With("Delta", delta);

        ChargeAccountAncestry(
            account,
            [&] (TAccount* account) {
                account->DetailedMasterMemoryUsage() += delta;
            });

        if (account->DetailedMasterMemoryUsage().IsNegative()) {
            YT_TLOG_ALERT("Master memory usage is negative")
                .With("Account", account->GetName())
                .With("MasterMemoryUsage", account->DetailedMasterMemoryUsage());
        }

        return currentDetailedMasterMemoryUsage;
    }

    void ResetTransactionAccountResourceUsage(TTransaction* transaction) override
    {
        transaction->AccountResourceUsage().clear();
    }

    void RecomputeTransactionAccountResourceUsage(TTransaction* transaction) override
    {
        RecomputeTransactionResourceUsage(transaction);
    }

    void RecomputeTransactionResourceUsage(TTransaction* transaction)
    {
        ResetTransactionAccountResourceUsage(transaction);

        auto addNodeResourceUsage = [&] (const TCypressNode* node) {
            if (node->IsExternal()) {
                return;
            }
            auto* account = node->Account().Get();
            auto* transactionUsage = GetTransactionAccountUsage(transaction, account);
            *transactionUsage += node->GetDeltaResourceUsage();
        };

        for (auto node : transaction->BranchedNodes()) {
            addNodeResourceUsage(node);
        }
        for (auto node : transaction->StagedNodes()) {
            addNodeResourceUsage(node);
        }
    }

    void SetAccount(
        TCypressNode* node,
        TAccount* newAccount,
        TTransaction* transaction) noexcept override
    {
        YT_VERIFY(node);
        YT_VERIFY(newAccount);
        YT_VERIFY(node->IsTrunk() == !transaction);

        auto* oldAccount = node->Account().Get();
        YT_VERIFY(!oldAccount || !transaction);

        if (oldAccount == newAccount) {
            return;
        }

        const auto& cypressManager = Bootstrap_->GetCypressManager();

        if (oldAccount) {
            if (auto shard = node->GetShard()) {
                cypressManager->UpdateShardNodeCount(shard, oldAccount, -1);
            }
            UpdateAccountNodeCountUsage(node, oldAccount, nullptr, -1);
            ResetMasterMemoryUsage(node);
            node->Account().Reset();
        }

        if (auto shard = node->GetShard()) {
            cypressManager->UpdateShardNodeCount(shard, newAccount, +1);
        }
        UpdateAccountNodeCountUsage(node, newAccount, transaction, +1);
        node->Account().Assign(newAccount);
        UpdateMasterMemoryUsage(node, /*accountChanged*/ true);
        UpdateAccountTabletResourceUsage(node, oldAccount, true, newAccount, !transaction);
    }

    void ResetAccount(TCypressNode* node) override
    {
        auto* account = node->Account().Get();
        if (!account) {
            return;
        }

        ResetMasterMemoryUsage(node);

        UpdateAccountNodeCountUsage(node, account, node->GetTransaction(), -1);
        UpdateAccountTabletResourceUsage(node, account, !node->GetTransaction(), nullptr, false);

        node->Account().Reset();
    }

    void UpdateAccountNodeCountUsage(TCypressNode* node, TAccount* account, TTransaction* transaction, i64 delta)
    {
        if (node->IsExternal()) {
            return;
        }

        auto resources = TClusterResources()
            .SetNodeCount(node->GetDeltaResourceUsage().GetNodeCount()) * delta;

        ChargeAccountAncestry(
            account,
            [&] (TAccount* account) {
                auto statisticsDelta = TAccountStatistics(resources, TClusterResources());

                IncreaseLocalAndClusterAccountStatistics(account, statisticsDelta);
            });

        if (transaction) {
            auto* transactionUsage = GetTransactionAccountUsage(transaction, account);
            *transactionUsage += resources;
        } else {
            ChargeAccountAncestry(
                account,
                [&] (TAccount* account) {
                    auto statisticsDelta = TAccountStatistics(TClusterResources(), resources);

                    IncreaseLocalAndClusterAccountStatistics(account, statisticsDelta);
                });
        }
    }

    void UpdateAccountTabletResourceUsage(TCypressNode* node, TAccount* oldAccount, bool oldCommitted, TAccount* newAccount, bool newCommitted)
    {
        if (node->IsExternal()) {
            return;
        }

        auto resources = ConvertToClusterResources(node->GetTabletResourceUsage());

        UpdateTabletResourceUsage(oldAccount, -resources, oldCommitted);
        UpdateTabletResourceUsage(newAccount, resources, newCommitted);
    }

    void UpdateTabletResourceUsage(TCypressNode* node, const TClusterResources& resourceUsageDelta) override
    {
        UpdateTabletResourceUsage(node->Account().Get(), resourceUsageDelta, node->IsTrunk());
    }

    void UpdateTabletResourceUsage(TAccount* account, const TClusterResources& resourceUsageDelta, bool committed)
    {
        if (!account) {
            return;
        }

        YT_ASSERT(resourceUsageDelta.GetNodeCount() == 0);
        YT_ASSERT(resourceUsageDelta.GetChunkCount() == 0);
        for (auto [mediumIndex, diskUsage] : resourceUsageDelta.DiskSpace()) {
            YT_ASSERT(diskUsage == 0);
        }
        YT_ASSERT(resourceUsageDelta.DetailedMasterMemory().IsZero());

        ChargeAccountAncestry(
            account,
            [&] (TAccount* account) {
                auto statisticsDelta = TAccountStatistics(
                    resourceUsageDelta,
                    committed ? resourceUsageDelta : TClusterResources());

                IncreaseLocalAndClusterAccountStatistics(account, statisticsDelta);
            });
    }

    TAccountResourceUsageLease* CreateAccountResourceUsageLease(const std::string& accountName, TTransactionId transactionId, TObjectId hintId)
    {
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->GetTransactionOrThrow(transactionId);

        auto* account = GetAccountByNameOrThrow(accountName, /*activeLifeStageOnly*/ true);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::AccountResourceUsageLease, hintId);

        auto accountResourceUsageLeaseHolder = TPoolAllocator::New<TAccountResourceUsageLease>(
            id,
            transaction,
            account);
        auto* accountResourceUsageLease = AccountResourceUsageLeaseMap_.Insert(id, std::move(accountResourceUsageLeaseHolder));
        YT_VERIFY(accountResourceUsageLease->RefObject() == 1);

        // NB: lifetime of the lease is bound to the lifetime of the transaction.
        // Therefore we should not call RefObject on the transaction object.
        YT_VERIFY(transaction->AccountResourceUsageLeases().insert(accountResourceUsageLease).second);

        YT_TLOG_DEBUG("Account usage lease created")
            .With("Id", accountResourceUsageLease->GetId())
            .With("Account", accountResourceUsageLease->Account()->GetName())
            .With("TransactionId", accountResourceUsageLease->GetTransaction()->GetId());

        return accountResourceUsageLease;
    }

    void ZombifyAccountResourceUsageLease(TAccountResourceUsageLease* accountResourceUsageLease)
    {
        auto accountResourceUsageLeaseId = accountResourceUsageLease->GetId();

        DoUpdateAccountResourceUsageLease(accountResourceUsageLease, TClusterResources());

        auto transaction = accountResourceUsageLease->GetTransaction();
        EraseOrCrash(transaction->AccountResourceUsageLeases(), accountResourceUsageLease);

        accountResourceUsageLease->SetTransaction(nullptr);

        YT_TLOG_DEBUG("Account resource usage lease zombified")
            .With("LeaseId", accountResourceUsageLeaseId);
    }

    void DestroySubject(TSubject* subject)
    {
        for (auto group : subject->MemberOf()) {
            YT_VERIFY(group->Members().erase(subject) == 1);
        }
        subject->MemberOf().clear();
        subject->RecursiveMemberOf().clear();

        for (const auto& alias : subject->Aliases()) {
            YT_VERIFY(SubjectAliasMap_.erase(alias) == 1);
        }

        for (auto [object, counter] : subject->LinkedObjects()) {
            for (auto acd : ListAcds(object)) {
                acd.AsMutable()->OnSubjectDestroyed(subject, GuestUser_);
            }
        }
        subject->LinkedObjects().clear();
    }

    TUser* CreateUser(const std::string& name, TObjectId hintId)
    {
        ValidateSubjectName(name);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::User, hintId);
        auto* user = DoCreateUser(id, name);

        DoAddMember(UsersGroup_, user);
        MaybeRecomputeMembershipClosure();

        user->SetLastSeenTime(GetCurrentMutationContext()->GetTimestamp());

        YT_TLOG_DEBUG("User created")
            .With("User", name);
        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::UserCreated)
            .Item("name").Value(user->GetName());

            return user;
    }

    void DestroyUser(TUser* user)
    {
        YT_VERIFY(UserNameMap_.erase(user->GetName()) == 1);
        DestroySubject(user);

        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::UserDestroyed)
            .Item("name").Value(user->GetName());
    }

    TUser* DoFindUserByName(const std::string& name)
    {
        auto it = UserNameMap_.find(name);
        return it == UserNameMap_.end() ? nullptr : it->second;
    }

    TUser* DoFindUserByNameOrAlias(const std::string& name)
    {
        if (auto* user = DoFindUserByName(name)) {
            return user;
        }

        if (auto* subjectByAlias = DoFindSubjectByAlias(name); subjectByAlias && subjectByAlias->IsUser()) {
            return subjectByAlias->AsUser();
        }

        return nullptr;
    }

    void ValidateUserFound(TUser* user, const std::string& name)
    {
        if (!user) {
            THROW_ERROR_EXCEPTION(
                NSecurityClient::EErrorCode::AuthenticationError,
                "No such user %Qv",
                name);
        }
    }

    TUser* FindUserByName(const std::string& name, bool activeLifeStageOnly) override
    {
        auto* user = DoFindUserByName(name);
        if (!user) {
            return user;
        }

        if (activeLifeStageOnly) {
            return IsObjectActive(user) ? user : nullptr;
        } else {
            return user;
        }
    }

    TUser* FindUserByNameOrAlias(const std::string& name, bool activeLifeStageOnly) override
    {
        auto* subjectByAlias = FindSubjectByAlias(name, activeLifeStageOnly);
        if (subjectByAlias && subjectByAlias->IsUser()) {
            return subjectByAlias->AsUser();
        }
        return FindUserByName(name, activeLifeStageOnly);
    }

    TUser* GetUserByNameOrThrow(const std::string& name, bool activeLifeStageOnly) override
    {
        auto* user = DoFindUserByName(name);
        ValidateUserFound(user, name);

        if (activeLifeStageOnly) {
            ValidateObjectActive(user);
        }

        return user;
    }

    TUser* GetUserByNameOrAliasOrThrow(const std::string& name, bool activeLifeStageOnly) override
    {
        auto* user = DoFindUserByNameOrAlias(name);
        ValidateUserFound(user, name);

        if (activeLifeStageOnly) {
            ValidateObjectActive(user);
        }

        return user;
    }

    TUser* GetUserOrThrow(TUserId id) override
    {
        auto* user = FindUser(id);
        if (!IsObjectAlive(user)) {
            THROW_ERROR_EXCEPTION(
                NSecurityClient::EErrorCode::AuthenticationError,
                "No such user %Qv",
                id);
        }
        return user;
    }


    TUser* GetRootUser() override
    {
        return GetBuiltin(RootUser_);
    }

    TUser* GetGuestUser() override
    {
        return GetBuiltin(GuestUser_);
    }

    TUser* GetOwnerUser() override
    {
        return GetBuiltin(OwnerUser_);
    }


    TGroup* CreateGroup(const std::string& name, TObjectId hintId)
    {
        ValidateSubjectName(name);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::Group, hintId);
        auto* group = DoCreateGroup(id, name);
        if (group) {
            YT_TLOG_DEBUG("Group created")
                .With("Group", name);
            LogStructuredEventFluently(Logger(), ELogLevel::Info)
                .Item("event").Value(EAccessControlEvent::GroupCreated)
                .Item("name").Value(name);
        }
        return group;
    }

    void DestroyGroup(TGroup* group)
    {
        YT_VERIFY(GroupNameMap_.erase(group->GetName()) == 1);

        for (auto subject : group->Members()) {
            YT_VERIFY(subject->MemberOf().erase(group) == 1);
        }
        group->Members().clear();

        auto removeFromRecursiveClosure = [&] <typename TSubjectMap> (TSubjectMap& subjectMap) {
            for (auto [subjectId, subject] : subjectMap) {
                subject->RecursiveMemberOf().erase(group);
            }
        };
        removeFromRecursiveClosure(UserMap_);
        removeFromRecursiveClosure(GroupMap_);

        DestroySubject(group);

        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::GroupDestroyed)
            .Item("name").Value(group->GetName());
    }

    TGroup* DoFindGroupByName(const std::string& name)
    {
        if (!GroupNameMapInitialized_) {
            for (auto [_, group] : GroupMap_) {
                if (group->GetName() == name && IsObjectAlive(group)) {
                    return group;
                }
            }
            return nullptr;
        }

        auto it = GroupNameMap_.find(name);
        return it == GroupNameMap_.end() ? nullptr : it->second;
    }

    TGroup* FindGroupByName(const std::string& name)
    {
        return DoFindGroupByName(name);
    }

    TGroup* FindGroupByNameOrAlias(const std::string& name) override
    {
        auto* subjectByAlias = DoFindSubjectByAlias(name);
        if (subjectByAlias && subjectByAlias->IsGroup()) {
            return subjectByAlias->AsGroup();
        }
        return DoFindGroupByName(name);
    }

    TGroup* GetEveryoneGroup() override
    {
        return GetBuiltin(EveryoneGroup_);
    }

    TGroup* GetUsersGroup() override
    {
        return GetBuiltin(UsersGroup_);
    }

    TGroup* GetSuperusersGroup() override
    {
        return GetBuiltin(SuperusersGroup_);
    }

    TGroup* GetAdminsGroup() override
    {
        return GetBuiltin(AdminsGroup_);
    }


    TSubject* FindSubject(TSubjectId id) override
    {
        auto* user = FindUser(id);
        if (IsObjectAlive(user)) {
            return user;
        }
        auto* group = FindGroup(id);
        if (IsObjectAlive(group)) {
            return group;
        }
        return nullptr;
    }

    TSubject* GetSubjectOrThrow(TSubjectId id) override
    {
        auto* subject = FindSubject(id);
        if (!IsObjectAlive(subject)) {
            THROW_ERROR_EXCEPTION(
                NSecurityClient::EErrorCode::NoSuchSubject,
                "No such subject %v",
                id);
        }
        return subject;
    }

    TNetworkProject* CreateNetworkProject(const std::string& name, TObjectId hintId)
    {
        if (FindNetworkProjectByName(name)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Network project %Qv already exists",
                name);
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::NetworkProject, hintId);
        auto* networkProject = DoCreateNetworkProject(id, name);
        YT_TLOG_DEBUG("Network project created")
            .With("NetworkProject", name);
        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::NetworkProjectCreated)
            .Item("name").Value(networkProject->GetName());
        return networkProject;
    }

    void DestroyNetworkProject(TNetworkProject* networkProject)
    {
        YT_VERIFY(NetworkProjectNameMap_.erase(networkProject->GetName()) == 1);

        YT_TLOG_DEBUG("Network project destroyed")
            .With("NetworkProject", networkProject->GetName());
        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::NetworkProjectDestroyed)
            .Item("name").Value(networkProject->GetName());
    }

    TSubject* DoFindSubjectByAlias(const std::string& alias)
    {
        auto it = SubjectAliasMap_.find(alias);
        return it == SubjectAliasMap_.end() ? nullptr : it->second;
    }

    TSubject* FindSubjectByAlias(const std::string& alias, bool activeLifeStageOnly)
    {
        auto* subject = DoFindSubjectByAlias(alias);
        if (!subject) {
            return subject;
        }

        if (activeLifeStageOnly) {
            return IsObjectActive(subject) ? subject : nullptr;
        } else {
            return subject;
        }
    }

    TSubject* FindSubjectByNameOrAlias(const std::string& name, bool activeLifeStageOnly) override
    {
        auto* user = FindUserByName(name, activeLifeStageOnly);
        if (user) {
            return user;
        }

        auto* group = FindGroupByName(name);
        if (group) {
            return group;
        }

        auto* subjectByAlias = FindSubjectByAlias(name, activeLifeStageOnly);
        if (subjectByAlias) {
            return subjectByAlias;
        }

        return nullptr;
    }

    TSubject* GetSubjectByNameOrAliasOrThrow(const std::string& name, bool activeLifeStageOnly) override
    {
        auto validateLifeStage = [&] (TSubject* subject) {
            if (activeLifeStageOnly) {
                ValidateObjectActive(subject);
            }
        };

        auto* user = DoFindUserByName(name);
        if (user) {
            validateLifeStage(user);
            return user;
        }

        auto* group = DoFindGroupByName(name);
        if (group) {
            return group;
        }

        auto* subjectByAlias = DoFindSubjectByAlias(name);
        if (subjectByAlias) {
            validateLifeStage(subjectByAlias);
            return subjectByAlias;
        }

        THROW_ERROR_EXCEPTION(
            NSecurityClient::EErrorCode::NoSuchSubject,
            "No such subject %Qv",
            name);
    }

    TNetworkProject* FindNetworkProjectByName(const std::string& name) override
    {
        auto it = NetworkProjectNameMap_.find(name);
        return it == NetworkProjectNameMap_.end() ? nullptr : it->second;
    }

    void RenameNetworkProject(NYT::NSecurityServer::TNetworkProject* networkProject, const std::string& newName) override
    {
        if (FindNetworkProjectByName(newName)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Network project %Qv already exists",
                newName);
        }

        YT_VERIFY(NetworkProjectNameMap_.erase(networkProject->GetName()) == 1);
        YT_VERIFY(NetworkProjectNameMap_.emplace(newName, networkProject).second);

        YT_TLOG_DEBUG("Network project renamed")
            .With("NetworkProjectId", networkProject->GetId())
            .With("OldName", networkProject->GetName())
            .With("NewName", newName);

        networkProject->SetName(newName);
    }

    TProxyRole* CreateProxyRole(const std::string& name, NApi::EProxyKind proxyKind, TObjectId hintId)
    {
        if (ProxyRoleNameMaps_[proxyKind].contains(name)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Proxy role %Qv with proxy kind %Qlv already exists",
                name,
                proxyKind);
        }

        if (name.empty()) {
            THROW_ERROR_EXCEPTION("Proxy role name cannot be empty");
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::ProxyRole, hintId);
        auto* proxyRole = DoCreateProxyRole(id, name, proxyKind);

        YT_TLOG_DEBUG("Proxy role created")
            .With("Name", name)
            .With("ProxyKind", proxyKind);
        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::ProxyRoleCreated)
            .Item("name").Value(name)
            .Item("proxy_kind").Value(proxyKind);

        return proxyRole;
    }

    void DestroyProxyRole(TProxyRole* proxyRole)
    {
        auto name = proxyRole->GetName();
        auto proxyKind = proxyRole->GetProxyKind();

        YT_VERIFY(ProxyRoleNameMaps_[proxyKind].erase(name) == 1);

        YT_TLOG_DEBUG("Proxy role destroyed")
            .With("Name", name)
            .With("ProxyKind", proxyKind);
        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::ProxyRoleDestroyed)
            .Item("name").Value(name)
            .Item("proxy_kind").Value(proxyKind);
    }

    const THashMap<std::string, TProxyRole*>& GetProxyRolesWithProxyKind(NApi::EProxyKind proxyKind) const override
    {
        return ProxyRoleNameMaps_[proxyKind];
    }

    void AddMember(TGroup* group, TSubject* member, bool ignoreExisting) override
    {
        ValidateMembershipUpdate(group, member);

        if (group->Members().find(member) != group->Members().end()) {
            if (ignoreExisting) {
                return;
            }
            THROW_ERROR_EXCEPTION(
                NSecurityClient::EErrorCode::AlreadyPresentInGroup,
                "Member %Qv is already present in group %Qv",
                member->GetName(),
                group->GetName());
        }

        if (member->GetType() == EObjectType::Group) {
            auto* memberGroup = member->AsGroup();
            if (group == memberGroup || group->RecursiveMemberOf().find(memberGroup) != group->RecursiveMemberOf().end()) {
                THROW_ERROR_EXCEPTION("Adding group %Qv to group %Qv would produce a cycle",
                    memberGroup->GetName(),
                    group->GetName());
            }
        }

        DoAddMember(group, member);
        MaybeRecomputeMembershipClosure();

        YT_TLOG_DEBUG("Group member added")
            .With("Group", group->GetName())
            .With("Member", member->GetName());

        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::MemberAdded)
            .Item("group_name").Value(group->GetName())
            .Item("member_type").Value(member->GetType())
            .Item("member_name").Value(member->GetName());
    }

    void RemoveMember(TGroup* group, TSubject* member, bool force) override
    {
        ValidateMembershipUpdate(group, member);

        if (group->Members().find(member) == group->Members().end()) {
            if (force) {
                return;
            }
            THROW_ERROR_EXCEPTION("Member %Qv is not present in group %Qv",
                member->GetName(),
                group->GetName());
        }

        DoRemoveMember(group, member);
        MaybeRecomputeMembershipClosure();

        YT_TLOG_DEBUG("Group member removed")
            .With("Group", group->GetName())
            .With("Member", member->GetName());

        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::MemberRemoved)
            .Item("group_name").Value(group->GetName())
            .Item("member_type").Value(member->GetType())
            .Item("member_name").Value(member->GetName());
    }

    void RenameSubject(TSubject* subject, const std::string& newName) override
    {
        ValidateSubjectName(newName);

        switch (subject->GetType()) {
            case EObjectType::User:
                YT_VERIFY(UserNameMap_.erase(subject->GetName()) == 1);
                YT_VERIFY(UserNameMap_.emplace(newName, subject->AsUser()).second);
                break;

            case EObjectType::Group:
                YT_VERIFY(GroupNameMap_.erase(subject->GetName()) == 1);
                YT_VERIFY(GroupNameMap_.emplace(newName, subject->AsGroup()).second);
                break;

            default:
                YT_ABORT();
        }

        LogStructuredEventFluently(Logger(), ELogLevel::Info)
            .Item("event").Value(EAccessControlEvent::SubjectRenamed)
            .Item("subject_type").Value(subject->GetType())
            .Item("old_name").Value(subject->GetName())
            .Item("new_name").Value(newName);

        subject->SetName(newName);

        // Update the Sequoia ACL table entries.
        for (auto [object, _] : subject->LinkedObjects()) {
            for (auto acd : ListAcds(object)) {
                OnObjectAcdUpdated(acd.Underlying());
            }
        }
    }

    TWrappedAccessControlDescriptorPtr FindAcd(TObject* object) override
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        const auto& handler = objectManager->GetHandler(object);
        return handler->FindAcd(object);
    }

    TWrappedAcdList ListAcds(TObject* object)
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        const auto& handler = objectManager->GetHandler(object);
        return handler->ListAcds(object);
    }

    TWrappedAccessControlDescriptorPtr GetAcd(TObject* object) override
    {
        auto acd = FindAcd(object);
        YT_VERIFY(acd);
        return acd;
    }

    TAccessControlList GetEffectiveAcl(NObjectServer::TObject* object, bool skipFirstObject) override
    {
        TAccessControlList result;
        const auto& objectManager = Bootstrap_->GetObjectManager();
        int depth = 0;
        while (object) {
            const auto& handler = objectManager->GetHandler(object);
            auto acd = handler->FindAcd(object);
            if (acd) {
                if (!skipFirstObject) {
                    for (auto entry : acd->Acl().Entries) {
                        auto inheritedMode = GetInheritedInheritanceMode(entry.InheritanceMode, depth);
                        if (inheritedMode) {
                            entry.InheritanceMode = *inheritedMode;
                            result.Entries.push_back(entry);
                        }
                    }
                }
                if (!acd->Inherit()) {
                    break;
                }
            }
            skipFirstObject = false;
            object = handler->GetParent(object);
            ++depth;
        }

        return result;
    }

    void SetAuthenticatedUser(TUser* user) override
    {
        *AuthenticatedUserSlot = user;
    }

    void ResetAuthenticatedUser() override
    {
        *AuthenticatedUserSlot = nullptr;
    }

    TUser* GetAuthenticatedUser() override
    {
        TUser* result = nullptr;

        if (AuthenticatedUserSlot.IsInitialized()) {
            result = *AuthenticatedUserSlot;
        }

        return result ? result : RootUser_;
    }

    bool IsSafeMode() const override
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->EnableSafeMode;
    }

    bool HasColumnarAce(TObject* object) const override
    {
        TAceIterator aceIter(
            Bootstrap_->GetObjectManager().Get(),
            object,
            /*firstObjectAcdOverride*/ {});

        auto aceEndIter = TAceIterator();

        for (; aceIter != aceEndIter; ++aceIter) {
            auto value = *aceIter;
            auto* currentAce = value.Ace;
            if (currentAce->Columns) {
                return true;
            }
        }
        return false;
    }

    bool HasRowLevelAce(TObject* object) const override
    {
        TAceIterator aceIter(
            Bootstrap_->GetObjectManager().Get(),
            object,
            /*firstObjectAcdOverride*/ {});

        auto aceEndIter = TAceIterator();

        for (; aceIter != aceEndIter; ++aceIter) {
            auto value = *aceIter;
            auto* currentAce = value.Ace;
            if (currentAce->RowAccessPredicate) {
                return true;
            }
        }
        return false;
    }

    TPermissionCheckResponse CheckPermission(
        TObject* object,
        TUser* user,
        EPermission permission,
        TPermissionCheckOptions options = {}) override
    {
        TWallTimer checkPermissionTimer;

        YT_TLOG_ALERT_IF(user->GetPendingRemoval(), "User pending for removal was mentioned in permission check for object")
            .With("User", user->GetName())
            .With("ObjectId", object->GetId());

        if (IsVersionedType(object->GetType()) && object->IsForeign()) {
            YT_TLOG_DEBUG("Checking permission for a versioned foreign object")
                .With("ObjectId", object->GetId());
        }

        if (permission == EPermission::FullRead) {
            if (options.Columns) {
                THROW_ERROR_EXCEPTION(
                    "Cannot specify columns for %Qlv permission check",
                    permission)
                    .With("columns", options.Columns);
            }
            const auto& objectManager = Bootstrap_->GetObjectManager();
            const auto& handler = objectManager->GetHandler(object);
            options.Columns = handler->ListColumns(object);
        }

        TPermissionChecker checker(
            this,
            user,
            permission,
            &options);

        if (!checker.ShouldProceed()) {
            return std::move(checker).GetResponse();
        }

        auto* owner = GetObjectOwner(object, options.FirstObjectAcdOverride.Owner());

        TWallTimer aclIterationTimer;

        auto* currentObject = object;
        int currentDepth = 0;

        // Slow lane: check ACLs through the object hierarchy.
        TAceIterator aceIter(
            Bootstrap_->GetObjectManager().Get(),
            object,
            std::move(options.FirstObjectAcdOverride));

        auto aceEndIter = TAceIterator();

        for (; aceIter != aceEndIter; ++aceIter) {
            auto value = *aceIter;
            currentObject = value.Object;
            currentDepth = value.ObjectsTraversed;
            auto* currentAce = value.Ace;

            checker.ProcessAce(*currentAce, owner, currentObject, currentDepth);
            if (!checker.ShouldProceed()) {
                break;
            }
        }

        AclIterationTimeCounter_.Add(aclIterationTimer.GetElapsedTime());

        const auto& cypressManager = Bootstrap_->GetCypressManager();

        // XXX(shakurov): YT-3005, YT-10896: remove this workaround.
        if (aceIter.GetStopCause() == EAceIteratorStopCause::NoParent &&
            IsVersionedType(currentObject->GetType()) &&
            !cypressManager->IsShardRoot(currentObject))
        {
            auto permissions = EPermissionSet(EPermission::Read);
            // TODO(danilalexeev): YT-18520. Support access control to dynamic tables.
            if (currentObject->IsSequoia()) {
                permissions |= EPermission::Mount;
            }

            checker.ProcessAce(
                TAccessControlEntry(
                    ESecurityAction::Allow,
                    GetEveryoneGroup(),
                    permissions),
                owner,
                currentObject,
                currentDepth);
        }

        CheckPermissionTimeCounter_.Add(checkPermissionTimer.GetElapsedTime());
        auto response = std::move(checker).GetResponse();

        YT_TLOG_ERROR_IF(
            response.Action == ESecurityAction::Allow && response.DeniedColumnResult,
            "Checking all ACE columns would result in unexpected permission denial")
            .With("Permission", permission)
            .With("ObjectId", object->GetId())
            .With("SubjectName", user->GetName())
            .With("SubjectId", user->GetId())
            .With("DeniedById", response.DeniedColumnResult->ObjectId)
            .With("DeniedForId", response.DeniedColumnResult->SubjectId);

        return response;
    }

    TSubject* GetObjectOwner(
        TObject* object,
        const std::optional<TSubject*>& ownerOverride)
    {
        if (!object) {
            return nullptr;
        }

        if (ownerOverride) {
            return *ownerOverride;
        }

        auto acd = FindAcd(object);
        return acd ? acd->GetOwner() : nullptr;
    }

    TPermissionCheckResponse CheckPermission(
        TUser* user,
        EPermission permission,
        const TAccessControlList& acl,
        TPermissionCheckOptions options = {}) override
    {
        TPermissionChecker checker(
            this,
            user,
            permission,
            &options);

        if (!checker.ShouldProceed()) {
            return std::move(checker).GetResponse();
        }

        for (const auto& ace : acl.Entries) {
            checker.ProcessAce(ace, nullptr, nullptr, 0);
            if (!checker.ShouldProceed()) {
                break;
            }
        }

        return std::move(checker).GetResponse();
    }

    bool IsSuperuser(const TUser* user) const override
    {
        // NB: This is also useful for migration when "superusers" is initially created.
        if (user == RootUser_) {
            return true;
        }

        if (user->RecursiveMemberOf().find(SuperusersGroup_) != user->RecursiveMemberOf().end()) {
            return true;
        }

        return false;
    }

    TSuccessfulPermissionValidationResult ValidatePermission(
        TObject* object,
        TUser* user,
        EPermission permission,
        TPermissionCheckOptions options = {}) override
    {
        YT_TLOG_ALERT_IF(user->GetPendingRemoval(), "User pending for removal was mentioned in validating permission for object")
            .With("User", user->GetName())
            .With("ObjectId", object->GetId());

        if (IsPermissionValidationSuppressed()) {
            return {};
        }

        YT_VERIFY(!options.Columns);

        auto response = CheckPermission(object, user, permission, std::move(options));
        if (response.Action == ESecurityAction::Allow) {
            return {
                .HasRowLevelAce = response.HasRowLevelAce,
            };
        }

        TPermissionCheckTarget target;
        target.ObjectId = object->GetId();
        LogAndThrowAuthorizationError(
            target,
            user,
            permission,
            response);

        YT_UNREACHABLE();
    }

    TSuccessfulPermissionValidationResult ValidatePermission(
        TObject* object,
        EPermission permission,
        TPermissionCheckOptions options = {}) override
    {
        return ValidatePermission(
            object,
            GetAuthenticatedUser(),
            permission,
            std::move(options));
    }

    void LogAndThrowAuthorizationError(
        const TPermissionCheckTarget& target,
        TUser* user,
        EPermission permission,
        const TPermissionCheckResult& result) override
    {
        YT_VERIFY(result.Action == ESecurityAction::Deny);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto* object = objectManager->GetObject(target.ObjectId);
        auto handler = objectManager->GetHandler(object);

        auto targetObjectName = FormatPermissionValidationTargetName(target, handler->GetName(object));
        auto targetObjectPath = handler->GetPath(object);

        std::string resultObjectName;
        std::string resultSubjectName;
        if (result.ObjectId && result.SubjectId) {
            auto deniedBy = objectManager->GetObject(result.ObjectId);
            resultObjectName = objectManager->GetHandler(deniedBy)->GetName(deniedBy);

            auto deniedFor = GetSubjectOrThrow(result.SubjectId);
            resultSubjectName = deniedFor->GetName();
        }

        TError error;
        if (IsSafeMode()) {
            error = TError(
                NSecurityClient::EErrorCode::SafeModeEnabled,
                "Access denied for user %Qv: cluster is in safe mode; "
                "check for announces at https://idp.yandex-team.ru/infralenta before reporting any issues",
                user->GetName());
            return ThrowAuthorizationError(
                std::move(error),
                target,
                permission,
                user->GetName(),
                GetDynamicConfig()->FixObjectTypeInAuthorizationError);
        }

        return NSecurityServer::LogAndThrowAuthorizationError(
            Logger(),
            target,
            result,
            permission,
            user->GetName(),
            targetObjectName,
            targetObjectPath,
            resultObjectName,
            resultSubjectName,
            GetDynamicConfig()->FixObjectTypeInAuthorizationError);
    }

    void ValidateResourceUsageIncrease(
        TAccount* account,
        const TClusterResources& delta,
        bool allowRootAccount) override
    {
        if (IsPermissionValidationSuppressed()) {
            return;
        }

        ValidateObjectActive(account);
        if (!allowRootAccount && account == GetRootAccount()) {
            THROW_ERROR_EXCEPTION("Root account cannot be used");
        }

        auto cellTag = Bootstrap_->GetMulticellManager()->GetCellTag();
        const auto& groupManager = Bootstrap_->GetMasterCellGroupManager();
        auto groups = groupManager->GetMasterCellGroupsForCell(cellTag);

        auto* initialAccount = account;
        for (; account; account = account->GetParent()) {
            for (auto* group : groups) {
                ValidateResourceUsageIncreaseForGroup(account, initialAccount, delta, group);
            }
        }
    }

    void ValidateResourceUsageIncreaseForGroup(
        TAccount* account,
        TAccount* initialAccount,
        const TClusterResources& delta,
        const TMasterCellGroup* group,
        const TCellToStatistics* multicellStatisticsDelta = nullptr)
    {
        auto groupId = group->GetId();
        const auto& resourceLimits = account->CellGroupToResourceLimits();
        auto limitsIt = resourceLimits.find(groupId);
        if (limitsIt == resourceLimits.end()) {
            return;
        }

        const auto& limits = limitsIt->second;
        const auto& dynamicConfig = GetDynamicConfig();
        const auto& statistics = account->GetStatistics(groupId);
        const auto& usage = statistics.ResourceUsage;
        const auto& committedUsage = statistics.CommittedResourceUsage;

        auto throwOverdraftError = [&] (
            const std::string& resourceType,
            const auto& usage,
            const auto& increase,
            const auto& limit,
            const TMedium* medium = nullptr)
        {
            auto errorMessage = Format(
                "%v %Qv is over %v limit%v%v",
                account == initialAccount
                    ? "Account"
                    : account == initialAccount->GetParent()
                        ? "Parent account"
                        : "Ancestor account",
                account->GetName(),
                resourceType,
                medium
                    ? Format(" in medium %Qv", medium->GetName())
                    : TString(),
                account != initialAccount
                    ? Format(" (while validating account %Qv)", initialAccount->GetName())
                    : TString());

            THROW_ERROR_EXCEPTION(
                NSecurityClient::EErrorCode::AccountLimitExceeded, std::move(errorMessage), TError::DisableFormat)
                .With("master_cell_group", group->GetName())
                .With("usage", usage)
                .With("increase", increase)
                .With("limit", limit.ToUnderlying());
        };

        auto validateMasterMemoryIncrease = [&] {
            auto totalMasterMemoryDelta = delta.GetTotalMasterMemory();
            if (!dynamicConfig->EnableMasterMemoryUsageValidation || totalMasterMemoryDelta <= 0) {
                return;
            }
            const auto& multicellStatistics = account->CellToStatistics();

            auto validateCellMasterMemoryIncrease = [&] (TCellTag cellTag, i64 cellMasterMemoryDelta) {
                if (cellMasterMemoryDelta <= 0) {
                    return;
                }

                const auto& perCellLimit = limits.MasterMemory().PerCell;
                auto cellLimitsIt = perCellLimit.find(cellTag);
                auto multicellStatisticsIt = multicellStatistics.find(cellTag);
                if (cellLimitsIt != perCellLimit.end() && multicellStatisticsIt != multicellStatistics.end()) {
                    auto cellTotalMasterMemory = multicellStatisticsIt->second.ResourceUsage.GetTotalMasterMemory();
                    if (TLimit64(cellTotalMasterMemory + cellMasterMemoryDelta) > cellLimitsIt->second) {
                        throwOverdraftError(
                            Format("cell %v master memory", cellTag),
                            cellTotalMasterMemory,
                            cellMasterMemoryDelta,
                            cellLimitsIt->second);
                    }
                }
            };

            // Ordinary operations affect the local cell; attaching an account moves usage from all cells.
            i64 chunkHostMasterMemoryDelta;
            if (multicellStatisticsDelta) {
                for (const auto& [cellTag, cellStatistics] : SortHashMapByKeys(*multicellStatisticsDelta)) {
                    if (group->Contains(cellTag)) {
                        validateCellMasterMemoryIncrease(cellTag, cellStatistics.ResourceUsage.GetTotalMasterMemory());
                    }
                }
                chunkHostMasterMemoryDelta = delta.GetChunkHostCellMasterMemory();
            } else {
                auto cellTag = Bootstrap_->GetMulticellManager()->GetCellTag();
                validateCellMasterMemoryIncrease(cellTag, totalMasterMemoryDelta);
                chunkHostMasterMemoryDelta = IsChunkHostCell_ ? totalMasterMemoryDelta : 0;
            }

            if (chunkHostMasterMemoryDelta > 0) {
                auto chunkHostCellMasterMemory = usage.GetChunkHostCellMasterMemory();
                if (TLimit64(chunkHostCellMasterMemory + chunkHostMasterMemoryDelta) >
                    limits.MasterMemory().ChunkHost)
                {
                    throwOverdraftError(
                        "chunk host master memory",
                        chunkHostCellMasterMemory,
                        chunkHostMasterMemoryDelta,
                        limits.MasterMemory().ChunkHost);
                }
            }

            auto masterMemoryUsage = usage.GetTotalMasterMemory();
            if (TLimit64(masterMemoryUsage + totalMasterMemoryDelta) > limits.MasterMemory().Total) {
                throwOverdraftError(
                    "master memory",
                    masterMemoryUsage,
                    totalMasterMemoryDelta,
                    limits.MasterMemory().Total);
            }
        };

        for (auto [index, deltaSpace] : SortHashMapByKeys(delta.DiskSpace())) {
            auto usageSpace = GetOrDefault(usage.DiskSpace(), index);
            auto limitsSpace = limits.DiskSpace().GetOrDefault(index);

            if (TLimit64(usageSpace + deltaSpace) > limitsSpace) {
                const auto& chunkManager = Bootstrap_->GetChunkManager();
                const auto* medium = chunkManager->GetMediumByIndex(index);

                throwOverdraftError("disk space", usageSpace, deltaSpace, limitsSpace, medium);
            }
        }
        // Branched nodes are usually "paid for" by the originating node's
        // account, which is wrong, but can't be easily avoided. To mitigate the
        // issue, only committed node count is checked here. All this does is
        // effectively ignores non-trunk nodes, which constitute the majority of
        // problematic nodes.
        if (delta.GetNodeCount() > 0 &&
            TLimit64(committedUsage.GetNodeCount() + delta.GetNodeCount()) > limits.GetNodeCount())
        {
            throwOverdraftError(
                "Cypress node count",
                committedUsage.GetNodeCount(),
                delta.GetNodeCount(),
                limits.GetNodeCount());
        }
        if (delta.GetChunkCount() > 0 &&
            TLimit64(usage.GetChunkCount() + delta.GetChunkCount()) > limits.GetChunkCount())
        {
            throwOverdraftError("chunk count", usage.GetChunkCount(), delta.GetChunkCount(), limits.GetChunkCount());
        }

        if (dynamicConfig->EnableTabletResourceValidation) {
            if (delta.GetTabletCount() > 0 &&
                TLimit32(usage.GetTabletCount() + delta.GetTabletCount()) > limits.GetTabletCount())
            {
                throwOverdraftError(
                    "tablet count",
                    usage.GetTabletCount(),
                    delta.GetTabletCount(),
                    limits.GetTabletCount());
            }
            if (delta.GetTabletStaticMemory() > 0 &&
                TLimit64(usage.GetTabletStaticMemory() + delta.GetTabletStaticMemory()) > limits.GetTabletStaticMemory())
            {
                throwOverdraftError(
                    "tablet static memory",
                    usage.GetTabletStaticMemory(),
                    delta.GetTabletStaticMemory(),
                    limits.GetTabletStaticMemory());
            }
        }

        validateMasterMemoryIncrease();
    }

    void ValidateAttachChildAccount(TAccount* parentAccount, TAccount* childAccount) override
    {
        for (const auto& [groupId, parentLimits] : SortHashMapByKeys(parentAccount->CellGroupToResourceLimits())) {
            const auto& childResourceLimits = childAccount->CellGroupToResourceLimits();
            auto childLimitsIt = childResourceLimits.find(groupId);
            if (childLimitsIt != childResourceLimits.end() && parentLimits.IsViolatedBy(childLimitsIt->second)) {
                ThrowWithDetailedViolatedResources(
                    parentLimits,
                    childLimitsIt->second,
                    "Failed to change account %Qv parent to %Qv: "
                    "child resource limit cannot be above that of its parent",
                    childAccount->GetName(),
                    parentAccount->GetName());
            }
        }

        if (!parentAccount->GetAllowChildrenLimitOvercommit()) {
            TAccountModificationGuard guard(parentAccount, {.ChildToAttach = childAccount});
            if (IsAccountOvercommitted(parentAccount)) {
                ThrowAccountOvercommitted(
                    parentAccount,
                    "Failed to change account %Qv parent to %Qv: "
                    "the sum of children limits cannot be above parent limits",
                    childAccount->GetName(),
                    parentAccount->GetName());
            }
        }

        if (IsPermissionValidationSuppressed()) {
            return;
        }
        ValidateObjectActive(parentAccount);

        const auto& groupManager = Bootstrap_->GetMasterCellGroupManager();
        for (const auto& [groupId, statistics] : SortHashMapByKeys(childAccount->CellGroupToStatistics())) {
            auto* group = groupManager->FindMasterCellGroup(groupId);
            if (!IsObjectAlive(group)) {
                continue;
            }
            for (auto* account = parentAccount; account; account = account->GetParent()) {
                ValidateResourceUsageIncreaseForGroup(
                    account,
                    parentAccount,
                    statistics.ResourceUsage,
                    group,
                    &childAccount->CellToStatistics());
            }
        }
    }

    void SetAccountAllowChildrenLimitOvercommit(
        TAccount* account,
        bool overcommitAllowed) override
    {
        if (!overcommitAllowed && account->GetAllowChildrenLimitOvercommit() &&
            IsAccountOvercommitted(account))
        {
            ThrowAccountOvercommitted(
                account,
                "Failed to disable children limit overcommit for account %Qv because it is currently overcommitted",
                account->GetName());
        }

        account->SetAllowChildrenLimitOvercommit(overcommitAllowed);
    }

    // This is just a glorified for-each, but it's worth giving it a semantic name.
    template <class T>
    void ChargeAccountAncestry(TAccount* account, T&& chargeIndividualAccount)
    {
        for (; account; account = account->GetParent()) {
            chargeIndividualAccount(account);
        }
    }


    void SetUserBanned(TUser* user, bool banned) override
    {
        if (banned && user == RootUser_) {
            THROW_ERROR_EXCEPTION("User %Qv cannot be banned",
                user->GetName());
        }

        if (user->GetBanned() != banned) {
            user->SetBanned(banned);
            if (banned) {
                YT_TLOG_INFO("User is banned")
                    .With("User", user->GetName());
            } else {
                YT_TLOG_INFO("User is no longer banned")
                    .With("User", user->GetName());
            }
        }
    }

    TError CheckUserAccess(TUser* user) override
    {
        YT_TLOG_ALERT_IF(user->GetPendingRemoval(), "User pending for removal was mentioned in check user access")
            .With("User", user->GetName());

        if (user->GetBanned()) {
            return TError(
                NSecurityClient::EErrorCode::UserBanned,
                "User %Qv is banned",
                user->GetName());
        }

        if (user == GetOwnerUser()) {
            return TError(
                NSecurityClient::EErrorCode::AuthenticationError,
                "Cannot authenticate as %Qv",
                user->GetName());
        }

        return {};
    }


    void ChargeUser(TUser* user, const TUserWorkload& workload) override
    {
        VerifyPersistentStateRead();

        if (!IsObjectAlive(user)) {
            return;
        }
        RequestTracker_->ChargeUser(user, workload);
        if (HydraManager_->IsLeader() || HydraManager_->IsFollower() && !HasMutationContext()) {
            UserActivityTracker_->OnUserSeen(user);
        }

        UserCharged_.Fire(user, workload);
    }

    TFuture<void> ThrottleUser(TUser* user, int requestCount, EUserWorkloadType workloadType) override
    {
        return RequestTracker_->ThrottleUserRequest(user, requestCount, workloadType);
    }

    void SetUserRequestRateLimit(TUser* user, int limit, EUserWorkloadType type) override
    {
        RequestTracker_->SetUserRequestRateLimit(user, limit, type);
    }

    void SetUserRequestLimits(TUser* user, TUserRequestLimitsConfigPtr config) override
    {
        RequestTracker_->SetUserRequestLimits(user, std::move(config));
    }

    void SetUserRequestQueueSizeLimit(TUser* user, int limit) override
    {
        RequestTracker_->SetUserRequestQueueSizeLimit(user, limit);
    }

    void SetChunkServiceUserRequestWeightThrottlerConfig(TUser* user, const NConcurrency::TThroughputThrottlerConfigPtr& config) override
    {
        YT_VERIFY(HasMutationContext());
        user->SetChunkServiceUserRequestWeightThrottlerConfig(config);
        UserRequestThrottlerConfigChanged_.Fire(user);
    }

    void SetChunkServiceUserRequestBytesThrottlerConfig(TUser* user, const NConcurrency::TThroughputThrottlerConfigPtr& config) override
    {
        YT_VERIFY(HasMutationContext());
        user->SetChunkServiceUserRequestBytesThrottlerConfig(config);
        UserRequestThrottlerConfigChanged_.Fire(user);
    }

    bool TryIncrementRequestQueueSize(TUser* user) override
    {
        return RequestTracker_->TryIncrementRequestQueueSize(user);
    }

    void DecrementRequestQueueSize(TUser* user) override
    {
        RequestTracker_->DecrementRequestQueueSize(user);
    }

    void IncrementFailedExpirationRequestCount(TUser* user) override
    {
        RequestTracker_->IncrementFailedExpirationRequestCount(user);
    }

    const TSecurityTagsRegistryPtr& GetSecurityTagsRegistry() const override
    {
        return SecurityTagsRegistry_;
    }

    void SetSubjectAliases(TSubject* subject, const std::vector<std::string>& newAliases) override
    {
        THashSet<std::string> uniqueAliases;
        for (const auto& newAlias : newAliases) {
            if (!subject->Aliases().contains(newAlias)) {
                // Check only if newAlias is not already used as subject alias
                ValidateSubjectName(newAlias);
            }
            if (uniqueAliases.contains(newAlias)) {
                THROW_ERROR_EXCEPTION("Alias %Qv listed more than once for subject %Qv",
                    newAlias,
                    subject->GetName());
            }
            uniqueAliases.insert(newAlias);
        }
        auto& aliases = subject->Aliases();
        for (const auto& alias : aliases) {
            YT_VERIFY(SubjectAliasMap_.erase(alias) == 1);
        }
        aliases.clear();

        for (const auto& newAlias : newAliases) {
            aliases.insert(newAlias);
            YT_VERIFY(SubjectAliasMap_.emplace(newAlias, subject).second);
        }
    }

    TProfilerTagPtr GetUserCpuProfilerTag(TUser* user) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return *CpuProfilerTags_
            .FindOrInsert(
                user->GetName(),
                [&] { return New<TProfilerTag>("user", user->GetName()); })
            .first;
    }

    void ValidateAclSubjectTagFilters(TAccessControlList& acl) override
    {
        const auto& dynamicConfig = GetDynamicConfig();
        const auto maxSubjectTagFilterSize = dynamicConfig->MaxSubjectTagFilterSize;

        for (const auto& ace : acl.Entries) {
            if (!ace.SubjectTagFilter) {
                continue;
            }
            if (std::ssize(ace.SubjectTagFilter->GetFormula()) > maxSubjectTagFilterSize) {
                THROW_ERROR_EXCEPTION("Cannot set tag filter as tag filter size limit exceeded")
                    .With("max_subject_tag_filter_size", maxSubjectTagFilterSize)
                    .With("ace", ConvertToYsonString(ace));
            }
        }
    }

    void OnObjectAcdUpdated(TAccessControlDescriptor* acd) override
    {
        auto object = acd->GetObject();
        if (!object->IsSequoia() ||
            !IsVersionedType(object->GetType()) ||
            object->IsForeign())
        {
            return;
        }

        const auto& queueManager = Bootstrap_->GetGroundUpdateQueueManager();
        // TODO(danilalexeev): YT-24575. Check 'IsObjectAlive(object)' here.
        if (acd->GetOwner()) {
            queueManager->EnqueueWrite(NRecords::TAcls{
                .Key = {.NodeId = object->GetId()},
                .Acl = ConvertToYsonString(acd->Acl()),
                .Inherit = acd->Inherit(),
            });
        } else {
            // A missing owner indicates that an object is being removed.
            queueManager->EnqueueDelete(NRecords::TAclsKey{
                .NodeId = object->GetId(),
            });
        }
        auto lastRecordSequenceNumber = queueManager->GetLastRecordSequenceNumber(EGroundUpdateQueue::Sequoia);
        auto* node = object->As<TCypressNode>();
        // No need to update parent here as ACLs don't affect parents in any way.
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        cypressManager->UpdateGroundUpdateQueueManagerSequenceNumber(node, lastRecordSequenceNumber);

        YT_TLOG_DEBUG("Scheduled ACLs table update")
            .With("ObjectId", object->GetId());
    }

    DEFINE_SIGNAL_OVERRIDE(void(TUser*, const TUserWorkload&), UserCharged);

    void IncreaseLocalAndClusterAccountStatistics(TAccount* account, const TAccountStatistics& delta) override
    {
        if (delta == TAccountStatistics::Empty) {
            return;
        }
        account->IncreaseCellStatistics(Bootstrap_->GetMulticellManager()->GetCellTag(), delta);
        AddStatisticsUpdateToGossipQueue(account);
    }

    std::string GetAuthenticatedUserNameToForward() override
    {
        return GetDynamicConfig()->ForwardAuthenticatedUser
            ? GetAuthenticatedUser()->GetName()
            : RootUserName;
    }

private:
    friend class TAccountTypeHandler;
    friend class TAccountResourceUsageLeaseTypeHandler;
    friend class TUserTypeHandler;
    friend class TGroupTypeHandler;
    friend class TNetworkProjectTypeHandler;
    friend class TProxyRoleTypeHandler;

    const IUserActivityTrackerPtr UserActivityTracker_;
    const TRequestTrackerPtr RequestTracker_;

    const TSecurityTagsRegistryPtr SecurityTagsRegistry_ = New<TSecurityTagsRegistry>();

    std::vector<TBufferedProducerPtr> AccountProfilingProducers_;

    THashMap<int, std::vector<TAccount*>> IncumbentShardIndexToAccountsForProfiling_;

    bool AccountsProfilingEnabled_ = false;
    TPeriodicExecutorPtr AccountsProfilingExecutor_;
    TPeriodicExecutorPtr AccountStatisticsGossipExecutor_;
    TPeriodicExecutorPtr MembershipClosureRecomputeExecutor_;
    TPeriodicExecutorPtr AccountMasterMemoryUsageUpdateExecutor_;
    TPeriodicExecutorPtr AccountStatisticsGossipProfilingExecutor_;

    TBufferedProducerPtr BufferedProducer_;

    NHydra::TEntityMap<TAccount> AccountMap_;
    THashMap<std::string, TAccount*> AccountNameMap_;

    NHydra::TEntityMap<TAccountResourceUsageLease> AccountResourceUsageLeaseMap_;

    std::list<TAccountId> AccountStatisticsUpdatesGossipQueue_;
    THashSet<TAccountId> AccountsAwaitingGossipDispatch_;

    TAccountId RootAccountId_;
    TAccount* RootAccount_ = nullptr;

    TAccountId SysAccountId_;
    TAccount* SysAccount_ = nullptr;

    TAccountId TmpAccountId_;
    TAccount* TmpAccount_ = nullptr;

    TAccountId IntermediateAccountId_;
    TAccount* IntermediateAccount_ = nullptr;

    TAccountId SequoiaAccountId_;
    TAccount* SequoiaAccount_ = nullptr;

    NHydra::TEntityMap<TUser> UserMap_;
    THashMap<std::string, TUser*> UserNameMap_;

    TUser* RootUser_ = nullptr;
    TUser* GuestUser_ = nullptr;
    TUser* OwnerUser_ = nullptr;
    TUser* ReplicatorUser_ = nullptr;

    struct TBuiltinUserDescriptor
    {
        ui64 IdCounter = 0;
        std::string Name;
        bool Unlimited = false;
        TGroup** Group = nullptr;
        TUser** User = nullptr;
    };

    const std::vector<TBuiltinUserDescriptor> BuiltinUserDescriptors_{
        {0xffffffffffffffff, RootUserName,                        true,  &SuperusersGroup_, &RootUser_      },
        {0xfffffffffffffffe, GuestUserName,                       false, &EveryoneGroup_,   &GuestUser_     },
        {0xfffffffffffffffd, JobUserName,                         true,  &SuperusersGroup_                  },
        {0xfffffffffffffffc, SchedulerUserName,                   true,  &SuperusersGroup_                  },
        {0xfffffffffffffffb, ReplicatorUserName,                  true,  &SuperusersGroup_, &ReplicatorUser_},
        {0xfffffffffffffffa, OwnerUserName,                       true,  &UsersGroup_,      &OwnerUser_     },
        {0xffffffffffffffef, FileCacheUserName,                   true,  &SuperusersGroup_                  },
        {0xffffffffffffffee, OperationsCleanerUserName,           true,  &SuperusersGroup_                  },
        {0xffffffffffffffed, OperationsClientUserName,            true,  &SuperusersGroup_                  },
        {0xffffffffffffffec, TabletCellChangeloggerUserName,      true,  &SuperusersGroup_                  },
        {0xffffffffffffffeb, TabletCellSnapshotterUserName,       true,  &SuperusersGroup_                  },
        {0xffffffffffffffea, TableMountInformerUserName,          true,  &SuperusersGroup_                  },
        {0xffffffffffffffe9, AlienCellSynchronizerUserName,       false, &SuperusersGroup_                  },
        {0xffffffffffffffe8, QueueAgentUserName,                  false, &SuperusersGroup_                  },
        {0xffffffffffffffe7, TabletBalancerUserName,              false, &SuperusersGroup_                  },
        {0xffffffffffffffe6, PermissionCacheUserName,             true,  &SuperusersGroup_                  },
        {0xffffffffffffffe5, ReplicatedTableTrackerUserName,      false, &SuperusersGroup_                  },
        {0xffffffffffffffe4, ChunkReplicaCacheUserName,           false, &SuperusersGroup_                  },
        {0xffffffffffffffe3, SignatureKeysmithUserName,           false, &SuperusersGroup_                  },
        {0xffffffffffffffe2, BundleControllerUserName,            false, &SuperusersGroup_                  },
        {0xffffffffffffffe1, ChaosReplicatedTableTrackerUserName, false, &SuperusersGroup_                  },
    };

    NHydra::TEntityMap<TGroup> GroupMap_;
    THashMap<std::string, TGroup*> GroupNameMap_;

    THashMap<std::string, TSubject*> SubjectAliasMap_;

    TGroupId EveryoneGroupId_;
    TGroup* EveryoneGroup_ = nullptr;

    TGroupId UsersGroupId_;
    TGroup* UsersGroup_ = nullptr;

    TGroupId SuperusersGroupId_;
    TGroup* SuperusersGroup_ = nullptr;

    TGroupId AdminsGroupId_;
    TGroup* AdminsGroup_ = nullptr;

    NHydra::TEntityMap<TNetworkProject> NetworkProjectMap_;
    THashMap<std::string, TNetworkProject*> NetworkProjectNameMap_;

    NHydra::TEntityMap<TProxyRole> ProxyRoleMap_;
    TEnumIndexedArray<NApi::EProxyKind, THashMap<std::string, TProxyRole*>> ProxyRoleNameMaps_;

    TSyncMap<std::string, TProfilerTagPtr> CpuProfilerTags_;

    THashMap<TAccountId, THashSet<TAccountId>> BackupSourceAccountsMap_;

    bool IsChunkHostCell_ = false;

    bool MustRecomputeMembershipClosure_ = false;

    bool GroupNameMapInitialized_ = false;

    TTimeCounter CheckPermissionTimeCounter_;
    TTimeCounter AclIterationTimeCounter_;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    static i64 GetDiskSpaceToCharge(i64 diskSpace, NErasure::ECodec erasureCodec, TReplicationPolicy policy)
    {
        auto isErasure = erasureCodec != NErasure::ECodec::None;
        auto replicationFactor = isErasure ? 1 : policy.GetReplicationFactor();
        auto result = diskSpace *  replicationFactor;

        if (policy.GetDataPartsOnly() && isErasure) {
            const auto& codecParams = NErasure::GetCodecOrThrow(erasureCodec)->GetParams();
            auto dataPartCount = codecParams.DataPartCount;
            auto totalPartCount = codecParams.TotalPartCount;

            // Should only charge for data parts.
            result = result * dataPartCount / totalPartCount;
        }

        return result;
    }

    TClusterResources* GetTransactionAccountUsage(TTransaction* transaction, TAccount* account)
    {
        return &transaction->AccountResourceUsage()[account];
    }

    template <class T>
    void ComputeChunkResourceDelta(const TChunk* chunk, const TChunkRequisition& requisition, i64 delta, T&& doCharge)
    {
        auto chunkDiskSpace = chunk->GetDiskSpace();
        auto erasureCodec = chunk->GetErasureCodec();

        const TAccount* lastAccount = nullptr;
        auto lastMediumIndex = GenericMediumIndex;
        i64 lastDiskSpace = 0;
        auto chunkMasterMemoryUsageDelta = delta * chunk->GetMasterMemoryUsage();

        for (const auto& entry : requisition.AllEntries()) {
            auto account = entry.Account;
            if (!IsObjectAlive(account)) {
                continue;
            }

            auto mediumIndex = entry.MediumIndex;
            YT_ASSERT(mediumIndex != NChunkClient::GenericMediumIndex);

            auto policy = entry.ReplicationPolicy;
            auto diskSpace = delta * GetDiskSpaceToCharge(chunkDiskSpace, erasureCodec, policy);

            auto chunkCount = delta;
            auto chunkMasterMemoryUsage = chunkMasterMemoryUsageDelta;
            // Charge once per account.
            if (account == lastAccount) {
                chunkCount = 0;
                chunkMasterMemoryUsage = 0;
            }

            if (account == lastAccount && mediumIndex == lastMediumIndex) {
                // TChunkRequisition keeps entries sorted, which means an
                // uncommitted entry for account A and medium M, if any,
                // immediately follows a committed entry for A and M (if any).
                YT_VERIFY(!entry.Committed);

                // Avoid overcharging: if, for example, a chunk has 3 'committed' and
                // 5 'uncommitted' replicas (for the same account and medium), the account
                // has already been charged for 3 and should now be charged for 2 only.
                if (delta > 0) {
                    diskSpace = std::max(i64(0), diskSpace - lastDiskSpace);
                } else {
                    diskSpace = std::min(i64(0), diskSpace - lastDiskSpace);
                }
            }

            ChargeAccountAncestry(
                account,
                [&] (TAccount* account) {
                    doCharge(account, mediumIndex, chunkCount, diskSpace, chunkMasterMemoryUsage, entry.Committed);
                });

            lastAccount = account;
            lastMediumIndex = mediumIndex;
            lastDiskSpace = diskSpace;
        }
    }


    TAccount* DoCreateAccount(TAccountId id)
    {
        auto accountHolder = TPoolAllocator::New<TAccount>(id, id == RootAccountId_);

        auto* account = AccountMap_.Insert(id, std::move(accountHolder));

        InitializeAccountStatistics(account);

        // Take an artificial reference.
        YT_VERIFY(account->RefObject() == 1);

        IncumbentShardIndexToAccountsForProfiling_[account->GetShardIndex()].push_back(account);

        return account;
    }


    TUser* DoCreateUser(TUserId id, const std::string& name)
    {
        auto userHolder = TPoolAllocator::New<TUser>(id);
        userHolder->SetName(name);

        // Not really necessary, but fills password revision with sane value.
        userHolder->SetHashedPassword(/*hashedPassword*/ std::nullopt);
        userHolder->SetPasswordSalt(/*passwordSalt*/ std::nullopt);

        auto* user = UserMap_.Insert(id, std::move(userHolder));
        YT_VERIFY(UserNameMap_.emplace(user->GetName(), user).second);
        YT_VERIFY(user->RefObject() == 1);

        if (!IsRecovery()) {
            RequestTracker_->ReconfigureUserRequestRateThrottlers(user);
        }

        return user;
    }

    TGroup* DoCreateGroup(TGroupId id, const std::string& name)
    {
        auto groupHolder = TPoolAllocator::New<TGroup>(id);
        groupHolder->SetName(name);

        auto* group = GroupMap_.Insert(id, std::move(groupHolder));
        YT_VERIFY(GroupNameMap_.emplace(group->GetName(), group).second);

        // Take an artificial reference.
        YT_VERIFY(group->RefObject() == 1);

        return group;
    }

    TNetworkProject* DoCreateNetworkProject(TNetworkProjectId id, const std::string& name)
    {
        auto networkProjectHolder = TPoolAllocator::New<TNetworkProject>(id);
        networkProjectHolder->SetName(name);

        auto* networkProject = NetworkProjectMap_.Insert(id, std::move(networkProjectHolder));
        YT_VERIFY(NetworkProjectNameMap_.emplace(networkProject->GetName(), networkProject).second);

        // Take an artificial reference.
        YT_VERIFY(networkProject->RefObject() == 1);

        return networkProject;
    }

    TProxyRole* DoCreateProxyRole(TProxyRoleId id, const std::string& name, NApi::EProxyKind proxyKind)
    {
        auto proxyRoleHolder = TPoolAllocator::New<TProxyRole>(id);
        proxyRoleHolder->SetName(name);
        proxyRoleHolder->SetProxyKind(proxyKind);

        auto proxyRole = ProxyRoleMap_.Insert(id, std::move(proxyRoleHolder));
        YT_VERIFY(ProxyRoleNameMaps_[proxyKind].emplace(name, proxyRole).second);

        // Take an artificial reference.
        YT_VERIFY(proxyRole->RefObject() == 1);

        return proxyRole;
    }

    void PropagateRecursiveMemberOf(TSubject* subject, TGroup* ancestorGroup)
    {
        bool added = subject->RecursiveMemberOf().insert(ancestorGroup).second;
        if (added && subject->GetType() == EObjectType::Group) {
            auto* subjectGroup = subject->AsGroup();
            for (auto member : subjectGroup->Members()) {
                PropagateRecursiveMemberOf(member, ancestorGroup);
            }
        }
    }

    void MaybeRecomputeMembershipClosure()
    {
        const auto& dynamicConfig = GetDynamicConfig();
        if (dynamicConfig->EnableDelayedMembershipClosureRecomputation) {
            if (!MustRecomputeMembershipClosure_) {
                MustRecomputeMembershipClosure_ = true;
                YT_TLOG_DEBUG("Will recompute membership closure");
            }
        } else {
            DoRecomputeMembershipClosure();
        }
    }

    void DoRecomputeMembershipClosure()
    {
        YT_TLOG_DEBUG("Started recomputing membership closure");

        for (auto [userId, user] : UserMap_) {
            user->RecursiveMemberOf().clear();
        }

        for (auto [groupId, group] : GroupMap_) {
            group->RecursiveMemberOf().clear();
        }

        for (auto [groupId, group] : GroupMap_) {
            for (auto member : group->Members()) {
                PropagateRecursiveMemberOf(member, group);
            }
        }

        MustRecomputeMembershipClosure_ = false;

        YT_TLOG_DEBUG("Finished recomputing membership closure");
    }

    void OnRecomputeMembershipClosure()
    {
        NProto::TReqRecomputeMembershipClosure request;
        YT_UNUSED_FUTURE(CreateMutation(Bootstrap_->GetHydraFacade()->GetHydraManager(), request)
            ->CommitAndLog(Logger()));
    }

    void OnProfiling()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TSensorBuffer buffer;
        buffer.AddGauge("/account_statistics_gossip_queue_size", AccountStatisticsUpdatesGossipQueue_.size());
        BufferedProducer_->Update(std::move(buffer));
    }

    void DoAddMember(TGroup* group, TSubject* member)
    {
        YT_VERIFY(group->Members().insert(member).second);
        YT_VERIFY(member->MemberOf().insert(group).second);
    }

    void DoRemoveMember(TGroup* group, TSubject* member)
    {
        YT_VERIFY(group->Members().erase(member) == 1);
        YT_VERIFY(member->MemberOf().erase(group) == 1);
    }


    void ValidateMembershipUpdate(TGroup* group, TSubject* /*member*/)
    {
        if (group == EveryoneGroup_ || group == UsersGroup_) {
            THROW_ERROR_EXCEPTION("Cannot modify group");
        }

        ValidatePermission(group, EPermission::Write);
    }


    void SaveKeys(NCellMaster::TSaveContext& context) const
    {
        AccountMap_.SaveKeys(context);
        UserMap_.SaveKeys(context);
        GroupMap_.SaveKeys(context);
        NetworkProjectMap_.SaveKeys(context);
        ProxyRoleMap_.SaveKeys(context);
        AccountResourceUsageLeaseMap_.SaveKeys(context);
    }

    void SaveValues(NCellMaster::TSaveContext& context) const
    {
        AccountMap_.SaveValues(context);
        UserMap_.SaveValues(context);
        GroupMap_.SaveValues(context);
        NetworkProjectMap_.SaveValues(context);
        Save(context, MustRecomputeMembershipClosure_);
        ProxyRoleMap_.SaveValues(context);
        AccountResourceUsageLeaseMap_.SaveValues(context);
        Save(context, IsChunkHostCell_);
        Save(context, AccountStatisticsUpdatesGossipQueue_);
    }


    void LoadKeys(NCellMaster::TLoadContext& context)
    {
        AccountMap_.LoadKeys(context);
        UserMap_.LoadKeys(context);
        GroupMap_.LoadKeys(context);
        NetworkProjectMap_.LoadKeys(context);
        ProxyRoleMap_.LoadKeys(context);
        AccountResourceUsageLeaseMap_.LoadKeys(context);
    }

    void LoadValues(NCellMaster::TLoadContext& context)
    {
        using NYT::Load;

        AccountMap_.LoadValues(context);
        UserMap_.LoadValues(context);
        GroupMap_.LoadValues(context);
        NetworkProjectMap_.LoadValues(context);
        MustRecomputeMembershipClosure_ = Load<bool>(context);

        ProxyRoleMap_.LoadValues(context);
        AccountResourceUsageLeaseMap_.LoadValues(context);

        Load(context, IsChunkHostCell_);
        // COMPAT(theevilbird)
        if (context.GetVersion() >= EMasterReign::AccountStatisticsUpdatesInGossip) {
            Load(context, AccountStatisticsUpdatesGossipQueue_);
            for (auto accountId : AccountStatisticsUpdatesGossipQueue_) {
                EmplaceOrCrash(AccountsAwaitingGossipDispatch_, accountId);
            }
        }
    }

    void OnAfterSnapshotLoaded() override
    {
        TMasterAutomatonPart::OnAfterSnapshotLoaded();

        // COMPAT(theevilbird)
        auto cellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
        auto legacyChunkWiseAccountingMigrationAccountId = MakeWellKnownId(EObjectType::Account, cellTag, 0xfffffffffffffffc);

        AccountNameMap_.clear();
        for (auto [accountId, account] : AccountMap_) {
            // Initialize statistics for this cell.
            // NB: This also provides the necessary data migration for pre-0.18 versions.
            InitializeAccountStatistics(account);

            // COMPAT(theevilbird): RemoveChunkWiseAccountingMigrationAccount_27_1.
            if (accountId == legacyChunkWiseAccountingMigrationAccountId) {
                continue;
            }

            // Removing accounts from this map on destroy, so zombies should still be added.
            IncumbentShardIndexToAccountsForProfiling_[account->GetShardIndex()].push_back(account);

            if (!IsObjectAlive(account)) {
                continue;
            }

            if (!account->GetParent() && account->GetId() != RootAccountId_) {
                YT_TLOG_ALERT("Unattended account found in snapshot")
                    .With("Id", account->GetId());
            } else {
                auto name = account->GetName();
                if (auto error = CheckObjectName(name); !error.IsOK()) {
                    YT_TLOG_ALERT("Account with invalid name encountered")
                        .With("Id", account->GetId())
                        .With("Name", name)
                        .With(error);
                }
                // Reconstruct account name map.
                RegisterAccountName(name, account);
            }

            if (account->GetBackupConfig()) {
                RegisterBackupConfigForAccount(account);
            }
        }

        // COMPAT(theevilbird)
        if (auto* chunkWiseAccountingMigrationAccount = AccountMap_.Find(legacyChunkWiseAccountingMigrationAccountId)) {
            YT_VERIFY(chunkWiseAccountingMigrationAccount->GetObjectRefCounter() == 1);

            YT_VERIFY(chunkWiseAccountingMigrationAccount->KeyToChild().empty());

            for (auto [_, statistics] : chunkWiseAccountingMigrationAccount->CellGroupToStatistics()) {
                YT_VERIFY(statistics.IsPersistentlyEmpty());
            }

            YT_VERIFY(!chunkWiseAccountingMigrationAccount->GetBackupConfig());

            for (auto index = MigrationChunkRequisitionIndex; index <= MigrationErasureChunkRequisitionIndex; ++index) {
                chunkWiseAccountingMigrationAccount->WeakUnrefObject();
            }
            YT_VERIFY(chunkWiseAccountingMigrationAccount->GetObjectWeakRefCounter() == 0);

            if (auto parent = chunkWiseAccountingMigrationAccount->GetParent()) {
                parent->DetachChild(chunkWiseAccountingMigrationAccount);
                Bootstrap_->GetObjectManager()->UnrefObject(parent);
            }

            chunkWiseAccountingMigrationAccount->Acd().Clear();

            AccountMap_.Remove(legacyChunkWiseAccountingMigrationAccountId);
        }

        UserNameMap_.clear();
        for (auto [userId, user] : UserMap_) {
            if (!IsObjectAlive(user)) {
                continue;
            }

            // Reconstruct user name map.
            YT_VERIFY(UserNameMap_.emplace(user->GetName(), user).second);
            // Add group aliases to SubjectAliasMap
            for (const auto& alias : user->Aliases()) {
                YT_VERIFY(SubjectAliasMap_.emplace(alias, user).second);
            }
        }

        GroupNameMap_.clear();
        for (auto [groupId, group] : GroupMap_) {
            if (!IsObjectAlive(group)) {
                continue;
            }
            // Reconstruct group name map.
            YT_VERIFY(GroupNameMap_.emplace(group->GetName(), group).second);
            // Add group aliases to SubjectAliasMap
            for (const auto& alias : group->Aliases()) {
                YT_VERIFY(SubjectAliasMap_.emplace(alias, group).second);
            }
        }
        GroupNameMapInitialized_ = true;

        NetworkProjectNameMap_.clear();
        for (auto [networkProjectId, networkProject] : NetworkProjectMap_) {
            if (!IsObjectAlive(networkProject)) {
                continue;
            }

            // Reconstruct network project name map.
            YT_VERIFY(NetworkProjectNameMap_.emplace(networkProject->GetName(), networkProject).second);
        }

        for (auto proxyKind : TEnumTraits<NApi::EProxyKind>::GetDomainValues()) {
            ProxyRoleNameMaps_[proxyKind].clear();
        }
        for (auto [proxyRoleId, proxyRole] : ProxyRoleMap_) {
            if (!IsObjectAlive(proxyRole)) {
                continue;
            }

            // Reconstruct proxy role name maps.
            auto name = proxyRole->GetName();
            auto proxyKind = proxyRole->GetProxyKind();
            YT_VERIFY(ProxyRoleNameMaps_[proxyKind].emplace(name, proxyRole).second);
        }

        InitBuiltins();

        RecomputeAccountMasterMemoryUsage();
        RecomputeSubtreeSize(RootAccount_, /*validateMatch*/ true);

        InitializeRootAccount();
    }

    struct TAccountResourceUsage
    {
        TClusterResources Usage;
        TClusterResources CommittedUsage;
    };

    // NB: Does not compute master memory usage, since it is not persisted
    // and recomputed during every snapshot load.
    THashMap<TAccount*, TAccountResourceUsage> ComputeAccountResourceUsages()
    {
        THashMap<TAccount*, TAccountResourceUsage> accountResourceUsages;

        const auto& cypressManager = Bootstrap_->GetCypressManager();

        // Recompute everything except:
        //   - chunk count and disk space as they're recomputed below on chunk-by-chunk basis;
        //   - master memory usage as it's always recomputed after loading.
        for (auto [nodeId, node] : cypressManager->Nodes()) {
            // NB: zombie nodes are still accounted.
            if (node->IsGhost()) {
                continue;
            }

            if (node->IsExternal()) {
                continue;
            }

            auto* account = node->Account().Get();

            auto usage = node->GetDeltaResourceUsage();
            auto tabletResourceUsage = node->GetTabletResourceUsage();
            usage.SetTabletCount(tabletResourceUsage.GetTabletCount());
            usage.SetTabletStaticMemory(tabletResourceUsage.GetTabletStaticMemory());
            usage.DetailedMasterMemory() = TDetailedMasterMemory();
            usage.SetChunkCount(0);
            usage.ClearDiskSpace();

            auto isTrunkNode = node->IsTrunk();

            ChargeAccountAncestry(
                account,
                [&] (TAccount* account) {
                    auto& accountUsage = accountResourceUsages[account];
                    accountUsage.Usage += usage;
                    if (isTrunkNode) {
                        accountUsage.CommittedUsage += usage;
                    }
                });
        }

        for (auto [leaseId, lease] : AccountResourceUsageLeaseMap_) {
            // NB: Account resource usage lease resource usage is discounted
            // during zombification.
            if (!IsObjectAlive(lease)) {
                continue;
            }

            auto* account = lease->Account().Get();
            auto usage = lease->Resources();
            ChargeAccountAncestry(
                account,
                [&] (TAccount* account) {
                    auto& accountUsage = accountResourceUsages[account];
                    accountUsage.Usage += usage;
                });
        }

        auto chargeAccount = [&] (
            TAccount* account,
            int mediumIndex,
            i64 chunkCount,
            i64 diskSpace,
            i64 /*masterMemoryUsage*/,
            bool committed)
        {
            auto& accountUsage = accountResourceUsages[account];
            accountUsage.Usage.AddToMediumDiskSpace(mediumIndex, diskSpace);
            accountUsage.Usage.SetChunkCount(accountUsage.Usage.GetChunkCount() + chunkCount);
            if (committed) {
                accountUsage.CommittedUsage.AddToMediumDiskSpace(mediumIndex, diskSpace);
                accountUsage.CommittedUsage.SetChunkCount(accountUsage.CommittedUsage.GetChunkCount() + chunkCount);
            }
        };

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        const auto* requisitionRegistry = chunkManager->GetChunkRequisitionRegistry();

        for (auto [chunkId, chunk] : chunkManager->Chunks()) {
            // NB: zombie chunks are still accounted.
            if (chunk->IsGhost()) {
                continue;
            }

            if (chunk->IsForeign()) {
                continue;
            }

            if (chunk->IsDiskSizeFinal()) {
                auto requisition = chunk->GetAggregatedRequisition(requisitionRegistry);
                ComputeChunkResourceDelta(chunk, requisition, +1, chargeAccount);
            }  // Else this'll be done later when the chunk is confirmed/sealed.
        }

        return accountResourceUsages;
    }

    void ValidateAndMaybeRecomputeAccountResourceUsage(
        TAccount* account,
        const TAccountResourceUsage& expectedResourceUsage,
        bool recompute = false)
    {
        auto resourceUsageMatch = [&] (
            TAccount* account,
            TClusterResources accountUsage,
            TClusterResources expectedUsage)
        {
            // Do not validate master memory since it's always recomputed.
            accountUsage.ClearMasterMemory();
            expectedUsage.ClearMasterMemory();

            if (accountUsage == expectedUsage) {
                return true;
            }

            if (account == SysAccount_ || account == RootAccount_) {
                // Root node requires special handling (unless resource usage have previously been recomputed).
                accountUsage.SetNodeCount(accountUsage.GetNodeCount() + 1);
                if (accountUsage == expectedUsage) {
                    return true;
                }
            }

            return false;
        };

        bool mismatchFound = false;
        auto mismatchLogLevel = recompute ? ELogLevel::Alert : ELogLevel::Fatal;

        const auto& actualUsage = account->LocalStatistics().ResourceUsage;
        const auto& expectedUsage = expectedResourceUsage.Usage;
        if (!resourceUsageMatch(
            account,
            actualUsage,
            expectedUsage))
        {
            YT_TLOG_EVENT(Logger(), mismatchLogLevel, "Account usage mismatch")
                .With("Account", account->GetName())
                .With("SnapshotUsage", actualUsage)
                .With("RecomputedUsage", expectedUsage);
            mismatchFound = true;
        }

        const auto& actualCommittedUsage = account->LocalStatistics().CommittedResourceUsage;
        const auto& expectedCommittedUsage = expectedResourceUsage.CommittedUsage;
        if (!resourceUsageMatch(
            account,
            actualCommittedUsage,
            expectedCommittedUsage))
        {
            YT_TLOG_EVENT(Logger(), mismatchLogLevel, "Account committed usage mismatch")
                .With("Account", account->GetName())
                .With("SnapshotUsage", actualUsage)
                .With("RecomputedUsage", expectedUsage);
            mismatchFound = true;
        }

        if (mismatchFound && recompute) {
            YT_TLOG_ALERT("Setting recomputed resource usage for account")
                .With("Account", account->GetName());

            auto newLocalStatistics = TAccountStatistics(
                expectedUsage,
                expectedCommittedUsage);

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            account->SetCellStatistics(multicellManager->GetCellTag(), newLocalStatistics);

            if (multicellManager->IsPrimaryMaster()) {
                account->RecomputeClusterStatistics();
            }
        }
    }

    void ValidateAccountResourceUsages()
    {
        YT_TLOG_INFO("Started validating account resource usage");

        auto resourceUsages = ComputeAccountResourceUsages();
        for (auto [accountId, account] : Accounts()) {
            if (!IsObjectAlive(account)) {
                continue;
            }
            ValidateAndMaybeRecomputeAccountResourceUsage(
                account,
                resourceUsages[account],
                /*recompute*/ false);
        }

        YT_TLOG_INFO("Finished validating account resource usage");
    }

    void RecomputeAccountMasterMemoryUsage()
    {
        YT_TLOG_INFO("Started recomputing account master memory usage");

        for (auto [id, account] : AccountMap_) {
            if (!IsObjectAlive(account)) {
                continue;
            }
            account->DetailedMasterMemoryUsage() = {};
        }

        const auto& cypressManager = Bootstrap_->GetCypressManager();
        for (auto [nodeId, node] : cypressManager->Nodes()) {
            if (node->IsGhost()) {
                continue;
            }

            if (IsTableType(node->GetType()) && node->IsTrunk()) {
                auto* table = node->As<TTableNode>();
                table->RecomputeTabletMasterMemoryUsage();
            }
            UpdateMasterMemoryUsage(node, /*accountChanged*/ false);
        }

        auto chargeAccount = [&] (TAccount* account, int /*mediumIndex*/, i64 /*chunkCount*/, i64 /*diskSpace*/, i64 chunkMasterMemoryUsage, bool /*committed*/) {
            account->DetailedMasterMemoryUsage()[EMasterMemoryType::Chunks] += chunkMasterMemoryUsage;
        };

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        const auto* requisitionRegistry = chunkManager->GetChunkRequisitionRegistry();

        for (auto [chunkId, chunk] : chunkManager->Chunks()) {
            // NB: zombie chunks are still accounted.
            if (chunk->IsGhost()) {
                continue;
            }

            if (chunk->IsForeign()) {
                continue;
            }

            if (!chunk->IsDiskSizeFinal()) {
                continue;
            }

            auto requisition = chunk->GetAggregatedRequisition(requisitionRegistry);
            ComputeChunkResourceDelta(chunk, requisition, +1, chargeAccount);
        }

        // Master table schema memory usage is recalculated separately.
        const auto& tableManager = Bootstrap_->GetTableManager();
        for (auto [schemaId, schema] : tableManager->MasterTableSchemas()) {
            for (const auto& [account, refCounter] : schema->ReferencingAccounts()) {
                YT_VERIFY(schema->GetChargedMasterMemoryUsage(account.Get()) == 0);

                IncreaseMasterMemoryUsage(schema, account.Get(), +1, /*recomputingMasterMemory*/ true);
            }
        }

        YT_TLOG_INFO("Finished recomputing account master memory usage");
    }

    void CheckInvariants() override
    {
        auto accountRefCounters = ComputeAccountRefCounters();
        for (auto [accountId, account] : AccountMap_) {
            auto expectedRefCounter = GetOrCrash(accountRefCounters, account);
            auto actualRefCounter = account->GetObjectRefCounter();
            YT_TLOG_FATAL_UNLESS(expectedRefCounter == actualRefCounter, "Account has unexpected ref counter")
                .With("AccountName", account->GetName())
                .With("AccountId", account->GetId())
                .With("ExpectedRefCounter", expectedRefCounter)
                .With("ActualRefCounter", actualRefCounter);
        }

        for (const auto& [backupAccountId, sourceAccounts] : BackupSourceAccountsMap_) {
            auto* backupAccount = FindAccount(backupAccountId);
            if (!backupAccount) {
                YT_TLOG_ALERT("Backup account not found")
                    .With("BackupAccountId", backupAccountId);
            }

            if (sourceAccounts.empty()) {
                YT_TLOG_ALERT("Backup account in BackupSourceAccountsMap has no source accounts")
                    .With("BackupAccountId", backupAccountId);
            }

            for (const auto& sourceAccountId : sourceAccounts) {
                auto* sourceAccount = FindAccount(sourceAccountId);
                if (!sourceAccount) {
                    YT_TLOG_ALERT("Source account not found")
                        .With("BackupAccountId", backupAccountId)
                        .With("SourceAccountId", sourceAccountId);
                }
            }
        }

        ValidateAccountResourceUsages();
    }

    THashMap<TAccount*, int> ComputeAccountRefCounters() const
    {
        THashMap<TAccount*, int> accountToRefCounter;
        for (auto [accountId, account] : AccountMap_) {
            // Artificial ref counter cannot be estimated from the automaton
            // state, so we believe that account is either a zombie or
            // has artificial ref counter.
            auto artificialRefCounter = IsObjectAlive(account) ? 1 : 0;
            EmplaceOrCrash(accountToRefCounter, account, artificialRefCounter);
        }

        // Accounts are referenced by staged chunk trees.
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        auto processChunkTrees = [&] (const auto& map) {
            for (auto [treeId, tree] : map) {
                if (tree->IsStaged() && tree->StagingAccount()) {
                    ++accountToRefCounter[tree->StagingAccount().Get()];
                }
            }
        };
        processChunkTrees(chunkManager->Chunks());
        processChunkTrees(chunkManager->ChunkLists());
        processChunkTrees(chunkManager->ChunkViews());
        processChunkTrees(chunkManager->DynamicStores());

        // Accounts are referenced by Cypress shards.
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        for (auto [shardId, shard] : cypressManager->Shards()) {
            for (const auto& [account, statistics] : shard->AccountStatistics()) {
                YT_VERIFY(!statistics.IsZero());
                ++accountToRefCounter[account.Get()];
            }
        }

        // Accounts are referenced by transactions.
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        for (auto [transactionId, transaction] : transactionManager->Transactions()) {
            for (const auto& [account, usage] : transaction->AccountResourceUsage()) {
                ++accountToRefCounter[account.Get()];
            }
        }

        // Accounts are referenced by Cypress nodes.
        for (auto [nodeId, node] : cypressManager->Nodes()) {
            if (const auto& account = node->Account()) {
                ++accountToRefCounter[account.Get()];
            }
        }

        // Accounts are referenced by schemas.
        const auto& tableManager = Bootstrap_->GetTableManager();
        for (auto [schemaId, schema] : tableManager->MasterTableSchemas()) {
            for (const auto& [account, counter] : schema->ReferencingAccounts()) {
                ++accountToRefCounter[account.Get()];
            }
        }

        // Accounts are referenced by resource usage leases.
        for (auto [leaseId, lease] : AccountResourceUsageLeaseMap_) {
            ++accountToRefCounter[lease->Account().Get()];
        }

        // Finally, accounts are arranged into tree, in which child
        // references parent.
        for (auto [accountId, account] : AccountMap_) {
            if (auto parent = account->GetParent()) {
                ++accountToRefCounter[parent];
            }
        }

        return accountToRefCounter;
    }

    void Clear() override
    {
        TMasterAutomatonPart::Clear();

        AccountMap_.Clear();
        AccountNameMap_.clear();

        AccountsProfilingEnabled_ = false;
        IncumbentShardIndexToAccountsForProfiling_.clear();

        AccountResourceUsageLeaseMap_.Clear();

        UserMap_.Clear();
        UserNameMap_.clear();

        GroupMap_.Clear();
        GroupNameMap_.clear();
        SubjectAliasMap_.clear();

        NetworkProjectMap_.Clear();
        NetworkProjectNameMap_.clear();

        ProxyRoleMap_.Clear();
        for (auto proxyKind : TEnumTraits<NApi::EProxyKind>::GetDomainValues()) {
            ProxyRoleNameMaps_[proxyKind].clear();
        }

        BackupSourceAccountsMap_.clear();

        AccountsAwaitingGossipDispatch_.clear();

        RootUser_ = nullptr;
        GuestUser_ = nullptr;
        OwnerUser_ = nullptr;
        ReplicatorUser_ = nullptr;

        EveryoneGroup_ = nullptr;
        UsersGroup_ = nullptr;
        SuperusersGroup_ = nullptr;
        AdminsGroup_ = nullptr;

        RootAccount_ = nullptr;
        SysAccount_ = nullptr;
        TmpAccount_ = nullptr;
        IntermediateAccount_ = nullptr;
        SequoiaAccount_ = nullptr;

        MustRecomputeMembershipClosure_ = false;
        GroupNameMapInitialized_ = false;

        ResetAuthenticatedUser();
    }

    void SetZeroState() override
    {
        TMasterAutomatonPart::SetZeroState();

        InitBuiltins();
        InitDefaultSchemaAcds();
    }

    void InitDefaultSchemaAcds()
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        for (auto type : objectManager->GetRegisteredTypes()) {
            if (HasSchema(type)) {
                auto* schema = objectManager->GetSchema(type);
                auto acd = GetAcd(schema).AsMutable();
                // TODO(renadeen): giving read, write, remove for object schema to all users looks like a bad idea.
                if (!IsVersionedType(type)) {
                    acd->AddEntry(TAccessControlEntry(
                        ESecurityAction::Allow,
                        GetUsersGroup(),
                        EPermission::Remove));
                    acd->AddEntry(TAccessControlEntry(
                        ESecurityAction::Allow,
                        GetUsersGroup(),
                        EPermission::Write));
                    acd->AddEntry(TAccessControlEntry(
                        ESecurityAction::Allow,
                        GetEveryoneGroup(),
                        EPermission::Read));
                }
                if (IsUserType(type)) {
                    acd->AddEntry(TAccessControlEntry(
                        ESecurityAction::Allow,
                        GetUsersGroup(),
                        EPermission::Create));
                }
            }
        }
    }

    template <class T>
    T* GetBuiltin(T*& builtin)
    {
        if (!builtin) {
            InitBuiltins();
        }
        YT_VERIFY(builtin);
        return builtin;
    }

    void InitializeRootAccount()
    {
        if (EnsureBuiltinAccountInitialized(RootAccount_, RootAccountId_, RootAccountName)) {
            auto& universumGroupLimits = GetOrCrash(RootAccount_->CellGroupToResourceLimits(), RootAccount_->GetUniversumGroupId());
            universumGroupLimits = TClusterResourceLimits::Infinity();
        }
        RootAccount_->SetAllowChildrenLimitOvercommit(true);
    }

    void InitBuiltins()
    {
        // Groups

        // users
        EnsureBuiltinGroupInitialized(UsersGroup_, UsersGroupId_, UsersGroupName);

        // everyone
        if (EnsureBuiltinGroupInitialized(EveryoneGroup_, EveryoneGroupId_, EveryoneGroupName)) {
            DoAddMember(EveryoneGroup_, UsersGroup_);
        }

        // superusers
        if (EnsureBuiltinGroupInitialized(SuperusersGroup_, SuperusersGroupId_, SuperusersGroupName)) {
            DoAddMember(UsersGroup_, SuperusersGroup_);
        }

        // admins
        if (EnsureBuiltinGroupInitialized(AdminsGroup_, AdminsGroupId_, AdminsGroupName)) {
            DoAddMember(UsersGroup_, AdminsGroup_);
        }

        // Users

        for (const auto& descriptor : BuiltinUserDescriptors_) {
            auto cellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
            auto userId = MakeWellKnownId(EObjectType::User, cellTag, descriptor.IdCounter);
            auto* user = EnsureBuiltinUserInitialized(userId, descriptor.Name, descriptor.Unlimited, *descriptor.Group);
            if (descriptor.User) {
                *descriptor.User = user;
            }
        }

        DoRecomputeMembershipClosure();

        RequestTracker_->ReconfigureAllUserRequestRateThrottlers();

        // Accounts

        // root, infinite resources, not meant to be used
        InitializeRootAccount();

        auto defaultResources = TClusterResourceLimits::Zero()
            .SetNodeCount(TLimit64(100'000))
            .SetChunkCount(TLimit64(1'000'000'000))
            .SetMediumDiskSpace(NChunkServer::DefaultStoreMediumIndex, 1_TB)
            .SetMasterMemory({TLimit64(100_GB), TLimit64(100_GB), {}});

        // sys, 1 TB disk space, 100 000 nodes, 1 000 000 000 chunks, 100 000 tablets, 10TB tablet static memory, 100_GB master memory allowed for: root
        if (EnsureBuiltinAccountInitialized(SysAccount_, SysAccountId_, SysAccountName)) {
            auto resourceLimits = defaultResources;
            resourceLimits.SetTabletCount(TLimit32(100'000));
            resourceLimits.SetTabletStaticMemory(TLimit64(10_TB));
            TrySetResourceLimits(SysAccount_, resourceLimits);

            SysAccount_->Acd().AddEntry(TAccessControlEntry(
                ESecurityAction::Allow,
                RootUser_,
                EPermission::Use));
        }

        // tmp, 1 TB disk space, 100 000 nodes, 1 000 000 000 chunks, 100_GB master memory, allowed for: users
        if (EnsureBuiltinAccountInitialized(TmpAccount_, TmpAccountId_, TmpAccountName)) {
            TrySetResourceLimits(TmpAccount_, defaultResources);
            TmpAccount_->Acd().AddEntry(TAccessControlEntry(
                ESecurityAction::Allow,
                UsersGroup_,
                EPermission::Use));
        }

        // intermediate, 1 TB disk space, 100 000 nodes, 1 000 000 000 chunks, 100_GB master memory allowed for: users
        if (EnsureBuiltinAccountInitialized(IntermediateAccount_, IntermediateAccountId_, IntermediateAccountName)) {
            TrySetResourceLimits(IntermediateAccount_, defaultResources);
            IntermediateAccount_->Acd().AddEntry(TAccessControlEntry(
                ESecurityAction::Allow,
                UsersGroup_,
                EPermission::Use));
        }

        // sequoia, 1 TB disk space, 100 000 nodes, 1 000 000 chunks, 100 GB master memory allowed for: root
        if (EnsureBuiltinAccountInitialized(SequoiaAccount_, SequoiaAccountId_, SequoiaAccountName)) {
            auto resourceLimits = TClusterResourceLimits::Zero()
                .SetNodeCount(TLimit64(i64(100'000)))
                .SetChunkCount(TLimit64(i64(1'000'000)))
                .SetMasterMemory({TLimit64(i64(100_GB)), TLimit64(i64(100_GB)), {}})
                .SetMediumDiskSpace(NChunkServer::DefaultStoreMediumIndex, 1_TB);
            TrySetResourceLimits(SequoiaAccount_, resourceLimits);
            SequoiaAccount_->Acd().AddEntry(TAccessControlEntry(
                ESecurityAction::Allow,
                RootUser_,
                EPermission::Use));
        }

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        auto* requisitionRegistry = chunkManager->GetChunkRequisitionRegistry();
        requisitionRegistry->EnsureBuiltinRequisitionsInitialized(Bootstrap_->GetObjectManager());
    }

    bool EnsureBuiltinGroupInitialized(TGroup*& group, TGroupId& id, const std::string& name)
    {
        if (group) {
            return false;
        }
        group = FindGroup(id);
        if (group) {
            return false;
        }
        group = FindGroupByName(name);
        if (group) {
            id = group->GetId();
            return false;
        }
        group = DoCreateGroup(id, name);
        return true;
    }

    TUser* EnsureBuiltinUserInitialized(
        TUserId id,
        const std::string& name,
        bool unlimited,
        TGroup* group)
    {
        if (auto* user = FindUser(id)) {
            return user;
        }

        if (auto* user = FindUserByName(name, /*activeLifeStageOnly*/ false)) {
            // User could have been created manually.
            if (!IsWellKnownId(user->GetId())) {
                YT_TLOG_ALERT("User is builtin, but doesn't have well known id, will fix it")
                    .With("User", name)
                    .WithFormat("Id", "%v -> %v", user->GetId(), id);

                auto userHolder = UserMap_.Release(user->GetId());
                userHolder->SetId(id);
                UserMap_.Insert(id, std::move(userHolder));
            }
            return user;
        }

        auto* user = DoCreateUser(id, name);

        DoAddMember(group, user);

        if (unlimited) {
            user->SetRequestRateLimit(std::nullopt, EUserWorkloadType::Read);
            user->SetRequestRateLimit(std::nullopt, EUserWorkloadType::Write);
            user->SetRequestQueueSizeLimit(1'000'000);
            static const auto unlimitedThrottlerConfig = New<TThroughputThrottlerConfig>();
            user->SetChunkServiceUserRequestWeightThrottlerConfig(unlimitedThrottlerConfig);
            user->SetChunkServiceUserRequestBytesThrottlerConfig(unlimitedThrottlerConfig);
        }

        return user;
    }

    bool EnsureBuiltinAccountInitialized(TAccount*& account, TAccountId id, const std::string& name)
    {
        if (account) {
            return false;
        }
        account = FindAccount(id);
        if (account) {
            return false;
        }

        account = DoCreateAccount(id);

        if (id != RootAccountId_) {
            YT_VERIFY(RootAccount_);
            RootAccount_->AttachChild(name, account);
            const auto& objectManager = Bootstrap_->GetObjectManager();
            objectManager->RefObject(RootAccount_);
        }
        RegisterAccountName(name, account);

        return true;
    }

    void OnRecoveryStarted() override
    {
        TMasterAutomatonPart::OnRecoveryStarted();

        BufferedProducer_->SetEnabled(false);
    }


    void OnRecoveryComplete() override
    {
        TMasterAutomatonPart::OnRecoveryComplete();

        RequestTracker_->Start();
        UserActivityTracker_->Start();

        // Profiling stuff.
        if (Bootstrap_->IsPrimaryMaster()) {
            AccountsProfilingExecutor_ = New<TPeriodicExecutor>(
                Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::Periodic),
                BIND(&TSecurityManager::OnAccountsProfiling, MakeWeak(this)),
                GetDynamicConfig()->AccountsProfilingPeriod);
            AccountsProfilingExecutor_->Start();
        }
    }

    void OnLeaderActive() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnLeaderActive();

        AccountStatisticsGossipExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::SecurityGossip),
            BIND(&TSecurityManager::OnAccountStatisticsGossip, MakeWeak(this)));
        AccountStatisticsGossipExecutor_->Start();

        MembershipClosureRecomputeExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::Periodic),
            BIND(&TSecurityManager::OnRecomputeMembershipClosure, MakeWeak(this)));
        MembershipClosureRecomputeExecutor_->Start();

        AccountMasterMemoryUsageUpdateExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::SecurityManager),
            BIND(&TSecurityManager::CommitAccountMasterMemoryUsage, MakeWeak(this)));
        AccountMasterMemoryUsageUpdateExecutor_->Start();

        AccountStatisticsGossipProfilingExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::Periodic),
            BIND(&TSecurityManager::OnProfiling, MakeWeak(this)),
            TDynamicSecurityManagerConfig::DefaultProfilingPeriod);
        AccountStatisticsGossipProfilingExecutor_->Start();

        BufferedProducer_->SetEnabled(true);
    }

    bool NeedsAccountProfiling() const
    {
        if (!GetDynamicConfig()->EnableAccountsProfiling) {
            return false;
        }

        return GetActiveShardCount() > 0;
    }

    void MaybeToggleAccountsProfiling()
    {
        auto shouldEnableAccountsProfiling = NeedsAccountProfiling();
        if (shouldEnableAccountsProfiling == AccountsProfilingEnabled_) {
            return;
        }

        for (const auto& producer : AccountProfilingProducers_) {
            producer->SetEnabled(shouldEnableAccountsProfiling);
        }

        YT_TLOG_DEBUG("Account profiling toggled")
            .With("Enabled", shouldEnableAccountsProfiling);

        AccountsProfilingEnabled_ = shouldEnableAccountsProfiling;
    }

    void OnStopLeading() override
    {
        TMasterAutomatonPart::OnStopLeading();

        RequestTracker_->Stop();
        UserActivityTracker_->Stop();

        if (AccountStatisticsGossipExecutor_) {
            YT_UNUSED_FUTURE(AccountStatisticsGossipExecutor_->Stop());
            AccountStatisticsGossipExecutor_.Reset();
        }

        if (MembershipClosureRecomputeExecutor_) {
            YT_UNUSED_FUTURE(MembershipClosureRecomputeExecutor_->Stop());
            MembershipClosureRecomputeExecutor_.Reset();
        }

        if (AccountMasterMemoryUsageUpdateExecutor_) {
            YT_UNUSED_FUTURE(AccountMasterMemoryUsageUpdateExecutor_->Stop());
            AccountMasterMemoryUsageUpdateExecutor_.Reset();
        }

        if (AccountsProfilingExecutor_) {
            YT_UNUSED_FUTURE(AccountsProfilingExecutor_->Stop());
            AccountsProfilingExecutor_.Reset();
        }

        if (AccountStatisticsGossipProfilingExecutor_) {
            YT_UNUSED_FUTURE(AccountStatisticsGossipProfilingExecutor_->Stop());
            AccountStatisticsGossipProfilingExecutor_.Reset();
        }

        BufferedProducer_->SetEnabled(false);
    }

    void OnStopFollowing() override
    {
        TMasterAutomatonPart::OnStopFollowing();

        RequestTracker_->Stop();
        UserActivityTracker_->Stop();

        if (AccountsProfilingExecutor_) {
            YT_UNUSED_FUTURE(AccountsProfilingExecutor_->Stop());
            AccountsProfilingExecutor_.Reset();
        }
    }

    void CommitAccountMasterMemoryUsage()
    {
        NProto::TReqUpdateAccountMasterMemoryUsage request;
        for (auto [id, account] : AccountMap_) {
            if (!IsObjectAlive(account)) {
                continue;
            }

            const auto& resources = account->LocalStatistics().ResourceUsage;

            const auto& newMemoryUsage = account->DetailedMasterMemoryUsage();
            if (newMemoryUsage == resources.DetailedMasterMemory()) {
                continue;
            }

            auto* entry = request.add_entries();
            ToProto(entry->mutable_account_id(), account->GetId());
            ToProto(entry->mutable_detailed_master_memory_usage(), newMemoryUsage);
        }

        if (request.entries_size() > 0) {
            YT_UNUSED_FUTURE(CreateMutation(Bootstrap_->GetHydraFacade()->GetHydraManager(), request)
                ->CommitAndLog(Logger()));
        }
    }

    void InitializeAccountStatistics(TAccount* account)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto selfCellTag = multicellManager->GetCellTag();

        auto& multicellStatistics = account->CellToStatistics();
        multicellStatistics.emplace(selfCellTag, account->GetStatistics());

        if (multicellManager->IsPrimaryMaster()) {
            for (auto cellTag : multicellManager->GetRegisteredMasterCellTags()) {
                multicellStatistics[cellTag];
            }

            const auto& secondaryCellTags = multicellManager->GetSecondaryCellTags();
            for (auto it = multicellStatistics.begin(); it != multicellStatistics.end();) {
                auto cellTag = it->first;
                if (cellTag != selfCellTag && !secondaryCellTags.contains(cellTag)) {
                    YT_VERIFY(Bootstrap_->GetConfigManager()->GetConfig()->MulticellManager->Testing->AllowMasterCellRemoval);
                    multicellStatistics.erase(it++);
                } else {
                    ++it;
                }
            }
        }

        account->SetLocalStatisticsPtr(&multicellStatistics[selfCellTag]);
        account->DetailedMasterMemoryUsage() = account->LocalStatistics().ResourceUsage.DetailedMasterMemory();

        if (multicellManager->IsPrimaryMaster()) {
            account->RecomputeClusterStatistics();
        } else {
            for (auto* group : Bootstrap_->GetMasterCellGroupManager()->GetMasterCellGroupsForCell(selfCellTag)) {
                account->CellGroupToStatistics().try_emplace(group->GetId(), account->LocalStatistics());
            }
        }
    }

    void AddStatisticsUpdateToGossipQueue(TAccount* account)
    {
        if (AccountsAwaitingGossipDispatch_.emplace(account->GetId()).second) {
            AccountStatisticsUpdatesGossipQueue_.emplace_back(account->GetId());
        }
    }

    void OnAccountStatisticsGossip()
    {
        NProto::TReqSendAccountStatisticsGossip request;
        const auto& hydraManager = Bootstrap_->GetHydraFacade()->GetHydraManager();
        YT_UNUSED_FUTURE(CreateMutation(hydraManager, request)
            ->CommitAndLog(Logger()));
    }


    void HydraSendAccountStatisticsGossip(NProto::TReqSendAccountStatisticsGossip* /*request*/)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (!multicellManager->IsLocalMasterCellRegistered()) {
            return;
        }

        if (multicellManager->IsPrimaryMaster()) {
            SendAccountStatisticsGossipFromPrimaryCell();
        } else {
            SendAccountStatisticsGossipFromSecondaryCells();
        }
    }

    void AddGroupStatisticsToGossip(
        NProto::TReqSetAccountStatistics::TEntry* entry,
        TAccount* account,
        TCellTag cellTag)
    {
        const auto& cellStatistics = GetOrCrash(account->CellToStatistics(), cellTag);
        ToProto(entry->mutable_account_id(), account->GetId());
        ToProto(
            entry->mutable_statistics(),
            account->GetStatistics() - cellStatistics);
        const auto& groupManager = Bootstrap_->GetMasterCellGroupManager();
        for (auto* group : groupManager->GetMasterCellGroupsForCell(cellTag)) {
            auto groupId = group->GetId();
            auto* groupEntry = entry->add_group_statistics();
            ToProto(groupEntry->mutable_group_id(), groupId);
            ToProto(groupEntry->mutable_statistics(), account->GetStatistics(groupId) - cellStatistics);
        }
    }

    void SendAccountStatisticsGossipFromPrimaryCell()
    {
        // For each secondary cell, account statistics are being combined and sent.
        // Note, however, that every cell receives the sum of all other cells' information with its own data excluded.
        // This is done because cell statistics on the primary master might be outdated for any particular cell.

        const auto& multicellManager = Bootstrap_->GetMulticellManager();

        if (GetDynamicConfig()->SendOnlyUpdatesInAccountGossip) {
            auto batchSize = Bootstrap_->GetConfigManager()->GetConfig()->SecurityManager->PrimaryCellAccountGossipBatchSize;
            YT_TLOG_INFO("Sending statistics gossip message with updated accounts to secondary cells")
                .With("BatchSize", batchSize)
                .With("AccountStatisticsUpdatesGossipQueueSize", AccountStatisticsUpdatesGossipQueue_.size());
            THashMap<TCellTag, NProto::TReqSetAccountStatistics> cellTagToRequest;
            for (auto cellTag : multicellManager->GetRegisteredMasterCellTags()) {
                cellTagToRequest.emplace(cellTag, NProto::TReqSetAccountStatistics());
            }

            for (int batchMessageIndex = 0; batchMessageIndex < batchSize && !AccountStatisticsUpdatesGossipQueue_.empty(); ++batchMessageIndex) {
                auto accountId = AccountStatisticsUpdatesGossipQueue_.front();
                AccountsAwaitingGossipDispatch_.erase(accountId);
                AccountStatisticsUpdatesGossipQueue_.pop_front();

                auto* account = FindAccount(accountId);
                if (!IsObjectAlive(account)) {
                    continue;
                }

                for (auto& [cellTag, request] : cellTagToRequest) {
                    auto* entry = request.add_entries();
                    AddGroupStatisticsToGossip(entry, account, cellTag);
                }
            }

            for (const auto& [cellTag, request] : cellTagToRequest) {
                if (request.entries_size() != 0) {
                    multicellManager->PostToMaster(request, cellTag, true);
                }
            }
        } else {
            YT_TLOG_INFO("Sending account statistics gossip message to secondary cells");
            for (auto cellTag : multicellManager->GetRegisteredMasterCellTags()) {
                NProto::TReqSetAccountStatistics request;
                for (auto account : GetValuesSortedByKey(AccountMap_)) {
                    auto* entry = request.add_entries();
                    AddGroupStatisticsToGossip(entry, account, cellTag);
                }
                multicellManager->PostToMaster(request, cellTag, true);
            }
            AccountStatisticsUpdatesGossipQueue_.clear();
            AccountsAwaitingGossipDispatch_.clear();
        }
    }

    void SendAccountStatisticsGossipFromSecondaryCells()
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();

        if (GetDynamicConfig()->SendOnlyUpdatesInAccountGossip) {
            auto batchSize = Bootstrap_->GetConfigManager()->GetConfig()->SecurityManager->SecondaryCellAccountGossipBatchSize;
            YT_TLOG_INFO("Sending statistics gossip message with updated accounts to primary cell")
                .With("BatchSize", batchSize)
                .With("AccountStatisticsUpdatesGossipQueueSize", AccountStatisticsUpdatesGossipQueue_.size());
            NProto::TReqSetAccountStatistics request;
            request.set_cell_tag(multicellManager->GetCellTag().Underlying());
            for (int batchMessageIndex = 0; batchMessageIndex < batchSize && !AccountStatisticsUpdatesGossipQueue_.empty(); ++batchMessageIndex) {
                auto accountId = AccountStatisticsUpdatesGossipQueue_.front();
                AccountsAwaitingGossipDispatch_.erase(accountId);
                AccountStatisticsUpdatesGossipQueue_.pop_front();

                auto* account = FindAccount(accountId);
                if (!IsObjectAlive(account)) {
                    continue;
                }

                auto* entry = request.add_entries();
                ToProto(entry->mutable_account_id(), accountId);
                ToProto(entry->mutable_statistics(), account->LocalStatistics());
            }
            if (request.entries_size() != 0) {
                multicellManager->PostToPrimaryMaster(request, true);
            }
        } else {
            YT_TLOG_INFO("Sending account statistics gossip message to primary cell");
            NProto::TReqSetAccountStatistics request;
            request.set_cell_tag(multicellManager->GetCellTag().Underlying());
            for (auto account : GetValuesSortedByKey(AccountMap_)) {
                auto* entry = request.add_entries();
                ToProto(entry->mutable_account_id(), account->GetId());
                ToProto(entry->mutable_statistics(), account->LocalStatistics());
            }
            multicellManager->PostToPrimaryMaster(request, true);

            AccountStatisticsUpdatesGossipQueue_.clear();
            AccountsAwaitingGossipDispatch_.clear();
        }
    }

    void HydraSetAccountStatistics(NProto::TReqSetAccountStatistics* request)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            SetAccountStatisticsAtPrimaryCell(request);
        } else {
            SetAccountStatisticsAtSecondaryCells(request);
        }
    }

    void SetAccountStatisticsAtPrimaryCell(NProto::TReqSetAccountStatistics* request)
    {
        auto cellTag = TCellTag(request->cell_tag());

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsPrimaryMaster());

        if (!multicellManager->IsRegisteredMasterCell(cellTag)) {
            YT_TLOG_ERROR("Received account statistics gossip message from unknown cell")
                .With("CellTag", cellTag);
            return;
        }

        YT_TLOG_INFO("Received account statistics gossip message")
            .With("CellTag", cellTag);

        for (const auto& entry : request->entries()) {
            auto accountId = FromProto<TAccountId>(entry.account_id());
            auto* account = FindAccount(accountId);
            if (!IsObjectAlive(account)) {
                continue;
            }

            account->SetCellStatistics(cellTag, FromProto<TAccountStatistics>(entry.statistics()));
            AddStatisticsUpdateToGossipQueue(account);
        }
    }

    void SetAccountStatisticsAtSecondaryCells(NProto::TReqSetAccountStatistics* request)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsSecondaryMaster());

        YT_TLOG_INFO("Received account statistics gossip message");

        for (const auto& entry : request->entries()) {
            auto accountId = FromProto<TAccountId>(entry.account_id());
            auto* account = FindAccount(accountId);
            if (!IsObjectAlive(account)) {
                continue;
            }

            account->CellGroupToStatistics().clear();
            const auto& groupManager = Bootstrap_->GetMasterCellGroupManager();
            for (const auto& groupEntry : entry.group_statistics()) {
                auto groupId = FromProto<TMasterCellGroupId>(groupEntry.group_id());
                auto* group = groupManager->FindMasterCellGroup(groupId);
                if (!IsObjectAlive(group) || !group->Contains(multicellManager->GetCellTag())) {
                    continue;
                }
                account->CellGroupToStatistics()[groupId] =
                    FromProto<TAccountStatistics>(groupEntry.statistics()) + account->LocalStatistics();
            }
            // COMPAT(evanevannnn): gossip from an old primary contains only the total.
            if (entry.group_statistics().empty()) {
                account->CellGroupToStatistics()[account->GetUniversumGroupId()] =
                    FromProto<TAccountStatistics>(entry.statistics()) + account->LocalStatistics();
            }
        }
    }

    void HydraRecomputeMembershipClosure(NProto::TReqRecomputeMembershipClosure* /*request*/)
    {
        if (MustRecomputeMembershipClosure_) {
            DoRecomputeMembershipClosure();
        }
    }

    void HydraUpdateUserActivityStatistics(NProto::TReqUpdateUserActivityStatistics* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasMutationContext());

        for (const auto& update : request->updates()) {
            auto userId = FromProto<TUserId>(update.user_id());
            auto* user = FindUser(userId);
            if (!IsObjectAlive(user)) {
                continue;
            }

            // Update last seen time.
            auto lastSeenTime = FromProto<TInstant>(update.last_seen_time());
            if (lastSeenTime > user->GetLastSeenTime()) {
                user->SetLastSeenTime(lastSeenTime);
            }
        }
    }

    void HydraUpdateAccountMasterMemoryUsage(NProto::TReqUpdateAccountMasterMemoryUsage* request)
    {
        for (const auto& entry : request->entries()) {
            auto accountId = FromProto<TAccountId>(entry.account_id());
            auto* account = FindAccount(accountId);

            if (!IsObjectAlive(account)) {
                continue;
            }

            auto newDetailedMasterMemory = FromProto<TDetailedMasterMemory>(entry.detailed_master_memory_usage());
            auto masterMemoryUsageDelta = newDetailedMasterMemory - account->LocalStatistics().ResourceUsage.DetailedMasterMemory();

            auto statisticsDelta = TAccountStatistics();

            statisticsDelta.ResourceUsage.IncreaseDetailedMasterMemory(masterMemoryUsageDelta);
            statisticsDelta.CommittedResourceUsage.IncreaseDetailedMasterMemory(masterMemoryUsageDelta);

            if (IsChunkHostCell_) {
                auto chunkHostCellMasterMemoryUsageDelta = masterMemoryUsageDelta.GetTotal();

                statisticsDelta.ResourceUsage.IncreaseChunkHostCellMasterMemory(chunkHostCellMasterMemoryUsageDelta);
                statisticsDelta.CommittedResourceUsage.IncreaseChunkHostCellMasterMemory(chunkHostCellMasterMemoryUsageDelta);
            }
            IncreaseLocalAndClusterAccountStatistics(account, statisticsDelta);
        }
    }

    void DoUpdateAccountResourceUsageLease(
        TAccountResourceUsageLease* accountResourceUsageLease,
        const TClusterResources& resources)
    {
        auto* account = accountResourceUsageLease->Account().Get();
        auto* transaction = accountResourceUsageLease->GetTransaction().Get();

        auto resourcesDelta = resources - accountResourceUsageLease->Resources();

        ChargeAccountAncestry(
            account,
            [&] (TAccount* account) {
                auto statisticsDelta = TAccountStatistics(resourcesDelta, TClusterResources());

                IncreaseLocalAndClusterAccountStatistics(account, statisticsDelta);
            });

        auto* transactionResources = GetTransactionAccountUsage(transaction, account);
        *transactionResources += resourcesDelta;

        accountResourceUsageLease->Resources() = resources;
    }

    void OnTransactionFinished(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(transaction->NestedTransactions().empty());

        if (transaction->AccountResourceUsageLeases().empty()) {
            return;
        }

        // Remove account usage leases that belong to transaction.
        auto accountResourceUsageLeases = transaction->AccountResourceUsageLeases();
        for (auto accountResourceUsageLease : accountResourceUsageLeases) {
            const auto& objectManager = Bootstrap_->GetObjectManager();
            // NB: Unref of account usage lease removes it from transaction that lease belongs to.
            YT_VERIFY(objectManager->UnrefObject(accountResourceUsageLease) == 0);
        }

        YT_VERIFY(transaction->AccountResourceUsageLeases().empty());
    }

    void OnReplicateKeysToSecondaryMaster(TCellTag cellTag)
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        const auto& chunkManager = Bootstrap_->GetChunkManager();

        // NB: media are referenced by accounts, so the former must be replicated
        // before the latter. That's why it's done here and not in the chunk manager.

        // Sort media by index to make sure they have the same indexing in the secondary
        // cell. Also, this makes the code deterministic which is a must.
        std::vector<TMedium*> media;
        media.reserve(chunkManager->Media().size());
        for (auto [mediumId, medium] : chunkManager->Media()) {
            if (IsObjectAlive(medium)) {
                media.push_back(medium);
            }
        }
        auto indexLess = [] (TMedium* lhs, TMedium* rhs) {
            return lhs->GetIndex() < rhs->GetIndex();
        };
        std::sort(media.begin(), media.end(), indexLess);
        for (auto* medium : media) {
            objectManager->ReplicateObjectCreationToSecondaryMaster(medium, cellTag);
        }

        auto accounts = GetValuesSortedByKey(AccountMap_);
        for (auto* account : accounts) {
            objectManager->ReplicateObjectCreationToSecondaryMaster(account, cellTag);
        }

        auto users = GetValuesSortedByKey(UserMap_);
        for (auto* user : users) {
            objectManager->ReplicateObjectCreationToSecondaryMaster(user, cellTag);
        }

        auto groups = GetValuesSortedByKey(GroupMap_);
        for (auto* group : groups) {
            objectManager->ReplicateObjectCreationToSecondaryMaster(group, cellTag);
        }
    }

    void OnReplicateValuesToSecondaryMaster(TCellTag cellTag)
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        const auto& chunkManager = Bootstrap_->GetChunkManager();

        auto media = GetValuesSortedByKey(chunkManager->Media());
        for (auto* medium : media) {
            objectManager->ReplicateObjectAttributesToSecondaryMaster(medium, cellTag);
        }

        auto accounts = GetValuesSortedByKey(AccountMap_);
        for (auto* account : accounts) {
            objectManager->ReplicateObjectAttributesToSecondaryMaster(account, cellTag);
        }

        auto users = GetValuesSortedByKey(UserMap_);
        for (auto* user : users) {
            objectManager->ReplicateObjectAttributesToSecondaryMaster(user, cellTag);
        }

        auto groups = GetValuesSortedByKey(GroupMap_);
        for (auto* group : groups) {
            objectManager->ReplicateObjectAttributesToSecondaryMaster(group, cellTag);
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto replicateMembership = [&] (TSubject* subject) {
            for (auto group : subject->MemberOf()) {
                auto req = TGroupYPathProxy::AddMember(FromObjectId(group->GetId()));
                req->set_name(ToProto(subject->GetName()));
                req->set_ignore_existing(true);
                multicellManager->PostToMaster(req, cellTag);
            }
        };

        for (auto* user : users) {
            replicateMembership(user);
        }

        for (auto* group : groups) {
            replicateMembership(group);
        }
    }

    void OnSecondaryMasterRegisteredAtPrimary(TCellTag cellTag)
    {
        YT_VERIFY(Bootstrap_->IsPrimaryMaster());

        auto accounts = GetValuesSortedByKey(AccountMap_);
        for (auto* account : accounts) {
            account->CellToStatistics().emplace(cellTag, TAccountStatistics{});
        }
    }

    void ValidateSubjectName(const std::string& name)
    {
        if (name.empty()) {
            THROW_ERROR_EXCEPTION("Subject name cannot be empty");
        }
        auto* subjectByAlias = FindSubjectByAlias(name, false /*activeLifeStageOnly*/);
        if (subjectByAlias) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Alias %Qv already exists and points to %Qv",
                name, subjectByAlias->GetName());
        }
        if (FindUserByName(name, false /*activeLifeStageOnly*/)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "User %Qv already exists",
                name);
        }

        if (FindGroupByName(name)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Group %Qv already exists",
                name);
        }
    }

    class TPermissionChecker
    {
    public:
        TPermissionChecker(
            TSecurityManager* impl,
            TUser* user,
            EPermission permission,
            const TPermissionCheckOptions* options)
            : MatchAceSubjectCallback_(
                user,
                impl->GetOwnerUser())
            , Underlying_(permission, MatchAceSubjectCallback_, options, impl->GetDynamicConfig()->CheckAllAceColumnsFullRead)
        {
            YT_TLOG_ALERT_IF(PopCount(permission) > 1 && Any(permission & EPermission::FullRead), "Checking \"full_read\" and some other permission")
                .With("FullPermissions", permission);

            if (auto fastAction = FastCheckPermission(user, permission, impl);
                fastAction != ESecurityAction::Undefined)
            {
                FastCheckResponse_ = MakeFastCheckPermissionResponse(fastAction, *options);
            }
        }

        bool ShouldProceed() const
        {
            return !FastCheckResponse_.has_value() && Underlying_.ShouldProceed();
        }

        void ProcessAce(
            const TAccessControlEntry& ace,
            TSubject* owner,
            TObject* object,
            int depth)
        {
            if (auto error = NSecurityClient::CheckAceCorrect(ace); !error.IsOK()) {
                YT_TLOG_ALERT("Got invalid ACE; skipping")
                    .With("Ace", ConvertToYsonString(ace, EYsonFormat::Text))
                    .With(error);
                return;
            }

            MatchAceSubjectCallback_.SetOwnerSubjectOverride(owner);
            return Underlying_.ProcessAce(ace, GetObjectId(object), depth);
        }

        TPermissionCheckResponse GetResponse() &&
        {
            if (FastCheckResponse_.has_value()) {
                return std::move(*FastCheckResponse_);
            }
            return std::move(Underlying_).GetResponse();
        }

    private:
        class TAdjustAndMatchAceSubjectCallback
        {
        public:
            DEFINE_BYVAL_RW_PROPERTY(TSubject*, OwnerSubjectOverride);

        public:
            TAdjustAndMatchAceSubjectCallback(
                TUser* user,
                TSubject* builtinOwnerSubject)
                : User_(user)
                , BuiltinOwnerSubject_(builtinOwnerSubject)
            { }

            TSubjectId operator()(const TAccessControlEntry& ace) const
            {
                if (ace.SubjectTagFilter &&
                    !ace.SubjectTagFilter->IsSatisfiedBy(User_->Tags()))
                {
                    return NullObjectId;
                }

                for (auto subject : ace.Subjects) {
                    auto* adjustedSubject = subject == BuiltinOwnerSubject_ && OwnerSubjectOverride_
                        ? OwnerSubjectOverride_
                        : subject.Get();
                    if (!adjustedSubject) {
                        continue;
                    }

                    if (CheckSubjectMatch(adjustedSubject, User_)) {
                        return adjustedSubject->GetId();
                    }
                }
                return NullObjectId;
            }

        private:
            TUser* const User_;
            TSubject* const BuiltinOwnerSubject_;

            static bool CheckSubjectMatch(TSubject* subject, TUser* user)
            {
                switch (subject->GetType()) {
                    case EObjectType::User:
                        return subject == user;

                    case EObjectType::Group: {
                        auto* subjectGroup = subject->AsGroup();
                        return user->RecursiveMemberOf().find(subjectGroup) != user->RecursiveMemberOf().end();
                    }

                    default:
                        YT_ABORT();
                }
            }
        };
        TAdjustAndMatchAceSubjectCallback MatchAceSubjectCallback_;

        using TChecker = NSecurityServer::TPermissionChecker<
            TAccessControlEntry,
            const TAdjustAndMatchAceSubjectCallback&>;
        TChecker Underlying_;

        std::optional<TPermissionCheckResponse> FastCheckResponse_;

        static ESecurityAction FastCheckPermission(
            TUser* user,
            EPermission permission,
            TSecurityManager* securityManager)
        {
            // "replicator", though being superuser, can only read in safe mode.
            if (user == securityManager->ReplicatorUser_ &&
                !IsOnlyReadPermissionSet(permission) &&
                securityManager->IsSafeMode())
            {
                return ESecurityAction::Deny;
            }

            // Banned users are denied any permission.
            if (user->GetBanned()) {
                return ESecurityAction::Deny;
            }

            // "root" and "superusers" need no authorization.
            if (securityManager->IsSuperuser(user)) {
                return ESecurityAction::Allow;
            }

            // Non-reads are forbidden in safe mode.
            if (!IsOnlyReadPermissionSet(permission) &&
                securityManager->IsSafeMode())
            {
                return ESecurityAction::Deny;
            }

            return ESecurityAction::Undefined;
        }
    };

    const TDynamicSecurityManagerConfigPtr& GetDynamicConfig() const
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->SecurityManager;
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr /*oldClusterConfig*/)
    {
        const auto& newConfig = GetDynamicConfig();

        if (AccountStatisticsGossipProfilingExecutor_) {
            AccountStatisticsGossipProfilingExecutor_->SetPeriod(newConfig->AccountStatisticsGossipProfilingPeriod);
        }

        if (AccountStatisticsGossipExecutor_) {
            AccountStatisticsGossipExecutor_->SetPeriod(newConfig->AccountStatisticsGossipPeriod);
        }

        if (MembershipClosureRecomputeExecutor_) {
            MembershipClosureRecomputeExecutor_->SetPeriod(newConfig->MembershipClosureRecomputePeriod);
        }

        if (AccountMasterMemoryUsageUpdateExecutor_) {
            AccountMasterMemoryUsageUpdateExecutor_->SetPeriod(newConfig->AccountMasterMemoryUsageUpdatePeriod);
        }

        MaybeToggleAccountsProfiling();

        if (AccountsProfilingExecutor_) {
            AccountsProfilingExecutor_->SetPeriod(newConfig->AccountsProfilingPeriod);
        }

        if (HasMutationContext()) {
            RecomputeMasterMemoryUsageOnConfigChange();
        }

        // COMPAT(theevilbird): Remove after 27.1.
        if (newConfig->SyncClusterwideAndDefaultLimits) {
            for (auto [userId, user] : UserMap_) {

                auto getTotalPerCellLimit = [](const THashMap<NObjectServer::TCellTag, int>& perCellLimits) -> int {
                    auto result = std::accumulate(perCellLimits.begin(), perCellLimits.end(), 0,
                        [](int lhs, std::pair<NObjectServer::TCellTag, int> rhs) {
                            return lhs + rhs.second;
                        });
                    return result;
                };

                auto requestLimits = user->GetObjectServiceRequestLimits();

                auto defaultReadRequestRate = requestLimits->ReadRequestRateLimits->GetCellDefault();
                auto clusterwideReadRequestRate = requestLimits->ReadRequestRateLimits->GetClusterwide();
                auto totalPerCellReadRequestRate = getTotalPerCellLimit(requestLimits->ReadRequestRateLimits->PerCell());
                std::optional<int> newClusterwideReadRequestRate;
                if (!defaultReadRequestRate || !clusterwideReadRequestRate) {
                    newClusterwideReadRequestRate = std::nullopt;
                } else {
                    newClusterwideReadRequestRate = Max<int>(*defaultReadRequestRate, *clusterwideReadRequestRate, totalPerCellReadRequestRate);
                }
                requestLimits->ReadRequestRateLimits->SetClusterwide(newClusterwideReadRequestRate);

                auto defaultWriteRequestRate = requestLimits->WriteRequestRateLimits->GetCellDefault();
                auto clusterwideWriteRequestRate = requestLimits->WriteRequestRateLimits->GetClusterwide();
                auto totalPerCellWriteRequestRate = getTotalPerCellLimit(requestLimits->WriteRequestRateLimits->PerCell());
                std::optional<int> newClusterwideWriteRequestRate;
                if (!defaultWriteRequestRate || !clusterwideWriteRequestRate) {
                    newClusterwideWriteRequestRate = std::nullopt;
                } else {
                    newClusterwideWriteRequestRate = Max<int>(*defaultWriteRequestRate, *clusterwideWriteRequestRate, totalPerCellWriteRequestRate);
                }
                requestLimits->WriteRequestRateLimits->SetClusterwide(newClusterwideWriteRequestRate);

                auto defaultRequestQueueSize = requestLimits->RequestQueueSizeLimits->GetCellDefault();
                auto clusterwideRequestQueueSize = requestLimits->RequestQueueSizeLimits->GetClusterwide();
                auto totalPerCellRequestQueueSize = getTotalPerCellLimit(requestLimits->RequestQueueSizeLimits->PerCell());
                auto newClusterwideRequestQueueSize = Max<int>(defaultRequestQueueSize, clusterwideRequestQueueSize, totalPerCellRequestQueueSize);
                requestLimits->RequestQueueSizeLimits->SetClusterwide(newClusterwideRequestQueueSize);
            }

            newConfig->SyncClusterwideAndDefaultLimits = false;
        }
    }

    void RecomputeMasterMemoryUsageOnConfigChange()
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto cellTag = multicellManager->GetCellTag();
        auto roles = multicellManager->GetMasterCellRoles(cellTag);
        auto wasChunkHostCell = IsChunkHostCell_;
        IsChunkHostCell_ = Any(roles & EMasterCellRoles::ChunkHost);
        if (wasChunkHostCell != IsChunkHostCell_) {
            for (auto [accountId, account] : AccountMap_) {
                if (!IsObjectAlive(account)) {
                    continue;
                }

                const auto& localStatistics = account->LocalStatistics();
                const auto& localResourceUsage = localStatistics.ResourceUsage;
                const auto& localCommittedUsage = localStatistics.CommittedResourceUsage;

                if (wasChunkHostCell) {
                    auto statisticsDelta = TAccountStatistics(
                        TClusterResources().SetChunkHostCellMasterMemory(-localResourceUsage.GetChunkHostCellMasterMemory()),
                        TClusterResources().SetChunkHostCellMasterMemory(-localCommittedUsage.GetChunkHostCellMasterMemory())
                    );

                    IncreaseLocalAndClusterAccountStatistics(account, statisticsDelta);

                    const auto& statistics = account->GetStatistics();
                    if (statistics.ResourceUsage.GetChunkHostCellMasterMemory() < 0) {
                        YT_TLOG_ALERT("Chunk host cell memory is negative after removing chunk host role from cell")
                            .With("CellTag", cellTag);
                    }

                    if (statistics.CommittedResourceUsage.GetChunkHostCellMasterMemory() < 0) {
                        YT_TLOG_ALERT("Committed chunk host cell memory is negative after removing chunk host role from cell")
                            .With("CellTag", cellTag);
                    }
                } else {
                    auto statisticsDelta = TAccountStatistics(
                        TClusterResources().SetChunkHostCellMasterMemory(localResourceUsage.DetailedMasterMemory().GetTotal()),
                        TClusterResources().SetChunkHostCellMasterMemory(localCommittedUsage.DetailedMasterMemory().GetTotal())
                    );

                    IncreaseLocalAndClusterAccountStatistics(account, statisticsDelta);
                }
            }
        }
    }
};

DEFINE_ENTITY_MAP_ACCESSORS(TSecurityManager, Account, TAccount, AccountMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TSecurityManager, AccountResourceUsageLease, TAccountResourceUsageLease, AccountResourceUsageLeaseMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TSecurityManager, User, TUser, UserMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TSecurityManager, Group, TGroup, GroupMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TSecurityManager, NetworkProject, TNetworkProject, NetworkProjectMap_);

////////////////////////////////////////////////////////////////////////////////

TAccountTypeHandler::TAccountTypeHandler(TSecurityManager* owner)
    : TNonversionedMapObjectTypeHandlerBase<TAccount>(owner->Bootstrap_, &owner->AccountMap_)
    , Owner_(owner)
{ }

TObject* TAccountTypeHandler::CreateObject(
    TObjectId hintId,
    IAttributeDictionary* attributes)
{
    auto name = attributes->GetAndRemove<std::string>(EInternedAttributeKey::Name.Unintern());
    CheckObjectName(name)
        .ThrowOnError();

    auto parentName = attributes->GetAndRemove<std::string>("parent_name", NSecurityClient::RootAccountName);
    auto* parent = Owner_->GetAccountByNameOrThrow(parentName, true /*activeLifeStageOnly*/);
    attributes->Set("hint_id", hintId);

    auto* account = CreateObjectImpl(name, parent, attributes);
    return account;
}

std::optional<TObject*> TAccountTypeHandler::FindObjectByAttributes(
    const NYTree::IAttributeDictionary* attributes)
{
    auto name = attributes->Get<std::string>("name");
    auto parentName = attributes->Get<std::string>("parent_name", RootAccountName);
    auto* parent = Owner_->GetAccountByNameOrThrow(parentName, true /*activeLifeStageOnly*/);

    return parent->FindChild(name);
}

TIntrusivePtr<TNonversionedMapObjectProxyBase<TAccount>> TAccountTypeHandler::GetMapObjectProxy(
    TAccount* account)
{
    return CreateAccountProxy(Owner_->Bootstrap_, &Metadata_, account);
}

void TAccountTypeHandler::DoZombifyObject(TAccount* account)
{
    TNonversionedMapObjectTypeHandlerBase<TAccount>::DoZombifyObject(account);
    Owner_->DestroyAccount(account);
}

void TAccountTypeHandler::RegisterName(const std::string& name, TAccount* account) noexcept
{
    Owner_->RegisterAccountName(name, account);
}

void TAccountTypeHandler::UnregisterName(const std::string& name, TAccount* /*account*/) noexcept
{
    Owner_->UnregisterAccountName(name);
}

TYPath TAccountTypeHandler::GetRootPath(const TAccount* rootAccount) const
{
    YT_VERIFY(rootAccount == Owner_->GetRootAccount());
    return RootAccountCypressPath;
}

std::optional<int> TAccountTypeHandler::GetSubtreeSizeLimit() const
{
    return Owner_->GetDynamicConfig()->MaxAccountSubtreeSize;
}

////////////////////////////////////////////////////////////////////////////////

TAccountResourceUsageLeaseTypeHandler::TAccountResourceUsageLeaseTypeHandler(TSecurityManager* owner)
    : TObjectTypeHandlerWithMapBase<TAccountResourceUsageLease>(owner->Bootstrap_, &owner->AccountResourceUsageLeaseMap_)
    , Owner_(owner)
{ }

TObject* TAccountResourceUsageLeaseTypeHandler::CreateObject(
    TObjectId hintId,
    IAttributeDictionary* attributes)
{
    auto transactionId = attributes->GetAndRemove<TTransactionId>("transaction_id");

    auto accountName = attributes->GetAndRemove<std::string>("account");

    return Owner_->CreateAccountResourceUsageLease(accountName, transactionId, hintId);
}

void TAccountResourceUsageLeaseTypeHandler::DoZombifyObject(TAccountResourceUsageLease* accountResourceUsageLease)
{
    TObjectTypeHandlerWithMapBase<TAccountResourceUsageLease>::DoZombifyObject(accountResourceUsageLease);
    Owner_->ZombifyAccountResourceUsageLease(accountResourceUsageLease);
}

////////////////////////////////////////////////////////////////////////////////

TUserTypeHandler::TUserTypeHandler(TSecurityManager* owner)
    : TObjectTypeHandlerWithMapBase(owner->Bootstrap_, &owner->UserMap_)
    , Owner_(owner)
{ }

TObject* TUserTypeHandler::CreateObject(
    TObjectId hintId,
    IAttributeDictionary* attributes)
{
    auto name = attributes->GetAndRemove<std::string>("name");

    return Owner_->CreateUser(name, hintId);
}

std::optional<TObject*> TUserTypeHandler::FindObjectByAttributes(
    const NYTree::IAttributeDictionary* attributes)
{
    auto name = attributes->Get<std::string>("name");

    return Owner_->FindUserByNameOrAlias(name, /*activeLifeStageOnly*/ true);
}

IObjectProxyPtr TUserTypeHandler::DoGetProxy(
    TUser* user,
    TTransaction* /*transaction*/)
{
    return CreateUserProxy(Owner_->Bootstrap_, &Metadata_, user);
}

void TUserTypeHandler::DoZombifyObject(TUser* user)
{
    TObjectTypeHandlerWithMapBase::DoZombifyObject(user);
    Owner_->DestroyUser(user);
}

////////////////////////////////////////////////////////////////////////////////

TGroupTypeHandler::TGroupTypeHandler(TSecurityManager* owner)
    : TObjectTypeHandlerWithMapBase(owner->Bootstrap_, &owner->GroupMap_)
    , Owner_(owner)
{ }

TObject* TGroupTypeHandler::CreateObject(
    TObjectId hintId,
    IAttributeDictionary* attributes)
{
    auto name = attributes->GetAndRemove<std::string>(EInternedAttributeKey::Name.Unintern());

    return Owner_->CreateGroup(name, hintId);
}

IObjectProxyPtr TGroupTypeHandler::DoGetProxy(
    TGroup* group,
    TTransaction* /*transaction*/)
{
    return CreateGroupProxy(Owner_->Bootstrap_, &Metadata_, group);
}

void TGroupTypeHandler::DoZombifyObject(TGroup* group)
{
    TObjectTypeHandlerWithMapBase::DoZombifyObject(group);
    Owner_->DestroyGroup(group);
}

std::optional<TObject*> TGroupTypeHandler::FindObjectByAttributes(
    const NYTree::IAttributeDictionary* attributes)
{
    auto name = attributes->Get<std::string>(EInternedAttributeKey::Name.Unintern());

    return Owner_->FindGroupByNameOrAlias(name);
}

////////////////////////////////////////////////////////////////////////////////

TNetworkProjectTypeHandler::TNetworkProjectTypeHandler(TSecurityManager* owner)
    : TObjectTypeHandlerWithMapBase(owner->Bootstrap_, &owner->NetworkProjectMap_)
    , Owner_(owner)
{ }

TObject* TNetworkProjectTypeHandler::CreateObject(
    TObjectId hintId,
    IAttributeDictionary* attributes)
{
    auto name = attributes->GetAndRemove<std::string>(EInternedAttributeKey::Name.Unintern());

    return Owner_->CreateNetworkProject(name, hintId);
}

IObjectProxyPtr TNetworkProjectTypeHandler::DoGetProxy(
    TNetworkProject* networkProject,
    TTransaction* /*transaction*/)
{
    return CreateNetworkProjectProxy(Owner_->Bootstrap_, &Metadata_, networkProject);
}

void TNetworkProjectTypeHandler::DoZombifyObject(TNetworkProject* networkProject)
{
    TObjectTypeHandlerWithMapBase::DoZombifyObject(networkProject);
    Owner_->DestroyNetworkProject(networkProject);
}

////////////////////////////////////////////////////////////////////////////////

TProxyRoleTypeHandler::TProxyRoleTypeHandler(TSecurityManager* owner)
    : TObjectTypeHandlerWithMapBase(owner->Bootstrap_, &owner->ProxyRoleMap_)
    , Owner_(owner)
{ }

TObject* TProxyRoleTypeHandler::CreateObject(
    TObjectId hintId,
    IAttributeDictionary* attributes)
{
    auto name = attributes->GetAndRemove<std::string>(EInternedAttributeKey::Name.Unintern());
    auto proxyKind = attributes->GetAndRemove<NApi::EProxyKind>(EInternedAttributeKey::ProxyKind.Unintern());

    return Owner_->CreateProxyRole(name, proxyKind, hintId);
}

IObjectProxyPtr TProxyRoleTypeHandler::DoGetProxy(
    TProxyRole* proxyRole,
    TTransaction* /*transaction*/)
{
    return CreateProxyRoleProxy(Owner_->Bootstrap_, &Metadata_, proxyRole);
}

void TProxyRoleTypeHandler::DoZombifyObject(TProxyRole* proxyRole)
{
    TObjectTypeHandlerWithMapBase::DoZombifyObject(proxyRole);
    Owner_->DestroyProxyRole(proxyRole);
}

////////////////////////////////////////////////////////////////////////////////

ISecurityManagerPtr CreateSecurityManager(TBootstrap* bootstrap)
{
    return New<TSecurityManager>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSecurityServer
