#include "user_proxy.h"
#include "account.h"
#include "network_project.h"
#include "security_manager.h"
#include "subject_proxy_detail.h"
#include "user.h"
#include "helpers.h"

#include <yt/yt/server/master/cell_server/tamed_cell_manager.h>
#include <yt/yt/server/master/cell_server/cell_bundle.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>

#include <yt/yt/server/master/security_server/config.h>

#include <yt/yt/server/master/tablet_server/tablet_cell_bundle.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/security_client/proto/user_ypath.pb.h>

#include <yt/yt/core/misc/arithmetic_formula.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_proxy.h>

namespace NYT::NSecurityServer {

using namespace NApi;
using namespace NYTree;
using namespace NYson;
using namespace NObjectServer;
using namespace NConcurrency;
using namespace NCellMaster;
using namespace NServer;

////////////////////////////////////////////////////////////////////////////////

class TUserProxy
    : public TSubjectProxy<TUser>
{
public:
    using TSubjectProxy::TSubjectProxy;

private:
    using TBase = TSubjectProxy<TUser>;

    void ValidateRemoval() override
    {
        const auto* user = GetThisImpl();
        if (user->IsBuiltin())  {
            THROW_ERROR_EXCEPTION("Cannot remove a built-in user %Qv",
                user->GetName());
        }
        ValidatePermission(EPermissionCheckScope::This, EPermission::Remove);
    }

    void ListSystemAttributes(std::vector<ISystemAttributeProvider::TAttributeDescriptor>* descriptors) override
    {
        TBase::ListSystemAttributes(descriptors);

        auto* user = GetThisImpl();
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto isRoot = user == securityManager->GetRootUser();
        auto chunkServiceWeightConfigPresent = user->GetChunkServiceUserRequestWeightThrottlerConfig() != nullptr;
        auto chunkServiceBytesConfigPresent = user->GetChunkServiceUserRequestBytesThrottlerConfig() != nullptr;

        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Banned)
            .SetWritable(true)
            .SetReplicated(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ReadRequestRateLimit)
            .SetPresent(!isRoot)
            .SetWritable(true)
            .SetReplicated(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::WriteRequestRateLimit)
            .SetPresent(!isRoot)
            .SetWritable(true)
            .SetReplicated(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::RequestQueueSizeLimit)
            .SetWritable(true)
            .SetReplicated(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::RequestLimits)
            .SetWritable(true)
            .SetReplicated(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ActiveTransactionCountAlertThresholdAndLimitOverride)
            .SetPresent(user->GetActiveTransactionCountAlertThresholdAndLimitOverride().has_value())
            .SetRemovable(true)
            .SetWritable(true)
            .SetReplicated(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::UsableAccounts)
            .SetOpaque(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::UsableNetworkProjects)
            .SetOpaque(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::UsableTabletCellBundles)
            .SetOpaque(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkServiceRequestWeightThrottler)
            .SetWritable(true)
            .SetRemovable(true)
            .SetReplicated(true)
            .SetPresent(chunkServiceWeightConfigPresent));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::ChunkServiceRequestBytesThrottler)
            .SetWritable(true)
            .SetRemovable(true)
            .SetReplicated(true)
            .SetPresent(chunkServiceBytesConfigPresent));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::HashedPassword)
            .SetPresent(static_cast<bool>(user->HashedPassword()))
            .SetWritable(true)
            .SetRemovable(true)
            .SetOpaque(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::PasswordSalt)
            .SetPresent(static_cast<bool>(user->PasswordSalt()))
            .SetWritable(true)
            .SetRemovable(true)
            .SetOpaque(true));
        descriptors->push_back(EInternedAttributeKey::PasswordRevision);
        descriptors->push_back(EInternedAttributeKey::LastSeenTime);
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::PendingRemoval)
            .SetWritable(true)
            .SetReplicated(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::Tags)
            .SetWritable(true)
            .SetRemovable(true)
            .SetReplicated(true));
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::UserLinks)
            .SetWritable(true)
            .SetRemovable(true)
            .SetReplicated(true));
    }

    bool GetBuiltinAttribute(TInternedAttributeKey key, NYson::IYsonConsumer* consumer) override
    {
        auto* user = GetThisImpl();

        switch (key) {
            case EInternedAttributeKey::Banned:
                BuildYsonFluently(consumer)
                    .Value(user->GetBanned());
                return true;

            case EInternedAttributeKey::ReadRequestRateLimit:
                BuildYsonFluently(consumer)
                    .Value(user->GetRequestRateLimit(EUserWorkloadType::Read));
                return true;

            case EInternedAttributeKey::WriteRequestRateLimit:
                BuildYsonFluently(consumer)
                    .Value(user->GetRequestRateLimit(EUserWorkloadType::Write));
                return true;

            case EInternedAttributeKey::RequestQueueSizeLimit:
                BuildYsonFluently(consumer)
                    .Value(user->GetRequestQueueSizeLimit(NObjectClient::InvalidCellTag));
                return true;

            case EInternedAttributeKey::RequestLimits: {
                const auto& multicellManager = Bootstrap_->GetMulticellManager();

                auto userLimitsSerializer = TSerializableUserRequestLimitsConfig::CreateFrom(user->GetObjectServiceRequestLimits(), multicellManager);
                BuildYsonFluently(consumer)
                    .Value(userLimitsSerializer);

                return true;
            }

            case EInternedAttributeKey::ActiveTransactionCountAlertThresholdAndLimitOverride: {
                auto limitsOverride = user->GetActiveTransactionCountAlertThresholdAndLimitOverride();
                if (!limitsOverride) {
                    break;
                }
                auto [threshold, limit] = *limitsOverride;
                BuildYsonFluently(consumer)
                    .BeginMap()
                        .Item("alert_threshold").Value(threshold)
                        .Item("limit").Value(limit)
                    .EndMap();
                return true;
            }

            case EInternedAttributeKey::ChunkServiceRequestWeightThrottler: {
                if (!user->GetChunkServiceUserRequestWeightThrottlerConfig()) {
                    break;
                }

                auto config = user->GetChunkServiceUserRequestWeightThrottlerConfig();
                BuildYsonFluently(consumer)
                    .Value(config);
                return true;
            }

            case EInternedAttributeKey::ChunkServiceRequestBytesThrottler: {
                if (!user->GetChunkServiceUserRequestBytesThrottlerConfig()) {
                    break;
                }

                auto config = user->GetChunkServiceUserRequestBytesThrottlerConfig();
                BuildYsonFluently(consumer)
                    .Value(config);
                return true;
            }

            case EInternedAttributeKey::UsableAccounts: {
                const auto& securityManager = Bootstrap_->GetSecurityManager();
                BuildYsonFluently(consumer)
                    .DoListFor(securityManager->Accounts(), [&] (TFluentList fluent, const std::pair<const TAccountId, TAccount*>& pair) {
                        auto* account = pair.second;

                        if (!IsObjectAlive(account)) {
                            return;
                        }

                        auto permissionCheckResult = securityManager->CheckPermission(account, user, EPermission::Use);
                        if (permissionCheckResult.Action == ESecurityAction::Allow) {
                            fluent.Item().Value(account->GetName());
                        }
                    });
                return true;
            }

            case EInternedAttributeKey::UsableTabletCellBundles: {
                const auto& cellManager = Bootstrap_->GetTamedCellManager();
                const auto& securityManager = Bootstrap_->GetSecurityManager();
                BuildYsonFluently(consumer)
                    .DoListFor(cellManager->CellBundles(), [&] (TFluentList fluent,
                        const std::pair<const NCellServer::TCellBundleId, NCellServer::TCellBundle*>& pair) {
                        auto* cellBundle = pair.second;
                        if (!IsObjectAlive(cellBundle)) {
                            return;
                        }
                        if (cellBundle->GetType() != EObjectType::TabletCellBundle) {
                            return;
                        }
                        auto* tabletCellBundle = cellBundle->As<NTabletServer::TTabletCellBundle>();
                        auto permissionCheckResult = securityManager->CheckPermission(tabletCellBundle, user, EPermission::Use);
                        if (permissionCheckResult.Action == ESecurityAction::Allow) {
                            fluent.Item().Value(tabletCellBundle->GetName());
                        }
                    });
                return true;
            }

            case EInternedAttributeKey::UsableNetworkProjects: {
                const auto& securityManager = Bootstrap_->GetSecurityManager();
                BuildYsonFluently(consumer)
                    .DoListFor(securityManager->NetworkProjects(), [&] (TFluentList fluent, const std::pair<const TNetworkProjectId, TNetworkProject*>& pair) {
                        auto* networkProject = pair.second;

                        if (!IsObjectAlive(networkProject)) {
                            return;
                        }

                        auto permissionCheckResult = securityManager->CheckPermission(networkProject, user, EPermission::Use);
                        if (permissionCheckResult.Action == ESecurityAction::Allow) {
                            fluent.Item().Value(networkProject->GetName());
                        }
                    });
                return true;
            }

            case EInternedAttributeKey::PasswordRevision:
                BuildYsonFluently(consumer)
                    .Value(user->GetPasswordRevision());
                return true;

            case EInternedAttributeKey::HashedPassword:
                if (!user->HashedPassword()) {
                    break;
                }

                BuildYsonFluently(consumer)
                    .Value(user->HashedPassword());
                return true;

            case EInternedAttributeKey::PasswordSalt:
                if (!user->PasswordSalt()) {
                    break;
                }

                BuildYsonFluently(consumer)
                    .Value(user->PasswordSalt());
                return true;

            case EInternedAttributeKey::Tags:
                BuildYsonFluently(consumer)
                    .Value(user->Tags().GetSourceTags());
                return true;

            case EInternedAttributeKey::UserLinks:
                BuildYsonFluently(consumer)
                    .Value(user->UserLinks());
                return true;

            case EInternedAttributeKey::PendingRemoval:
                BuildYsonFluently(consumer)
                    .Value(user->GetPendingRemoval());
                return true;

            default:
                break;
        }

        return TBase::GetBuiltinAttribute(key, consumer);
    }

    TFuture<TYsonString> GetBuiltinAttributeAsync(TInternedAttributeKey key) override
    {
        auto* user = GetThisImpl();
        switch (key) {
            case EInternedAttributeKey::LastSeenTime: {
                std::vector<TFuture<TYPathProxy::TRspGetPtr>> asyncResults;
                if (IsPrimaryMaster()) {
                    const auto& securityManager = Bootstrap_->GetSecurityManager();
                    auto userNameToForward = securityManager->GetAuthenticatedUserNameToForward();

                    const auto& multicellManager = Bootstrap_->GetMulticellManager();
                    auto nodeHostCellTags = multicellManager->GetNodeHostMasterCells();

                    for (auto nodeHostCellTag : nodeHostCellTags) {
                        if (nodeHostCellTag == multicellManager->GetCellTag()) {
                            continue;
                        }

                        auto proxy = NObjectClient::TObjectServiceProxy::FromDirectMasterChannel(
                            multicellManager->GetMasterChannelOrThrow(nodeHostCellTag, NHydra::EPeerKind::Follower));
                        asyncResults.push_back(proxy.ExecuteAs(userNameToForward, TYPathProxy::Get(user->GetObjectPath() + "/@last_seen_time")));
                    }
                }

                return AllSucceeded(asyncResults).Apply(
                    BIND([initialLastSeenTime = user->GetLastSeenTime()] (const std::vector<TYPathProxy::TRspGetPtr>& results) {
                        auto lastSeenTime = initialLastSeenTime;
                        for (const auto& result : results) {
                            lastSeenTime = std::max(lastSeenTime, ConvertTo<TInstant>(TYsonString(result->value())));
                        }
                        return BuildYsonStringFluently().Value(lastSeenTime);
                    }));
            }

            default:
                break;
        }
        return TBase::GetBuiltinAttributeAsync(key);
    }

    bool SetBuiltinAttribute(TInternedAttributeKey key, const TYsonString& value, bool force) override
    {
        auto* user = GetThisImpl();
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* rootUser = securityManager->GetRootUser();

        auto validateRequestLimitsChangeForRoot = [&] {
            if (Bootstrap_->GetDynamicConfig()->SecurityManager->AllowChangeRequestLimitsForRoot) {
                return;
            }

            THROW_ERROR_EXCEPTION_IF(user == rootUser,
                "Cannot set %Qv for %Qv",
                key.Unintern(),
                user->GetName());
        };
        auto validateNonNegative = [&] (auto value, TStringBuf name) {
            THROW_ERROR_EXCEPTION_IF(value < 0, "%Qv cannot be negative", name);
        };

        switch (key) {
            case EInternedAttributeKey::Banned: {
                auto banned = ConvertTo<bool>(value);
                securityManager->SetUserBanned(user, banned);
                return true;
            }

            case EInternedAttributeKey::ReadRequestRateLimit: {
                validateRequestLimitsChangeForRoot();

                auto limit = ConvertTo<int>(value);
                validateNonNegative(limit, key.Unintern());
                securityManager->SetUserRequestRateLimit(user, limit, EUserWorkloadType::Read);
                return true;
            }

            case EInternedAttributeKey::WriteRequestRateLimit: {
                validateRequestLimitsChangeForRoot();

                auto limit = ConvertTo<int>(value);
                validateNonNegative(limit, key.Unintern());
                securityManager->SetUserRequestRateLimit(user, limit, EUserWorkloadType::Write);
                return true;
            }

            case EInternedAttributeKey::RequestQueueSizeLimit: {
                validateRequestLimitsChangeForRoot();

                auto limit = ConvertTo<int>(value);
                validateNonNegative(limit, key.Unintern());
                securityManager->SetUserRequestQueueSizeLimit(user, limit);
                return true;
            }

            case EInternedAttributeKey::RequestLimits: {
                validateRequestLimitsChangeForRoot();

                const auto& multicellManager = Bootstrap_->GetMulticellManager();

                auto config = ConvertTo<TSerializableUserRequestLimitsConfigPtr>(value)->ToConfigOrThrow(multicellManager);
                securityManager->SetUserRequestLimits(user, config);
                return true;
            }

            case EInternedAttributeKey::ActiveTransactionCountAlertThresholdAndLimitOverride: {
                int threshold = 0;
                int limit = 0;
                try {
                    const auto& map = ConvertToNode(value)->AsMap();
                    threshold = map->GetChildValueOrThrow<int>("alert_threshold");
                    limit = map->GetChildValueOrThrow<int>("limit");
                    THROW_ERROR_EXCEPTION_UNLESS(map->GetChildCount() == 2, "Invalid format: extra keys");
                } catch (const std::exception& exception) {
                    THROW_ERROR_EXCEPTION("Use format {alert_threshold=<value>; limit=<value>}")
                        .With(exception);
                }
                validateNonNegative(threshold, "alert_threshold");
                validateNonNegative(limit, "limit");
                if (threshold > limit && !force && user->IsNative()) {
                    THROW_ERROR_EXCEPTION("Possible misconfiguration: trying to set alert_threshold > limit. Use force = true to set anyway");
                }

                user->SetActiveTransactionCountAlertThresholdAndLimitOverride(
                    TUser::TActiveTransactionCountLimitsOverride{
                        .AlertThreshold = threshold,
                        .Limit = limit,
                    });
                return true;
            }

            case EInternedAttributeKey::ChunkServiceRequestWeightThrottler: {
                validateRequestLimitsChangeForRoot();

                auto config = ConvertTo<TThroughputThrottlerConfigPtr>(value);
                securityManager->SetChunkServiceUserRequestWeightThrottlerConfig(user, config);
                return true;
            }

            case EInternedAttributeKey::ChunkServiceRequestBytesThrottler: {
                validateRequestLimitsChangeForRoot();

                auto config = ConvertTo<TThroughputThrottlerConfigPtr>(value);
                securityManager->SetChunkServiceUserRequestBytesThrottlerConfig(user, config);
                return true;
            }

            case EInternedAttributeKey::HashedPassword: {
                auto hashedPassword = ConvertTo<std::string>(value);
                user->SetHashedPassword(std::move(hashedPassword));
                return true;
            }

            case EInternedAttributeKey::PasswordSalt: {
                auto passwordSalt = ConvertTo<std::string>(value);
                user->SetPasswordSalt(std::move(passwordSalt));
                return true;
            }

            case EInternedAttributeKey::Tags: {
                const auto& securityManagerDynconfig = Bootstrap_
                    ->GetConfigManager()
                    ->GetConfig()
                    ->SecurityManager;
                auto newTags = ConvertTo<THashSet<std::string>>(value);
                if (std::ssize(newTags) > securityManagerDynconfig->MaxUserTagCount) {
                    THROW_ERROR_EXCEPTION("Cannot set user tags as user tags count limit exceeded")
                        .With("max_user_tag_count", securityManagerDynconfig->MaxUserTagCount);
                }
                for (const auto& tag : newTags) {
                    if (std::ssize(tag) >= securityManagerDynconfig->MaxUserTagSize) {
                        THROW_ERROR_EXCEPTION("Cannot set user tags as user tag size limit exceeded")
                            .With("max_user_tag_size", securityManagerDynconfig->MaxUserTagSize)
                            .With("tag", tag);
                    }
                    ValidateBooleanFormulaVariable(tag);
                }
                user->Tags() = TBooleanFormulaTags(std::move(newTags));
                return true;
            }

            case EInternedAttributeKey::UserLinks: {
                user->UserLinks() = ConvertTo<TUserLinksMap>(value);
                return true;
            }

            case EInternedAttributeKey::PendingRemoval: {
                auto pendingRemoval = ConvertTo<bool>(value);
                user->SetPendingRemoval(pendingRemoval);
                return true;
            }

            default:
                break;
        }

        return TBase::SetBuiltinAttribute(key, value, force);
    }

    bool RemoveBuiltinAttribute(TInternedAttributeKey key) override
    {
        auto* user = GetThisImpl();
        const auto& securityManager = Bootstrap_->GetSecurityManager();

        switch (key) {
            case EInternedAttributeKey::ChunkServiceRequestWeightThrottler: {
                securityManager->SetChunkServiceUserRequestWeightThrottlerConfig(user, nullptr);
                return true;
            }

            case EInternedAttributeKey::ChunkServiceRequestBytesThrottler: {
                securityManager->SetChunkServiceUserRequestBytesThrottlerConfig(user, nullptr);
                return true;
            }

            case EInternedAttributeKey::HashedPassword: {
                user->SetHashedPassword(/*hashedPassword*/ std::nullopt);
                return true;
            }

            case EInternedAttributeKey::PasswordSalt: {
                user->SetPasswordSalt(/*passwordSalt*/ std::nullopt);
                return true;
            }

            case EInternedAttributeKey::Tags: {
                user->Tags() = {};
                return true;
            }

            case EInternedAttributeKey::UserLinks: {
                user->UserLinks().clear();
                return true;
            }

            case EInternedAttributeKey::ActiveTransactionCountAlertThresholdAndLimitOverride: {
                user->SetActiveTransactionCountAlertThresholdAndLimitOverride(std::nullopt);
                return true;
            }

            default:
                break;
        }

        return TBase::RemoveBuiltinAttribute(key);
    }
};

////////////////////////////////////////////////////////////////////////////////

IObjectProxyPtr CreateUserProxy(
    NCellMaster::TBootstrap* bootstrap,
    TObjectTypeMetadata* metadata,
    TUser* user)
{
    return New<TUserProxy>(bootstrap, metadata, user);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSecurityServer
