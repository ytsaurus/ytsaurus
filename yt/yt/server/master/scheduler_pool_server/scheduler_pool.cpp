#include "private.h"

#include "pool_resources.h"
#include "scheduler_pool.h"
#include "scheduler_pool_manager.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NSchedulerPoolServer {

using namespace NCellMaster;
using namespace NObjectServer;
using namespace NYTree;
using namespace NYson;
using namespace NServer;

using NScheduler::TPoolConfigPtr;
using NScheduler::TStrategyTreeConfigPtr;
using NVectorHdrf::ESchedulingMode;
using NVectorHdrf::EJobResourceType;
using NVectorHdrf::TJobResources;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = SchedulerPoolServerLogger;

////////////////////////////////////////////////////////////////////////////////

INodePtr ConvertToNode(const THashMap<TInternedAttributeKey, TYsonString>& attributes)
{
    return BuildYsonNodeFluently()
        .DoMapFor(attributes, [] (TFluentMap fluent, const auto& pair) {
            fluent.Item(pair.first.Unintern()).Value(pair.second);
        });
}

////////////////////////////////////////////////////////////////////////////////

TSchedulerPool::TSchedulerPool(TObjectId id, bool isRoot)
    : TBase(id, isRoot)
    , FullConfig_(New<NScheduler::TPoolConfig>())
{ }

std::string TSchedulerPool::GetLowercaseObjectName() const
{
    return IsRoot()
        ? MaybePoolTree_->GetLowercaseObjectName()
        : std::string(Format("scheduler pool %Qv", GetName()));
}

std::string TSchedulerPool::GetCapitalizedObjectName() const
{
    return IsRoot()
        ? MaybePoolTree_->GetCapitalizedObjectName()
        : std::string(Format("Scheduler pool %Qv", GetName()));
}

void TSchedulerPool::FullValidate()
{
    FullConfig_->Validate(GetName());
    ValidateChildrenCompatibility();
    ValidateStrongGuarantees(GetPoolTreeConfig());
}

void TSchedulerPool::ValidateChildrenCompatibility()
{
    if (IsRoot()) {
        return;
    }

    // TODO(renadeen): move children validation to pool config?
    FullConfig()->StrongGuaranteeResources->ForEachResource([this] (auto NVectorHdrf::TJobResourcesConfig::* resourceDataMember, EJobResourceType resourceType) {
        using TResource = typename std::remove_reference_t<decltype(std::declval<NVectorHdrf::TJobResourcesConfig>().*resourceDataMember)>::value_type;

        ValidateChildrenGuaranteeSum<TResource>("Strong guarantee", resourceType, [&] (const TPoolConfigPtr& config) -> std::optional<TResource> {
            return config->StrongGuaranteeResources.Get()->*resourceDataMember;
        });
        ValidateChildrenGuaranteeSum<TResource>("Burst guarantee", resourceType, [&] (const TPoolConfigPtr& config) -> std::optional<TResource> {
            return config->IntegralGuarantees->BurstGuaranteeResources.Get()->*resourceDataMember;
        });
        ValidateChildrenGuaranteeSum<TResource>("Resource flow", resourceType, [&] (const TPoolConfigPtr& config) -> std::optional<TResource> {
            return config->IntegralGuarantees->ResourceFlow.Get()->*resourceDataMember;
        });
    });

    if (FullConfig_->IntegralGuarantees->GuaranteeType != NScheduler::EIntegralGuaranteeType::None) {
        for (const auto& [_, child] : KeyToChild_) {
            auto childGuarantees = child->FullConfig()->IntegralGuarantees;
            if (childGuarantees->BurstGuaranteeResources->IsNonTrivial() ||
                childGuarantees->ResourceFlow->IsNonTrivial())
            {
                THROW_ERROR_EXCEPTION("Integral pool %Qv cannot have children with integral resources", GetName())
                    .With("pool_name", GetName())
                    .With("pool_guarantee_type", FullConfig()->IntegralGuarantees->GuaranteeType)
                    .With("child_pool_name", child->GetName())
                    .With("child_burst_guarantee_resources", childGuarantees->BurstGuaranteeResources)
                    .With("child_resource_flow", childGuarantees->ResourceFlow);
            }
        }
    }

    if (!KeyToChild().empty() && FullConfig_->Mode == ESchedulingMode::Fifo) {
        THROW_ERROR_EXCEPTION("Pool cannot have subpools since it is in FIFO mode")
            .With("pool_name", GetName());
    }
}

void TSchedulerPool::ValidateStrongGuarantees(const TStrategyTreeConfigPtr& poolTreeConfig) const
{
    DoValidateStrongGuarantees(poolTreeConfig, /*recursive*/ false);
}

void TSchedulerPool::ValidateStrongGuaranteesRecursively(const TStrategyTreeConfigPtr& poolTreeConfig) const
{
    DoValidateStrongGuarantees(poolTreeConfig, /*recursive*/ true);
}

void TSchedulerPool::DoValidateStrongGuarantees(const TStrategyTreeConfigPtr& poolTreeConfig, bool recursive) const
{
    bool hasMainResourceGuarantee = false;
    bool hasAnyResourceGuarantee = false;
    FullConfig()->StrongGuaranteeResources->ForEachResource([&] (auto NVectorHdrf::TJobResourcesConfig::* resourceDataMember, EJobResourceType resourceType) {
        bool hasResource = (FullConfig()->StrongGuaranteeResources.Get()->*resourceDataMember).has_value();
        hasAnyResourceGuarantee = hasAnyResourceGuarantee || hasResource;
        if (resourceType == poolTreeConfig->MainResource) {
            hasMainResourceGuarantee = hasResource;
        }
    });

    if (hasAnyResourceGuarantee && !hasMainResourceGuarantee) {
        THROW_ERROR_EXCEPTION("Main resource guarantee must be specified in order to set guarantees for any other resource")
            .With("pool_name", GetName())
            .With("main_resource", poolTreeConfig->MainResource)
            .With("guarantee_config", FullConfig()->StrongGuaranteeResources);
    }

    if (recursive) {
        for (const auto& [_, child] : KeyToChild_) {
            child->DoValidateStrongGuarantees(poolTreeConfig, recursive);
        }
    }
}

TStrategyTreeConfigPtr TSchedulerPool::GetPoolTreeConfig() const
{
    const TSchedulerPool* schedulerPool = this;
    while (auto parent = schedulerPool->GetParent()) {
        schedulerPool = parent;
    }

    if (!schedulerPool->IsRoot()) {
        // NB: Unlikely to happen.
        THROW_ERROR_EXCEPTION("Failed to get pool tree config because the pool is detached from the hierarchy")
            .With("pool_name", GetName());
    }

    return schedulerPool->GetMaybePoolTree()->GetDeserializedConfigOrThrow();
}

void TSchedulerPool::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TBase>();

    registrar.VirtualField(
        /*tag*/ 1,
        "SpecifiedAttributes_",
        [] (TThis* this_, auto& context) {
            this_->LoadSpecifiedAttributes(context);
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, this_->SpecifiedAttributes_);
        })();

    PHOENIX_REGISTER_FIELD(2, MaybePoolTree_);

    registrar.AfterLoad([] (TThis* this_, auto& context) {
        this_->OnAfterLoad(context);
    });
}

void TSchedulerPool::LoadSpecifiedAttributes(NCellMaster::TLoadContext& context)
{
    using NYT::Load;

    const auto& schedulerPoolManager = context.GetBootstrap()->GetSchedulerPoolManager();
    const auto& knownPoolAttributes = schedulerPoolManager->GetKnownPoolAttributes();

    if (ToUnderlying(context.GetVersion()) != NCellMaster::GetCurrentReign() && !IsRoot_) {
        // Some attributes could become unknown.
        // We will move them from known attributes map to unknown attributes map.
        THashMap<std::string, TYsonString> oldSpecifiedAttributes;
        Load(context, oldSpecifiedAttributes);

        for (auto& [uninternedKey, value] : oldSpecifiedAttributes) {
            auto internedKey = TInternedAttributeKey::Lookup(uninternedKey);
            if (knownPoolAttributes.contains(internedKey)) {
                EmplaceOrCrash(SpecifiedAttributes_, internedKey, std::move(value));
            } else {
                GetMutableAttributes()->Set(uninternedKey, value);
                YT_TLOG_INFO("Moving pool attribute from specified attributes map to common attributes map")
                    .With("ObjectId", Id_)
                    .With("AttributeName", uninternedKey)
                    .With("AttributeValue", ConvertToYsonString(value, EYsonFormat::Text));
            }
        }
    } else {
        Load(context, SpecifiedAttributes_);
    }
}

void TSchedulerPool::OnAfterLoad(NCellMaster::TLoadContext& context)
{
    const auto& schedulerPoolManager = context.GetBootstrap()->GetSchedulerPoolManager();
    const auto& knownPoolAttributes = schedulerPoolManager->GetKnownPoolAttributes();

    FullConfig_->Load(ConvertToNode(SpecifiedAttributes_));

    if (ToUnderlying(context.GetVersion()) != NCellMaster::GetCurrentReign() && !IsRoot_ && Attributes_) {
        // Move attributes from unknown attributes map to known attributes map.
        std::vector<std::string> keysToRemove;
        for (const auto& [key, value] : Attributes_->Attributes()) {
            auto internedKey = TInternedAttributeKey::Lookup(key);
            if (internedKey == InvalidInternedAttribute) {
                continue;
            }
            if (knownPoolAttributes.contains(internedKey)) {
                if (SpecifiedAttributes_.contains(internedKey)) {
                    YT_TLOG_ALERT("Found pool attribute that is stored in both SpecifiedAttributes map and common attributes map")
                        .With("ObjectId", Id_)
                        .With("AttributeName", key)
                        .With("CommonAttributeValue", ConvertToYsonString(value, EYsonFormat::Text))
                        .With("SpecifiedAttributeValue", ConvertToYsonString(SpecifiedAttributes_[internedKey], EYsonFormat::Text));
                } else {
                    try {
                        YT_TLOG_INFO("Moving pool attribute from common attributes map to SpecifiedAttributes map")
                            .With("ObjectId", Id_)
                            .With("AttributeName", key)
                            .With("AttributeValue", ConvertToYsonString(value, EYsonFormat::Text));
                        FullConfig_->LoadParameter(key, NYTree::ConvertToNode(value));
                        EmplaceOrCrash(SpecifiedAttributes_, internedKey, std::move(value));
                        keysToRemove.push_back(key);
                    } catch (const std::exception& ex) {
                        YT_TLOG_ALERT("Cannot parse value of pool attribute; the value will be dropped")
                            .With("ObjectId", Id_)
                            .With("AttributeName", key)
                            .With("AttributeValue", ConvertToYsonString(value, EYsonFormat::Text))
                            .With(ex);
                    }
                }
            }
        }

        for (const auto& key : keysToRemove) {
            YT_VERIFY(Attributes_->TryRemove(key));
        }
    }
}

void TSchedulerPool::GuardedUpdatePoolAttribute(
    TInternedAttributeKey key,
    const std::function<void(const TPoolConfigPtr&, const std::string&)>& update)
{
    const auto& uninternedKey = key.Unintern();
    update(FullConfig_, uninternedKey);

    try {
        FullValidate();
        GetParent()->ValidateChildrenCompatibility();
    } catch (const std::exception&) {
        auto restoringValueIt = SpecifiedAttributes_.find(key);
        if (restoringValueIt != SpecifiedAttributes_.end()) {
            // TODO(renadeen): avoid building INode
            FullConfig_->LoadParameter(uninternedKey, NYTree::ConvertToNode(restoringValueIt->second));
        } else {
            FullConfig_->ResetParameter(uninternedKey);
        }
        throw;
    }
}

TInternedAttributeKey TSchedulerPool::RemapDeprecatedKey(TInternedAttributeKey key)
{
    return key == EInternedAttributeKey::MinShareResources
        ? EInternedAttributeKey::StrongGuaranteeResources
        : key;
}

TPoolResourcesPtr TSchedulerPool::GetResources() const
{
    auto result = New<TPoolResources>();
    result->StrongGuaranteeResources = FullConfig_->StrongGuaranteeResources->Clone();
    result->ResourceFlow = FullConfig_->IntegralGuarantees->ResourceFlow->Clone();
    result->BurstGuaranteeResources = FullConfig_->IntegralGuarantees->BurstGuaranteeResources->Clone();
    result->MaxOperationCount = FullConfig_->MaxOperationCount;
    result->MaxRunningOperationCount = FullConfig_->MaxRunningOperationCount;
    return result;
}

void TSchedulerPool::SetResourcesInConfig(TPoolResourcesPtr resources)
{
    FullConfig_->StrongGuaranteeResources = std::move(resources->StrongGuaranteeResources);
    FullConfig_->IntegralGuarantees->BurstGuaranteeResources = std::move(resources->BurstGuaranteeResources);
    FullConfig_->IntegralGuarantees->ResourceFlow = std::move(resources->ResourceFlow);
    FullConfig_->MaxOperationCount = std::move(resources->MaxOperationCount);
    FullConfig_->MaxRunningOperationCount = std::move(resources->MaxRunningOperationCount);
}

void TSchedulerPool::AddResourcesToConfig(const TPoolResourcesPtr& poolResources)
{
    *(FullConfig_->StrongGuaranteeResources) += *poolResources->StrongGuaranteeResources;
    *(FullConfig_->IntegralGuarantees->ResourceFlow) += *poolResources->ResourceFlow;
    *(FullConfig_->IntegralGuarantees->BurstGuaranteeResources) += *poolResources->BurstGuaranteeResources;
    if (poolResources->MaxOperationCount) {
        if (FullConfig_->MaxOperationCount) {
            *FullConfig_->MaxOperationCount += *poolResources->MaxOperationCount;
        } else {
            FullConfig_->MaxOperationCount = poolResources->MaxOperationCount;
        }
    }
    if (poolResources->MaxRunningOperationCount) {
        if (FullConfig_->MaxRunningOperationCount) {
            *FullConfig_->MaxRunningOperationCount += *poolResources->MaxRunningOperationCount;
        } else {
            FullConfig_->MaxRunningOperationCount = poolResources->MaxRunningOperationCount;
        }
    }
}

PHOENIX_DEFINE_TYPE(TSchedulerPool);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TSchedulerPool);

////////////////////////////////////////////////////////////////////////////////

TSchedulerPoolTree::TSchedulerPoolTree(NCypressClient::TObjectId id)
    : TBase(id)
    , SpecifiedConfig_(ConvertToYsonString(EmptyAttributes()))
{ }

std::string TSchedulerPoolTree::GetLowercaseObjectName() const
{
    return Format("scheduler pool tree %Qv", TreeName_);
}

std::string TSchedulerPoolTree::GetCapitalizedObjectName() const
{
    return Format("Scheduler pool tree %Qv", TreeName_);
}

TYPath TSchedulerPoolTree::GetObjectPath() const
{
    return Format("//sys/pool_trees/%v", NYPath::ToYPathLiteral(TreeName_));
}

void TSchedulerPoolTree::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TObject>();

    PHOENIX_REGISTER_FIELD(1, TreeName_);
    PHOENIX_REGISTER_FIELD(2, RootPool_);
    PHOENIX_REGISTER_FIELD(3, SpecifiedConfig_);
}

void TSchedulerPoolTree::UpdateSpecifiedConfig(TYsonString newConfig)
{
    SpecifiedConfig_ = std::move(newConfig);
    MemoizedDeserializedPoolTreeConfig_.Reset();
}

TStrategyTreeConfigPtr TSchedulerPoolTree::GetDeserializedConfigOrThrow() const
{
    if (!MemoizedDeserializedPoolTreeConfig_) {
        try {
            MemoizedDeserializedPoolTreeConfig_ = ConvertTo<TStrategyTreeConfigPtr>(SpecifiedConfig_);
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Invalid pool tree config")
                    .With("pool_tree", GetTreeName())
                    .With(ex);
        }
    }

    return MemoizedDeserializedPoolTreeConfig_;
}

PHOENIX_DEFINE_TYPE(TSchedulerPoolTree);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TSchedulerPoolTree);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSchedulerPoolServer
