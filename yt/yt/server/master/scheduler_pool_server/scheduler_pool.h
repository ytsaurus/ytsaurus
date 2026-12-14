#pragma once

#include "public.h"

#include <yt/yt/server/master/object_server/map_object.h>
#include <yt/yt/server/master/object_server/map_object_proxy.h>
#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/server/lib/scheduler/config.h>

#include <yt/yt/ytlib/scheduler/config.h>

namespace NYT::NSchedulerPoolServer {

////////////////////////////////////////////////////////////////////////////////

using TSpecifiedAttributesMap = THashMap<NYTree::TInternedAttributeKey, NYson::TYsonString>;

class TSchedulerPool
    : public NObjectServer::TNonversionedMapObjectBase<TSchedulerPool>
{
public:
    using TNonversionedMapObjectBase<TSchedulerPool>::TNonversionedMapObjectBase;
    explicit TSchedulerPool(NCypressClient::TObjectId id, bool isRoot = false);

    std::string GetLowercaseObjectName() const override;
    std::string GetCapitalizedObjectName() const override;

    // NB: Exception is raised upon validation fails. Caller is obliged to restore correct state.
    void FullValidate();
    void ValidateChildrenCompatibility();
    void ValidateStrongGuarantees(const NScheduler::TStrategyTreeConfigPtr& poolTreeConfig) const;
    void ValidateStrongGuaranteesRecursively(const NScheduler::TStrategyTreeConfigPtr& poolTreeConfig) const;

    template <class TResource>
    void ValidateChildrenGuaranteeSum(
        const char* guaranteeName,
        NScheduler::EJobResourceType resourceType,
        std::function<std::optional<TResource>(const NScheduler::TPoolConfigPtr&)> getResource);

    // It is the map of attributes specified by user. It is stored to snapshot.
    // We want this object to behave like map node in terms of `get` attributes
    // i. e. we don't want to return attributes not specified by user.
    DEFINE_BYREF_RW_PROPERTY(TSpecifiedAttributesMap, SpecifiedAttributes);

    // It is config that we use to validate attributes specified by user.
    // Not specified attributes have default values.
    // We don't want to store it to snapshot
    // because change of parameter's default value would take no effect on stored config.
    DEFINE_BYREF_RW_PROPERTY(NScheduler::TPoolConfigPtr, FullConfig);

    // Pointer from root pool object to pool tree object.
    DEFINE_BYVAL_RW_PROPERTY(TSchedulerPoolTreeRawPtr, MaybePoolTree);

    void GuardedUpdatePoolAttribute(
        NYTree::TInternedAttributeKey key,
        const std::function<void(const NScheduler::TPoolConfigPtr&, const std::string&)>& update);

    TPoolResourcesPtr GetResources() const;
    void SetResourcesInConfig(TPoolResourcesPtr resources);
    void AddResourcesToConfig(const TPoolResourcesPtr& poolResources);

    static NYTree::TInternedAttributeKey RemapDeprecatedKey(NYTree::TInternedAttributeKey key);

private:
    using TBase = NObjectServer::TNonversionedMapObjectBase<TSchedulerPool>;

    NScheduler::TStrategyTreeConfigPtr GetPoolTreeConfig() const;
    void DoValidateStrongGuarantees(const NScheduler::TStrategyTreeConfigPtr& poolTreeConfig, bool recursive) const;

    void LoadSpecifiedAttributes(NCellMaster::TLoadContext& context);
    void OnAfterLoad(NCellMaster::TLoadContext& context);

    PHOENIX_DECLARE_TYPE(TSchedulerPool, 0xa40453bc);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TSchedulerPool);
};

DEFINE_MASTER_OBJECT_TYPE(TSchedulerPool)

////////////////////////////////////////////////////////////////////////////////

class TSchedulerPoolTree
    : public NObjectServer::TObject
{
public:
    using TObject::TObject;
    explicit TSchedulerPoolTree(NCypressClient::TObjectId id);

    std::string GetLowercaseObjectName() const override;
    std::string GetCapitalizedObjectName() const override;
    NYPath::TYPath GetObjectPath() const override;

    DEFINE_BYVAL_RW_PROPERTY(std::string, TreeName);
    DEFINE_BYVAL_RW_PROPERTY(TSchedulerPoolRawPtr, RootPool);

    DEFINE_BYREF_RO_PROPERTY(NYson::TYsonString, SpecifiedConfig);

    void UpdateSpecifiedConfig(NYson::TYsonString newConfig);

    // Throws an error if we fail to deserialize the specified config.
    NScheduler::TStrategyTreeConfigPtr GetDeserializedConfigOrThrow() const;

private:
    using TBase = NObjectServer::TObject;

    mutable NScheduler::TStrategyTreeConfigPtr MemoizedDeserializedPoolTreeConfig_;

    PHOENIX_DECLARE_TYPE(TSchedulerPoolTree, 0xb1a518e8);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TSchedulerPoolTree);
};

DEFINE_MASTER_OBJECT_TYPE(TSchedulerPoolTree)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSchedulerPoolServer

#define SCHEDULER_POOL_INL_H_
#include "scheduler_pool-inl.h"
#undef SCHEDULER_POOL_INL_H_
