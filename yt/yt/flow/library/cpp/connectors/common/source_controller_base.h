#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/source_controller.h>

#include <vector>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

class TSourceControllerBase
    : public virtual ISourceController
{
public:
    TSourceControllerBase(TSourceControllerContextPtr context, TDynamicSourceControllerContextPtr dynamicContext);

    TSourceControllerContextPtr GetContext() const;
    TDynamicSourceControllerContextPtr GetDynamicContext() const;
    TSourceSpecPtr GetSpec() const;
    TDynamicSourceSpecPtr GetDynamicSpec() const;

    const TCancelableContextPtr& GetCancelableContext() const override;

    void Init(IInitContextPtr initContext) override;
    void Sync() override;
    void Commit() override;

    std::optional<TSourceObservation> ObservePartitions(const THashSet<TKey>& ownedKeys) override;

    void UpdatePartitionStatuses(const THashMap<TKey, TExtendedSourcePartitionStatusPtr>& statuses) override;

protected:
    const NLogging::TLogger Logger;

    void OnReconfigureFail(const TError& error) override;

    virtual std::optional<THashMap<TKey, NYTree::IMapNodePtr>> ListKeys();
    virtual std::string GetGroup(const TKey& key);
    virtual std::optional<TFutureStreamInflight> GetFutureInflight();

    TSourceObservation BuildObservation(THashMap<TKey, NYTree::IMapNodePtr> specs, const THashSet<TKey>& ownedKeys);
    THashMap<TKey, std::string> GetPartitionGroups(
        const THashMap<TKey, NYTree::IMapNodePtr>& specs,
        const THashSet<TKey>& ownedKeys);

    ISource::TParametersPtr GetParametersBase() const final;
    ISource::TDynamicParametersPtr GetDynamicParametersBase() const final;

private:
    const TCancelableContextPtr CancelableContext_ = New<TCancelableContext>();
    const TSourceControllerContextPtr Context_;
    const ISource::TParametersPtr Parameters_;
    TAtomicIntrusivePtr<TDynamicSourceControllerContext> DynamicContext_;
    TAtomicIntrusivePtr<ISource::TDynamicParameters> DynamicParameters_;
};

////////////////////////////////////////////////////////////////////////////////

//! Builds the source identity from the given identifying fields: a 128-bit hash of their
//! unambiguous serialized form. Intended for #ISourceController::GetSourceIdentity implementations.
std::string MakeSourceIdentity(std::initializer_list<std::string_view> fields);
std::string MakeSourceIdentity(const std::vector<std::string>& fields);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
