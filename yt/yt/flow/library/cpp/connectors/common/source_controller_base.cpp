#include "source_controller_base.h"

#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/digest/md5/md5.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

TSourceControllerBase::TSourceControllerBase(
    TSourceControllerContextPtr context,
    TDynamicSourceControllerContextPtr dynamicContext)
    : Logger(context->Logger)
    , Context_(context)
    , Parameters_(DynamicPointerCast<ISource::TParameters>(TRegistry::Get()->ParseSourceParameters(context->SourceSpec)))
    , DynamicContext_(dynamicContext)
    , DynamicParameters_(DynamicPointerCast<ISource::TDynamicParameters>(TRegistry::Get()->ParseDynamicSourceParameters(context->SourceSpec, dynamicContext->DynamicSourceSpec)))
{
    if (Context_->Invoker) {
        Context_->Invoker = GetCancelableContext()->CreateInvoker(Context_->Invoker);
    }
    SubscribeReconfigured(BIND([this] (const TDynamicSourceControllerContextPtr& dynamicContext) {
        auto parameters = DynamicPointerCast<ISource::TDynamicParameters>(TRegistry::Get()->ParseDynamicSourceParameters(Context_->SourceSpec, dynamicContext->DynamicSourceSpec));
        DynamicParameters_ = std::move(parameters);
        DynamicContext_ = dynamicContext;
    }));
}

TSourceControllerContextPtr TSourceControllerBase::GetContext() const
{
    return Context_;
}

TDynamicSourceControllerContextPtr TSourceControllerBase::GetDynamicContext() const
{
    return DynamicContext_.Acquire();
}

TSourceSpecPtr TSourceControllerBase::GetSpec() const
{
    return Context_->SourceSpec;
}

TDynamicSourceSpecPtr TSourceControllerBase::GetDynamicSpec() const
{
    return GetDynamicContext()->DynamicSourceSpec;
}

const TCancelableContextPtr& TSourceControllerBase::GetCancelableContext() const
{
    return CancelableContext_;
}

void TSourceControllerBase::OnReconfigureFail(const TError& error)
{
    Stop(error);
}

void TSourceControllerBase::Init(IInitContextPtr /*initContext*/)
{ }

void TSourceControllerBase::Sync()
{ }

void TSourceControllerBase::Commit()
{ }

std::string TSourceControllerBase::GetGroup(const TKey& /*key*/)
{
    return DefaultSourceAvailabilityGroup;
}

void TSourceControllerBase::UpdatePartitionStatuses(
    const THashMap<TKey, TExtendedSourcePartitionStatusPtr>& /*statuses*/)
{ }

std::optional<TSourceObservation> TSourceControllerBase::ObservePartitions(const THashSet<TKey>& ownedKeys)
{
    auto keys = ListKeys();
    if (!keys) {
        return std::nullopt;
    }
    return BuildObservation(std::move(*keys), ownedKeys);
}

TSourceObservation TSourceControllerBase::BuildObservation(THashMap<TKey, NYTree::IMapNodePtr> specs, const THashSet<TKey>& ownedKeys)
{
    TSourceObservation result{.PartitionSpecs = std::move(specs)};
    result.Groups = GetPartitionGroups(result.PartitionSpecs, ownedKeys);
    try {
        result.FutureInflight = GetFutureInflight();
    } catch (const std::exception& ex) {
        result.FutureInflight = TError(ex);
    }
    return result;
}

THashMap<TKey, std::string> TSourceControllerBase::GetPartitionGroups(
    const THashMap<TKey, NYTree::IMapNodePtr>& specs,
    const THashSet<TKey>& ownedKeys)
{
    THashMap<TKey, std::string> groups;
    for (const auto& [key, _] : specs) {
        groups.emplace(key, GetGroup(key));
    }
    for (const auto& key : ownedKeys) {
        if (!groups.contains(key)) {
            groups.emplace(key, GetGroup(key));
        }
    }
    return groups;
}

std::optional<THashMap<TKey, NYTree::IMapNodePtr>> TSourceControllerBase::ListKeys()
{
    return std::nullopt;
}

std::optional<TFutureStreamInflight> TSourceControllerBase::GetFutureInflight()
{
    return std::nullopt;
}

ISource::TParametersPtr TSourceControllerBase::GetParametersBase() const
{
    return Parameters_;
}

ISource::TDynamicParametersPtr TSourceControllerBase::GetDynamicParametersBase() const
{
    return DynamicParameters_.Acquire();
}

////////////////////////////////////////////////////////////////////////////////

std::string MakeSourceIdentity(std::initializer_list<std::string_view> fields)
{
    return MakeSourceIdentity(std::vector<std::string>(fields.begin(), fields.end()));
}

std::string MakeSourceIdentity(const std::vector<std::string>& fields)
{
    // Hash the unambiguous yson form: the raw fields cannot be used verbatim, a YT path
    // starts with "//" which is forbidden in state names.
    const auto canonical = NYson::ConvertToYsonString(
        fields,
        NYson::EYsonFormat::Text);
    return MD5::Calc(canonical.AsStringBuf());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
