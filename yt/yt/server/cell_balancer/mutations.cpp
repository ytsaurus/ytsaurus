#include "mutations.h"

#include "cypress_bindings.h"

#include <yt/yt/core/actions/bind.h>

#include <library/cpp/yt/mpl/type_traits.h>

namespace NYT::NCellBalancer {

using namespace NYson;
using namespace NLogging;

////////////////////////////////////////////////////////////////////////////////

auto TAlert::GetKey() const -> TKey
{
    return {Id, DataCenter};
}

////////////////////////////////////////////////////////////////////////////////

void TSchedulerMutations::Log(const TLogger& Logger) const
{
    auto doFormatValue = [] <class T> (const T& value, auto&& self) -> std::string {
        std::string result;
        if constexpr (NMpl::IsSpecialization<T, TIntrusivePtr>) {
            result = ConvertToYsonString(value, EYsonFormat::Text).ToString();
            if constexpr (CMutationWithBundleName<typename T::TUnderlying>) {
                result += ", BundleName: " + value->BundleName;
            }
        } else if constexpr (NMpl::IsSpecialization<T, TBundleMutation>) {
            result = self(value.Mutation, self);
        } else {
            result = Format("%v", value);
        }

        if constexpr (CMutationWithBundleName<T>) {
            result += ", BundleName: " + value.BundleName;
        }

        return result;
    };

    auto formatValue = [&] (const auto& value) {
        return doFormatValue(value, doFormatValue);
    };

    auto onIndexedEntries = [&] (TStringBuf mutation, const auto& entries) {
        for (const auto& [key, value] : entries) {
            YT_TLOG_DEBUG(Format("Mutation: %v", mutation))
                .With("Key", key)
                .With("Value", formatValue(value));
        }
    };

    auto onSet = [&] (TStringBuf mutation, const auto& entries) {
        for (const auto& entry : entries) {
            YT_TLOG_DEBUG(Format("Mutation: %v", mutation))
                .With("Value", formatValue(entry));
        }
    };

    onIndexedEntries("new allocation", NewAllocations);
    onIndexedEntries("changed allocation", ChangedAllocations);
    onIndexedEntries("new stuck allocation", NewStuckAllocations);
    onIndexedEntries("new deallocation", NewDeallocations);
    onIndexedEntries("change bundle state", ChangedStates);
    onIndexedEntries("change node annotations", ChangedNodeAnnotations);
    onIndexedEntries("change proxy annotations", ChangedProxyAnnotations);
    onSet("complete allocation", CompletedAllocations);
    onIndexedEntries("change node user tags", ChangedNodeUserTags);
    onIndexedEntries("change decommissioned flag", ChangedDecommissionedFlag);
    onIndexedEntries("change banned flag", ChangedBannedFlag);
    onIndexedEntries("change enable_bundle_balancer flag", ChangedEnableBundleBalancerFlag);
    onIndexedEntries("change mute_tablet_cells_check flag", ChangedMuteTabletCellsCheck);
    onIndexedEntries("change mute_tablet_cell_snapshots_check flag", ChangedMuteTabletCellSnapshotsCheck);
    onIndexedEntries("change proxy role", ChangedProxyRole);
    onSet("remove proxy role", RemovedProxyRole);
    for (const auto& mutation : CellsToRemove) {
        YT_TLOG_DEBUG("Mutation: remove cell")
            .With("Value", mutation.Mutation);
    }
    onIndexedEntries("create cells", CellsToCreate);
    onIndexedEntries("lift system account limit", LiftedSystemAccountLimit);
    onIndexedEntries("lower system account limit", LoweredSystemAccountLimit);
    if (ChangedRootSystemAccountLimit) {
        YT_TLOG_DEBUG("Mutation: change root system account limit")
            .With("Value", ConvertToYsonString(ChangedRootSystemAccountLimit, EYsonFormat::Text));
    }
    if (BundlesDynamicConfig) {
        std::string configStr = ConvertToYsonString(*BundlesDynamicConfig, EYsonFormat::Text).ToString();
        TruncateStringInplace(&configStr, 100);
        YT_TLOG_DEBUG("Mutation: change bundles dynamic config")
            .With("Value", configStr);
    }
    onSet("node to cleanup", NodesToCleanup);
    onSet("proxy to cleanup", ProxiesToCleanup);
    onIndexedEntries("change tablet static memory", ChangedTabletStaticMemory);
    onIndexedEntries("change bundle short name", ChangedBundleShortName);
    onIndexedEntries("change bundle node tag filter", ChangedNodeTagFilters);
    onIndexedEntries("initialize bundle target config", InitializedBundleTargetConfig);
    onIndexedEntries("request node config update", NodeConfigUpdateRequests);
}

auto TSchedulerMutations::MakeOnAlertCallback() -> TOnAlertCallback
{
    return BIND([this] (TAlert alert) {
        AlertsToFire.push_back(std::move(alert));
    });
}

int TSchedulerMutations::GetMutationCount() const
{
    return
        ssize(NewAllocations) +
        ssize(ChangedAllocations) +
        ssize(NewStuckAllocations) +
        ssize(NewDeallocations) +
        ssize(ChangedStates) +
        ssize(ChangedNodeAnnotations) +
        ssize(ChangedProxyAnnotations) +
        ssize(CompletedAllocations) +
        ssize(ChangedNodeUserTags) +
        ssize(ChangedDecommissionedFlag) +
        ssize(ChangedBannedFlag) +
        ssize(ChangedEnableBundleBalancerFlag) +
        ssize(ChangedMuteTabletCellsCheck) +
        ssize(ChangedMuteTabletCellSnapshotsCheck) +
        ssize(ChangedProxyRole) +
        ssize(RemovedProxyRole) +
        ssize(CellsToRemove) +
        ssize(CellsToCreate) +
        ssize(LiftedSystemAccountLimit) +
        ssize(LoweredSystemAccountLimit) +
        ssize(NodesToCleanup) +
        ssize(ProxiesToCleanup) +
        ssize(ChangedTabletStaticMemory) +
        ssize(ChangedBundleShortName) +
        ssize(ChangedNodeTagFilters) +
        ssize(InitializedBundleTargetConfig) +
        (BundlesDynamicConfig ? 1 : 0) +
        (ChangedRootSystemAccountLimit ? 1 : 0) +
        ssize(NodeConfigUpdateRequests) +
        0;
}

////////////////////////////////////////////////////////////////////////////////

void TSchedulerMutations::SetNodeDecommissioned(
    const std::string& nodeAddress,
    bool decommissioned,
    std::string comment)
{
    ChangedDecommissionedFlag[nodeAddress] = WrapMutation(decommissioned);
    if (decommissioned) {
        YT_VERIFY(!comment.empty());
        NodeDecommissionMaintenanceComments[nodeAddress] = std::move(comment);
    } else {
        YT_VERIFY(comment.empty());
        NodeDecommissionMaintenanceComments.erase(nodeAddress);
    }
}

void TSchedulerMutations::SetNodeBanned(
    const std::string& nodeAddress,
    bool banned,
    std::string comment)
{
    ChangedBannedFlag[nodeAddress] = WrapMutation(banned);
    if (banned) {
        YT_VERIFY(!comment.empty());
        NodeBanMaintenanceComments[nodeAddress] = std::move(comment);
    } else {
        YT_VERIFY(comment.empty());
        NodeBanMaintenanceComments.erase(nodeAddress);
    }
}

////////////////////////////////////////////////////////////////////////////////

TSchedulerMutations::TBundleNameGuard::TBundleNameGuard(std::string bundleName, TSchedulerMutations* mutations)
    : Owner_(mutations)
{
    YT_VERIFY(mutations);
    PrevBundleName_ = std::exchange(Owner_->BundleNameContext_, std::move(bundleName));
}

TSchedulerMutations::TBundleNameGuard::~TBundleNameGuard()
{
    std::exchange(Owner_->BundleNameContext_, std::move(PrevBundleName_));
}

////////////////////////////////////////////////////////////////////////////////

TSchedulerMutations::TBundleNameGuard TSchedulerMutations::MakeBundleNameGuard(std::string bundleName)
{
    return TBundleNameGuard(std::move(bundleName), this);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellBalancer
