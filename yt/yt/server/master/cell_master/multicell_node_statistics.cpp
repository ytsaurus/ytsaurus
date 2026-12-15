#include "multicell_node_statistics.h"

#include "cell_statistics.h"
#include "config.h"
#include "config_manager.h"
#include "multicell_manager.h"
#include "private.h"
#include "serialize.h"

#include <yt/yt/server/master/chunk_server/chunk_manager.h>
#include <yt/yt/server/master/node_tracker_server/node_tracker.h>

#include <yt/yt/server/lib/hydra/mutation_context.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NCellMaster {

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr auto& Logger = CellMasterLogger;

} // namespace

////////////////////////////////////////////////////////////////////////////////

using namespace NConcurrency;
using namespace NObjectClient;

////////////////////////////////////////////////////////////////////////////////

TMulticellNodeStatistics::TMulticellNodeStatistics(TBootstrap* bootstrap)
    : Bootstrap_(bootstrap)
{ }

const NProto::TCellStatistics& TMulticellNodeStatistics::GetClusterStatistics() const
{
    Bootstrap_->VerifyPersistentStateRead();

    return ClusterCellStatisics_;
}

NProto::TCellStatistics TMulticellNodeStatistics::GetCellStatistics(TCellTag cellTag) const
{
    return GetOrDefault(MasterCellStatistics_, cellTag);
}

i64 TMulticellNodeStatistics::GetChunkCount(TCellTag cellTag) const
{
    if (Bootstrap_->GetCellTag() == cellTag) {
        return Bootstrap_->GetChunkManager()->Chunks().GetSize();
    }
    return GetCellStatistics(cellTag).chunk_count();
}

// COMPAT(koloshmet)
void TMulticellNodeStatistics::PopulateLocalStatisticsAfterSnapshotLoaded(
    const NProto::TCellStatistics& statistics)
{
    LocalCellStatistics_ = statistics;
}

// COMPAT(koloshmet)
void TMulticellNodeStatistics::PopulateClusterStatisticsAfterSnapshotLoaded(
    const NProto::TCellStatistics& statistics)
{
    ClusterCellStatisics_ = statistics;
}

void TMulticellNodeStatistics::Clear()
{
    LocalCellStatistics_ = {};
    ClusterCellStatisics_ = {};
    MasterCellStatistics_.clear();
}

void TMulticellNodeStatistics::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, LocalCellStatistics_);
    PHOENIX_REGISTER_FIELD(2, ClusterCellStatisics_);
    PHOENIX_REGISTER_FIELD(3, MasterCellStatistics_);
}

void TMulticellNodeStatistics::HydraApplyMulticellStatisticsUpdate(NProto::TReqSetCellStatistics* request)
{
    YT_VERIFY(NHydra::HasMutationContext());

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    if (multicellManager->IsPrimaryMaster()) {
        auto cellTag = FromProto<TCellTag>(request->cell_tag());

        if (cellTag == multicellManager->GetPrimaryCellTag()) {
            YT_TLOG_INFO("Persisted primary cell statistics")
                .With(NProto::MakeCellStatisticsTags(request->statistics()));

            LocalCellStatistics_ = request->statistics();

            RecomputeClusterCellStatistics();
        } else {
            YT_TLOG_INFO("Received cell statistics gossip message")
                .With("CellTag", cellTag)
                .With(NProto::MakeCellStatisticsTags(request->statistics()));

            if (multicellManager->IsRegisteredMasterCell(cellTag)) {
                MasterCellStatistics_[cellTag] = request->statistics();
            }
        }
    } else {
        YT_TLOG_INFO("Received cell statistics gossip message")
            .With(NProto::MakeCellStatisticsTags(request->statistics()));
        ClusterCellStatisics_ = request->statistics();
    }
}

void TMulticellNodeStatistics::HydraApplyMulticellStatisticsUpdate(NProto::TReqSetMulticellStatistics* request)
{
    YT_VERIFY(NHydra::HasMutationContext());

    const auto& multicellManager = Bootstrap_->GetMulticellManager();

    YT_VERIFY(multicellManager->IsSecondaryMaster());

    auto cellRoles = multicellManager->GetMasterCellRoles(multicellManager->GetCellTag());
    constexpr auto nodeHostRoles = EMasterCellRoles::CypressNodeHost | EMasterCellRoles::SequoiaNodeHost;
    if (None(cellRoles & nodeHostRoles)) {
        // NB: alerting this cell is not having a node host role would
        // probably be a bit too fragile.
        YT_TLOG_INFO("Received node multicell statistics but cell does not have any of the required roles")
            .With("Roles", nodeHostRoles);
    }

    YT_TLOG_INFO("Received multicell statistics gossip message")
        .With("Statistics", request->statistics());

    for (const auto& cellStatistics : request->statistics()) {
        auto cellTag = FromProto<TCellTag>(cellStatistics.cell_tag());
        if (cellTag == multicellManager->GetCellTag()) {
            // Secondary cells persist their local statistics via the primary's gossip.
            LocalCellStatistics_ = cellStatistics.statistics();
            continue;
        }
        // Registering every secondary cell at every secondary cell may happen too late.
        if (multicellManager->IsRegisteredMasterCell(cellTag)) {
            MasterCellStatistics_[cellTag] = cellStatistics.statistics();
        }
    }

    RecomputeClusterCellStatistics();
}

void TMulticellNodeStatistics::FinishUpdate()
{
    // Send statistics to secondary cells.
    const auto& multicellManager = Bootstrap_->GetMulticellManager();

    auto nodeHostCellTags = multicellManager->GetNodeHostMasterCells();
    auto nonNodeHostCellTags = multicellManager->GetRegisteredMasterCellTags();

    for (auto cellTag : nodeHostCellTags) {
        nonNodeHostCellTags.erase(cellTag);
    }

    if (!nodeHostCellTags.empty()) {
        auto multicellRequest = GetMulticellStatistics();
        multicellManager->PostToMasters(multicellRequest, nodeHostCellTags, /*reliable*/ false);
    }

    if (!nonNodeHostCellTags.empty()) {
        auto clusterRequest = GetClusterCellStatistics();
        multicellManager->PostToMasters(clusterRequest, nonNodeHostCellTags, /*reliable*/ false);
    }
}

TFuture<NProto::TReqSetCellStatistics> TMulticellNodeStatistics::GetLocalCellUpdate()
{
    const auto& chunkManager = Bootstrap_->GetChunkManager();

    return chunkManager->GetCellStatistics()
        .Apply(BIND([cellTag = Bootstrap_->GetMulticellManager()->GetCellTag()] (const NProto::TCellStatistics& cellStatistics) {
            NProto::TReqSetCellStatistics result;
            result.set_cell_tag(ToProto(cellTag));
            result.mutable_statistics()->CopyFrom(cellStatistics);
            return result;
        }));
}

std::optional<TDuration> TMulticellNodeStatistics::GetUpdatePeriod()
{
    const auto& dynamicConfig = Bootstrap_->GetConfigManager()->GetConfig()->MulticellManager;
    return dynamicConfig->CellStatisticsGossipPeriod;
}

NProto::TReqSetMulticellStatistics TMulticellNodeStatistics::GetMulticellStatistics()
{
    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    YT_VERIFY(multicellManager->IsPrimaryMaster());

    NProto::TReqSetMulticellStatistics result;

    auto addCellStatistics = [&] (TCellTag cellTag, const NProto::TCellStatistics& statistics) {
        auto* cellStatistics = result.add_statistics();
        cellStatistics->set_cell_tag(ToProto(cellTag));
        *cellStatistics->mutable_statistics() = statistics;
    };

    addCellStatistics(multicellManager->GetCellTag(), LocalCellStatistics_);
    for (auto& [cellTag, statistics] : MasterCellStatistics_) {
        addCellStatistics(cellTag, statistics);
    }

    return result;
}

NProto::TReqSetCellStatistics TMulticellNodeStatistics::GetClusterCellStatistics()
{
    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    YT_VERIFY(multicellManager->IsPrimaryMaster());

    NProto::TReqSetCellStatistics result;
    result.set_cell_tag(ToProto(multicellManager->GetCellTag()));
    *result.mutable_statistics() = ClusterCellStatisics_;

    return result;
}

void TMulticellNodeStatistics::RecomputeClusterCellStatistics()
{
    const auto& multicellManager = Bootstrap_->GetMulticellManager();

    ClusterCellStatisics_ = {};

    auto addCellStatistics = [&] (TCellTag cellTag, const NProto::TCellStatistics& statistics) {
        YT_ASSERT(statistics.online_node_count() == 0 || cellTag == multicellManager->GetPrimaryCellTag());

        ClusterCellStatisics_ += statistics;
        // TODO(shakurov): consider moving this into operator+.
        ClusterCellStatisics_.set_online_node_count(
            ClusterCellStatisics_.online_node_count() + statistics.online_node_count());
    };

    addCellStatistics(multicellManager->GetCellTag(), LocalCellStatistics_);
    for (const auto& [cellTag, statistics] : MasterCellStatistics_) {
        addCellStatistics(cellTag, statistics);
    }
}

PHOENIX_DEFINE_TYPE(TMulticellNodeStatistics);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TMulticellNodeStatistics);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellMaster
