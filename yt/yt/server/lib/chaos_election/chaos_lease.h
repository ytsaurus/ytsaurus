#pragma once

#include "public.h"

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/chaos_client/public.h>

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/ytree/public.h>

#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NChaosElection {

////////////////////////////////////////////////////////////////////////////////

//! Creates chaos leases in a given chaos cell bundle, round-robin over the cells that accept them.
//! The bundle's cell list is cached for |cellIdsExpirationTime|.
//!
//! Thread affinity: any.
class TChaosLeaseFactory
    : public TRefCounted
{
public:
    TChaosLeaseFactory(
        NApi::IClientPtr client,
        std::string chaosCellBundle,
        TDuration cellIdsExpirationTime = TDuration::Minutes(1));

    //! Creates a lease that expires |timeout| after the last ping.
    //! Fails if no cell of the bundle accepts the creation.
    TFuture<NChaosClient::TChaosLeaseId> CreateLease(
        TDuration timeout,
        NYTree::IAttributeDictionaryPtr attributes = {});

private:
    const NApi::IClientPtr Client_;
    const std::string ChaosCellBundle_;
    const TDuration CellIdsExpirationTime_;

    std::atomic<i64> NextCellIndex_ = 0;

    YT_DECLARE_SPIN_LOCK(TSpinLock, CellIdsLock_);
    std::vector<NObjectClient::TCellId> CellIds_;
    //! Cells where lease creation failed because the cell was disabled or the error was retryable.
    //! A successful creation removes its cell. Only a successful refetch clears the whole set.
    THashSet<NObjectClient::TCellId> FailedCellIds_;
    TInstant CellIdsDeadline_ = TInstant::Zero();
    //! The refetch in flight, if any; concurrent creations share it instead of each hitting Cypress.
    TFuture<std::vector<NObjectClient::TCellId>> CellIdsFuture_;

    TFuture<std::vector<NObjectClient::TCellId>> GetCellIds(bool forceRefresh);
    std::vector<NObjectClient::TCellId> RotateCells(std::vector<NObjectClient::TCellId> cellIds);
    TFuture<NChaosClient::TChaosLeaseId> CreateLeaseOnCells(
        std::vector<NObjectClient::TCellId> cellIds,
        int index,
        TDuration timeout,
        NYTree::IAttributeDictionaryPtr attributes,
        bool refreshed);
};

DEFINE_REFCOUNTED_TYPE(TChaosLeaseFactory)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosElection
