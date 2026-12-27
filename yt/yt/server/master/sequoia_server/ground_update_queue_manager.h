#pragma once

#include "public.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/ytlib/sequoia_client/public.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <util/generic/function_ref.h>

namespace NYT::NSequoiaServer {

////////////////////////////////////////////////////////////////////////////////

struct IGroundUpdateQueueManager
    : public virtual TRefCounted
{
    virtual void Initialize() = 0;

    virtual NYTree::IYPathServicePtr GetOrchidService() = 0;

    virtual void SetFlushPausedForSnapshot(bool paused) = 0;

    template <typename TRecord>
    void EnqueueWrite(const TRecord& record);
    template <typename TRecordKey>
    void EnqueueDelete(const TRecordKey& recordKey);

    virtual void EnqueueRow(
        NSequoiaClient::EGroundUpdateQueue queue,
        NSequoiaClient::ESequoiaTable table,
        NTableClient::TUnversionedOwningRow row,
        EGroundUpdateAction action) = 0;

    virtual i64 GetLastRecordSequenceNumber(NSequoiaClient::EGroundUpdateQueue queue) const = 0;
    virtual i64 GetLastFlushedSequenceNumber(NSequoiaClient::EGroundUpdateQueue queue) const = 0;

    // Fails if a flush is in progress. Rows remain valid throughout the visit.
    // The visitor must not modify the queue.
    virtual void VisitPendingRecordsInReverse(
        NSequoiaClient::EGroundUpdateQueue queue,
        TFunctionRef<void(
            NSequoiaClient::ESequoiaTable table,
            NTableClient::TUnversionedRow row,
            EGroundUpdateAction action)> visitor) const = 0;

    virtual TFuture<void> Sync(
        NSequoiaClient::EGroundUpdateQueue queue,
        std::optional<i64> recordSequenceNumber = std::nullopt) = 0;
};

DEFINE_REFCOUNTED_TYPE(IGroundUpdateQueueManager)

////////////////////////////////////////////////////////////////////////////////

IGroundUpdateQueueManagerPtr CreateGroundUpdateQueueManager(NCellMaster::TBootstrap* bootstrap);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaServer

#define GROUND_UPDATE_QUEUE_MANAGER_INL_H_
#include "ground_update_queue_manager-inl.h"
#undef GROUND_UPDATE_QUEUE_MANAGER_INL_H_
