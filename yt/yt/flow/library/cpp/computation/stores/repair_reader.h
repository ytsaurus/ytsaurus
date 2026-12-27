#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/tables/public.h>

#include <yt/yt/core/actions/future.h>

#include <util/datetime/base.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

class TRepairReader
    : public TRefCounted
{
public:
    TRepairReader(
        NTables::TRepairedMessagesStorePtr store,
        THashSet<TStreamId> inputStreamIds);

    ~TRepairReader() override;

    //! Takes ready repairs and starts polling without waiting for quota or table reads.
    std::vector<TInputMessageConstPtr> GetNextBatch(
        const THashSet<TStreamId>& allowedStreams,
        TDuration pollPeriod,
        i64 rowLimit,
        i64 byteLimit);

private:
    const NTables::TRepairedMessagesStorePtr Store_;
    const THashSet<TStreamId> InputStreamIds_;

    std::optional<TInstant> LastEmptyReadAt_;
    THashSet<TStreamId> ReadStreams_;
    TFuture<std::vector<TInputMessageConstPtr>> ReadFuture_;
};

DEFINE_REFCOUNTED_TYPE(TRepairReader);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
