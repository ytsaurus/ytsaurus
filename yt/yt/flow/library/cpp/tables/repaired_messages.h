#pragma once

#include "failed_messages.h"
#include "public.h"

#include <yt/yt/flow/library/cpp/common/message.h>

#include <yt/yt/flow/library/cpp/misc/public.h>

#include <yt/yt/core/concurrency/public.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

class TRepairedMessagesStore
    : public TRefCounted
{
public:
    TRepairedMessagesStore(
        TContextPtr context,
        TPartitionPtr partition,
        TComputationStreamSpecStoragePtr streamSpecs,
        THashSet<TStreamId> inputStreamIds);

    //! Reads at most one repair for |streamId| from the beginning of the partition's range.
    //! Returned system and alignment timestamps are temporary and must be replaced before processing.
    TFuture<std::vector<TInputMessageConstPtr>> Read(TStreamId streamId);

    //! Completes repairs and repeated captures in the caller's epoch transaction.
    void Confirm(
        const IRetryableTransactionPtr& transaction,
        const std::vector<TInputMessageConstPtr>& messages,
        TInstant replayAt,
        const std::vector<TPreparedFailedMessage>& failures = {});

private:
    struct TReadQuery;
    struct TConfirmation;

    const TContextPtr Context_;
    const TPartitionPtr Partition_;
    const TComputationStreamSpecStoragePtr StreamSpecs_;
    const THashSet<TStreamId> InputStreamIds_;
    const NYPath::TYPath TablePath_;

    TReadQuery BuildReadQuery(const TStreamId& streamId) const;

    std::vector<TInputMessageConstPtr> DecodeMessages(const NApi::IUnversionedRowsetPtr& rows) const;

    TConfirmation PrepareConfirmation(
        const std::vector<TInputMessageConstPtr>& messages,
        const std::vector<TPreparedFailedMessage>& failures) const;
};

DEFINE_REFCOUNTED_TYPE(TRepairedMessagesStore);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
