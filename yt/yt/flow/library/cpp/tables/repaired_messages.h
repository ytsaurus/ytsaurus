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

    //! Reads a batch of repairs for |streamId| from the beginning of the partition's range.
    //! The last message may exceed |byteLimit|. A nonempty batch contains at least one message.
    //! Returned system and alignment timestamps are temporary and must be replaced before processing.
    TFuture<std::vector<TInputMessageConstPtr>> Read(
        TStreamId streamId,
        i64 rowLimit,
        i64 byteLimit);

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

    TReadQuery BuildReadQuery(const TStreamId& streamId, i64 rowLimit) const;

    std::vector<TInputMessageConstPtr> DecodeMessages(const NApi::IUnversionedRowsetPtr& rows, i64 byteLimit) const;

    TConfirmation PrepareConfirmation(
        const std::vector<TInputMessageConstPtr>& messages,
        const std::vector<TPreparedFailedMessage>& failures) const;
};

DEFINE_REFCOUNTED_TYPE(TRepairedMessagesStore);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
