#pragma once

#include "public.h"

#include <yt/yt/library/erasure/public.h>

#include <yt/yt/core/actions/public.h>

namespace NYT::NJournalClient {

////////////////////////////////////////////////////////////////////////////////

struct TJournalHunkRecord
{
    //! Total bytes in hunk headers and payloads, excluding the erasure row header, padding, and parity.
    i64 Size = 0;
    TJournalRecordParts Parts;
};

TJournalHunkRecord EncodeJournalHunkRecord(
    TRange<TSharedRef> payloads,
    NErasure::ECodec erasureCodec);

TFuture<i64> WriteJournalHunkRecord(
    const IJournalChunkWriterPtr& writer,
    const TJournalHunkRecord& record);
TFuture<i64> WriteJournalHunkRecord(
    const IJournalChunkWriterPtr& writer,
    TJournalHunkRecord&& record);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJournalClient
