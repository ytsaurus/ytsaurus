#pragma once

#include <yt/yt/client/journal_client/public.h>

#include <library/cpp/yt/memory/ref.h>

#include <vector>

namespace NYT::NJournalClient {

////////////////////////////////////////////////////////////////////////////////

using TJournalRecordParts = std::vector<TSharedRef>;

struct TChunkReplicaDescriptor;
struct TChunkQuorumInfo;

DECLARE_REFCOUNTED_STRUCT(IJournalChunkWriter)
DECLARE_REFCOUNTED_STRUCT(IJournalHunkChunkWriter)

DECLARE_REFCOUNTED_STRUCT(TJournalHunkChunkWriterConfig)
DECLARE_REFCOUNTED_STRUCT(TJournalHunkChunkWriterOptions)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJournalClient
