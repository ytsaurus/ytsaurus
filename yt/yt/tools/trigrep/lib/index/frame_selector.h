#pragma once

#include "public.h"
#include "trigram_query.h"
#include "trindex_reader.h"

#include <yt/yt/core/actions/public.h>

#include <vector>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

constexpr int MaxChunksInFlight = 2;

constexpr int IndexAdviceWindowSize = 8;
constexpr int PostingSampleChunkCount = 3;
constexpr int MaxSegmentAdviceWastePercent = 40;

struct TIndexedFrame
{
    i64 Offset = 0;
    i64 Size = 0;
    i64 LineCount = 0;
    bool Selected = false;
    //! Lines [FirstLine, EndLine) cover the whole frame if it is one line, its chunk cannot narrow the query
    //! or the chunk's postings were left unread; otherwise they run from the first selected block to the last one:
    //! only lines before and after them are skipped, unselected blocks in between are searched.
    i64 FirstLine = 0;
    i64 EndLine = 0;
};

TFuture<std::vector<TIndexedFrame>> SelectFrames(
    TTrindexReader reader,
    const TTrigramQuery& query,
    i64 start,
    i64 end,
    const IInvokerPtr& invoker,
    i64 maxChunkMemoryUsage,
    EIndexIOPolicy policy,
    i64 seekCost);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
