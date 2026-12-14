#include "used_medium_index_set.h"

#include <yt/yt/client/chunk_client/public.h>

namespace NYT::NChunkServer {

////////////////////////////////////////////////////////////////////////////////

TUsedMediumIndexSet::TUsedMediumIndexSet()
{
    FillSentinels();
}

void TUsedMediumIndexSet::Clear()
{
    TMexIntSet::Clear();
    FillSentinels();
}

void TUsedMediumIndexSet::FillSentinels()
{
    for (auto mediumIndex : NChunkClient::GetSentinelMediumIndexes()) {
        Insert(mediumIndex);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
