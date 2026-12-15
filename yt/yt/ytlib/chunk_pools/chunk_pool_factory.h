#pragma once

#include "public.h"

#include <yt/yt/ytlib/chunk_pools/chunk_pool.h>

#include <yt/yt/client/table_client/public.h>

namespace NYT::NChunkPools {

////////////////////////////////////////////////////////////////////////////////

IChunkPoolPtr CreateChunkPool(
    NTableClient::ETablePartitionMode partitionMode,
    std::optional<i64> dataWeightPerPartition,
    std::optional<i64> compressedDataSizePerPartition,
    std::optional<int> maxPartitionCount,
    i64 inputDataWeight,
    i64 inputCompressedDataSize,
    NLogging::TLogger logger);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkPools

