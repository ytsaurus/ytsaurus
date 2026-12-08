#include "chunk_pool_factory.h"

namespace NYT::NChunkPools {

////////////////////////////////////////////////////////////////////////////////

Y_WEAK IChunkPoolPtr CreateChunkPool(
    NTableClient::ETablePartitionMode /*partitionMode*/,
    std::optional<i64> /*dataWeightPerJob*/,
    std::optional<i64> /*compressedDataSizePerJob*/,
    std::optional<int> /*maxPartitionCount*/,
    i64 /*inputDataWeight*/,
    i64 /*inputCompressedDataSize*/,
    NLogging::TLogger /*logger*/)
{
    THROW_ERROR_EXCEPTION("Partition table functionality is not linked in");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkPools
