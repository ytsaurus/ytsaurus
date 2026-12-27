#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/partition_tables.h>

#include <yt/yt/ytlib/chunk_client/data_slice.h>

#include <yt/yt/ytlib/chunk_pools/chunk_pool.h>

#include <yt/yt/ytlib/table_client/chunk_slice_fetcher.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/yt/string/format.h>

namespace NYT::NApi::NNative {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TMultiTablePartitionerTest, InvalidMaxPartitionCount)
{
    for (bool usePrecomputedInputSizeInPartitionTables : {false, true}) {
        for (bool adjustDataWeightPerPartition : {false, true}) {
            for (int maxPartitionCount : {0, -1}) {
                TPartitionTablesOptions options;
                options.DataWeightPerPartition = 100;
                options.MaxPartitionCount = maxPartitionCount;
                options.AdjustDataWeightPerPartition = adjustDataWeightPerPartition;

                // Validation must happen before any client access.
                EXPECT_THROW_WITH_SUBSTRING(
                    TMultiTablePartitioner(
                        /*client*/ nullptr,
                        /*paths*/ {},
                        options,
                        usePrecomputedInputSizeInPartitionTables,
                        /*user*/ "test_user",
                        /*logger*/ {}),
                    Format("Maximum partition count must be positive, got %v", maxPartitionCount));
            }
        }
    }
}

TEST(TMultiTablePartitionerTest, SortedPartitioningIsUnsupported)
{
    TPartitionTablesOptions options;
    options.DataWeightPerPartition = 100;
    options.PartitionMode = NTableClient::ETablePartitionMode::Sorted;

    for (bool usePrecomputedInputSizeInPartitionTables : {false, true}) {
        EXPECT_THROW_WITH_SUBSTRING(
            TMultiTablePartitioner(
                /*client*/ nullptr,
                /*paths*/ {},
                options,
                usePrecomputedInputSizeInPartitionTables,
                /*user*/ "test_user",
                /*logger*/ {}),
            "Sorted partitioning is not supported yet");
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NApi::NNative
