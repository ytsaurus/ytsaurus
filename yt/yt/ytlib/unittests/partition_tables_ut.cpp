#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/partition_tables.h>

#include <yt/yt/ytlib/chunk_client/data_slice.h>

#include <yt/yt/ytlib/chunk_pools/chunk_pool.h>

#include <yt/yt/ytlib/table_client/chunk_slice_fetcher.h>

#include <yt/yt/client/ypath/rich.h>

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

TEST(TMultiTablePartitionerTest, CoveringRowRanges)
{
    const std::pair<TStringBuf, TStringBuf> cases[] = {
        {"//t", "//t"},
        {"//t[#1000000:#1000100,#0:#100]", "//t[#0:#100,#1000000:#1000100]"},
        {"//t[#20:#30,#0:#10,#10:#20]", "//t[#0:#30]"},
        {"//t[#0:#10,#5:#15]", "//t[#0:#15]"},
        {"//t[#0:#100,#10:#20,#30:#40]", "//t[#0:#100]"},
        {"//t[#20:#30,#0:#10,#20:#30,#15:#15]", "//t[#0:#10,#20:#30]"},
        {"//t[#5:#5,#10:#10]", "<ranges=[]>//t"},
        {"//t[#40:#50,#30:,#20:#35,:#10]", "//t[:#10,#20:]"},
    };

    for (const auto& [input, expected] : cases) {
        auto path = NYPath::TRichYPath::Parse(input);
        auto coveringRanges = GetCoveringRowRanges(path, path.GetNewRanges());
        auto expectedRanges = NYPath::TRichYPath::Parse(expected).GetNewRanges();
        EXPECT_EQ(expectedRanges, coveringRanges) << std::string(input);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NApi::NNative
