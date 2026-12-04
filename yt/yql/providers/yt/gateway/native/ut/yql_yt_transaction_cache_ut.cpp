#include <yt/yql/providers/yt/gateway/lib/transaction_cache.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql {

Y_UNIT_TEST_SUITE(TTransactionCacheStatistics) {
    Y_UNIT_TEST(PreservesExtendedStatisticsForLookupTableColumnSets) {
        TTransactionCache::TEntry entry;
        const auto first = NYT::TRichYPath("//table")
            .Columns(TVector<TString>{"n_nationkey", "n_regionkey"});
        const auto second = NYT::TRichYPath("//table")
            .Columns(TVector<TString>{"n_nationkey", "n_name"});
        const auto allColumns = NYT::TRichYPath("//table")
            .Columns(TVector<TString>{"n_nationkey", "n_regionkey", "n_name"});
        constexpr ui64 tableSize = 2459;

        entry.UpdateColumnarStat(first, tableSize, true);
        UNIT_ASSERT(entry.GetExtendedColumnarStat(first));
        UNIT_ASSERT(!entry.GetExtendedColumnarStat(second));

        entry.UpdateColumnarStat(second, tableSize, true);
        UNIT_ASSERT_C(entry.GetExtendedColumnarStat(first),
            "Loading another column set must not evict the previous one");
        UNIT_ASSERT(entry.GetExtendedColumnarStat(second));

        entry.UpdateColumnarStat(first, tableSize, true);
        const auto statistics = entry.GetExtendedColumnarStat(allColumns);
        UNIT_ASSERT(statistics);
        UNIT_ASSERT_VALUES_EQUAL(statistics->LegacyChunksDataWeight, tableSize);
        UNIT_ASSERT_VALUES_EQUAL(statistics->ColumnDataWeight.size(), 3);
        for (const auto& [column, weight] : statistics->ColumnDataWeight) {
            UNIT_ASSERT_VALUES_EQUAL(weight, 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(*entry.GetColumnarStat(allColumns), tableSize);
    }
}

} // namespace NYql
