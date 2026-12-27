#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/library/row_merger/row_merger.h>
#include <yt/yt/library/row_merger/versioned_row_merger.h>
#include <yt/yt/library/row_merger/overlapping_reader.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/config.h>

#include <yt/yt/client/chunk_client/data_statistics.h>

#include <yt/yt/client/table_client/comparator.h>
#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_reader.h>
#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/table_client/versioned_reader.h>
#include <yt/yt/client/table_client/versioned_row.h>
#include <yt/yt/client/table_client/logical_type.h>

#include <yt/yt/client/tablet_client/watermark_runtime_data.h>

#include <yt/yt/client/transaction_client/ts_literal.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

namespace NYT::NRowMerger {

using namespace NTableClient;

using NYT::TRange;
using NTabletClient::ERowMergerType;

////////////////////////////////////////////////////////////////////////////////

struct TIdentityComparableVersionedRow
{
    TVersionedRow Row;
};

bool operator==(TIdentityComparableVersionedRow lhs, TIdentityComparableVersionedRow rhs)
{
    return TBitwiseVersionedRowEqual()(lhs.Row, rhs.Row);
}

void PrintTo(TVersionedRow row, ::std::ostream* os)
{
    *os << ToString(row);
}

void PrintTo(TIdentityComparableVersionedRow row, ::std::ostream* os)
{
    *os << ToString(row.Row);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NRowMerger

namespace NYT::NRowMerger {
namespace {

using namespace NYTree;
using namespace NYson;
using namespace NTransactionClient;
using namespace NTableClient;
using namespace NConcurrency;
using namespace NQueryClient;
using namespace NChunkClient::NProto;
using namespace NChunkClient;
using namespace NTabletClient;

using ::ToString;
using NTransactionClient::operator""_ts;

////////////////////////////////////////////////////////////////////////////////

class TRowMergerTestBase
    : public ::testing::Test
{
protected:
    const TRowBufferPtr Buffer_ = New<TRowBuffer>();
    const IColumnEvaluatorCachePtr ColumnEvaluatorCache_ = CreateColumnEvaluatorCache(
        New<TColumnEvaluatorCacheConfig>());

    TVersionedRow BuildVersionedRow(
        const std::string& keyYson,
        const std::string& valueYson,
        const std::vector<TTimestamp>& deleteTimestamps = {},
        const std::vector<TTimestamp>& extraWriteTimestamps = {})
    {
        return YsonToVersionedRow(Buffer_, keyYson, valueYson, deleteTimestamps, extraWriteTimestamps);
    }

    TUnversionedRow BuildUnversionedRow(const std::string& valueYson)
    {
        auto row = YsonToSchemalessRow(valueYson);
        return Buffer_->CaptureRow(row);
    }

    static TDuration TimestampToDuration(TTimestamp timestamp)
    {
        // Round up.
        timestamp = NYT::NTransactionClient::TTimestamp(timestamp.Underlying() + (1ULL << TimestampCounterWidth) - 1);
        return TDuration::Seconds(timestamp.Underlying() >> TimestampCounterWidth);
    }

    static TTableSchema GetTypicalSchema()
    {
        TTableSchema schema({
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("l", EValueType::Int64),
            TColumnSchema("m", EValueType::Int64),
            TColumnSchema("n", EValueType::Int64)
        });
        return schema;
    }

    static TTableSchema GetTypicalWatermarkSchema()
    {
        TTableSchema schema({
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("watermark", EValueType::Uint64),
            TColumnSchema("m", EValueType::Int64),
            TColumnSchema("n", EValueType::Int64)
        });
        return schema;
    }

    static TTableSchema GetKeyWatermarkSchema()
    {
        TTableSchema schema({
            TColumnSchema("watermark", EValueType::Uint64, ESortOrder::Ascending),
            TColumnSchema("m", EValueType::Int64),
            TColumnSchema("n", EValueType::Int64),
        });
        return schema;
    }

    static TTableSchema GetAggregateSumSchema()
    {
        TTableSchema schema({
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("l", EValueType::Int64),
            TColumnSchema("m", EValueType::Int64),
            TColumnSchema("n", EValueType::Int64)
                .SetAggregate(std::string("sum"))
        });
        return schema;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TSchemafulRowMergerTest
    : public TRowMergerTestBase
{
public:
    std::unique_ptr<TSchemafulRowMerger> GetTypicalMerger(
        TColumnFilter filter = TColumnFilter(),
        TTableSchema schema = GetTypicalSchema())
    {
        auto evaluator = ColumnEvaluatorCache_->Find(New<TTableSchema>(schema));
        return std::make_unique<TSchemafulRowMerger>(
            MergedRowBuffer_,
            schema.Columns().size(),
            schema.GetKeyColumnCount(),
            filter,
            evaluator);
    }

protected:
    const TRowBufferPtr MergedRowBuffer_ = New<TRowBuffer>();
};

TEST_F(TSchemafulRowMergerTest, Simple1)
{
    auto merger = GetTypicalMerger();

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=2;ts=200> 3.14"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300> \"test\""));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> 2; <id=2> 3.14; <id=3> \"test\""),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, Simple2)
{
    auto merger = GetTypicalMerger();

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300> 3"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> 3; <id=2> #; <id=3> #"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, Delete1)
{
    auto merger = GetTypicalMerger();

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {100_ts}));

    EXPECT_EQ(
        TUnversionedRow(),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, Delete2)
{
    auto merger = GetTypicalMerger();

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {100_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200> 1; <id=2;ts=200> 3.14; <id=3;ts=200> \"test\""));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> 1; <id=2> 3.14; <id=3> \"test\""),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, Delete3)
{
    auto merger = GetTypicalMerger();

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {100_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {300_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200> 1; <id=2;ts=200> 3.14; <id=3;ts=200> \"test\""));

    EXPECT_EQ(
        TUnversionedRow(),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, Delete4)
{
    auto merger = GetTypicalMerger();

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {100_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {300_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200> 1; <id=2;ts=200> 3.14; <id=3;ts=200> \"test\""));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=2;ts=400> 3.15"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> #; <id=2> 3.15; <id=3> #"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, Filter1)
{
    TColumnFilter filter { 0 };
    auto merger = GetTypicalMerger(filter);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=2;ts=200> 3.14"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300> \"test\""));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, Filter2)
{
    TColumnFilter filter { 1, 2 };
    auto merger = GetTypicalMerger(filter);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=2;ts=200> 3.14"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300> \"test\""));

    EXPECT_EQ(
        BuildUnversionedRow("<id=1> 2; <id=2> 3.14"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, Aggregate1)
{
    auto merger = GetTypicalMerger(TColumnFilter(), GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1; ts=100> 1"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> 1; <id=2> #; <id=3;aggregate=false> #;"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, Aggregate2)
{
    auto merger = GetTypicalMerger(TColumnFilter(), GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300;aggregate=true> 3"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=400;aggregate=true> #"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> #; <id=2> #; <id=3;aggregate=false> 6;"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, DeletedAggregate1)
{
    auto merger = GetTypicalMerger(TColumnFilter(), GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {200_ts}));

    EXPECT_EQ(
        TUnversionedRow(),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, DeletedAggregate2)
{
    auto merger = GetTypicalMerger(TColumnFilter(), GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {100_ts}));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> #; <id=2> #; <id=3;aggregate=false> 1;"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, DeletedAggregate3)
{
    auto merger = GetTypicalMerger(TColumnFilter(), GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {200_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300;aggregate=true> 1"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> #; <id=2> #; <id=3;aggregate=false> 1;"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, DeletedAggregate4)
{
    auto merger = GetTypicalMerger(TColumnFilter(), GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=400;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {200_ts}));
    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> #; <id=2> #; <id=3;aggregate=false> 2;"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, ResetAggregate1)
{
    auto merger = GetTypicalMerger(TColumnFilter(), GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300;aggregate=true> 3"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200;aggregate=false> 2"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> #; <id=2> #; <id=3;aggregate=false> 5;"),
        merger->BuildMergedRow());
}

TEST_F(TSchemafulRowMergerTest, ResetAggregate2)
{
    auto merger = GetTypicalMerger(TColumnFilter(), GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200;aggregate=false> #"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300;aggregate=true> 2"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> #; <id=2> #; <id=3;aggregate=false> 2;"),
        merger->BuildMergedRow());
}

////////////////////////////////////////////////////////////////////////////////

class TUnversionedRowMergerTest
    : public TRowMergerTestBase
{
public:
    std::unique_ptr<TUnversionedRowMerger> GetTypicalMerger(
        TTableSchema schema = GetTypicalSchema())
    {
        auto evaluator = ColumnEvaluatorCache_->Find(New<TTableSchema>(schema));
        return std::make_unique<TUnversionedRowMerger>(
            MergedRowBuffer_,
            schema.Columns().size(),
            schema.GetKeyColumnCount(),
            evaluator);
    }

protected:
    const TRowBufferPtr MergedRowBuffer_ = New<TRowBuffer>();
};

TEST_F(TUnversionedRowMergerTest, Simple1)
{
    auto merger = GetTypicalMerger();

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=1> 2"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=2> 3.14"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=3> \"test\""));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> 2; <id=2> 3.14; <id=3> \"test\""),
        merger->BuildMergedRow());
}

TEST_F(TUnversionedRowMergerTest, Simple2)
{
    auto merger = GetTypicalMerger();

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=1> 1"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=1> 2"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=1> 3"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> 3;"),
        merger->BuildMergedRow());
}

TEST_F(TUnversionedRowMergerTest, Delete1)
{
    auto merger = GetTypicalMerger();

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->DeletePartialRow(BuildUnversionedRow("<id=0> 0"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0"),
        merger->BuildDeleteRow());
}

TEST_F(TUnversionedRowMergerTest, Delete2)
{
    auto merger = GetTypicalMerger();

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->DeletePartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=1> 1; <id=2> 3.14; <id=3> \"test\""));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> 1; <id=2> 3.14; <id=3> \"test\""),
        merger->BuildMergedRow());
}

TEST_F(TUnversionedRowMergerTest, Delete3)
{
    auto merger = GetTypicalMerger();

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->DeletePartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=1> 1; <id=2> 3.14; <id=3> \"test\""));
    merger->DeletePartialRow(BuildUnversionedRow("<id=0> 0"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0"),
        merger->BuildDeleteRow());
}

TEST_F(TUnversionedRowMergerTest, Delete4)
{
    auto merger = GetTypicalMerger();

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->DeletePartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=1> 1; <id=2> 3.14; <id=3> \"test\""));
    merger->DeletePartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=2> 3.15"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> #; <id=2> 3.15; <id=3> #"),
        merger->BuildMergedRow());
}

TEST_F(TUnversionedRowMergerTest, Aggregate1)
{
    auto merger = GetTypicalMerger(GetAggregateSumSchema());

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=1> 1"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> 1;"),
        merger->BuildMergedRow());
}

TEST_F(TUnversionedRowMergerTest, Aggregate2)
{
    auto merger = GetTypicalMerger(GetAggregateSumSchema());

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=3;aggregate=true> 1"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=3;aggregate=true> 2"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=3;aggregate=true> 3"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=3;aggregate=true> 6;"),
        merger->BuildMergedRow());
}

TEST_F(TUnversionedRowMergerTest, DeletedAggregate1)
{
    auto merger = GetTypicalMerger(GetAggregateSumSchema());

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=3;aggregate=true> 1"));
    merger->DeletePartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=2> 3.15"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=1> #; <id=2> 3.15; <id=3;aggregate=false> #"),
        merger->BuildMergedRow());
}

TEST_F(TUnversionedRowMergerTest, ResetAggregate1)
{
    auto merger = GetTypicalMerger(GetAggregateSumSchema());

    merger->InitPartialRow(BuildUnversionedRow("<id=0> 0"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=3;aggregate=true> 1"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=3;aggregate=false> 2"));
    merger->AddPartialRow(BuildUnversionedRow("<id=0> 0; <id=3;aggregate=true> 3"));

    EXPECT_EQ(
        BuildUnversionedRow("<id=0> 0; <id=3;aggregate=false> 5"),
        merger->BuildMergedRow());
}

TEST_F(TUnversionedRowMergerTest, MergeNestedColumns1)
{
    TTableSchema schema({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
        TColumnSchema("nk", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_key(n)"),
        TColumnSchema("nv1", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_value(n, sum)"),
        TColumnSchema("nv2", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)))
            .SetAggregate("nested_value(n)"),
        TColumnSchema("nv3", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Double)))
            .SetAggregate("nested_value(n, sum)"),
    });

    auto schemaPtr = New<TTableSchema>(schema);
    auto evaluator = ColumnEvaluatorCache_->Find(schemaPtr);

    auto merger = std::make_unique<TUnversionedRowMerger>(
        MergedRowBuffer_,
        schema.Columns().size(),
        schema.GetKeyColumnCount(),
        evaluator,
        GetNestedColumnsSchema(*schemaPtr));

    {
        auto row = BuildUnversionedRow("<id=0>0; <id=1;>0; <id=2;aggregate=true>[]; <id=3;aggregate=true>[]");
        merger->InitPartialRow(row);
        merger->AddPartialRow(row);

        EXPECT_EQ(
            BuildUnversionedRow(
                "<id=0>0; <id=1>0;<id=2;aggregate=true>[]; <id=3;aggregate=true>[]"),
            merger->BuildMergedRow());
    }

    {
        auto row = BuildUnversionedRow("<id=0>0; <id=1>0; <id=2;aggregate=true>[]; <id=3;aggregate=true>[]");
        merger->InitPartialRow(row);
        merger->AddPartialRow(row);

        merger->AddPartialRow(BuildUnversionedRow("<id=0>0; <id=1>1; <id=2;aggregate=true>[2; 1]; <id=3;aggregate=true>[20; 10]; <id=4;aggregate=true>[b; a]"));
        merger->AddPartialRow(BuildUnversionedRow("<id=0>0; <id=1>2; <id=2;aggregate=true>[2; 3]; <id=3;aggregate=true>[20; 30]; <id=4;aggregate=true>[c; d]"));

        EXPECT_EQ(
            BuildUnversionedRow(
                "<id=0>0; <id=1>2;<id=2;aggregate=true>[1; 2; 3]; <id=3;aggregate=true>[10; 40; 30]; <id=4;aggregate=true>[a; c; d]"),
            merger->BuildMergedRow());
    }

    {
        auto row = BuildUnversionedRow("<id=0>0; <id=1>0; <id=2;aggregate=true>[]; <id=3;aggregate=true>[]");
        merger->InitPartialRow(row);
        merger->AddPartialRow(row);

        merger->AddPartialRow(BuildUnversionedRow("<id=0>0; <id=1>1; <id=2;aggregate=true>[2; 1]; <id=3;aggregate=true>[20; 10]; <id=4;aggregate=true>[b; a]; <id=5;aggregate=true>[1.0; 2.0]"));
        merger->AddPartialRow(BuildUnversionedRow("<id=0>0; <id=1>2; <id=2;aggregate=true>[2; 3]; <id=3;aggregate=true>[20; 30]; <id=4;aggregate=true>[c; d]; <id=5;aggregate=true>[3.0; 5.0]"));

        EXPECT_EQ(
            BuildUnversionedRow(
                "<id=0>0; <id=1>2;<id=2;aggregate=true>[1; 2; 3]; <id=3;aggregate=true>[10; 40; 30]; <id=4;aggregate=true>[a; c; d]; <id=5;aggregate=true>[2.0; 4.0; 5.0]"),
            merger->BuildMergedRow());
    }
}

TEST_F(TUnversionedRowMergerTest, MergeNestedColumns2)
{
    TTableSchema schema({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("nk1", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_key(n)"),
        TColumnSchema("nk2", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_key(n)"),
        TColumnSchema("nv1", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_value(n, sum)"),
    });

    auto schemaPtr = New<TTableSchema>(schema);
    auto evaluator = ColumnEvaluatorCache_->Find(schemaPtr);

    auto merger = std::make_unique<TUnversionedRowMerger>(
        MergedRowBuffer_,
        schema.Columns().size(),
        schema.GetKeyColumnCount(),
        evaluator,
        GetNestedColumnsSchema(*schemaPtr));

    {
        auto row = BuildUnversionedRow("<id=0>0; <id=1;aggregate=true>[1;1;1]; <id=2;aggregate=true>[1;2;3]");
        merger->InitPartialRow(row);
        merger->AddPartialRow(row);

        merger->AddPartialRow(BuildUnversionedRow(
            "<id=0>0; <id=1;aggregate=true>[1;1;1]; <id=2;aggregate=true>[1;2;4]; <id=3;aggregate=true>[4;5;6]"));
        EXPECT_EQ(
            BuildUnversionedRow(
                "<id=0>0; <id=1>[1;1;1;1]; <id=2;aggregate=true>[1;2;3;4]; <id=3;aggregate=true>[4;5;#;6]"),
            merger->BuildMergedRow());
    }
}

////////////////////////////////////////////////////////////////////////////////

class TVersionedRowMergerTest
    : public TRowMergerTestBase
    , public ::testing::WithParamInterface<ERowMergerType>
{
public:
    std::unique_ptr<IVersionedRowMerger> GetTypicalMerger(
        ERowMergerType rowMergerType,
        TRetentionConfigPtr config,
        TTimestamp currentTimestamp,
        TTimestamp majorTimestamp,
        TTableSchema schema = GetTypicalSchema(),
        TColumnFilter columnFilter = TColumnFilter(),
        bool mergeRowsOnFlush = false,
        bool mergeDeletionsOnFlush  = false,
        TYsonString runtimeData = {})
    {
        auto schemaPtr = New<TTableSchema>(schema);
        auto evaluator = ColumnEvaluatorCache_->Find(schemaPtr);

        return CreateVersionedRowMerger(
            rowMergerType,
            MergedRowBuffer_,
            std::move(schemaPtr),
            columnFilter,
            config,
            currentTimestamp,
            majorTimestamp,
            evaluator,
            std::move(runtimeData),
            mergeRowsOnFlush,
            true,
            mergeDeletionsOnFlush);
    }

    TRetentionConfigPtr GetRetentionConfig()
    {
        auto config = New<TRetentionConfig>();
        config->MinDataTtl = TDuration::Minutes(5);
        config->MaxDataTtl = TDuration::Minutes(5);
        return config;
    }

    TYsonString CreateWatermarkRuntimeData(const TWatermarkRuntimeDataConfig& config)
    {
        return BuildYsonStringFluently()
            .BeginMap()
                .Item(CustomRuntimeDataWatermarkKey).Value(config)
            .EndMap();
    }

    TYsonString CreateBackgroundDeletePredicateRuntimeData(TStringBuf predicate)
    {
        return BuildYsonStringFluently()
            .BeginMap()
                .Item(BackgroundDeletePredicateKey).Value(predicate)
            .EndMap();
    }

protected:
    const TRowBufferPtr MergedRowBuffer_ = New<TRowBuffer>();
};

TEST_P(TVersionedRowMergerTest, ReuseSimple)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000_ts,
        MinTimestamp,
        GetTypicalSchema(),
        TColumnFilter::MakeUniversal(),
        true);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 1"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 1")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});

    // Test reuse.
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=2;ts=100> 1"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow("<id=0> 0", "<id=2;ts=100> 1")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, PreserveDeleteRow)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 10;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000_ts,
        MinTimestamp,
        GetTypicalSchema(),
        TColumnFilter::MakeUniversal(),
        true);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {2000000_ts}));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow("<id=0> 0", "", {2000000_ts})},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, KeepAll1)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 10;

    auto merger = GetTypicalMerger(GetParam(), config, 1000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 1"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 1")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, KeepAll2)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 10;

    auto merger = GetTypicalMerger(GetParam(), config, 1000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=300> 3; <id=1;ts=200> 2; <id=1;ts=100> 1;")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, KeepAll3)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 10;

    auto merger = GetTypicalMerger(GetParam(), config, 1000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200> 2", {50_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 1", {150_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300> 3", {250_ts}));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=300> 3; <id=1;ts=200> 2; <id=1;ts=100> 1;",
            { 50_ts, 150_ts, 250_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, KeepAll4)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 10;

    auto merger = GetTypicalMerger(GetParam(), config, 1000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200> 2; <id=2;ts=200> 3.14"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300> 3; <id=3;ts=500> \"test\""));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=300> 3; <id=1;ts=200> 2; <id=1;ts=100> 1;"
            "<id=2;ts=200> 3.14;"
            "<id=3;ts=500> \"test\";")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, KeepAll5)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 10;

    auto merger = GetTypicalMerger(GetParam(), config, 1000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100> 1; <id=1;ts=200> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=2;ts=100> 3; <id=2;ts=200> 4"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=200> 2; <id=1;ts=100> 1;"
            "<id=2;ts=200> 4; <id=2;ts=100> 3;")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, KeepLatest1)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(GetParam(), config, 1000000000000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300000000000> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=300000000000> 3")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, KeepLatest2)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(GetParam(), config, 1000000000000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000> 2; <id=1;ts=199000000000> 20"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=2;ts=100000000000> 3.14; <id=2;ts=99000000000> 3.15"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000> \"test\"; <id=3;ts=299000000000> \"tset\""));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=200000000000> 2;"
            "<id=2;ts=100000000000> 3.14;"
            "<id=3;ts=300000000000> \"test\"")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, KeepLatest3)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(GetParam(), config, 1000000000000000_ts, 200000000000_ts);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 200000000000_ts }));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "",
            { 200000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, KeepLatest4)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(GetParam(), config, 1000000000000000_ts, 201000000000_ts);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 200000000000_ts }));

    EXPECT_FALSE(merger->BuildMergedRow());
}

TEST_F(TVersionedRowMergerTest, KeepLatest5Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 3;
    config->MaxDataVersions = 3;

    auto merger = GetTypicalMerger(ERowMergerType::Legacy, config, 1000000000000000_ts, 400000000000_ts);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300000000000> 3"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 150000000000_ts, 250000000000_ts }));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=300000000000> 3; <id=1;ts=200000000000> 2;",
            { 250000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, KeepLatest5New)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(ERowMergerType::New, config, 1000000000000000_ts, 400000000000_ts);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300000000000> 3"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 150000000000_ts, 250000000000_ts }));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=300000000000> 3;")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, KeepLatest6Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 2;
    config->MaxDataVersions = 2;

    auto merger = GetTypicalMerger(ERowMergerType::Legacy, config, 1000000000000000_ts, 150000000000_ts);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 100000000000_ts, 200000000000_ts, 300000000000_ts }));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "",
            { 200000000000_ts, 300000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, KeepLatest6New)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(ERowMergerType::New, config, 1000000000000000_ts, 150000000000_ts);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 100000000000_ts, 200000000000_ts, 300000000000_ts }));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "",
            { 300000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, Expire1)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MaxDataTtl = TimestampToDuration(1000000000000_ts);

    auto merger = GetTypicalMerger(GetParam(), config, 1100000000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000> 1"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=100000000000> 1")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, Expire2)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MaxDataTtl = TimestampToDuration(500000000000_ts);

    auto merger = GetTypicalMerger(GetParam(), config, 1102000000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000> 1"));

    EXPECT_FALSE(merger->BuildMergedRow());
}

TEST_F(TVersionedRowMergerTest, Expire3Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->MaxDataVersions = 3;
    config->MinDataTtl = TDuration::Zero();
    config->MaxDataTtl = TimestampToDuration(10000000000000_ts);

    auto merger = GetTypicalMerger(ERowMergerType::Legacy, config, 1100000000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300000000000> 3"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=400000000000> 4"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=2;ts=200000000000> 3.14"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000> \"test\""));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 350000000000_ts }));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=400000000000> 4; <id=1;ts=300000000000> 3;"
            "<id=2;ts=200000000000> 3.14;"
            "<id=3;ts=300000000000> \"test\";",
            { 350000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, Expire3New)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->MaxDataVersions = 3;
    config->MinDataTtl = TDuration::Zero();
    config->MaxDataTtl = TimestampToDuration(10000000000000_ts);

    auto merger = GetTypicalMerger(ERowMergerType::New, config, 1100000000000_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300000000000> 3"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=400000000000> 4"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=2;ts=200000000000> 3.14"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000> \"test\""));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 350000000000_ts }));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=400000000000> 4;",
            { 350000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, Expire4Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MinDataTtl = TDuration::Zero();

    auto merger = GetTypicalMerger(ERowMergerType::Legacy, config, 11_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=10> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=11> 2"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=11> 2")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, Expire4New)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MinDataTtl = TDuration::Zero();

    auto merger = GetTypicalMerger(ERowMergerType::New, config, 12_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=10> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=11> 2"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=11> 2;")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, Expire5)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->MinDataTtl = TDuration::Zero();

    auto merger = GetTypicalMerger(GetParam(), config, 12_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=10> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=11> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=12> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=11> 2; <id=1;ts=12> 3")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, DeleteOnly)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 10;

    auto merger = GetTypicalMerger(GetParam(), config, 1100_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {100_ts}));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "",
            { 100_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, ManyDeletes)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 10;

    auto merger = GetTypicalMerger(GetParam(), config, 1100_ts, NullTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {200_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {100_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {300_ts}));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "",
            { 100_ts, 200_ts, 300_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, Aggregate1)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000_ts,
        300_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1; ts=100> 1"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=100> 1")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, Aggregate2)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000_ts,
        100_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=100;aggregate=true> 1; <id=3;ts=200;aggregate=true> 2; <id=3;ts=300;aggregate=true> 10")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, Aggregate3)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000_ts,
        200_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=100;aggregate=true> 1; <id=3;ts=200;aggregate=true> 2; <id=3;ts=300;aggregate=true> 10")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, Aggregate4)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000000000_ts,
        300000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=200000000000;aggregate=true> 3; <id=3;ts=300000000000;aggregate=true> 10")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, Aggregate5)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000000000_ts,
        400000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=300000000000;aggregate=true> 13")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, DeletedAggregate1Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        1000000000000_ts,
        200000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 300000000000_ts }));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=100000000000;aggregate=true> 1",
            { 300000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, DeletedAggregate1New)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::New,
        config,
        1000000000000_ts,
        200000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 300000000000_ts }));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "",
            { 300000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, DeletedAggregate2)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000000000_ts,
        300000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 200000000000_ts }));

    EXPECT_FALSE(merger->BuildMergedRow());
}

TEST_P(TVersionedRowMergerTest, DeletedAggregate3)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000000000_ts,
        500000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 200000000000_ts, 400000000000_ts }));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=500000000000;aggregate=true> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=500000000000;aggregate=true> 3")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, DeletedAggregate4)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000000000_ts,
        500000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 100000000000_ts, 300000000000_ts }));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=400000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=500000000000;aggregate=true> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=400000000000;aggregate=true> 2; <id=3;ts=500000000000;aggregate=true> 3")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, DeletedAggregate5Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        1000000000000_ts,
        500000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 200000000000_ts, 600000000000_ts }));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 2; <id=3;ts=400000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=500000000000;aggregate=true> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=400000000000;aggregate=true> 4; <id=3;ts=500000000000;aggregate=true> 3",
            { 600000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, DeletedAggregate5New)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::New,
        config,
        1000000000000_ts,
        500000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 200000000000_ts, 600000000000_ts }));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 2; <id=3;ts=400000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=500000000001;aggregate=true> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "",
            { 600000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, DeletedAggregate6Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        1000_ts,
        200_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 100_ts, 600_ts }));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=500;aggregate=true> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=200;aggregate=true> 1; <id=3;ts=500;aggregate=true> 3",
            { 600_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, DeletedAggregate6New)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::New,
        config,
        1000_ts,
        200_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 100_ts, 600_ts }));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=500;aggregate=true> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=200;aggregate=true> 1; <id=3;ts=500;aggregate=true> 3",
            { 100_ts, 600_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, ResetAggregate1)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000000000_ts,
        300000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=false> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200000000000;aggregate=false> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=false> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=200000000000;aggregate=false> 2; <id=3;ts=300000000000;aggregate=false> 10")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, ResetAggregate2Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        1000000000000_ts,
        500000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 200000000000_ts, 600000000000_ts }));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 2; <id=3;ts=400000000000;aggregate=false> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=500000000000;aggregate=false> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=400000000000;aggregate=false> 2; <id=3;ts=500000000000;aggregate=false> 3",
            { 600000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, ResetAggregate2New)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::New,
        config,
        1000000000000_ts,
        500000000000_ts,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", { 200000000000_ts, 600000000000_ts }));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 2; <id=3;ts=400000000000;aggregate=false> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=500000000000;aggregate=false> 3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "",
            { 600000000000_ts })},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, ExpiredAggregateMaxTtlBeforeMajor)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MinDataTtl = TimestampToDuration(10000000000_ts);
    config->MaxDataTtl = TimestampToDuration(200000000000_ts);

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        300000000000_ts,
        150000000000_ts,
        GetAggregateSumSchema());

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1"));
        EXPECT_FALSE(merger->BuildMergedRow());
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=70000000000;aggregate=true> 1"));
        EXPECT_FALSE(merger->BuildMergedRow());
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 1"));
                EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=120000000000;aggregate=true> 1")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=70000000000;aggregate=true> 1"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 1"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=120000000000;aggregate=true> 3")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }
}

TEST_F(TVersionedRowMergerTest, ExpiredAggregateMaxTtlAfterMajorLegacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MinDataTtl = TimestampToDuration(10000000000_ts);
    config->MaxDataTtl = TimestampToDuration(100000000000_ts);

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        300000000000_ts,
        100000000000_ts,
        GetAggregateSumSchema());

    // Values which older than max data TTL are expired.
    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));

        EXPECT_FALSE(merger->BuildMergedRow());
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));

        EXPECT_FALSE(merger->BuildMergedRow());
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));

        EXPECT_FALSE(merger->BuildMergedRow());
    }

    // If there is one value younger than max data TTL no values are expired.
    // It is caused by off-by-one error.
    // When applying retention config `(retentionBeginIt - 1)->Timestamp` expression is used.
    // After loop `retentionBeginIt->Timestamp` expression is used.
    // And it is used under condition `retentionBeginIt < ColumnValues_.end()`.
    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100; <id=3;ts=120000000000;aggregate=true> 10; <id=3;ts=50000000000;aggregate=true> 1")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100; <id=3;ts=120000000000;aggregate=true> 10;")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    // Two values younger than max data TTL.
    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=230000000000;aggregate=true> 10000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=230000000000;aggregate=true> 10000; <id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100; <id=3;ts=120000000000;aggregate=true> 10; <id=3;ts=50000000000;aggregate=true> 1")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=230000000000;aggregate=true> 10000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=230000000000;aggregate=true> 10000; <id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }
}

TEST_F(TVersionedRowMergerTest, ExpiredAggregateMaxTtlAfterMajorNew)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MinDataTtl = TimestampToDuration(10000000000_ts);
    config->MaxDataTtl = TimestampToDuration(100000000000_ts);

    auto merger = GetTypicalMerger(
        ERowMergerType::New,
        config,
        300000000000_ts,
        100000000000_ts,
        GetAggregateSumSchema());

    // Values which older than max data TTL are expired.
    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));

        EXPECT_FALSE(merger->BuildMergedRow());
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=120000000000;aggregate=true> 10")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=170000000000;aggregate=true> 100; <id=3;ts=120000000000;aggregate=true> 10")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100; <id=3;ts=120000000000;aggregate=true> 10;")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100; <id=3;ts=120000000000;aggregate=true> 10;")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    // Two values younger than max data TTL.
    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50000000000;aggregate=true> 1;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=120000000000;aggregate=true> 10;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=230000000000;aggregate=true> 10000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=230000000000;aggregate=true> 10000; <id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100; <id=3;ts=120000000000;aggregate=true> 10;")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=170000000000;aggregate=true> 100;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=210000000000;aggregate=true> 1000;"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=230000000000;aggregate=true> 10000;"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=230000000000;aggregate=true> 10000; <id=3;ts=210000000000;aggregate=true> 1000; <id=3;ts=170000000000;aggregate=true> 100")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }
}

TEST_P(TVersionedRowMergerTest, MergeAggregates1)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000000000_ts,
        NullTimestamp,
        GetAggregateSumSchema(),
        TColumnFilter(),
        true);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=300000000000;aggregate=true> 13")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, MergeAggregates2Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 2;

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        1000000000000_ts,
        NullTimestamp,
        GetAggregateSumSchema(),
        TColumnFilter(),
        true);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=200000000000;aggregate=true> 3;"
            "<id=3;ts=300000000000;aggregate=true> 10")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, MergeAggregates2New)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::New,
        config,
        1000000000000_ts,
        NullTimestamp,
        GetAggregateSumSchema(),
        TColumnFilter(),
        true);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=300000000000;aggregate=true> 13;")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, MergeAggregates3)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000000000_ts,
        NullTimestamp,
        GetAggregateSumSchema(),
        TColumnFilter(),
        true);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200000000000;aggregate=false> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=300000000000;aggregate=false> 12")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, MergeAggregates4)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MinDataTtl = TDuration::Zero();

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        100000000003_ts,
        NullTimestamp,
        GetAggregateSumSchema(),
        TColumnFilter(),
        true);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000001;aggregate=false> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000002;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=100000000002;aggregate=false> 12")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, MergeAggregates5)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MinDataTtl = TDuration::Zero();

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        100000000003_ts,
        NullTimestamp,
        GetAggregateSumSchema(),
        TColumnFilter(),
        true);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000001;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000002;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=100000000002;aggregate=true> 13")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TTableSchema GetAggregateMinSchema()
{
    TTableSchema schema({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("l", EValueType::Int64),
        TColumnSchema("m", EValueType::Int64),
        TColumnSchema("n", EValueType::Uint64)
            .SetAggregate(std::string("min"))
    });
    return schema;
}

TEST_P(TVersionedRowMergerTest, MergeAggregates6)
{
    auto config = GetRetentionConfig();
    config->MinDataTtl = TDuration::Zero();

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        100000000003_ts,
        100_ts,
        GetAggregateMinSchema(),
        TColumnFilter(),
        false);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {40_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=50;aggregate=true> 67890u"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=60;aggregate=true> 12345u"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=60;aggregate=true> 12345u")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, IgnoreMajorTimestamp)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 1;
    config->IgnoreMajorTimestamp = true;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000000000000_ts,
        NullTimestamp,
        GetAggregateSumSchema());

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=100000000000;aggregate=true> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=200000000000;aggregate=true> 2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=3;ts=300000000000;aggregate=true> 10"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=300000000000;aggregate=true> 13")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, NoKeyColumnFilter)
{
    auto config = GetRetentionConfig();
    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000_ts,
        NullTimestamp,
        GetTypicalSchema(),
        TColumnFilter({1, 2, 3}));

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100>1;<id=2;ts=100>2;<id=3;ts=100>3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "", "<id=1;ts=100>1;<id=2;ts=100>2;<id=3;ts=100>3")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, NoValueColumnFilter)
{
    auto config = GetRetentionConfig();
    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000_ts,
        NullTimestamp,
        GetTypicalSchema(),
        TColumnFilter({0}));

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100>1;<id=2;ts=100>2;<id=3;ts=100>3"));
    auto mergedRow = merger->BuildMergedRow();
    ASSERT_TRUE(!!mergedRow);

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "", {}, {100_ts})},
        TIdentityComparableVersionedRow{mergedRow});
}

TEST_P(TVersionedRowMergerTest, OneValueColumnFilter)
{
    auto config = GetRetentionConfig();
    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000_ts,
        NullTimestamp,
        GetTypicalSchema(),
        TColumnFilter({1}));

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100>1;<id=2;ts=100>2;<id=3;ts=100>3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "", "<id=1;ts=100>1")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, YT_6800)
{
    auto merger = GetTypicalMerger(GetParam(), nullptr, SyncLastCommittedTimestamp, MaxTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000>1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000>2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300000000000>3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=100000000000>1;<id=1;ts=200000000000>2;<id=1;ts=300000000000>3")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, SyncLastCommittedRetention)
{
    auto config = GetRetentionConfig();
    config->MinDataTtl = TDuration::Zero();
    config->MinDataVersions = 1;
    config->MaxDataTtl = TimestampToDuration(10000000000000_ts);
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(GetParam(), config, SyncLastCommittedTimestamp, MaxTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=100000000000>1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000>2"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=300000000000>3"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=300000000000>3")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, YT_7668_1)
{
    auto config = GetRetentionConfig();
    config->MinDataTtl = TDuration::Zero();
    config->MaxDataTtl = TimestampToDuration(1000_ts);
    config->MinDataVersions = 1;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        10_ts,
        NullTimestamp,
        TTableSchema{{
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("v1", EValueType::Int64),
            TColumnSchema("v2", EValueType::Int64),
        }},
        TColumnFilter({2}));

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=1> 1; <id=2;ts=1> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {2_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=3> 3;"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "", "", {2_ts}, {3_ts})},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, YT_7668_2Legacy)
{
    auto config = GetRetentionConfig();
    config->MinDataTtl = TDuration::Zero();
    config->MaxDataTtl = TimestampToDuration(1000_ts);
    config->MinDataVersions = 2;
    config->MaxDataVersions = 2;

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        SyncLastCommittedTimestamp,
        MaxTimestamp,
        TTableSchema{{
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("v1", EValueType::Int64),
            TColumnSchema("v2", EValueType::Int64),
        }},
        TColumnFilter({2}));

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=1> 1; <id=2;ts=1> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {2_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=3> 3;"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "", "<id=2;ts=1> 1", {2_ts}, {3_ts})},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, YT_7668_2New)
{
    auto config = GetRetentionConfig();
    config->MinDataTtl = TDuration::Zero();
    config->MaxDataTtl = TimestampToDuration(1000_ts);
    config->MinDataVersions = 1;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::New,
        config,
        SyncLastCommittedTimestamp,
        MaxTimestamp,
        TTableSchema{{
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("v1", EValueType::Int64),
            TColumnSchema("v2", EValueType::Int64),
        }},
        TColumnFilter({2}));

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=1> 1; <id=2;ts=1> 1"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {2_ts}));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=3> 3;"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "", "", {}, {3_ts})},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

// YT-13129
TEST_P(TVersionedRowMergerTest, DeleteTimestampsPrunedOnFlush1)
{
    auto config = GetRetentionConfig();
    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000_ts,
        NullTimestamp,
        GetTypicalSchema(),
        TColumnFilter(),
        true,
        true);

    // Sequence of deletes and writes:
    //  d d w d d d w d w  w  d
    //  1 2 3 4 5 6 7 8 9 10 11

    auto row = BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=3> 1; <id=1;ts=7> 2; <id=1;ts=9> 3; <id=1;ts=10> 4",
        {1_ts, 2_ts, 4_ts, 5_ts, 6_ts, 8_ts, 11_ts});

    merger->AddPartialRow(row);

    auto expectedMergedRow = BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=3> 1; <id=1;ts=7> 2; <id=1;ts=9> 3; <id=1;ts=10> 4",
        {1_ts, 4_ts, 8_ts, 11_ts});

    EXPECT_EQ(
        TIdentityComparableVersionedRow{expectedMergedRow},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

// YT-13129
TEST_P(TVersionedRowMergerTest, DeleteTimestampsPrunedOnFlush2)
{
    auto config = GetRetentionConfig();
    auto merger = GetTypicalMerger(
        GetParam(),
        config,
        1000_ts,
        NullTimestamp,
        GetTypicalSchema(),
        TColumnFilter(),
        true,
        true);

    // Sequence of deletes and writes:
    //  d d w d d d w d w  w
    //  1 2 3 4 5 6 7 8 9 10

    auto row = BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=3> 1; <id=1;ts=7> 2; <id=1;ts=9> 3; <id=1;ts=10> 4",
        {1_ts, 2_ts, 4_ts, 5_ts, 6_ts, 8_ts});

    merger->AddPartialRow(row);

    auto expectedMergedRow = BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=3> 1; <id=1;ts=7> 2; <id=1;ts=9> 3; <id=1;ts=10> 4",
        {1_ts, 4_ts, 8_ts});

    EXPECT_EQ(
        TIdentityComparableVersionedRow{expectedMergedRow},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, MergeWithLimit)
{
    auto merger = GetTypicalMerger(GetParam(), nullptr, SyncLastCommittedTimestamp, MaxTimestamp);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=10>1;<id=1;ts=20>2", {12_ts}), 20_ts);
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=15>3;<id=1;ts=30>4", {25_ts}), 20_ts);
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "", {17_ts}), 20_ts);

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=10>1;<id=1;ts=15>3", {12_ts, 17_ts})},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, MergeNestedColumns1)
{
    auto config = New<TRetentionConfig>();
    config->MinDataTtl = TDuration::Minutes(5);
    config->MinDataVersions = 1;

    TTableSchema schema({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
        TColumnSchema("nk", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_key(n)"),
        TColumnSchema("nv1", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_value(n, sum)"),
        TColumnSchema("nv2", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)))
            .SetAggregate("nested_value(n)"),
    });

    auto schemaPtr = New<TTableSchema>(schema);
    auto evaluator = ColumnEvaluatorCache_->Find(schemaPtr);

    auto merger = CreateVersionedRowMerger(
        ERowMergerType::New,
        MergedRowBuffer_,
        std::move(schemaPtr),
        TColumnFilter(),
        config,
        SyncLastCommittedTimestamp,
        MaxTimestamp,
        evaluator,
        {},
        /*mergeRowsOnFlush*/ false,
        /*useTtlColumn*/ false,
        /*mergeDeletionsOnFlush*/ false);

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=20>0; <id=2;ts=20;aggregate=true>[]; <id=3;ts=20;aggregate=true>[]"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0", "<id=1;ts=20>0;<id=2;ts=20;aggregate=true>[]; <id=3;ts=20;aggregate=true>[]")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=5>0; <id=2;ts=5;aggregate=true>[]; <id=3;ts=5;aggregate=true>[]"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=10>1; <id=2;ts=10;aggregate=true>[1; 2]; <id=3;ts=10;aggregate=true>[10; 20]; <id=4;ts=10;aggregate=true>[a; b]"));
        merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=20>2; <id=2;ts=20;aggregate=true>[2; 3]; <id=3;ts=20;aggregate=true>[20; 30]; <id=4;ts=20;aggregate=true>[c; d]"));

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0", "<id=1;ts=20>2;<id=2;ts=20;aggregate=true>[1; 2; 3]; <id=3;ts=20;aggregate=true>[10; 40; 30]; <id=4;ts=20;aggregate=true>[a; c; d]")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }
}

TEST_F(TVersionedRowMergerTest, MergeNestedColumns2)
{
    auto config = New<TRetentionConfig>();
    config->MinDataTtl = TDuration::Minutes(5);
    config->MinDataVersions = 1;

    TTableSchema schema({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
        TColumnSchema("nk1", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_key(n)"),
        TColumnSchema("nk2", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_key(n)"),
        TColumnSchema("nv1", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_value(n, sum)"),
        TColumnSchema("nv2", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)))
            .SetAggregate("nested_value(n)"),
    });

    auto schemaPtr = New<TTableSchema>(schema);
    auto evaluator = ColumnEvaluatorCache_->Find(schemaPtr);

    auto merger = CreateVersionedRowMerger(
        ERowMergerType::New,
        MergedRowBuffer_,
        std::move(schemaPtr),
        TColumnFilter(),
        config,
        SyncLastCommittedTimestamp,
        MaxTimestamp,
        evaluator,
        {},
        /*mergeRowsOnFlush*/ false,
        /*useTtlColumn*/ false,
        /*mergeDeletionsOnFlush*/ false);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=10>1; <id=2;ts=10;aggregate=true>[1; 1; 2; 2]; <id=3;ts=10;aggregate=true>[1; 2; 1; 2]; <id=4;ts=10;aggregate=true>[10; 20; 30; 40]; <id=5;ts=10;aggregate=true>[a; b; c; d]"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=20>2; <id=2;ts=20;aggregate=true>[1; 2; 2; 3]; <id=3;ts=20;aggregate=true>[2; 2; 3; 1];<id=4;ts=20;aggregate=true>[1; 2; 3; 4]; <id=5;ts=20;aggregate=true>[e; f; g; h]"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=20>2;<id=2;ts=20;aggregate=true>[1; 1; 2; 2; 2; 3]; <id=3;ts=20;aggregate=true>[1; 2; 1; 2; 3; 1]; <id=4;ts=20;aggregate=true>[10; 21; 30; 42; 3; 4]; <id=5;ts=20;aggregate=true>[a; e; c; f; g; h]")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, MergeNestedColumns3)
{
    auto config = New<TRetentionConfig>();
    config->MinDataTtl = TDuration::Minutes(5);
    config->MinDataVersions = 1;

    TTableSchema schema({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64).SetAggregate("sum"),
        TColumnSchema("nk", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_key(n)"),
        TColumnSchema("nv1", OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))))
            .SetAggregate("nested_value(n, sum)"),
        TColumnSchema("nv2", OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))))
            .SetAggregate("nested_value(n, sum)")
    });

    auto schemaPtr = New<TTableSchema>(schema);
    auto evaluator = ColumnEvaluatorCache_->Find(schemaPtr);

    auto merger = CreateVersionedRowMerger(
        ERowMergerType::New,
        MergedRowBuffer_,
        std::move(schemaPtr),
        TColumnFilter(),
        config,
        SyncLastCommittedTimestamp,
        MaxTimestamp,
        evaluator,
        {},
        /*mergeRowsOnFlush*/ false,
        /*useTtlColumn*/ false,
        /*mergeDeletionsOnFlush*/ false);

    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=10;aggregate=true>1; <id=2;ts=10;aggregate=true>[1]; <id=3;ts=10;aggregate=true>[10]"));
    merger->AddPartialRow(BuildVersionedRow("<id=0> 0", "<id=1;ts=20;aggregate=true>2; <id=2;ts=20;aggregate=true>[2]; <id=4;ts=20;aggregate=true>[20]"));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=20;aggregate=true>3;<id=2;ts=20;aggregate=true>[1;2]; <id=3;ts=20;aggregate=true>[10;#]; <id=4;ts=20;aggregate=true>[#;20]")},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, DiscardZeroNestedRows)
{
    TTableSchema schema({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
        TColumnSchema("nk", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_key(n)"),
        TColumnSchema("nv1", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_value(n, sum)"),
        TColumnSchema("nv2", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Uint64)))
            .SetAggregate("nested_value(n, sum)"),
        TColumnSchema("nv3", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Double)))
            .SetAggregate("nested_value(n, sum)"),
    });

    auto schemaPtr = New<TTableSchema>(schema);
    auto evaluator = ColumnEvaluatorCache_->Find(schemaPtr);

    auto nestedRowDiscardPolicy = New<TNestedRowDiscardPolicy>();
    nestedRowDiscardPolicy->DiscardRowsWithZeroValues = true;
    nestedRowDiscardPolicy->FloatingPointTolerance = 0.01;

    auto merger = CreateVersionedRowMerger(
        ERowMergerType::New,
        MergedRowBuffer_,
        std::move(schemaPtr),
        TColumnFilter(),
        New<TRetentionConfig>(),
        SyncLastCommittedTimestamp,
        MaxTimestamp,
        evaluator,
        {},
        /*mergeRowsOnFlush*/ false,
        /*useTtlColumn*/ false,
        /*mergeDeletionsOnFlush*/ false,
        nestedRowDiscardPolicy);

    merger->AddPartialRow(BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=10>1; "
        "<id=2;ts=10;aggregate=true>[1; 2; 3]; "
        "<id=3;ts=10;aggregate=true>[0; 10; 0]; "
        "<id=4;ts=10;aggregate=true>[0u; 20u; 0u]; "
        "<id=5;ts=10;aggregate=true>[0.0; 50.0; 0.0001]"));

    auto result = merger->BuildMergedRow();

    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=10>1; "
            "<id=2;ts=10;aggregate=true>[2]; "
            "<id=3;ts=10;aggregate=true>[10]; "
            "<id=4;ts=10;aggregate=true>[20u]; "
            "<id=5;ts=10;aggregate=true>[50.0]")},
        TIdentityComparableVersionedRow{result});
}

TEST_F(TVersionedRowMergerTest, DiscardZeroNestedRowsAfterMerge)
{
    TTableSchema schema({
        TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("v", EValueType::Int64),
        TColumnSchema("nk", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_key(n)"),
        TColumnSchema("nv1", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetAggregate("nested_value(n, sum)"),
    });

    auto schemaPtr = New<TTableSchema>(schema);
    auto evaluator = ColumnEvaluatorCache_->Find(schemaPtr);

    auto nestedRowDiscardPolicy = New<TNestedRowDiscardPolicy>();
    nestedRowDiscardPolicy->DiscardRowsWithZeroValues = true;

    auto merger = CreateVersionedRowMerger(
        ERowMergerType::New,
        MergedRowBuffer_,
        std::move(schemaPtr),
        TColumnFilter(),
        New<TRetentionConfig>(),
        SyncLastCommittedTimestamp,
        MaxTimestamp,
        evaluator,
        {},
        /*mergeRowsOnFlush*/ false,
        /*useTtlColumn*/ false,
        /*mergeDeletionsOnFlush*/ false,
        nestedRowDiscardPolicy);

    // Add two partial rows that when merged will create a zero row
    // First row: key [1, 2], values [5, -3]
    // Second row: key [1, 2], values [-5, 3]
    // After merge: key [1, 2], values [0, 0] - both should be discarded
    merger->AddPartialRow(BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=5>1; "
        "<id=2;ts=5;aggregate=true>[1; 2]; "
        "<id=3;ts=5;aggregate=true>[5; -3]"));

    merger->AddPartialRow(BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=10>2; "
        "<id=2;ts=10;aggregate=true>[1; 2]; "
        "<id=3;ts=10;aggregate=true>[-5; 3]"));

    auto result = merger->BuildMergedRow();

    // Expected: after merging, both nested rows have sum=0 and should be discarded
    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=10>2; "
            "<id=2;ts=10;aggregate=true>[]; "
            "<id=3;ts=10;aggregate=true>[]")},
        TIdentityComparableVersionedRow{result});
}

TEST_F(TVersionedRowMergerTest, DeleteByTtlColumn)
{
    auto config = GetRetentionConfig();
    config->MinDataTtl = TDuration::Zero();
    config->MaxDataTtl = TDuration::Seconds(30);
    config->MinDataVersions = 0;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        TimestampFromUnixTime(13),
        MaxTimestamp,
        TTableSchema{{
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("v1", EValueType::Int64),
            TColumnSchema("$ttl", EValueType::Uint64),
        }},
        TColumnFilter({0, 1, 2}));

    auto row = BuildVersionedRow(
        "<id=0> 0",
        Format(
            "<id=1;ts=%v> 1; <id=1;ts=%v> 2; "
            "<id=1;ts=%v> 3; <id=1;ts=%v> 4; "
            "<id=2;ts=%v> 10000u; <id=2;ts=%v> 1000u; "
            "<id=2;ts=%v> 1000u; <id=2;ts=%v> 1000u",
            TimestampFromUnixTime(3),
            TimestampFromUnixTime(7),
            TimestampFromUnixTime(9),
            TimestampFromUnixTime(10),
            TimestampFromUnixTime(3),
            TimestampFromUnixTime(7),
            TimestampFromUnixTime(9),
            TimestampFromUnixTime(10)),
        {TimestampFromUnixTime(6)});

    merger->AddPartialRow(row);

    EXPECT_FALSE(merger->BuildMergedRow());
}

TEST_F(TVersionedRowMergerTest, MergeIncreasedTtlColumn)
{
    auto config = GetRetentionConfig();
    config->MinDataTtl = TDuration::Zero();
    config->MaxDataTtl = TDuration::Zero();
    config->MinDataVersions = 0;
    config->MaxDataVersions = 2;

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        TimestampFromUnixTime(13),
        MaxTimestamp,
        TTableSchema{{
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("v1", EValueType::Int64),
            TColumnSchema("v2", EValueType::Int64),
            TColumnSchema("$ttl", EValueType::Uint64),
        }},
        TColumnFilter({0, 1, 2, 3}));

    auto row = BuildVersionedRow(
        "<id=0> 0",
        Format(
            "<id=1;ts=%v> 1; <id=2;ts=%v> 4; "
            "<id=3;ts=%v> 1000u; <id=3;ts=%v> 5000u",
            TimestampFromUnixTime(9),
            TimestampFromUnixTime(10),
            TimestampFromUnixTime(9),
            TimestampFromUnixTime(10)),
        {});

    merger->AddPartialRow(row);

    EXPECT_EQ(
        TIdentityComparableVersionedRow{row},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_F(TVersionedRowMergerTest, DeleteIncreasedTtlColumn)
{
    auto config = GetRetentionConfig();
    config->MinDataTtl = TDuration::Zero();
    config->MaxDataTtl = TDuration::Seconds(30);
    config->MinDataVersions = 0;
    config->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(
        ERowMergerType::Legacy,
        config,
        TimestampFromUnixTime(18),
        MaxTimestamp,
        TTableSchema{{
            TColumnSchema("k", EValueType::Int64, ESortOrder::Ascending),
            TColumnSchema("v1", EValueType::Int64),
            TColumnSchema("$ttl", EValueType::Uint64),
        }},
        TColumnFilter({0, 1, 2}));

    auto row = BuildVersionedRow(
        "<id=0> 0",
        Format(
            "<id=1;ts=%v> 1; <id=1;ts=%v> 4; "
            "<id=2;ts=%v> 1000u; <id=2;ts=%v> 5000u",
            TimestampFromUnixTime(9),
            TimestampFromUnixTime(10),
            TimestampFromUnixTime(9),
            TimestampFromUnixTime(10)),
        {});

    merger->AddPartialRow(row);

    EXPECT_FALSE(merger->BuildMergedRow());
}

TEST_P(TVersionedRowMergerTest, WatermarkBasic)
{
    auto baseWatermarkDataConfig = TWatermarkRuntimeDataConfig();
    baseWatermarkDataConfig.ColumnName = "watermark";

    std::vector<TWatermarkRuntimeDataConfig> watermarkDataConfigs;
    std::vector<TVersionedRow> inputRows;
    std::vector<TVersionedRow> expectedRows;
    {
        auto watermarkDataConfig = baseWatermarkDataConfig;
        watermarkDataConfig.Watermark = 11;
        watermarkDataConfig.ComparisonOperator = EWatermarkComparisonOperator::Less;
        watermarkDataConfigs.push_back(watermarkDataConfig);

        auto row = BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=10> 5u; <id=1;ts=15> 10u; <id=1;ts=20> 11u;"
            "<id=2;ts=15> 42; <id=2;ts=13> 52");
        inputRows.push_back(row);

        auto expectedRow = BuildVersionedRow("<id=0> 0", "<id=1;ts=20> 11u");
        expectedRows.push_back(expectedRow);
    }

    {
        auto watermarkDataConfig = baseWatermarkDataConfig;
        watermarkDataConfig.Watermark = 10;
        watermarkDataConfig.ComparisonOperator = EWatermarkComparisonOperator::LessEqual;
        watermarkDataConfigs.push_back(watermarkDataConfig);

        auto row = BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=10> 5u; <id=1;ts=15> 10u; <id=1;ts=20> 11u;"
            "<id=2;ts=15> 42; <id=2;ts=13> 52");
        inputRows.push_back(row);

        auto expectedRow = BuildVersionedRow("<id=0> 0", "<id=1;ts=20> 11u");
        expectedRows.push_back(expectedRow);
    }

    {
        auto watermarkDataConfig = baseWatermarkDataConfig;
        watermarkDataConfig.Watermark = 10;
        watermarkDataConfig.ComparisonOperator = EWatermarkComparisonOperator::Greater;
        watermarkDataConfigs.push_back(watermarkDataConfig);

        auto row = BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=10> 5u; <id=1;ts=20> 10u; <id=1;ts=15> 11u;"
            "<id=2;ts=15> 42; <id=2;ts=13> 52");
        inputRows.push_back(row);

        auto expectedRow = BuildVersionedRow("<id=0> 0", "<id=1;ts=20> 10u");
        expectedRows.push_back(expectedRow);
    }

    {
        auto watermarkDataConfig = baseWatermarkDataConfig;
        watermarkDataConfig.Watermark = 10;
        watermarkDataConfig.ComparisonOperator = EWatermarkComparisonOperator::GreaterEqual;
        watermarkDataConfigs.push_back(watermarkDataConfig);

        auto row = BuildVersionedRow(
            "<id=0> 0",
            "<id=1;ts=30> 5u; <id=1;ts=20> 10u; <id=1;ts=15> 11u;"
            "<id=2;ts=15> 42; <id=2;ts=13> 52");
        inputRows.push_back(row);

        auto expectedRow = BuildVersionedRow("<id=0> 0", "<id=1;ts=30> 5u");
        expectedRows.push_back(expectedRow);
    }

    auto retentionConfig = GetRetentionConfig();
    retentionConfig->MinDataVersions = 0;
    retentionConfig->MaxDataVersions = 1;

    for (int index = 0; index < std::ssize(watermarkDataConfigs); ++index) {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            retentionConfig,
            /*currentTimestamp*/ TimestampFromUnixTime(1000),
            /*majorTimestamp*/ TimestampFromUnixTime(900),
            GetTypicalWatermarkSchema(),
            TColumnFilter(),
            false,
            false,
            CreateWatermarkRuntimeData(watermarkDataConfigs[index]));
        merger->AddPartialRow(inputRows[index]);

        EXPECT_EQ(
            TIdentityComparableVersionedRow{expectedRows[index]},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }
}

TEST_P(TVersionedRowMergerTest, InvalidWatermarkDataFormat)
{
    auto invalidRuntimeData = TYsonString(Format("{ %v = {column_name=l; watermark=\"11\"} }", CustomRuntimeDataWatermarkKey));
    auto merger = GetTypicalMerger(
        GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
        nullptr,
        /*currentTimestamp*/ 1000_ts,
        /*majorTimestamp*/ 900_ts,
        GetTypicalWatermarkSchema(),
        TColumnFilter(),
        false,
        false,
        std::move(invalidRuntimeData));

    auto row = BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=10> 5u; <id=1;ts=15> 10u; <id=1;ts=20> 12u;"
        "<id=2;ts=15> 42; <id=2;ts=13> 52");
    merger->AddPartialRow(row);

    // Invalid runtime data is ignored.
    EXPECT_EQ(
        TIdentityComparableVersionedRow{row},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, WatermarkFullClear)
{
    auto watermarkDataConfig = TWatermarkRuntimeDataConfig();
    watermarkDataConfig.ColumnName = "watermark";
    watermarkDataConfig.Watermark = 13;
    auto retentionConfig = GetRetentionConfig();
    retentionConfig->MinDataTtl = TDuration::Zero();
    retentionConfig->MaxDataTtl = TDuration::Max();
    retentionConfig->MinDataVersions = 0;
    retentionConfig->MaxDataVersions = 1;
    auto merger = GetTypicalMerger(
        GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
        retentionConfig,
        /*currentTimestamp*/ 1000_ts,
        /*majorTimestamp*/ 900_ts,
        GetTypicalWatermarkSchema(),
        TColumnFilter(),
        false,
        false,
        CreateWatermarkRuntimeData(watermarkDataConfig));

    auto row = BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=10> 5u; <id=1;ts=15> 10u; <id=1;ts=20> 12u;"
        "<id=2;ts=15> 42; <id=2;ts=13> 52");
    merger->AddPartialRow(row);

    EXPECT_FALSE(merger->BuildMergedRow());
}

TEST_P(TVersionedRowMergerTest, WatermarkAndMinDataVersions)
{
    auto retentionConfig = GetRetentionConfig();
    retentionConfig->MinDataTtl = TDuration::Zero();
    retentionConfig->MaxDataTtl = TDuration::Max();
    retentionConfig->MinDataVersions = 10;
    retentionConfig->MaxDataVersions = 1;

    // Row affected by the watermark: versions marked by it (`n = 0`) lose
    // MinDataVersions protection and are removed, only versions above the watermark survive.
    {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            retentionConfig,
            /*currentTimestamp*/ 1000_ts,
            /*majorTimestamp*/ 900_ts,
            GetAggregateSumSchema(),
            TColumnFilter(),
            false,
            false,
            CreateBackgroundDeletePredicateRuntimeData("n = 0"));

        merger->AddPartialRow(BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=100;aggregate=true> 30; "
            "<id=3;ts=200;aggregate=true> -20; "
            "<id=3;ts=300;aggregate=true> -10; "));

        EXPECT_FALSE(merger->BuildMergedRow());
    }

    // Row unaffected by the watermark: all its versions survive MinDataVersions protection.
    {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            retentionConfig,
            /*currentTimestamp*/ 1000_ts,
            /*majorTimestamp*/ 900_ts,
            GetAggregateSumSchema(),
            TColumnFilter(),
            false,
            false,
            CreateBackgroundDeletePredicateRuntimeData("n = 0"));

        auto row = BuildVersionedRow(
            "<id=0> 0",
            "<id=3;ts=100;aggregate=true> 30; "
            "<id=3;ts=200;aggregate=true> 20");
        merger->AddPartialRow(row);

        // New versioned row merger compacts aggregate versions below the major
        // timestamp into a single state; the data itself must be preserved.
        auto expectedRow = GetParam() == ERowMergerType::Legacy
            ? row
            : BuildVersionedRow(
                "<id=0> 0",
                "<id=3;ts=200;aggregate=true> 50");

        EXPECT_EQ(
            TIdentityComparableVersionedRow{expectedRow},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }
}

TEST_P(TVersionedRowMergerTest, WatermarkBlocksMaxDataTtlRemoval)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MinDataTtl = TDuration::Zero();
    config->MaxDataTtl = TDuration::Seconds(5);

    auto watermarkDataConfig = TWatermarkRuntimeDataConfig();
    watermarkDataConfig.ColumnName = "watermark";
    watermarkDataConfig.Watermark = 12;
    auto merger = GetTypicalMerger(
        GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
        config,
        /*currentTimestamp*/ TimestampFromUnixTime(10),
        /*majorTimestamp*/ TimestampFromUnixTime(9),
        GetTypicalWatermarkSchema(),
        TColumnFilter(),
        false,
        false,
        CreateWatermarkRuntimeData(watermarkDataConfig));

    // Without watermarks all rows should be deleted according to MaxDataTtl.
    auto row = BuildVersionedRow(
        "<id=0> 0",
        Format(
            "<id=1;ts=%v> 5u; <id=1;ts=%v> 10u; <id=1;ts=%v> 12u;"
            "<id=2;ts=%v> 42; <id=2;ts=%v> 52",
            TimestampFromUnixTime(1),
            TimestampFromUnixTime(3),
            TimestampFromUnixTime(4),
            TimestampFromUnixTime(2),
            TimestampFromUnixTime(4)));
    merger->AddPartialRow(row);

    auto expectedRow = BuildVersionedRow(
        "<id=0> 0",
        Format(
            "<id=1;ts=%v> 12u; <id=2;ts=%v> 52",
            TimestampFromUnixTime(4),
            TimestampFromUnixTime(4)));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{expectedRow},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, WatermarkRemovalRespectsMinDataTtl)
{
    auto config = GetRetentionConfig();
    config->MinDataVersions = 0;
    config->MinDataTtl = TDuration::Seconds(5);
    config->MaxDataTtl = TDuration::Seconds(10);

    auto watermarkDataConfig = TWatermarkRuntimeDataConfig();
    watermarkDataConfig.ColumnName = "watermark";
    watermarkDataConfig.Watermark = 100;
    auto merger = GetTypicalMerger(
        GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
        config,
        /*currentTimestamp*/ TimestampFromUnixTime(8),
        /*majorTimestamp*/ TimestampFromUnixTime(7),
        GetTypicalWatermarkSchema(),
        TColumnFilter(),
        false,
        false,
        CreateWatermarkRuntimeData(watermarkDataConfig));

    // According to watermark all rows should be deleted, but MinDataTtl prevents it.
    // NB(sabdenovch): New versioned row merger effectively blocks deletions by
    // MinDataTtl + MaxDataTtl, test parameters are adjusted for that.
    auto row = BuildVersionedRow(
        "<id=0> 0",
        Format(
            "<id=1;ts=%v> #; <id=1;ts=%v> 10; <id=1;ts=%v> 12;"
            "<id=2;ts=%v> 42; <id=2;ts=%v> 52",
            TimestampFromUnixTime(1),
            TimestampFromUnixTime(2),
            TimestampFromUnixTime(4),
            TimestampFromUnixTime(3),
            TimestampFromUnixTime(4)));
    merger->AddPartialRow(row);

    auto expectedRow = BuildVersionedRow(
        "<id=0> 0",
        Format(
            "<id=1;ts=%v> 12; <id=2;ts=%v> 42; <id=2;ts=%v> 52",
            TimestampFromUnixTime(4),
            TimestampFromUnixTime(3),
            TimestampFromUnixTime(4)));

    EXPECT_EQ(
        TIdentityComparableVersionedRow{expectedRow},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

TEST_P(TVersionedRowMergerTest, WatermarkKeyColumn)
{
    auto watermarkDataConfig = TWatermarkRuntimeDataConfig();
    watermarkDataConfig.ColumnName = "watermark";
    watermarkDataConfig.Watermark = 11;
    auto merger = GetTypicalMerger(
        GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
        nullptr,
        /*currentTimestamp*/ 1000_ts,
        /*majorTimestamp*/ 900_ts,
        GetKeyWatermarkSchema(),
        TColumnFilter(),
        false,
        false,
        CreateWatermarkRuntimeData(watermarkDataConfig));

    auto row1 = BuildVersionedRow(
        "<id=0> 0u",
        "<id=1;ts=10> 5; <id=1;ts=15> 10; <id=1;ts=20> 12;"
        "<id=1;ts=30> 5; <id=2;ts=150000> 10;");
    auto row2 = BuildVersionedRow(
        "<id=0> 11u",
        "<id=1;ts=10> 5; <id=2;ts=150000> 10;");
    auto row3 = BuildVersionedRow(
        "<id=0> 12u",
        "<id=1;ts=10> 5; <id=2;ts=150000> 10;");

    {
        merger->AddPartialRow(row1);

        EXPECT_FALSE(merger->BuildMergedRow());
    }

    {
        merger->AddPartialRow(row2);

        EXPECT_EQ(
            TIdentityComparableVersionedRow{row2},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    {
        merger->AddPartialRow(row3);

        EXPECT_EQ(
            TIdentityComparableVersionedRow{row3},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }
}

TEST_P(TVersionedRowMergerTest, WatermarkEvaluatedOnKeyColumns)
{
    auto versionedRow = BuildVersionedRow(
        "<id=0> 70",
        "<id=1;ts=300> 3; <id=1;ts=200> 2; <id=1;ts=100> 1;"
        "<id=2;ts=250> 42; <id=2;ts=150> 52; <id=2;ts=50> 62");

    // Time has not come yet.
    {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            /*retentionConfig*/ nullptr,
            /*currentTimestamp*/ TimestampFromUnixTime(60),
            /*majorTimestamp*/ TimestampFromUnixTime(55),
            GetTypicalSchema(),
            TColumnFilter(),
            /*mergeRowsOnFlush*/ false,
            /*mergeDeletionsOnFlush*/ false,
            CreateBackgroundDeletePredicateRuntimeData("k < {__timestamp}"));
        merger->AddPartialRow(versionedRow);

        EXPECT_EQ(
            TIdentityComparableVersionedRow{versionedRow},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    // Time has come.
    {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            /*retentionConfig*/ nullptr,
            /*currentTimestamp*/ TimestampFromUnixTime(80),
            /*majorTimestamp*/ TimestampFromUnixTime(75),
            GetTypicalSchema(),
            TColumnFilter(),
            /*mergeRowsOnFlush*/ false,
            /*mergeDeletionsOnFlush*/ false,
            CreateBackgroundDeletePredicateRuntimeData("k < {__timestamp}"));
        merger->AddPartialRow(versionedRow);

        EXPECT_FALSE(static_cast<bool>(merger->BuildMergedRow()));
    }
}

TEST_P(TVersionedRowMergerTest, WatermarkEvaluatedOnValueColumn)
{
    auto initialVersionedRow = BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=200> 20; <id=1;ts=100> 10;"
        "<id=2;ts=150> 52; <id=2;ts=50> 62");

    auto retentionConfig = GetRetentionConfig();
    retentionConfig->MinDataTtl = TDuration::Zero();
    retentionConfig->MaxDataTtl = TDuration::Max();
    retentionConfig->MinDataVersions = 0;
    retentionConfig->MaxDataVersions = 1;

    // Trimmed.
    {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            retentionConfig,
            /*currentTimestamp*/ TimestampFromUnixTime(15),
            /*majorTimestamp*/ TimestampFromUnixTime(14),
            GetTypicalSchema(),
            TColumnFilter(),
            /*mergeRowsOnFlush*/ false,
            /*mergeDeletionsOnFlush*/ false,
            CreateBackgroundDeletePredicateRuntimeData("k + l < {__timestamp}"));
        merger->AddPartialRow(initialVersionedRow);

        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow(
                "<id=0> 0",
                "<id=1;ts=200> 20;"
                "<id=2;ts=150> 52;")},
            TIdentityComparableVersionedRow{merger->BuildMergedRow()});
    }

    // Fully deleted.
    {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            retentionConfig,
            /*currentTimestamp*/ TimestampFromUnixTime(400),
            /*majorTimestamp*/ TimestampFromUnixTime(399),
            GetTypicalSchema(),
            TColumnFilter(),
            /*mergeRowsOnFlush*/ false,
            /*mergeDeletionsOnFlush*/ false,
            CreateBackgroundDeletePredicateRuntimeData("k + l < {__timestamp}"));
        merger->AddPartialRow(initialVersionedRow);

        EXPECT_FALSE(static_cast<bool>(merger->BuildMergedRow()));
    }
}

TEST_P(TVersionedRowMergerTest, WatermarkEvaluatedOnAggrColumn)
{
    auto uncaringRetentionConfig = GetRetentionConfig();
    uncaringRetentionConfig->MinDataTtl = TDuration::Zero();
    uncaringRetentionConfig->MinDataVersions = 0;
    auto merger = GetTypicalMerger(
        GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
        uncaringRetentionConfig,
        /*currentTimestamp*/ TimestampFromUnixTime(400),
        /*majorTimestamp*/ 3000_ts,
        GetAggregateSumSchema(),
        TColumnFilter(),
        /*mergeRowsOnFlush*/ false,
        /*mergeDeletionsOnFlush*/ false,
        CreateBackgroundDeletePredicateRuntimeData("n = 0"));

    merger->AddPartialRow(BuildVersionedRow(
        "<id=0> 0",
        "<id=3;ts=100;aggregate=true> 30;"));
    merger->AddPartialRow(BuildVersionedRow(
        "<id=0> 0",
        "<id=3;ts=200;aggregate=true> -20;"));
    merger->AddPartialRow(BuildVersionedRow(
        "<id=0> 0",
        "<id=3;ts=300;aggregate=true> -10;"));

    EXPECT_FALSE(static_cast<bool>(merger->BuildMergedRow()));
}

TEST_P(TVersionedRowMergerTest, WatermarkAggregateCounter)
{
    auto retentionConfig = GetRetentionConfig();
    retentionConfig->MinDataVersions = 1;
    retentionConfig->MaxDataVersions = 1;
    retentionConfig->MinDataTtl = TDuration::Minutes(30);
    retentionConfig->MaxDataTtl = TDuration::Minutes(30);

    auto currentTimestamp = TimestampFromUnixTime(10000);
    auto majorTimestamp = TimestampFromUnixTime(8202);

    auto buildRow = [&] (const std::vector<std::pair<ui64, i64>>& deltas) {
        TStringBuilder builder;
        for (auto [unixTime, delta] : deltas) {
            builder.AppendFormat(
                "<id=3;ts=%v;aggregate=true> %v; ",
                TimestampFromUnixTime(unixTime),
                delta);
        }
        return BuildVersionedRow("<id=0> 0", builder.Flush());
    };

    auto merge = [&] (TVersionedRow row) {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            retentionConfig,
            currentTimestamp,
            majorTimestamp,
            GetAggregateSumSchema(),
            TColumnFilter(),
            /*mergeRowsOnFlush*/ false,
            /*mergeDeletionsOnFlush*/ false,
            CreateBackgroundDeletePredicateRuntimeData("n = 0"));
        merger->AddPartialRow(row);
        return merger->BuildMergedRow();
    };

    // Counter dropped to zero below major timestamp and was incremented again above it. Prefix is dropped.
    EXPECT_EQ(
        TIdentityComparableVersionedRow{buildRow({{9000, 3}})},
        TIdentityComparableVersionedRow{merge(buildRow({{1000, 5}, {2000, -5}, {9000, 3}}))});

    retentionConfig->MinDataVersions = 0;
    // Counter dropped to zero below major timestamp but the decrement is still protected by MinDataTtl.
    EXPECT_EQ(
        TIdentityComparableVersionedRow{buildRow({{1000, 5}, {8200, -5}})},
        TIdentityComparableVersionedRow{merge(buildRow({{1000, 5}, {8200, -5}}))});
    retentionConfig->MinDataVersions = 1;

    // Counter never dropped to zero. Old deltas are aggregated.
    EXPECT_EQ(
        TIdentityComparableVersionedRow{buildRow({{3000, 6}, {9000, 4}})},
        TIdentityComparableVersionedRow{merge(buildRow({{1000, 1}, {2000, 2}, {3000, 3}, {9000, 4}}))});

    // Counter dropped to zero and was incremented again below major timestamp.
    // Old deltas above the watermark must be aggregated.
    EXPECT_EQ(
        TIdentityComparableVersionedRow{buildRow({{4000, 3}, {9000, 3}})},
        TIdentityComparableVersionedRow{merge(buildRow({{1000, 5}, {2000, -5}, {3000, 1}, {4000, 2}, {9000, 3}}))});
    EXPECT_EQ(
        TIdentityComparableVersionedRow{buildRow({{4000, 3}})},
        TIdentityComparableVersionedRow{merge(buildRow({{1000, 5}, {2000, -5}, {3000, 1}, {4000, 2}}))});
}

TEST_P(TVersionedRowMergerTest, WatermarkRegularColumnVersions)
{
    auto retentionConfig = GetRetentionConfig();
    retentionConfig->MinDataVersions = 1;
    retentionConfig->MaxDataVersions = 1;
    retentionConfig->MinDataTtl = TDuration::Minutes(30);
    retentionConfig->MaxDataTtl = TDuration::Minutes(30);

    auto buildRow = [&] (const std::vector<std::tuple<int, ui64, i64>>& values) {
        TStringBuilder builder;
        for (auto [id, unixTime, value] : values) {
            builder.AppendFormat("<id=%v;ts=%v> %v; ", id, TimestampFromUnixTime(unixTime), value);
        }
        return BuildVersionedRow("<id=0> 0", builder.Flush());
    };

    auto merge = [&] (TVersionedRow row) {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            retentionConfig,
            /*currentTimestamp*/ TimestampFromUnixTime(10000),
            /*majorTimestamp*/ TimestampFromUnixTime(8202),
            GetTypicalSchema(),
            TColumnFilter(),
            /*mergeRowsOnFlush*/ false,
            /*mergeDeletionsOnFlush*/ false,
            CreateBackgroundDeletePredicateRuntimeData("l = 0"));
        merger->AddPartialRow(row);
        return merger->BuildMergedRow();
    };

    // Row is not affected by the watermark: old versions are dropped.
    EXPECT_EQ(
        TIdentityComparableVersionedRow{buildRow({{1, 9000, 4}, {1, 3000, 3}})},
        TIdentityComparableVersionedRow{merge(buildRow({{1, 9000, 4}, {1, 3000, 3}, {1, 2000, 2}, {1, 1000, 1}}))});

    // Row is affected by the watermark: old versions above watermark are dropped.
    EXPECT_EQ(
        TIdentityComparableVersionedRow{buildRow({{1, 4000, 4}})},
        TIdentityComparableVersionedRow{merge(buildRow({{1, 4000, 4}, {1, 3000, 3}, {1, 2000, 0}, {1, 1000, 1}, {2, 1500, 7}}))});

    // The last version never expires.
    retentionConfig->MinDataVersions = 0;
    EXPECT_EQ(
        TIdentityComparableVersionedRow{buildRow({{1, 2000, 2}})},
        TIdentityComparableVersionedRow{merge(buildRow({{1, 2000, 2}, {1, 1000, 1}}))});
}

TEST_P(TVersionedRowMergerTest, WatermarkDeletedRow)
{
    auto retentionConfig = GetRetentionConfig();
    retentionConfig->MinDataVersions = 1;
    retentionConfig->MaxDataVersions = 1;
    retentionConfig->MinDataTtl = TDuration::Minutes(30);
    retentionConfig->MaxDataTtl = TDuration::Minutes(30);

    auto merge = [&] (TVersionedRow row) {
        auto merger = GetTypicalMerger(
            GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
            retentionConfig,
            /*currentTimestamp*/ TimestampFromUnixTime(10000),
            /*majorTimestamp*/ TimestampFromUnixTime(9000),
            GetAggregateSumSchema(),
            TColumnFilter(),
            /*mergeRowsOnFlush*/ false,
            /*mergeDeletionsOnFlush*/ false,
            CreateBackgroundDeletePredicateRuntimeData("n = 0"));
        merger->AddPartialRow(row);
        return merger->BuildMergedRow();
    };

    auto values = Format(
        "<id=1;ts=%v> 1; <id=3;ts=%v;aggregate=true> 5",
        TimestampFromUnixTime(1000),
        TimestampFromUnixTime(1000));

    // Lost MinDataTtl protection.
    EXPECT_FALSE(merge(BuildVersionedRow("<id=0> 0", values, {TimestampFromUnixTime(2000)})));

    // Write before watermark does not survive even if covered by protected delete tombstone.
    auto deleteTimestamp = TimestampFromUnixTime(8500);
    {
        auto underwaterValue = Format("<id=1;ts=%v> 1", TimestampFromUnixTime(1000));
        auto mergedRow = merge(BuildVersionedRow(
            "<id=0> 0",
            Format("%v; <id=3;ts=%v;aggregate=true> 0", underwaterValue, TimestampFromUnixTime(2000)),
            {deleteTimestamp}));
        // No difference visible for the readers.
        if (GetParam() == ERowMergerType::Legacy) {
            EXPECT_FALSE(mergedRow);
        } else {
            EXPECT_EQ(
                TIdentityComparableVersionedRow{BuildVersionedRow("<id=0> 0", "", {deleteTimestamp})},
                TIdentityComparableVersionedRow{mergedRow});
        }
    }

    {
        auto row = BuildVersionedRow("<id=0> 0", values, {deleteTimestamp});
        EXPECT_EQ(
            TIdentityComparableVersionedRow{row},
            TIdentityComparableVersionedRow{merge(row)});
    }

    // Write afer watermark does survive if covered by protected delete tombstone.
    {
        auto abovewaterValue = Format("<id=1;ts=%v> 1", TimestampFromUnixTime(3000));
        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow("<id=0> 0", abovewaterValue, {deleteTimestamp})},
            TIdentityComparableVersionedRow{merge(BuildVersionedRow(
                "<id=0> 0",
                Format("%v; <id=3;ts=%v;aggregate=true> 0", abovewaterValue, TimestampFromUnixTime(2000)),
                {deleteTimestamp}))});
    }

    // Deleted long ago and written again: only the versions following the tombstone survive.
    {
        auto newValues = Format(
            "<id=1;ts=%v> 2; <id=3;ts=%v;aggregate=true> 7",
            TimestampFromUnixTime(3000),
            TimestampFromUnixTime(3000));
        EXPECT_EQ(
            TIdentityComparableVersionedRow{BuildVersionedRow("<id=0> 0", newValues)},
            TIdentityComparableVersionedRow{merge(BuildVersionedRow(
                "<id=0> 0",
                values + "; " + newValues,
                {TimestampFromUnixTime(2000)}))});
    }
}

TEST_P(TVersionedRowMergerTest, WatermarkDeleteTimestampAboveMajor)
{
    auto watermarkDataConfig = TWatermarkRuntimeDataConfig();
    watermarkDataConfig.ColumnName = "watermark";
    watermarkDataConfig.Watermark = 10;
    watermarkDataConfig.ComparisonOperator = EWatermarkComparisonOperator::Less;

    auto retentionConfig = GetRetentionConfig();
    retentionConfig->MinDataTtl = TDuration::Zero();
    retentionConfig->MaxDataTtl = TDuration::Max();
    retentionConfig->MinDataVersions = 0;
    retentionConfig->MaxDataVersions = 1;

    auto merger = GetTypicalMerger(
        GetParam() == ERowMergerType::Legacy ? ERowMergerType::Watermark : ERowMergerType::New,
        retentionConfig,
        1000_ts,
        100_ts,
        GetTypicalWatermarkSchema(),
        TColumnFilter(),
        false,
        false,
        CreateWatermarkRuntimeData(watermarkDataConfig));

    auto row = BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=60> 5u; <id=1;ts=150> 20u; <id=1;ts=250> 30u;"
        "<id=2;ts=70> 1; <id=2;ts=300> 2",
        {50_ts, 200_ts});
    merger->AddPartialRow(row);

    // Versions shadowed by the tombstone above major timestamp are not protected by the watermark.
    auto expectedRow = BuildVersionedRow(
        "<id=0> 0",
        "<id=1;ts=250> 30u; <id=2;ts=300> 2",
        {200_ts});

    EXPECT_EQ(
        TIdentityComparableVersionedRow{expectedRow},
        TIdentityComparableVersionedRow{merger->BuildMergedRow()});
}

INSTANTIATE_TEST_SUITE_P(
    Test,
    TVersionedRowMergerTest,
    ::testing::Values(
       ERowMergerType::Legacy,
       ERowMergerType::New),
    [] (const auto& info) {
        return ToString(info.param);
    });

////////////////////////////////////////////////////////////////////////////////

class TMockVersionedReader
    : public IVersionedReader
{
public:
    explicit TMockVersionedReader(std::vector<TVersionedRow> rows)
        : Rows_(std::move(rows))
    { }

    TFuture<void> Open() override
    {
        return OKFuture;
    }

    IVersionedRowBatchPtr Read(const TRowBatchReadOptions& options) override
    {
        std::vector<TVersionedRow> rows;
        rows.reserve(options.MaxRowsPerRead);

        if (Position_ == std::ssize(Rows_)) {
            return nullptr;
        }

        while (Position_ < std::ssize(Rows_) && rows.size() < rows.capacity()) {
            rows.push_back(Rows_[Position_]);
            ++Position_;
        }

        return CreateBatchFromVersionedRows(MakeSharedRange(rows, MakeStrong(this)));
    }

    TFuture<void> GetReadyEvent() const override
    {
        return OKFuture;
    }

    TDataStatistics GetDataStatistics() const override
    {
        return TDataStatistics();
    }

    TCodecStatistics GetDecompressionStatistics() const override
    {
        return TCodecStatistics();
    }

    bool IsFetchingCompleted() const override
    {
        return true;
    }

    std::vector<TChunkId> GetFailedChunkIds() const override
    {
        return std::vector<TChunkId>();
    }

private:
    std::vector<TVersionedRow> Rows_;
    int Position_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TSchemafulMergingReaderTest
    : public TSchemafulRowMergerTest
{
public:
    void ReadAll(ISchemafulUnversionedReaderPtr reader, std::vector<TUnversionedRow>* result)
    {
        while (auto batch = reader->Read()) {
            if (batch->IsEmpty()) {
                WaitFor(reader->GetReadyEvent())
                    .ThrowOnError();
                continue;
            }

            for (auto row : batch->MaterializeRows()) {
                result->push_back(Buffer_->CaptureRow(row));
            }
        }
    }
};

TEST_F(TSchemafulMergingReaderTest, Merge1)
{
    auto readers = std::vector<IVersionedReaderPtr>{
        New<TMockVersionedReader>(std::vector<TVersionedRow>{BuildVersionedRow("<id=0> 0", "<id=1;ts=200> 1")}),
        New<TMockVersionedReader>(std::vector<TVersionedRow>{BuildVersionedRow("<id=0> 0", "<id=1;ts=900> 2")}),
        New<TMockVersionedReader>(std::vector<TVersionedRow>{BuildVersionedRow("<id=0> 0", "<id=1;ts=600> 7")})
    };

    auto boundaries = std::vector<TUnversionedOwningRow>{
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0")),
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0")),
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0"))
    };

    auto merger = GetTypicalMerger();

    auto reader = CreateSchemafulOverlappingRangeReader(
        boundaries,
        std::move(merger),
        [readers] (int index) {
            return readers[index];
        },
        CompareValueRanges,
        1);

    std::vector<TUnversionedRow> result;
    ReadAll(reader, &result);

    EXPECT_EQ(1u, result.size());
    EXPECT_EQ(BuildUnversionedRow("<id=0> 0; <id=1> 2; <id=2> #; <id=3> #"), result[0]);
}

TEST_F(TSchemafulMergingReaderTest, Merge2)
{
    auto readers = std::vector<IVersionedReaderPtr>{
        New<TMockVersionedReader>(std::vector<TVersionedRow>{
            BuildVersionedRow("<id=0> 0", "<id=1;ts=200> 0"),
            BuildVersionedRow("<id=0> 1", "<id=1;ts=200> 1")}),
        New<TMockVersionedReader>(std::vector<TVersionedRow>{
            BuildVersionedRow("<id=0> 2", "<id=1;ts=100> 2"),
            BuildVersionedRow("<id=0> 3", "<id=1;ts=300> 3")}),
        New<TMockVersionedReader>(std::vector<TVersionedRow>{
            BuildVersionedRow("<id=0> 1", "<id=1;ts=300> 4"),
            BuildVersionedRow("<id=0> 2", "<id=1;ts=600> 5")})
    };

    auto boundaries = std::vector<TUnversionedOwningRow>{
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0")),
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 2")),
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 1"))
    };

    auto merger = GetTypicalMerger();

    auto reader = CreateSchemafulOverlappingRangeReader(
        boundaries,
        std::move(merger),
        [readers] (int index) {
            return readers[index];
        },
        CompareValueRanges,
        1);

    std::vector<TUnversionedRow> result;
    ReadAll(reader, &result);

    EXPECT_EQ(4u, result.size());
    EXPECT_EQ(BuildUnversionedRow("<id=0> 0; <id=1> 0; <id=2> #; <id=3> #"), result[0]);
    EXPECT_EQ(BuildUnversionedRow("<id=0> 1; <id=1> 4; <id=2> #; <id=3> #"), result[1]);
    EXPECT_EQ(BuildUnversionedRow("<id=0> 2; <id=1> 5; <id=2> #; <id=3> #"), result[2]);
    EXPECT_EQ(BuildUnversionedRow("<id=0> 3; <id=1> 3; <id=2> #; <id=3> #"), result[3]);
}

////////////////////////////////////////////////////////////////////////////////

class TVersionedMergingReaderTest
    : public TVersionedRowMergerTest
{
public:
    void ReadAll(IVersionedReaderPtr reader, std::vector<TVersionedRow>* result)
    {
        TRowBatchReadOptions options{
            .MaxRowsPerRead = 1024
        };

        WaitFor(reader->Open())
            .ThrowOnError();

        while (auto batch = reader->Read(options)) {
            for (const auto& row : batch->MaterializeRows()) {
                Result_.push_back(TVersionedOwningRow(row));
                result->push_back(Result_.back());
            }

            WaitFor(reader->GetReadyEvent())
                .ThrowOnError();
        }
    }

private:
    std::vector<TVersionedOwningRow> Result_;
};

TEST_F(TVersionedMergingReaderTest, Merge1Legacy)
{
    auto readers = std::vector<IVersionedReaderPtr>{
        New<TMockVersionedReader>(std::vector<TVersionedRow>{BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000> 1")}),
        New<TMockVersionedReader>(std::vector<TVersionedRow>{BuildVersionedRow("<id=0> 0", "<id=1;ts=900000000000> 2")}),
        New<TMockVersionedReader>(std::vector<TVersionedRow>{BuildVersionedRow("<id=0> 0", "<id=1;ts=600000000000> 3")})
    };

    auto boundaries = std::vector<TUnversionedOwningRow>{
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0")),
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0")),
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0"))
    };

    auto config = New<TRetentionConfig>();
    config->MinDataVersions = 2;
    config->MinDataTtl = TimestampToDuration(600000000000_ts);
    config->MaxDataTtl = TimestampToDuration(600000000000_ts);

    auto merger = GetTypicalMerger(ERowMergerType::Legacy, config, 10000000000000_ts, NullTimestamp);

    auto reader = CreateVersionedOverlappingRangeReader(
        boundaries,
        std::move(merger),
        [readers] (int index) {
            return readers[index];
        },
        CompareValueRanges,
        1);

    std::vector<TVersionedRow> result;
    ReadAll(reader, &result);

    EXPECT_EQ(1u, result.size());
    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=600000000000> 3; <id=1;ts=900000000000> 2")},
        TIdentityComparableVersionedRow{result[0]});
}

TEST_F(TVersionedMergingReaderTest, Merge1New)
{
    auto readers = std::vector<IVersionedReaderPtr>{
        New<TMockVersionedReader>(std::vector<TVersionedRow>{BuildVersionedRow("<id=0> 0", "<id=1;ts=200000000000> 1")}),
        New<TMockVersionedReader>(std::vector<TVersionedRow>{BuildVersionedRow("<id=0> 0", "<id=1;ts=900000000000> 2")}),
        New<TMockVersionedReader>(std::vector<TVersionedRow>{BuildVersionedRow("<id=0> 0", "<id=1;ts=600000000000> 3")})
    };

    auto boundaries = std::vector<TUnversionedOwningRow>{
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0")),
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0")),
        TUnversionedOwningRow(BuildUnversionedRow("<id=0> 0"))
    };

    auto config = New<TRetentionConfig>();
    config->MinDataVersions = 2;
    config->MinDataTtl = TimestampToDuration(600000000000_ts);
    config->MaxDataTtl = TimestampToDuration(600000000000_ts);

    auto merger = GetTypicalMerger(ERowMergerType::New, config, 10000000000000_ts, NullTimestamp);

    auto reader = CreateVersionedOverlappingRangeReader(
        boundaries,
        std::move(merger),
        [readers] (int index) {
            return readers[index];
        },
        CompareValueRanges,
        1);

    std::vector<TVersionedRow> result;
    ReadAll(reader, &result);

    EXPECT_EQ(1u, result.size());
    EXPECT_EQ(
        TIdentityComparableVersionedRow{BuildVersionedRow(
            "<id=0> 0", "<id=1;ts=900000000000> 2")},
        TIdentityComparableVersionedRow{result[0]});
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NRowMerger
