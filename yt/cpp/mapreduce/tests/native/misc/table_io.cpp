#include <yt/cpp/mapreduce/tests/yt_unittest_lib/yt_unittest_lib.h>

#include <yt/cpp/mapreduce/tests/native/proto_lib/row.pb.h>

#include <yt/cpp/mapreduce/http/abortable_http_response.h>
#include <yt/cpp/mapreduce/http/host_manager.h>

#include <yt/cpp/mapreduce/interface/config.h>
#include <yt/cpp/mapreduce/interface/errors.h>
#include <yt/cpp/mapreduce/interface/io.h>
#include <yt/cpp/mapreduce/interface/serialize.h>

#include <yt/cpp/mapreduce/io/proto_table_reader.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <library/cpp/yson/node/node_io.h>

#include <util/generic/scope.h>

#include <util/random/fast.h>

#include <util/system/env.h>

#include <thread>
#include <type_traits>

using namespace NYT;
using namespace NYT::NTesting;

static TString RandomBytes()
{
    static TReallyFastRng32 RNG(42);
    ui64 value = RNG.GenRand64();
    return TString((const char*)&value, sizeof(value));
}

struct TNodeReaderParam
{
    ENodeReaderFormat Format;
    bool StrictSchema;
};

TRichYPath CreatePath(const TYPath& workingDir, bool strictSchema)
{
    TRichYPath path = workingDir + "/table";
    if (strictSchema) {
        path.Schema(TTableSchema().Strict(true)
            .AddColumn(TColumnSchema().Name("key1").Type(VT_STRING, true))
            .AddColumn(TColumnSchema().Name("key2").Type(VT_STRING))
            .AddColumn(TColumnSchema().Name("key3").Type(VT_STRING)));
    }
    return path;
}

class TTableNodeReaderTest
    : public ::testing::TestWithParam<TNodeReaderParam>
{ };

void Simple(bool strictSchema)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = CreatePath(workingDir, strictSchema);
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        writer->AddRow(TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
        writer->Finish();
    }

    auto reader = client->CreateTableReader<TNode>(path);
    EXPECT_TRUE(reader->IsValid());
    EXPECT_EQ(reader->GetRow(), TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}

TEST_P(TTableNodeReaderTest, Simple)
{
    const auto& param = GetParam();

    TConfigSaverGuard configGuard;
    TConfig::Get()->NodeReaderFormat = param.Format;

    Simple(param.StrictSchema);
}

void NonEmptyColumns(bool strictSchema)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = CreatePath(workingDir, strictSchema);
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        writer->AddRow(TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
        writer->Finish();
    }

    auto reader = client->CreateTableReader<TNode>(path.Columns({"key1", "key3"}));
    EXPECT_TRUE(reader->IsValid());
    EXPECT_EQ(reader->GetRow(), TNode()("key1", "value1")("key3", "value3"));
    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}

TEST(TTableIOTest, NonEmptyColumns_Yson)
{
    TConfigSaverGuard configGuard;
    TConfig::Get()->NodeReaderFormat = ENodeReaderFormat::Yson;
    NonEmptyColumns(false);
}
// TODO(levysotsky): Add TEST(TTableIOTest, NonEmptyColumns_Skiff) when client Skiff reader is ready.
// See r3614168

void EmptyColumns(bool strictSchema)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = CreatePath(workingDir, strictSchema);
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        writer->AddRow(TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
        writer->Finish();
    }

    auto reader = client->CreateTableReader<TNode>(path.Columns({}));
    EXPECT_TRUE(reader->IsValid());
    EXPECT_EQ(reader->GetRow(), TNode::CreateMap());
    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}

TEST(TTableIOTest, EmptyColumns_Yson)
{
    TConfigSaverGuard configGuard;
    TConfig::Get()->NodeReaderFormat = ENodeReaderFormat::Yson;
    EmptyColumns(false);
}
// TODO(levysotsky): Add TEST(TTableIOTest, EmptyColumns_Skiff) when client Skiff reader is ready.
// See r3614168

void MissingColumns()
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = CreatePath(workingDir, /* strictSchema = */ true);
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        writer->AddRow(TNode()("key1", "value1")("key3", "value3"));
        writer->Finish();
    }
    auto reader = client->CreateTableReader<TNode>(path);
    EXPECT_TRUE(reader->IsValid());
    EXPECT_EQ(reader->GetRow(), TNode()("key1", "value1")("key2", TNode::CreateEntity())("key3", "value3"));
    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}

TEST(TTableIOTest, MissingColumns_Yson)
{
    TConfigSaverGuard configGuard;
    TConfig::Get()->NodeReaderFormat = ENodeReaderFormat::Yson;
    MissingColumns();
}

TEST(TTableIOTest, MissingColumns_Skiff)
{
    TConfigSaverGuard configGuard;
    TConfig::Get()->NodeReaderFormat = ENodeReaderFormat::Skiff;
    MissingColumns();
}

void Move(bool strictSchema)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = CreatePath(workingDir, strictSchema);
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        writer->AddRow(TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
        writer->AddRow(TNode()("key1", "value4")("key2", "value5")("key3", "value6"));
        writer->Finish();
    }
    auto reader = client->CreateTableReader<TNode>(path);
    EXPECT_TRUE(reader->IsValid());

    EXPECT_EQ(reader->MoveRow(), TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
    EXPECT_THROW(reader->MoveRow(), yexception);
    EXPECT_THROW(reader->GetRow(), yexception);

    reader->Next();

    {
        TNode row;
        reader->MoveRow(&row);
        EXPECT_EQ(row, TNode()("key1", "value4")("key2", "value5")("key3", "value6"));
        EXPECT_THROW(reader->MoveRow(), yexception);
        EXPECT_THROW(reader->MoveRow(&row), yexception);
        EXPECT_THROW(reader->GetRow(), yexception);
    }

    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}

TEST_P(TTableNodeReaderTest, Move)
{
    const auto& param = GetParam();

    TConfigSaverGuard configGuard;
    TConfig::Get()->NodeReaderFormat = param.Format;

    Move(param.StrictSchema);
}

void ReadUncanonicalPath(bool strictSchema)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    {
        auto path = TRichYPath(workingDir + "/table");
        if (strictSchema) {
            path.Schema(TTableSchema().Strict(true)
                .AddColumn(TColumnSchema().Name("key").Type(VT_INT64).SortOrder(SO_ASCENDING)));
        } else {
            path.SortedBy("key");
        }
        auto writer = client->CreateTableWriter<TNode>(path);

        for (int i = 0; i < 100; ++i) {
            writer->AddRow(TNode()("key", i));
        }
        writer->Finish();
    }

    TRichYPath path = workingDir + "/table[#10:#20,30:40,#50:#60,70:80,#90,95]";

    TVector<i64> actual;
    auto reader = client->CreateTableReader<TNode>(path);
    for (; reader->IsValid(); reader->Next()) {
        const auto& row = reader->GetRow();
        actual.push_back(row["key"].AsInt64());
    }

    const TVector<i64> expected = {
        10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
        30, 31, 32, 33, 34, 35, 36, 37, 38, 39,
        50, 51, 52, 53, 54, 55, 56, 57, 58, 59,
        70, 71, 72, 73, 74, 75, 76, 77, 78, 79,
        90,
        95,
    };
    EXPECT_EQ(actual, expected);
}

TEST_P(TTableNodeReaderTest, ReadUncanonicalPath)
{
    const auto& param = GetParam();

    TConfigSaverGuard configGuard;
    TConfig::Get()->NodeReaderFormat = param.Format;

    ReadUncanonicalPath(param.StrictSchema);
}

void ReadMultipleRangesNode(bool strictSchema)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    {
        auto path = TRichYPath(workingDir + "/table");
        if (strictSchema) {
            path.Schema(TTableSchema().Strict(true)
                .AddColumn(TColumnSchema().Name("key").Type(VT_INT64).SortOrder(SO_ASCENDING)));
        } else {
            path.SortedBy("key");
        }
        auto writer = client->CreateTableWriter<TNode>(path);

        for (int i = 0; i < 100; ++i) {
            writer->AddRow(TNode()("key", 1000 + i));
        }
        writer->Finish();
    }

    TRichYPath path(workingDir + "/table");
    path.AddRange(
            TReadRange()
                .LowerLimit(TReadLimit().RowIndex(10))
                .UpperLimit(TReadLimit().RowIndex(20))
        ).AddRange(
            TReadRange()
                .LowerLimit(TReadLimit().Key(1030))
                .UpperLimit(TReadLimit().Key(1040))
        ).AddRange(
            TReadRange()
                .LowerLimit(TReadLimit().RowIndex(50))
                .UpperLimit(TReadLimit().RowIndex(60))
        ).AddRange(
            TReadRange()
                .LowerLimit(TReadLimit().Key(1070))
                .UpperLimit(TReadLimit().Key(1080))
        ).AddRange(
            TReadRange()
                .Exact(TReadLimit().RowIndex(90))
        ).AddRange(
            TReadRange()
                .Exact(TReadLimit().Key(1095))
        );

    TVector<i64> actualKeys;
    TVector<i64> actualRowIndices;
    TVector<ui32> actualRangeIndices;
    auto reader = client->CreateTableReader<TNode>(path);
    for (; reader->IsValid(); reader->Next()) {
        const auto& row = reader->GetRow();
        actualKeys.push_back(row["key"].AsInt64());
        actualRowIndices.push_back(reader->GetRowIndex());
        actualRangeIndices.push_back(reader->GetRangeIndex());
    }

    const TVector<i64> expectedKeys = {
        1010, 1011, 1012, 1013, 1014, 1015, 1016, 1017, 1018, 1019,
        1030, 1031, 1032, 1033, 1034, 1035, 1036, 1037, 1038, 1039,
        1050, 1051, 1052, 1053, 1054, 1055, 1056, 1057, 1058, 1059,
        1070, 1071, 1072, 1073, 1074, 1075, 1076, 1077, 1078, 1079,
        1090,
        1095,
    };
    const TVector<i64> expectedRowIndices = {
        10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
        30, 31, 32, 33, 34, 35, 36, 37, 38, 39,
        50, 51, 52, 53, 54, 55, 56, 57, 58, 59,
        70, 71, 72, 73, 74, 75, 76, 77, 78, 79,
        90,
        95,
    };
    const TVector<ui32> expectedRangeIndices = {
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
        2, 2, 2, 2, 2, 2, 2, 2, 2, 2,
        3, 3, 3, 3, 3, 3, 3, 3, 3, 3,
        4,
        5,
    };
    EXPECT_EQ(actualKeys, expectedKeys);
    EXPECT_EQ(actualRowIndices, expectedRowIndices);
    EXPECT_EQ(actualRangeIndices, expectedRangeIndices);
}

TEST_P(TTableNodeReaderTest, ReadMultipleRangesNode)
{
    const auto& param = GetParam();

    TConfigSaverGuard configGuard;
    TConfig::Get()->NodeReaderFormat = param.Format;

    ReadMultipleRangesNode(param.StrictSchema);
}

INSTANTIATE_TEST_SUITE_P(
    NodeReader,
    TTableNodeReaderTest,
    ::testing::Values(
        TNodeReaderParam(ENodeReaderFormat::Yson, /*StrictSchema*/ false),
        TNodeReaderParam(ENodeReaderFormat::Yson, /*StrictSchema*/ true),
        TNodeReaderParam(ENodeReaderFormat::Skiff, /*StrictSchema*/ true)));

// TODO(levysotsky): Enable this test when packages are updated.
void Descending()
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = TRichYPath(workingDir + "/table");
    auto pathWithSchema = TRichYPath(path)
        .Schema(TTableSchema()
            .Strict(true)
            .AddColumn(TColumnSchema().Name("key").Type(VT_INT64).SortOrder(SO_DESCENDING)));
    {
        auto writer = client->CreateTableWriter<TNode>(pathWithSchema);
        for (int i = 100; i >= 50; --i) {
            writer->AddRow(TNode()("key", i));
        }
        writer->Finish();
    }
    {
        auto writer = client->CreateTableWriter<TNode>(path.Append(true));
        for (int i = 50; i < 100; ++i) {
            writer->AddRow(TNode()("key", i));
        }
        EXPECT_THROW(writer->Finish(), yexception);
    }
    {
        auto writer = client->CreateTableWriter<TNode>(path.Append(true));
        for (int i = 49; i >= 0; --i) {
            writer->AddRow(TNode()("key", i));
        }
        writer->Finish();
    }
    auto reader = client->CreateTableReader<TNode>(path);
    int i = 100;
    for (; reader->IsValid(); reader->Next()) {
        const auto& row = reader->GetRow();
        EXPECT_EQ(row["key"].AsInt64(), i);
        --i;
    }
}

// TODO(levysotsky): Enable this test when packages are updated.
void KeyBound()
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    {
        auto path = TRichYPath(workingDir + "/table")
            .Schema(TTableSchema()
                .Strict(true)
                .AddColumn(TColumnSchema().Name("key1").Type(VT_INT64).SortOrder(SO_ASCENDING))
                .AddColumn(TColumnSchema().Name("key2").Type(VT_INT64).SortOrder(SO_ASCENDING)));
        auto writer = client->CreateTableWriter<TNode>(path);

        for (int i = 0; i < 100; ++i) {
            writer->AddRow(TNode()("key1", i / 10)("key2", i % 10));
        }
        writer->Finish();
    }

    TRichYPath path(workingDir + "/table");
    path.AddRange(TReadRange()
        .LowerLimit(TReadLimit().KeyBound(TKeyBound(ERelation::GreaterOrEqual, TKey(2))))
        .UpperLimit(TReadLimit().KeyBound(TKeyBound(ERelation::Less, TKey(3)))));
    path.AddRange(TReadRange()
        .LowerLimit(TReadLimit().KeyBound(TKeyBound(ERelation::Greater, TKey(4, 3))))
        .UpperLimit(TReadLimit().KeyBound(TKeyBound(ERelation::LessOrEqual, TKey(5, 2)))));
    path.AddRange(TReadRange()
        .LowerLimit(TReadLimit().KeyBound(TKeyBound(ERelation::Greater, TKey(9, 0)))));

    TVector<std::pair<i64, i64>> actualKeys;
    auto reader = client->CreateTableReader<TNode>(path);
    for (; reader->IsValid(); reader->Next()) {
        const auto& row = reader->GetRow();
        actualKeys.emplace_back(row["key1"].AsInt64(), row["key2"].AsInt64());
    }

    const TVector<std::pair<i64, i64>> expectedKeys = {
        {2,0}, {2,1}, {2,2}, {2,3}, {2,4}, {2,5}, {2,6}, {2,7}, {2,8}, {2,9},
        {4,4}, {4,5}, {4,6}, {4,7}, {4,8}, {4,9}, {5,0}, {5,1}, {5,2},
        {9,1}, {9,2}, {9,3}, {9,4}, {9,5}, {9,6}, {9,7}, {9,8}, {9,9},
    };
    EXPECT_EQ(actualKeys, expectedKeys);
}

void TestNodeReader(ENodeReaderFormat format, bool strictSchema) {
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    TConfig::Get()->NodeReaderFormat = format;

    auto path = workingDir + "/table";
    Y_DEFER {
        client->Remove(path, TRemoveOptions().Force(true));
    };

    auto row = TNode()
        ("int64", 1 - (1LL << 62))
        ("int16", 42 - (1 << 14))
        ("uint64", 1ULL << 63)
        ("uint16", 1U << 15)
        ("boolean", true)
        ("double", 1.4242e42)
        ("string", "Just a string");

    auto schema = TTableSchema().Strict(strictSchema);
    for (const auto& p : row.AsMap()) {
        EValueType type;
        Deserialize(type, p.first);
        schema.AddColumn(TColumnSchema().Name(p.first).Type(type));
    }
    {
        auto writer = client->CreateTableWriter<TNode>(TRichYPath(path).Schema(schema));
        writer->AddRow(row);
        writer->Finish();
    }
    auto reader = client->CreateTableReader<TNode>(path);
    EXPECT_TRUE(reader->IsValid());
    EXPECT_EQ(reader->GetRow(), row);
    EXPECT_EQ(reader->MoveRow(), row);
    EXPECT_NO_THROW(reader->Next());
    EXPECT_TRUE(!reader->IsValid());
    EXPECT_THROW(reader->GetRow(), yexception);
}

TEST(TTableIOTest, NodeReader_Skiff_Strict)
{
    TestNodeReader(ENodeReaderFormat::Skiff, true);
}
TEST(TTableIOTest, NodeReader_Skiff_NonStrict)
{
    // TODO(levysotsky): Assert an exception here when client Skiff reader is ready.
    // See r3614168
    TestNodeReader(ENodeReaderFormat::Skiff, false);
}
TEST(TTableIOTest, NodeReader_Auto_Strict)
{
    TestNodeReader(ENodeReaderFormat::Auto, true);
}
TEST(TTableIOTest, NodeReader_Auto_NonStrict)
{
    TestNodeReader(ENodeReaderFormat::Auto, false);
}
TEST(TTableIOTest, NodeReader_Yson_Strict)
{
    TestNodeReader(ENodeReaderFormat::Yson, true);
}
TEST(TTableIOTest, NodeReader_Yson_NonStrict)
{
    TestNodeReader(ENodeReaderFormat::Yson, false);
}

template<typename TRow>
void TestTableReaders()
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    {
        auto writer = client->CreateTableWriter<TNode>(workingDir + "/table");
        writer->AddRow(TNode()("Host", "http://www.example.com")("Path", "/")("HttpCode", 302));
        writer->AddRow(TNode()("Host", "http://www.example.com")("Path", "/index.php")("HttpCode", 200));
        writer->Finish();
    }

    auto reader = client->CreateTableReader<TRow>(workingDir + "/table");
    EXPECT_TRUE(reader->IsValid());
    {
        const auto& row = reader->GetRow();
        EXPECT_EQ(row.host(), "http://www.example.com");
        EXPECT_EQ(row.path(), "/");
        EXPECT_EQ(row.http_code(), 302);
    }
    EXPECT_NO_THROW(reader->GetRow());
    {
        TRow row;
        reader->MoveRow(&row);
        EXPECT_EQ(row.host(), "http://www.example.com");
        EXPECT_EQ(row.path(), "/");
        EXPECT_EQ(row.http_code(), 302);
    }
    EXPECT_THROW(reader->GetRow(), yexception);
    {
        TRow row;
        EXPECT_THROW(reader->MoveRow(&row), yexception);
    }
    EXPECT_TRUE(reader->IsValid());

    reader->Next();
    EXPECT_TRUE(reader->IsValid());
    {
        const auto& row = reader->GetRow();
        EXPECT_EQ(row.host(), "http://www.example.com");
        EXPECT_EQ(row.path(), "/index.php");
        EXPECT_EQ(row.http_code(), 200);
    }
    EXPECT_NO_THROW(reader->GetRow());
    {
        TRow row;
        reader->MoveRow(&row);
        EXPECT_EQ(row.host(), "http://www.example.com");
        EXPECT_EQ(row.path(), "/index.php");
        EXPECT_EQ(row.http_code(), 200);
    }
    EXPECT_THROW(reader->GetRow(), yexception);
    {
        TRow row;
        EXPECT_THROW(reader->MoveRow(&row), yexception);
    }
    EXPECT_TRUE(reader->IsValid());

    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}

TEST(TTableIOTest, Protobuf)
{
    TestTableReaders<TUrlRow>();
}

TEST(TTableIOTest, ErrorInTableWriter)
{
    const TNode DATA = TString(1024, 'a');
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    client->Create(workingDir + "/table", NT_TABLE, TCreateOptions().Force(true).Attributes(
            TNode()("schema",
                TNode()
                .Add(TNode()("name", "value")("type", "string")))
            ));

    auto writer = client->CreateTableWriter<TNode>(workingDir + "/table");
    auto writeTable = [&] {
        for (int i = 0; i != 100000; ++i) {
            writer->AddRow(TNode()("foo", 0)("value", DATA));
        }
        writer->AddRow(TNode()("bar", "qux"));
        for (int i = 0; i != 100000; ++i) {
            writer->AddRow(TNode()("foo", 0)("value", DATA));
        }
        writer->Finish();
    };
    EXPECT_THROW(writeTable(), TErrorResponse);
}

TEST(TTableIOTest, ErrorInFinish)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    client->Create(workingDir + "/table", NT_TABLE, TCreateOptions().Force(true).Attributes(
            TNode()("schema",
                TNode()
                .Add(TNode()("name", "value")("type", "string")))
            ));

    auto writer = client->CreateTableWriter<TNode>(workingDir + "/table");
    writer->AddRow(TNode()("bar", "qux"));
    EXPECT_THROW(writer->Finish(), TErrorResponse);

    auto writeMore = [&] {
        writer->AddRow(TNode()("value", "a"));
        writer->Finish();
    };

    EXPECT_THROW(writeMore(), TApiUsageError);
}

TEST(TTableIOTest, CantWriteAfterFinish)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto writer = client->CreateTableWriter<TNode>(workingDir + "/table");
    writer->AddRow(TNode()("value", "foo"));
    writer->Finish();
    EXPECT_THROW(writer->AddRow(TNode()("value", "a")), TApiUsageError);
}

TEST(TTableIOTest, HostsSlash)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    const TVector<TNode> tableData = {
        TNode()("foo", "bar"),
        TNode()("foo", "baz"),
    };

    {
        auto writer = client->CreateTableWriter<TNode>(workingDir + "/table");
        for (const auto& row : tableData) {
            writer->AddRow(row);
        }
        writer->Finish();
    }

    TConfig::Get()->Hosts = "/hosts";
    TConfig::Get()->UseHosts = true;
    TConfig::Get()->RetryCount = 1;
    TConfig::Get()->ReadRetryCount = 1;

    TVector<TNode> actual;
    auto reader = client->CreateTableReader<TNode>(workingDir + "/table");
    for (; reader->IsValid(); reader->Next()) {
        actual.push_back(reader->GetRow());
    }
    EXPECT_EQ(actual, tableData);
}

TEST(TTableIOTest, EmptyHosts)
{
    SKIP_IF_RPC();

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    {
        auto writer = client->CreateTableWriter<TNode>(
            TRichYPath(workingDir + "/table").SortedBy("key"));

        for (int i = 0; i < 10; ++i) {
            writer->AddRow(TNode()("key", i));
        }
        writer->Finish();
    }

    TConfig::Get()->Hosts = "hosts?role=ERROR";
    TConfig::Get()->UseHosts = true;
    TConfig::Get()->RetryCount = 1;
    TConfig::Get()->ReadRetryCount = 1;
    NYT::NPrivate::THostManager::Get().Reset();

    {
        auto tx = client->StartTransaction();
        EXPECT_THAT(
            [&] {
                tx->CreateTableReader<NYT::TNode>(workingDir + "/table");
            },
            testing::ThrowsMessage<std::exception>(testing::HasSubstr("hosts?role=ERROR")));
    }
    {
        auto tx = client->StartTransaction();
        auto write = [=] {
            auto writer = tx->CreateTableWriter<NYT::TNode>(workingDir + "/table");
            writer->AddRow(TNode()("key", 0));
            writer->Finish();
        };
        EXPECT_THAT(write, testing::ThrowsMessage<std::exception>(testing::HasSubstr("hosts?role=ERROR")));
    }
}

TEST(TTableIOTest, ReadErrorInTrailers)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    {
        auto writer = client->CreateTableWriter<NYT::TNode>(workingDir + "/table");
        for (int i = 0; i != 10000; ++i) {
            NYT::TNode node;
            node["key"] = RandomBytes();
            node["subkey"] = RandomBytes();
            node["value"] = RandomBytes();
            writer->AddRow(node);
        }
        NYT::TNode brokenNode;
        brokenNode["not_a_yamr_key"] = "ПЫЩ";
        writer->AddRow(brokenNode);
    }

    auto reader = client->CreateTableReader<NYT::TYaMRRow>(workingDir + "/table");

    // we expect first record to be read ok and error will come only later
    // in http trailer
    EXPECT_TRUE(reader->IsValid());

    auto readRemaining = [&]() {
        for (; reader->IsValid() ; reader->Next()) {
        }
    };
    EXPECT_THROW(readRemaining(), NYT::TErrorResponse);
}

TEST(TTableIOTest, TableLockedForWriterLifetime)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    {
        auto path = TRichYPath(workingDir + "/table").Append(false);
        auto writer = client->CreateTableWriter<TNode>(path);
        EXPECT_THROW(client->CreateTableWriter<TNode>(path), TErrorResponse);
        writer->Finish();
    }
    {
        auto path = TRichYPath(workingDir + "/table").Append(true);
        auto firstWriter = client->CreateTableWriter<TNode>(path);
        EXPECT_THROW(client->StartTransaction()->Lock(path.Path_, LM_EXCLUSIVE), TErrorResponse);
        // however we don't expect any exception here
        auto secondWriter = client->CreateTableWriter<TNode>(path);
        firstWriter->AddRow(TNode()("key", 100500));
        secondWriter->AddRow(TNode()("key", 2001000));
        firstWriter->Finish();
        secondWriter->Finish();
    }
}

size_t GetLockCount(IClientBasePtr client, const TString& path)
{
    return client->Get(path + "/@lock_count").AsUint64();
}

TEST(TTableIOTest, OptionallyCreateChildTransactionForIO)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = TRichYPath(workingDir + "/table");
    {
        auto writer = client->CreateTableWriter<TNode>(path, TTableWriterOptions().CreateTransaction(false));
        writer->AddRow(TNode()("key", 100500));
        EXPECT_EQ(static_cast<int>(GetLockCount(client, path.Path_)), 0);
        writer->Finish();
    }
    {
        auto reader = client->CreateTableReader<TNode>(path, TTableReaderOptions().CreateTransaction(false));
        reader->GetRow();
        EXPECT_EQ(static_cast<int>(GetLockCount(client, path.Path_)), 0);
    }
    {
        // CreateTransaction default is true
        auto writer = client->CreateTableWriter<TNode>(path, TTableWriterOptions());
        writer->AddRow(TNode()("key", 2001000));
        EXPECT_EQ(static_cast<int>(GetLockCount(client, path.Path_)), 1);
        writer->Finish();
    }
    {
        // CreateTransaction default is true
        auto reader = client->CreateTableReader<TNode>(path, TTableReaderOptions());
        reader->GetRow();
        EXPECT_EQ(static_cast<int>(GetLockCount(client, path.Path_)), 1);
    }
    // Check that TableWriter never writes to global transaction if created under a local one
    client->Remove(path.Path_);
    {
        auto transaction = client->StartTransaction();
        auto writer = transaction->CreateTableWriter<TNode>(path, TTableWriterOptions().CreateTransaction(false));
        writer->AddRow(TNode()("key", 1234567));
        writer->Finish();
        auto transactionReader = transaction->CreateTableReader<TNode>(path);
        EXPECT_EQ(transactionReader->GetRow(), TNode()("key", 1234567));
        // For the client the table doesn't exist
        EXPECT_TRUE(!client->Exists(path.Path_));
        transaction->Commit();
        EXPECT_TRUE(client->Exists(path.Path_));
    }
}

TEST(TTableIOTest, ReaderTakesLockOnTableIdNotPath)
{
    SKIP_IF_RPC();

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    TConfig::Get()->UseAbortableResponse = true;

    auto firstPath = TRichYPath(workingDir + "/table1");
    // Keep the response body large enough (~100 MB) so it is still streaming
    // when AbortAll() fires below.
    constexpr int numRows = 1000;
    const TString payload(100000, 'x');
    {
        auto writer = client->CreateTableWriter<TNode>(firstPath);
        for (int i = 0; i < numRows; ++i) {
            writer->AddRow(TNode()("first_key", payload));
        }
        writer->Finish();
    }
    auto reader = client->CreateTableReader<TNode>(firstPath);
    // Append a few rows after the snapshot lock was taken: the reader must
    // not see them because its lock pins the original table id/state.
    {
        auto writer = client->CreateTableWriter<TNode>(
            TRichYPath(firstPath).Append(true));
        for (int i = 0; i < 3; ++i) {
            writer->AddRow(TNode()("second_key", i));
        }
        writer->Finish();
    }
    EXPECT_TRUE(TAbortableHttpResponse::AbortAll("/read_table") > 0);
    int rowsRead = 0;
    for (; reader->IsValid(); reader->Next()) {
        EXPECT_TRUE(reader->GetRow().AsMap().contains("first_key"));
        ++rowsRead;
    }
    EXPECT_EQ(rowsRead, numRows);
}

TEST(TTableIOTest, UnsuccessfulRetries)
{
    SKIP_IF_RPC();

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    TConfig::Get()->UseAbortableResponse = true;
    TConfig::Get()->RetryCount = 3;
    TConfig::Get()->RetryInterval = TDuration::MilliSeconds(0);

    auto path = TRichYPath(workingDir + "/table");
    client->Create(path.Path_, ENodeType::NT_TABLE);

    try {
        auto outage = TAbortableHttpResponse::StartOutage("/write_table");
        auto writer = client->CreateTableWriter<TNode>(path);
        writer->AddRow(TNode()("key", "value"));
        writer->Finish();
        FAIL() << "Retries must have been unsuccessful";
    } catch (const TAbortedForTestPurpose& e) {
        // It's OK
    }

    try {
        auto outage = TAbortableHttpResponse::StartOutage("/read_table");
        auto reader = client->CreateRawReader(path, TFormat::YsonBinary());
        reader->ReadAll();
        FAIL() << "Retries must have been unsuccessful";
    } catch (const TAbortedForTestPurpose& e) {
        // It's OK
    }
}

TEST(TTableIOTest, SuccessfulRetries)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    TConfig::Get()->UseAbortableResponse = true;
    TConfig::Get()->RetryCount = 4;

    auto path = TRichYPath(workingDir + "/table");
    {
        auto outage = TAbortableHttpResponse::StartOutage("/write_table", TConfig::Get()->RetryCount - 1);
        auto writer = client->CreateTableWriter<TNode>(path);
        writer->AddRow(TNode()("key", "value"));
        EXPECT_NO_THROW(writer->Finish());
    }
    {
        auto outage = TAbortableHttpResponse::StartOutage("/write_table", TConfig::Get()->RetryCount - 1);
        auto reader = client->CreateTableReader<TNode>(path);
        EXPECT_EQ(TNode()("key", "value"), reader->GetRow());
    }
}

TEST(TTableIOTest, SuccessfulRetriesWithCorrectRangeIndex)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    TConfig::Get()->UseAbortableResponse = true;
    TConfig::Get()->RetryCount = 4;

    auto path = TRichYPath(workingDir + "/table");
    {
        auto outage = TAbortableHttpResponse::StartOutage("/write_table", TConfig::Get()->RetryCount - 1);
        auto writer = client->CreateTableWriter<TNode>(path);
        for (size_t rowIndex = 0; rowIndex < 6; ++rowIndex) {
            writer->AddRow(TNode()("key", rowIndex));
        }
        EXPECT_NO_THROW(writer->Finish());
    }

    auto outage = TAbortableHttpResponse::StartOutage(
            "/read_table",
            TOutageOptions().LengthLimit(100).ResponseCount(1));
    auto reader = client->CreateTableReader<NYT::TNode>(path.AddRange(
        TReadRange()
            .LowerLimit(TReadLimit().RowIndex(0))
            .UpperLimit(TReadLimit().RowIndex(1))
    ).AddRange(
        TReadRange()
            .LowerLimit(TReadLimit().RowIndex(1))
            .UpperLimit(TReadLimit().RowIndex(2))
    ).AddRange(
        TReadRange()
            .LowerLimit(TReadLimit().RowIndex(3))
            .UpperLimit(TReadLimit().RowIndex(4))
    ).AddRange(
        TReadRange()
            .LowerLimit(TReadLimit().RowIndex(5))
            .UpperLimit(TReadLimit().RowIndex(6))
    ));

    EXPECT_EQ(reader->GetRow()["key"].AsUint64(), static_cast<ui64>(0));
    EXPECT_EQ(static_cast<int>(reader->GetRowIndex()), 0);
    EXPECT_EQ(static_cast<int>(reader->GetRangeIndex()), 0);

    reader->Next();

    EXPECT_EQ(reader->GetRow()["key"].AsUint64(), static_cast<ui64>(1));
    EXPECT_EQ(static_cast<int>(reader->GetRowIndex()), 1);
    EXPECT_EQ(static_cast<int>(reader->GetRangeIndex()), 1);

    reader->Next();

    EXPECT_EQ(reader->GetRow()["key"].AsUint64(), static_cast<ui64>(3));
    EXPECT_EQ(static_cast<int>(reader->GetRowIndex()), 3);
    EXPECT_EQ(static_cast<int>(reader->GetRangeIndex()), 2);

    reader->Next();

    EXPECT_EQ(reader->GetRow()["key"].AsUint64(), static_cast<ui64>(5));
    EXPECT_EQ(static_cast<int>(reader->GetRowIndex()), 5);
    EXPECT_EQ(static_cast<int>(reader->GetRangeIndex()), 3);

    reader->Next();

    EXPECT_EQ(reader->IsValid(), false);
}

TEST(TTableIOTest, TableReaderFromInputStream)
{
    TString input = "{ key1 = [1; 2; 3; value0]; };  {key2 = { key21 = value1; key22 = value2 };}";
    TStringInput stream(input);
    TVector<TNode> expected = {
        TNode()("key1",
            TNode()
            .Add(1).Add(2).Add(3).Add("value0")),
        TNode()("key2",
            TNode()("key21", "value1")("key22", "value2"))
    };

    auto reader = CreateTableReader<TNode>(&stream);
    TVector<TNode> got;
    for (; reader->IsValid(); reader->Next()) {
        got.push_back(reader->GetRow());
    }

    EXPECT_EQ(expected, got);
}

TEST(TTableIOTest, SimpleRetrylessWriter)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = TRichYPath(workingDir + "/table");
    const int numRows = 100;
    {
        auto writer = client->CreateTableWriter<TNode>(path, TTableWriterOptions().SingleHttpRequest(true));
        for (int i = 0; i < numRows; ++i) {
            writer->AddRow(TNode()("key", i));
        }
    }
    auto reader = client->CreateTableReader<TNode>(path);
    int counter = 0;
    for (; reader->IsValid(); reader->Next()) {
        EXPECT_EQ(reader->GetRow(), TNode()("key", counter));
        ++counter;
    }
    EXPECT_EQ(counter, numRows);
}

TVector<TNode> CreateSmallData()
{
    return {
        TNode()("foo", "bar"),
        TNode()("foo", "baz"),
    };
}

TVector<TNode> CreateBigData()
{
    constexpr size_t excessive_amount = 3'000;
    TVector<TNode> data;
    data.reserve(excessive_amount);
    for (size_t i = 0; i < excessive_amount; i++) {
        const TString key = "foo" + std::to_string(i);
        const TString value = "bar" + std::to_string(i);
        data.push_back(TNode()(key, value));
    }
    return data;
}

TVector<TNode> CreateData(bool big)
{
    if (big) {
        return CreateBigData();
    }
    return CreateSmallData();
}

void TestCompressionCodec(EEncoding encoding, bool big = false)
{
    TConfigSaverGuard configGuard;

    TTestFixture fixture;

    TConfig::Get()->ContentEncoding = encoding;
    TConfig::Get()->AcceptEncoding = encoding;

    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = workingDir + "/table";
    const TVector<TNode> expectedData = CreateData(big);

    {
        auto writer = client->CreateTableWriter<TNode>(path);
        for (const auto& row : expectedData) {
            writer->AddRow(row);
        }
        writer->Finish();
    }

    auto reader = client->CreateTableReader<TNode>(path);
    TVector<TNode> actual;
    for (; reader->IsValid(); reader->Next()) {
        actual.push_back(reader->GetRow());
    }
    EXPECT_EQ(actual, expectedData);
}

TEST(TTableIOTest, CompressionCodecIdentitySimple)
{
    TestCompressionCodec(E_IDENTITY);
}

TEST(TTableIOTest, CompressionCodecGzipSimple)
{
    TestCompressionCodec(E_GZIP);
}

TEST(TTableIOTest, CompressionCodecBrotliSimple)
{
    TestCompressionCodec(E_BROTLI);
}

TEST(TTableIOTest, CompressionCodecZLz4Simple)
{
    TestCompressionCodec(E_Z_LZ4);
}

TEST(TTableIOTest, CompressionCodecIdentityLarge)
{
    TestCompressionCodec(E_IDENTITY, true);
}

TEST(TTableIOTest, CompressionCodecGzipLarge)
{
    TestCompressionCodec(E_GZIP, true);
}

TEST(TTableIOTest, CompressionCodecBrotliLarge)
{
    TestCompressionCodec(E_BROTLI, true);
}

TEST(TTableIOTest, CompressionCodecZLz4Large)
{
    TestCompressionCodec(E_Z_LZ4, true);
}


TEST(TTableIOTest, AbortWriter)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    const int numRows = 2117;
    for (auto singleRequest : {true, false}) {
        auto path = TRichYPath(workingDir + "/table" + ToString(singleRequest));
        {
            auto writer = client->CreateTableWriter<TNode>(path, TTableWriterOptions().SingleHttpRequest(singleRequest));
            for (int i = 0; i < numRows; ++i) {
                writer->AddRow(TNode()("kluch", i));
            }
            writer->Abort();
        }
        EXPECT_TRUE(client->Get(path.Path_ + "/@row_count").AsInt64() < numRows); // Not everything was flushed
    }
}

void TryWriteTable(TTableWriterOptions options)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto writer = client->CreateTableWriter<TNode>(workingDir + "/file", options);
    writer->AddRow(TNode()("foo", "bar"));
    writer->Finish();
}

TEST(TTableIOTest, InvalidWriterOptionsFail)
{
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        TryWriteTable(TTableWriterOptions().WriterOptions(
            TWriterOptions()
                .UploadReplicationFactor(0))),
        NYT::TErrorResponse,
        "/upload_replication_factor");
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        TryWriteTable(TTableWriterOptions().WriterOptions(
            TWriterOptions()
                .MinUploadReplicationFactor(0))),
        NYT::TErrorResponse,
        "/min_upload_replication_factor");
}

template<typename TRow>
void WriteAutoFlush()
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    auto writer = client->CreateTableWriter<TRow>(workingDir + "/table", TTableWriterOptions().CreateTransaction(false));
    EXPECT_EQ(client->Get(workingDir + "/table/@row_count").AsInt64(), 0);
    TRow row;
    for (size_t i = 0; i != 128; ++i) {
        row.set_host(TString(1024 * 1024, 'a'));
        writer->AddRow(row);
    }

    EXPECT_TRUE(client->Get(workingDir + "/table/@row_count").AsInt64() > 0);
}

TEST(TTableIOTest, ProtobufWriteAutoflush)
{
    WriteAutoFlush<TUrlRow>();
}

TEST(TTableIOTest, FormatHint)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    {
        auto writer = client->CreateTableWriter<TNode>(workingDir + "/test_yson");
        writer->AddRow(TNode()("key", "foo")("value", TNode::CreateEntity()));
        writer->Finish();
    }

    {
        auto reader = client->CreateTableReader<TNode>(
            workingDir + "/test_yson",
            TTableReaderOptions()
            .FormatHints(TFormatHints().SkipNullValuesForTNode(true)));

        TVector<TNode> result;
        for (; reader->IsValid(); reader->Next()) {
            result.push_back(reader->GetRow());
        }

        const TVector<TNode> expected = {
            TNode()("key", "foo"),
        };
        EXPECT_EQ(result, expected);
    }
}

TEST(TTableIOTest, ComplexTypeMode)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto tablePath = workingDir + "/table";

    const auto structType = NTi::Struct({
        {"foo", NTi::String()},
        {"bar", NTi::Int64()},
    });
    const auto tableSchema = TTableSchema()
        .AddColumn(TColumnSchema().Name("value").Type(structType));

    const auto namedData = std::vector<TNode>{
        TNode::CreateMap({
            {
                "value",
                TNode::CreateMap({
                    {"foo", "foo-value"},
                    {"bar", 5},
                })
            }
        }),
    };
    const auto positionalData = std::vector<TNode>{
        TNode::CreateMap({
            {"value", TNode::CreateList({"foo-value", 5})}
        })
    };

    {
        auto writer = client->CreateTableWriter<TNode>(
            TRichYPath(tablePath).Schema(tableSchema),
            TTableWriterOptions()
                .FormatHints(TFormatHints().ComplexTypeMode(EComplexTypeMode::Positional))
        );
        for (const auto& row : positionalData) {
            writer->AddRow(row);
        }
        writer->Finish();
    }

    {
        auto actual = ReadTable(client, tablePath);
        EXPECT_EQ(actual, namedData);
    }

    {
        auto reader = client->CreateTableReader<TNode>(
            tablePath,
            TTableReaderOptions()
                .FormatHints(TFormatHints().ComplexTypeMode(EComplexTypeMode::Positional))
        );

        TVector<TNode> actual;
        for (const auto& cursor : *reader) {
            actual.push_back(cursor.GetRow());
        }

        EXPECT_EQ(actual, positionalData);
    }
}

// Checks we are able to read the whole table even if the connections
// are aborted after every row. It emulates reading of a huge table
// during which the server can drop the connections every now and then.
TEST(TTableIOTest, OptimisticRetries)
{
    SKIP_IF_RPC();

    TConfigSaverGuard configGuard;
    TConfig::Get()->UseAbortableResponse = true;
    TConfig::Get()->RetryCount = 2;
    TConfig::Get()->RetryInterval = TDuration::MicroSeconds(10);

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto tablePath = TRichYPath(workingDir + "/table");
    int numRows = 20;
    {
        auto writer = client->CreateTableWriter<TNode>(tablePath);
        for (int i = 0; i < numRows; ++i) {
            writer->AddRow(TNode()("foo", TString(1 << 20, i + 'a')));
        }
        writer->Finish();
    }
    int abortedRequestCount = 0;
    {
        // We rely on the hope that one row will be stored in any case, so set the queue size to 1 byte.
        auto reader = client->CreateTableReader<TNode>(tablePath, TTableReaderOptions().SizeLimit(1));
        for (int i = 0; i < numRows; ++i) {
            EXPECT_TRUE(reader->IsValid());
            const auto& row = reader->GetRow();
            EXPECT_TRUE(AllOf(
                row["foo"].AsString(),
                [&i] (char c) {
                    return c == i + 'a';
                }));

            abortedRequestCount += TAbortableHttpResponse::AbortAll("/read_table");

            reader->Next();
        }
        EXPECT_TRUE(!reader->IsValid());
    }
    // Check that there has been much more requests than RetryCount.
    EXPECT_GE(abortedRequestCount, 10);
}

TEST(TTableIOTest, NoFinishWithDisabledAutoFinish)
{
    TConfigSaverGuard configGuard;
    TConfig::Get()->TableWriterVersion = ETableWriterVersion::V1;
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto tablePath = TRichYPath(workingDir + "/table");
    auto writer = client->CreateTableWriter<TNode>(
        tablePath,
        TTableWriterOptions()
            // We want the internal buffer be flushed before Abort.
            .WriterOptions(TWriterOptions().RetryBlockSize(8))
            .AutoFinish(false));
    for (int i = 0; i < 100; ++i) {
        writer->AddRow(TNode()("foo", "bar"));
    }

    // Wait for writer thread to complete IO and block on internal queue.
    Sleep(TDuration::Seconds(5));
}

TEST(TTableIOTest, AbortHaltingRead)
{
    SKIP_IF_DEFAULT_HTTP();

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = TRichYPath(workingDir + "/table");
    int nRows = 100'000;
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        for (int i = 0; i < nRows; ++i) {
            writer->AddRow(TNode()("key", i));
        }
        writer->Finish();
    }

    TConfig::Get()->UseHaltingResponse = true;
    TConfig::Get()->HaltingResponseBytesLimit = 64 * 1024;

    TTableReaderPtr<TNode> reader;

    int rowsRead = 0;
    auto readTable = [&] () {
        reader = client->CreateTableReader<TNode>(path);
        while (reader->IsValid()) {
            reader->MoveRow();
            ++rowsRead;
            reader->Next();
        }
    };

    std::thread readerThread([&readTable] () {
        EXPECT_THROW(readTable(), TInputStreamAbortedError);
    });

    Sleep(TDuration::Seconds(5));
    reader->Abort();
    readerThread.join();

    EXPECT_LT(rowsRead, nRows);
}

TEST(TTableIOTest, ReadAfterAbort)
{
    SKIP_IF_DEFAULT_HTTP();

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = TRichYPath(workingDir + "/table");
    int nRows = 100;
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        for (int i = 0; i < nRows; ++i) {
            writer->AddRow(TNode()("key", i));
        }
        writer->Finish();
    }

    auto reader = client->CreateTableReader<TNode>(path);

    reader->Abort();
    EXPECT_THROW(reader->MoveRow(), TInputStreamAbortedError);
}

TEST(TTableIOTest, DoubleAbort)
{
    SKIP_IF_DEFAULT_HTTP();

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = TRichYPath(workingDir + "/table");
    int nRows = 100;
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        for (int i = 0; i < nRows; ++i) {
            writer->AddRow(TNode()("key", i));
        }
        writer->Finish();
    }

    auto reader = client->CreateTableReader<TNode>(path);

    reader->Abort();
    reader->Abort(); // Works just fine
}

TEST(TTableIOTest, NoRetriesOnAbort)
{
    SKIP_IF_DEFAULT_HTTP();

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = TRichYPath(workingDir + "/table");
    int nRows = 100'000;
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        for (int i = 0; i < nRows; ++i) {
            writer->AddRow(TNode()("key", i));
        }
        writer->Finish();
    }

    TConfig::Get()->UseHaltingResponse = true;
    TConfig::Get()->HaltingResponseBytesLimit = 64 * 1024;

    TConfig::Get()->RetryCount = 10;
    TConfig::Get()->ReadRetryCount = 10;
    TConfig::Get()->RetryInterval = TDuration::Seconds(10);

    TTableReaderPtr<TNode> reader;

    auto readTable = [&] () {
        reader = client->CreateTableReader<TNode>(path);
        while (reader->IsValid()) {
            reader->MoveRow();
            reader->Next();
        }
    };

    auto start = TInstant::Now();

    std::thread readerThread([&readTable] () {
        EXPECT_THROW(readTable(), TInputStreamAbortedError);
    });

    Sleep(TDuration::Seconds(5));
    reader->Abort();
    readerThread.join();

    auto elapsed = TInstant::Now() - start;

    EXPECT_LT(elapsed, TDuration::Seconds(15));
}

TEST(TTableIOTest, Aborted)
{
    SKIP_IF_DEFAULT_HTTP();

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = TRichYPath(workingDir + "/table");
    int nRows = 100;
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        for (int i = 0; i < nRows; ++i) {
            writer->AddRow(TNode()("key", i));
        }
        writer->Finish();
    }

    auto reader = client->CreateTableReader<TNode>(path);

    EXPECT_FALSE(reader->IsAborted());
    reader->Abort();
    EXPECT_TRUE(reader->IsAborted());
}

////////////////////////////////////////////////////////////////////////////////

TEST(TBlobTableIOTest, Simple)
{
    const std::vector<TString> testDataParts = {
        TString(1024 * 1024 * 4, 'a'),
        TString(1024 * 1024 * 4, 'b'),
        TString(1024 * 1024 * 4, 'c'),
        TString(1027, 'd'),
    };

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    {
        auto writer = client->CreateTableWriter<TNode>(
            TRichYPath(workingDir + "/table").Schema(TTableSchema()
                .AddColumn("filename", VT_STRING, SO_ASCENDING)
                .AddColumn("part_index", VT_INT64, SO_ASCENDING)
                .AddColumn("data", VT_STRING)));

        for (size_t i = 0; i != testDataParts.size(); ++i) {
            TNode row;
            row["filename"] = "myfile_big";
            row["part_index"] = static_cast<i64>(i);
            row["data"] = testDataParts[i];
            writer->AddRow(row);
        }

        {
            TNode row;
            row["filename"] = "myfile_small";
            row["part_index"] = 0;
            row["data"] = "small";
            writer->AddRow(row);
        }

        writer->Finish();
    }

    {
        auto reader = client->CreateBlobTableReader(workingDir + "/table", {"myfile_small"});
        EXPECT_EQ(reader->ReadAll(), "small");
    }

    {
        TString expected;
        for (const auto& part : testDataParts) {
            expected += part;
        }
        auto reader = client->CreateBlobTableReader(workingDir + "/table", {"myfile_big"});
        EXPECT_EQ(reader->ReadAll(), expected);
    }
}

TEST(TBlobTableIOTest, WithOffset)
{
    const std::vector<TString> testDataParts = {
        TString(1024 * 1024 * 4, 'a'),
        TString(1024 * 1024 * 4, 'b'),
        TString(1024 * 1024 * 4, 'c'),
        TString(1027, 'd'),
    };

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    {
        auto writer = client->CreateTableWriter<TNode>(
            TRichYPath(workingDir + "/table").Schema(TTableSchema()
                .AddColumn("filename", VT_STRING, SO_ASCENDING)
                .AddColumn("part_index", VT_INT64, SO_ASCENDING)
                .AddColumn("data", VT_STRING)));

        for (size_t i = 0; i != testDataParts.size(); ++i) {
            TNode row;
            row["filename"] = "myfile_big";
            row["part_index"] = static_cast<i64>(i);
            row["data"] = testDataParts[i];
            writer->AddRow(row);
        }

        {
            TNode row;
            row["filename"] = "myfile_small";
            row["part_index"] = 0;
            row["data"] = "small";
            writer->AddRow(row);
        }

        writer->Finish();
    }

    {
        i64 offset = 3;
        auto reader = client->CreateBlobTableReader(workingDir + "/table", {"myfile_small"},
            TBlobTableReaderOptions().Offset(offset));
        EXPECT_EQ(reader->ReadAll(), /*sma*/"ll");
    }

    {
        i64 offset = 1e7;
        TString expected;
        for (const auto& part : testDataParts) {
            expected += part;
        }
        expected = expected.substr(offset);
        auto reader = client->CreateBlobTableReader(workingDir + "/table", {"myfile_big"},
            TBlobTableReaderOptions().Offset(offset));
        EXPECT_EQ(reader->ReadAll(), expected);
    }
}

TEST(TBlobTableIOTest, WithAbortableHttpResponse)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    const std::vector<TString> testDataParts = {
        TString(1024 * 1024 * 4, 'a'),
        TString(1024 * 1024 * 4, 'b'),
        TString(1024 * 1024 * 4, 'c'),
        TString(1027, 'd'),
    };

    TConfig::Get()->UseAbortableResponse = true;
    TConfig::Get()->RetryInterval = TDuration::MilliSeconds(1);
    TConfig::Get()->ReadRetryCount = 5;

    {
        auto writer = client->CreateTableWriter<TNode>(
            TRichYPath(workingDir + "/table").Schema(TTableSchema()
                .AddColumn("filename", VT_STRING, SO_ASCENDING)
                .AddColumn("part_index", VT_INT64, SO_ASCENDING)
                .AddColumn("data", VT_STRING)));

        for (size_t i = 0; i != testDataParts.size(); ++i) {
            TNode row;
            row["filename"] = "myfile_big";
            row["part_index"] = static_cast<i64>(i);
            row["data"] = testDataParts[i];
            writer->AddRow(row);
        }

        {
            TNode row;
            row["filename"] = "myfile_small";
            row["part_index"] = 0;
            row["data"] = "small";
            writer->AddRow(row);
        }

        writer->Finish();
    }

    {
        auto outage = TAbortableHttpResponse::StartOutage("/read_blob_table", TOutageOptions().LengthLimit(3));
        auto reader = client->CreateBlobTableReader(workingDir + "/table", {"myfile_small"});
        EXPECT_EQ(reader->ReadAll(), "small");
    }

    TString expected;
    for (const auto& part : testDataParts) {
        expected += part;
    }
    {
        auto outage = TAbortableHttpResponse::StartOutage(
            "/read_blob_table",
            TOutageOptions().LengthLimit(16 * 1024 * 1024));
        auto reader = client->CreateBlobTableReader(workingDir + "/table", {"myfile_big"});
        EXPECT_EQ(reader->ReadAll(), expected);
    }
    {
        auto outage = TAbortableHttpResponse::StartOutage(
            "/read_blob_table",
            TOutageOptions().LengthLimit(1 * 1024 * 1024));
        auto reader = client->CreateBlobTableReader(workingDir + "/table", {"myfile_big"});
        EXPECT_EQ(reader->ReadAll(), expected);
    }
}

TEST(TBlobTableIOTest, WrongPartSize)
{
    const std::vector<TString> testDataParts = {
        TString(1024 * 1024 * 4, 'a'),
        TString(1027, 'd'),
    };

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    {
        auto writer = client->CreateTableWriter<TNode>(
            TRichYPath(workingDir + "/table").Schema(TTableSchema()
                .AddColumn("filename", VT_STRING, SO_ASCENDING)
                .AddColumn("part_index", VT_INT64, SO_ASCENDING)
                .AddColumn("data", VT_STRING)));

        for (size_t i = 0; i != testDataParts.size(); ++i) {
            TNode row;
            row["filename"] = "myfile_big";
            row["part_index"] = static_cast<i64>(i);
            row["data"] = testDataParts[i];
            writer->AddRow(row);
        }

        writer->Finish();
    }


    auto readFile = [&] (ui64 partSize) {
        auto reader = client->CreateBlobTableReader(workingDir + "/table", {"myfile_big"}, TBlobTableReaderOptions().PartSize(partSize));
        reader->ReadAll();
    };
    readFile(4 * 1024 * 1024); // no exception
    EXPECT_THROW(readFile(100500), yexception);
}

TEST(TBlobTableIOTest, TableReaderReadError_YT_12822) {
    SKIP_IF_RPC();

    class TRetryConfigProvider : public IRetryConfigProvider {
        public:
            TRetryConfig CreateRetryConfig() override {
                return {TDuration::MilliSeconds(1)};
            }
    };
    TTestFixture fixture(TCreateClientOptions().RetryConfigProvider(MakeIntrusive<TRetryConfigProvider>()));

    TConfig::Get()->UseAbortableResponse = true;
    TConfig::Get()->RetryInterval = TDuration::MilliSeconds(100);
    TConfig::Get()->RetryCount = Max<int>();
    TConfig::Get()->ReadRetryCount = Max<int>();

    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto testTable = workingDir + "/table";

    {
        auto writer = client->CreateTableWriter<TNode>(testTable);
        for (int i = 0; i != 1000; ++i) {
            writer->AddRow(TNode()("foo", "bar"));
        }
        writer->Finish();
    }

    auto outage = TAbortableHttpResponse::StartOutage("/read_table", TOutageOptions().LengthLimit(3));
    try {
        auto reader = client->CreateTableReader<TNode>(testTable);
        for (const auto& cursor : *reader) {
            Y_UNUSED(cursor);
        }
        FAIL() << "Expected exception!!!!";
    } catch (std::exception& ex) {
        // it's ok
    }
}

////////////////////////////////////////////////////////////////////////////////

TTableSchema CreateSchemaForTypeConversion()
{
    return TTableSchema()
        .Strict(true)
        .AddColumn(TColumnSchema().Name("String").Type(VT_STRING))
        .AddColumn(TColumnSchema().Name("Int64").Type(VT_INT64))
        .AddColumn(TColumnSchema().Name("Uint64").Type(VT_UINT64))
        .AddColumn(TColumnSchema().Name("Double").Type(VT_DOUBLE));
}

template <typename TRow>
void CheckRowAfterWriting(
    const TFormatHints& hints,
    const TRow& writtenRow,
    const TRow& expectedRow)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    auto writer = client->CreateTableWriter<TRow>(
        TRichYPath(workingDir + "/table").Schema(CreateSchemaForTypeConversion()),
        TTableWriterOptions().FormatHints(hints));
    writer->AddRow(writtenRow);
    writer->Finish();

    auto reader = client->CreateTableReader<TRow>(workingDir + "/table");
    EXPECT_TRUE(reader->IsValid());
    EXPECT_EQ(reader->GetRow(), expectedRow);
    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}

template <typename TRow>
void WriteRowAndAssertException(
    const TFormatHints& hints,
    const TRow& row)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();

    auto writer = client->CreateTableWriter<TRow>(
        TRichYPath(workingDir + "/table").Schema(CreateSchemaForTypeConversion()),
        TTableWriterOptions().FormatHints(hints));
    writer->AddRow(row);
    EXPECT_THROW(writer->Finish(), TErrorResponse);
}

TEST(TTableIOEnableTypeConversionTest, AllToStringNode)
{
    CheckRowAfterWriting(
        TFormatHints().EnableAllToStringConversion(true),
        TNode()("String", 123),
        TNode()("String", "123")("Int64", TNode::CreateEntity())("Uint64", TNode::CreateEntity())("Double", TNode::CreateEntity()));

    WriteRowAndAssertException(
        TFormatHints().EnableAllToStringConversion(false),
        TNode()("String", 123));
}

TEST(TTableIOEnableTypeConversionTest, StringToAllNode)
{
    CheckRowAfterWriting(
        TFormatHints().EnableStringToAllConversion(true),
        TNode()("Int64", "-123")("Uint64", "45")("Double", "3.14"),
        TNode()("String", TNode::CreateEntity())("Int64", -123)("Uint64", ui64(45))("Double", 3.14));

    WriteRowAndAssertException(
        TFormatHints().EnableStringToAllConversion(false),
        TNode()("Int64", "-123"));
}

TEST(TTableIOEnableTypeConversionTest, IntegralTypeNode)
{
    CheckRowAfterWriting(
        TFormatHints().EnableIntegralTypeConversion(true),
        TNode()("Int64", ui64(123))("Uint64", 45),
        TNode()("String", TNode::CreateEntity())("Int64", 123)("Uint64", ui64(45))("Double", TNode::CreateEntity()));

    WriteRowAndAssertException(
        TFormatHints().EnableIntegralTypeConversion(false),
        TNode()("Int64", 123u));
}

TEST(TTableIOEnableTypeConversionTest, IntegralToDoubleNode)
{
    CheckRowAfterWriting(
        TFormatHints().EnableIntegralToDoubleConversion(true),
        TNode()("Int64", 123)("Uint64", ui64(45))("Double", 3),
        TNode()("String", TNode::CreateEntity())("Int64", 123)("Uint64", ui64(45))("Double", 3.0));

    WriteRowAndAssertException(
        TFormatHints().EnableIntegralToDoubleConversion(false),
        TNode()("Double", 123));

}

TEST(TTableIOEnableTypeConversionTest, AllNode)
{
    CheckRowAfterWriting(
        TFormatHints().EnableTypeConversion(true),
        TNode()("String", 178)("Int64", "-123")("Uint64", "45")("Double", 3),
        TNode()("String", "178")("Int64", -123)("Uint64", ui64(45))("Double", 3.0));

    WriteRowAndAssertException(
        TFormatHints().EnableTypeConversion(false),
        TNode()("String", 178));
}
//}

////////////////////////////////////////////////////////////////////////////////

TString SerializeProto(const Message& row)
{
    TString data = SerializeProtoToString(row);
    auto len = static_cast<ui32>(data.size());
    auto lenStr = TString(reinterpret_cast<char*>(&len), sizeof(len));
    auto dataWithLen = lenStr + TString(data);
    return dataWithLen;
}

TEST(TStreamReadersTest, Protobuf)
{
    TUrlRow row;
    row.set_host("http://www.example.com");
    row.set_path("/");
    row.set_http_code(302);

    auto data = SerializeProto(row);
    auto stream = TMemoryInput(data);
    auto reader = CreateTableReader<TUrlRow>(&stream);

    EXPECT_TRUE(reader->IsValid());
    {
        const auto& row = reader->GetRow();
        EXPECT_EQ(row.host(), "http://www.example.com");
        EXPECT_EQ(row.path(), "/");
        EXPECT_EQ(row.http_code(), 302);
    }
    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}

TEST(TStreamReadersTest, ProtobufMultiTableHetero)
{
    TUrlRow row1;
    row1.set_host("http://www.example.com");
    row1.set_path("/");
    row1.set_http_code(302);

    TRowVer1 row2;
    row2.set_string_1("String");
    row2.set_uint32_2(32);

    TUrlRow row3;
    row3.set_host("http://www.example.com");
    row3.set_path("/");
    row3.set_http_code(302);

    auto data = SerializeProto(row1) +
        "\xFF\xFF\xFF\xFF" + TString("\x01\x00\x00\x00", 4) + // Table index
        SerializeProto(row2) +
        SerializeProto(row2) +
        "\xFF\xFF\xFF\xFF" + TString("\x02\x00\x00\x00", 4) + // Table index
        SerializeProto(row3);

    auto stream = TMemoryInput(data);
    auto reader = CreateProtoMultiTableReader<TUrlRow, TRowVer1, TUrlRow>(&stream);

    static_assert(std::is_same_v<
        std::remove_reference_t<decltype(*reader)>,
        TTableReader<TProtoOneOf<TUrlRow, TRowVer1>>
    >);

    EXPECT_TRUE(reader->IsValid());
    {
        EXPECT_EQ(static_cast<int>(reader->GetTableIndex()), 0);
        const auto& row = reader->GetRow<TUrlRow>();
        EXPECT_EQ(row.host(), "http://www.example.com");
        EXPECT_EQ(row.path(), "/");
        EXPECT_EQ(row.http_code(), 302);
    }
    reader->Next();

    EXPECT_TRUE(reader->IsValid());
    {
        EXPECT_EQ(static_cast<int>(reader->GetTableIndex()), 1);
        const auto& row = reader->GetRow<TRowVer1>();
        EXPECT_EQ(row.string_1(), "String");
        EXPECT_EQ(row.uint32_2(), static_cast<ui32>(32));
    }
    reader->Next();

    EXPECT_TRUE(reader->IsValid());
    {
        EXPECT_EQ(static_cast<int>(reader->GetTableIndex()), 1);
        const auto& row = reader->GetRow<TRowVer1>();
        EXPECT_EQ(row.string_1(), "String");
        EXPECT_EQ(row.uint32_2(), static_cast<ui32>(32));
    }
    reader->Next();

    EXPECT_TRUE(reader->IsValid());
    {
        EXPECT_EQ(static_cast<int>(reader->GetTableIndex()), 2);
        const auto& row = reader->GetRow<TUrlRow>();
        EXPECT_EQ(row.host(), "http://www.example.com");
        EXPECT_EQ(row.path(), "/");
        EXPECT_EQ(row.http_code(), 302);
    }
    reader->Next();

    EXPECT_TRUE(!reader->IsValid());
}

TEST(TStreamReadersTest, ProtobufMultiTableHomo)
{
    TUrlRow row;
    row.set_host("http://www.example.com");
    row.set_path("/");
    row.set_http_code(302);

    auto data = SerializeProto(row) +
        "\xFF\xFF\xFF\xFF" + TString("\x01\x00\x00\x00", 4) + // Table index
        SerializeProto(row) +
        SerializeProto(row) +
        "\xFF\xFF\xFF\xFF" + TString("\x02\x00\x00\x00", 4) + // Table index
        SerializeProto(row);

    auto stream = TMemoryInput(data);
    auto reader = CreateProtoMultiTableReader<TUrlRow>(&stream, 3);

    for (auto expectedIndex : TVector<int>{0, 1, 1, 2}) {
        EXPECT_TRUE(reader->IsValid());
        EXPECT_EQ(static_cast<int>(reader->GetTableIndex()), expectedIndex);
        const auto& row = reader->GetRow();
        EXPECT_EQ(row.host(), "http://www.example.com");
        EXPECT_EQ(row.path(), "/");
        EXPECT_EQ(row.http_code(), 302);
        reader->Next();
    }
}

TEST(TStreamReadersTest, Yson)
{
    auto data = "{x=1;y=2};{x=2;y=3}";

    auto stream = TMemoryInput(data);
    auto reader = CreateTableReader<TNode>(&stream);

    EXPECT_TRUE(reader->IsValid());
    {
        EXPECT_EQ(static_cast<int>(reader->GetTableIndex()), 0);
        const auto& row = reader->GetRow();
        EXPECT_EQ(row["x"].AsInt64(), 1);
        EXPECT_EQ(row["y"].AsInt64(), 2);
    }
    reader->Next();

    EXPECT_TRUE(reader->IsValid());
    {
        EXPECT_EQ(static_cast<int>(reader->GetTableIndex()), 0);
        const auto& row = reader->GetRow();
        EXPECT_EQ(row["x"].AsInt64(), 2);
        EXPECT_EQ(row["y"].AsInt64(), 3);
    }
    reader->Next();

    EXPECT_TRUE(!reader->IsValid());
}

////////////////////////////////////////////////////////////////////////////////

class TTablePartitionNodeReaderTest
    : public ::testing::TestWithParam<TNodeReaderParam>
{
public:
    static constexpr int PartitionCount = 1;
};

void SimplePartition(bool strictSchema, const TGetTablePartitionsOptions& options)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = CreatePath(workingDir, strictSchema);
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        writer->AddRow(TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
        writer->Finish();
    }

    auto cookies = client->GetTablePartitions({path}, options);
    EXPECT_EQ(std::ssize(cookies.Partitions), TTablePartitionNodeReaderTest::PartitionCount);

    auto cookie = cookies.Partitions[0].Cookie;
    EXPECT_TRUE(cookie);

    auto reader = client->CreateTablePartitionReader<TNode>(*cookie);

    EXPECT_TRUE(reader->IsValid());
    EXPECT_EQ(reader->GetRow(), TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}

TEST_P(TTablePartitionNodeReaderTest, SimplePartition)
{
    const auto& param = GetParam();
    const static auto options = TGetTablePartitionsOptions()
        .PartitionMode(ETablePartitionMode::Ordered)
        .DataWeightPerPartition(1)
        .MaxPartitionCount(TTablePartitionNodeReaderTest::PartitionCount)
        .EnableCookies(true);

    TConfigSaverGuard configGuard;
    TConfig::Get()->NodeReaderFormat = param.Format;

    SimplePartition(param.StrictSchema, options);
}

INSTANTIATE_TEST_SUITE_P(
    NodePartitionReader,
    TTablePartitionNodeReaderTest,
    ::testing::Values(
        TNodeReaderParam(ENodeReaderFormat::Yson, /*StrictSchema*/ false),
        TNodeReaderParam(ENodeReaderFormat::Yson, /*StrictSchema*/ true),
        TNodeReaderParam(ENodeReaderFormat::Skiff, /*StrictSchema*/ true)));

TEST(TTablePartitionTest, RowRangeCookies)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    TRichYPath path(fixture.GetWorkingDir() + "/table");
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        for (int index = 0; index < 6; ++index) {
            writer->AddRow(TNode()("value", index));
        }
        writer->Finish();
    }

    // The ranges overlap and are out of order. The empty range also gets a cookie.
    path.AddRange(TReadRange::FromRowIndices(2, 5))
        .AddRange(TReadRange::FromRowIndices(1, 1))
        .AddRange(TReadRange::FromRowIndices(0, 3));
    const auto options = TGetTablePartitionsOptions()
        .PartitionMode(ETablePartitionMode::Ordered)
        .EnableCookies(true)
        .FetchCookieNodeDescriptors(true);
    const auto result = client->GetTablePartitions({path}, options);

    ASSERT_EQ(result.Partitions.size(), path.GetRangesView().size());
    for (int index = 0; index < std::ssize(result.Partitions); ++index) {
        const auto& partition = result.Partitions[index];
        const auto& range = path.GetRange(index);
        ASSERT_EQ(partition.TableRanges.size(), 1u);
        ASSERT_EQ(partition.TableRanges.front().GetRangesView().size(), 1u);
        EXPECT_EQ(partition.TableRanges.front().GetRange(0), range);

        const auto start = *range.LowerLimit_.RowIndex_;
        const auto end = *range.UpperLimit_.RowIndex_;
        EXPECT_EQ(partition.AggregateStatistics.RowCount, end - start);
        ASSERT_TRUE(partition.Cookie);
        auto reader = client->CreateTablePartitionReader<TNode>(*partition.Cookie);
        for (auto rowIndex = start; rowIndex < end; ++rowIndex) {
            ASSERT_TRUE(reader->IsValid());
            EXPECT_EQ(reader->GetRow()["value"].AsInt64(), rowIndex);
            reader->Next();
        }
        EXPECT_FALSE(reader->IsValid());
    }
}

TEST(TTablePartitionFetchDescriptorsTest, ReadPartition)
{
    static const auto partitionCount = 1;

    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto workingDir = fixture.GetWorkingDir();
    auto path = CreatePath(workingDir, /*strictSchema*/ true);
    {
        auto writer = client->CreateTableWriter<TNode>(path);
        writer->AddRow(TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
        writer->Finish();
    }

    static const auto options = TGetTablePartitionsOptions()
        .PartitionMode(ETablePartitionMode::Ordered)
        .DataWeightPerPartition(1)
        .MaxPartitionCount(partitionCount)
        .EnableCookies(true)
        .FetchCookieNodeDescriptors(true);

    auto cookies = client->GetTablePartitions({path}, options);
    EXPECT_EQ(std::ssize(cookies.Partitions), partitionCount);

    auto cookie = cookies.Partitions[0].Cookie;
    EXPECT_TRUE(cookie);

    auto reader = client->CreateTablePartitionReader<TNode>(*cookie);

    EXPECT_TRUE(reader->IsValid());
    EXPECT_EQ(reader->GetRow(), TNode()("key1", "value1")("key2", "value2")("key3", "value3"));
    reader->Next();
    EXPECT_TRUE(!reader->IsValid());
}
