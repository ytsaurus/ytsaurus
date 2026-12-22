#include "yql_ytflow_test_utils.h"

#include <yt/yql/providers/ytflow/job/yql_ytflow_utils.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <util/generic/hash_set.h>
#include <util/generic/map.h>

#include <utility>


namespace NYql::NYtflow {
namespace {

using namespace NYT::NFlow;

using NTest::MakeSchema;

TComputationStreamSpecStoragePtr MakeStreamSpecStorage(
    const THashMap<TStreamId, NYT::NTableClient::TTableSchemaPtr>& schemas)
{
    THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>> streamSpecs;
    i64 specId = 0;

    for (const auto& [streamId, schema] : schemas) {
        auto spec = NYT::New<TStreamSpec>();
        spec->Schema = schema;
        streamSpecs[streamId].emplace(TStreamSpecId(specId++), std::move(spec));
    }

    return NYT::New<TComputationStreamSpecStorage>(
        NYT::New<TStreamSpecs>(streamSpecs),
        /*groupBySchema*/ nullptr,
        /*converterCache*/ nullptr);
}

TEST(TYtflowOutputInfos, GroupsStreamsAndAcceptsSchemasEqualByContent)
{
    const TStreamId first("first");
    const TStreamId second("second");
    const TStreamId third("third");
    auto firstSchema = MakeSchema("value", NYT::NTableClient::EValueType::Uint64);
    auto secondSchema = MakeSchema("value", NYT::NTableClient::EValueType::Uint64);
    auto thirdSchema = MakeSchema("other", NYT::NTableClient::EValueType::String);
    ASSERT_NE(firstSchema.Get(), secondSchema.Get());

    auto storage = MakeStreamSpecStorage({
        {first, firstSchema},
        {second, secondSchema},
        {third, thirdSchema},
    });

    auto outputs = BuildOutputInfosByOutputIndex({{first, "0"}, {second, "0"}, {third, "1"}}, *storage);

    ASSERT_EQ(2, outputs.size());
    auto sharedOutputIt = outputs.find(0);
    ASSERT_NE(outputs.end(), sharedOutputIt);
    const auto& sharedOutput = sharedOutputIt->second;
    ASSERT_EQ(2, sharedOutput.size());
    THashSet<TStreamId> streamIds;
    for (const auto& [streamId, schema] : sharedOutput) {
        streamIds.insert(streamId);
        EXPECT_EQ(storage->GetSchema(streamId), schema);
    }
    EXPECT_EQ((THashSet<TStreamId>{first, second}), streamIds);

    auto thirdOutputIt = outputs.find(1);
    ASSERT_NE(outputs.end(), thirdOutputIt);
    ASSERT_EQ(1, thirdOutputIt->second.size());
    EXPECT_EQ(third, thirdOutputIt->second.front().StreamId);
    EXPECT_EQ(thirdSchema, thirdOutputIt->second.front().Schema);
}

TEST(TYtflowOutputInfos, RejectsDifferentSchemasForOneOutput)
{
    const TStreamId first("first");
    const TStreamId second("second");
    auto storage = MakeStreamSpecStorage({
        {first, MakeSchema("value", NYT::NTableClient::EValueType::Uint64)},
        {second, MakeSchema("other", NYT::NTableClient::EValueType::String)},
    });

    EXPECT_ANY_THROW(BuildOutputInfosByOutputIndex({{first, "0"}, {second, "0"}}, *storage));
}

TEST(TYtflowOutputInfos, RejectsInvalidOutputIndex)
{
    const TStreamId stream("output");
    auto storage = MakeStreamSpecStorage({
        {stream, MakeSchema("value", NYT::NTableClient::EValueType::Uint64)},
    });

    EXPECT_ANY_THROW(BuildOutputInfosByOutputIndex({{stream, "not-an-index"}}, *storage));
}

TEST(TYtflowOutputInfos, RejectsUnknownStream)
{
    auto storage = MakeStreamSpecStorage({});

    EXPECT_ANY_THROW(BuildOutputInfosByOutputIndex({{TStreamId("unknown"), "0"}}, *storage));
}

TEST(TYtflowOutputInfos, AcceptsEmptyOutputs)
{
    auto storage = MakeStreamSpecStorage({});

    EXPECT_TRUE(BuildOutputInfosByOutputIndex({}, *storage).empty());
}

} // namespace
} // namespace NYql::NYtflow
