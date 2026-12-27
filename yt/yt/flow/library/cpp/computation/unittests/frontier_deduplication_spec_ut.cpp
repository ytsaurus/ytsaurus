#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow {
namespace {

using namespace NYson;
using namespace NYTree;
using namespace testing;

////////////////////////////////////////////////////////////////////////////////

//! A swift source feeds a transform, a swift map and the consumer; the consumer also reads both of them.
TPipelineSpecPtr MakePipelineSpec(TStringBuf consumerOptions, TStringBuf readerOptions = "", TStringBuf mapperOptions = "")
{
    auto yson = Format(R"##(
        {
            computations = {
                reader = {
                    computation_class_name = "NYT::NFlow::TSwiftPassthroughOrderedSourceComputation";
                    source_streams = {
                        random = { source_class_name = "NYT::NFlow::TRandomSource"; };
                    };
                    output_stream_ids = [ events ];
                    streams_dependency = { events = [ random ]; };
                    %v
                };
                transform = {
                    computation_class_name = "NYT::NFlow::TPassthroughComputation";
                    group_by_schema = [];
                    input_stream_ids = [ events ];
                    disable_frontier_deduplication = %%false;
                    output_stream_ids = [ transformed ];
                    streams_dependency = { transformed = [ events ]; };
                };
                mapper = {
                    computation_class_name = "NYT::NFlow::TSwiftPassthroughComputation";
                    group_by_schema = [];
                    input_stream_ids = [ events ];
                    disable_frontier_deduplication = %%false;
                    output_stream_ids = [ mapped ];
                    streams_dependency = { mapped = [ events ]; };
                    %v
                };
                consumer = {
                    computation_class_name = "NYT::NFlow::TPassthroughComputation";
                    group_by_schema = [];
                    input_stream_ids = [ events; transformed; mapped ];
                    %v
                };
            };
            streams = {
                events = { schema = []; };
                transformed = { schema = []; };
                mapped = { schema = []; };
            };
        }
    )##",
        readerOptions,
        mapperOptions,
        consumerOptions);
    return ConvertTo<TPipelineSpecPtr>(TYsonStringBuf(yson));
}

THashSet<TStreamId> GetFrontierStreams(const TPipelineSpecPtr& spec, TStringBuf computationId)
{
    return GetOrCrash(BuildExtendedPipelineSpec(spec)->Computations, TComputationId(computationId))
        ->FrontierDeduplicationInputStreamIds;
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFrontierDeduplicationSpecTest, DirectEdgesFromSourceOrderedProducersAreEligible)
{
    auto spec = MakePipelineSpec("input_deduplication = frontier_shadow;", "disable_frontier_deduplication = %false;");
    EXPECT_NO_THROW(ValidatePipelineSpec(spec, {}));
    EXPECT_EQ(GetFrontierStreams(spec, "consumer"), (THashSet<TStreamId>{TStreamId("events"), TStreamId("transformed")}));
    EXPECT_TRUE(GetFrontierStreams(spec, "transform").empty());
}

TEST(TFrontierDeduplicationSpecTest, EnforcingModeSkipsDefaultProducer)
{
    auto spec = MakePipelineSpec("input_deduplication = frontier;");
    EXPECT_NO_THROW(ValidatePipelineSpec(spec, {}));
    EXPECT_EQ(GetFrontierStreams(spec, "consumer"), (THashSet<TStreamId>{TStreamId("transformed")}));
}

TEST(TFrontierDeduplicationSpecTest, DisabledProducerFallsBack)
{
    auto spec = MakePipelineSpec("input_deduplication = frontier_shadow;", "disable_frontier_deduplication = %true;");
    EXPECT_EQ(GetFrontierStreams(spec, "consumer"), (THashSet<TStreamId>{TStreamId("transformed")}));
}

TEST(TFrontierDeduplicationSpecTest, DefaultModeHasNoFrontierStreams)
{
    EXPECT_TRUE(GetFrontierStreams(MakePipelineSpec(""), "consumer").empty());
}

TEST(TFrontierDeduplicationSpecTest, RejectsAtLeastOnceTransform)
{
    auto spec = MakePipelineSpec("input_deduplication = frontier_shadow; parameters = { processing_mode = at_least_once_consistent; };");
    EXPECT_THROW_THAT(
        ValidatePipelineSpec(spec, {}),
        testing::AllOf(HasSubstr("input_deduplication"), HasSubstr("processing_mode")));
}

TEST(TFrontierDeduplicationSpecTest, RejectsNonTransform)
{
    auto spec = MakePipelineSpec("", "", "input_deduplication = frontier_shadow;");
    EXPECT_THROW_THAT(
        ValidatePipelineSpec(spec, {}),
        testing::AllOf(HasSubstr("input_deduplication"), HasSubstr("mapper")));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
