#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/python/yson/limited_yson_writer.h>

namespace NYT::NPython {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TLimitedYsonWriterTest, RawValueUpdatesOutputLimit)
{
    TLimitedYsonWriter writer(/*limit*/ 8, NYson::EYsonFormat::Text);

    writer.OnBeginMap();
    writer.OnKeyedItem("a");
    writer.OnRaw("\"123456\"", NYson::EYsonType::Node);
    writer.OnKeyedItem("b");
    writer.OnStringScalar("value");
    writer.OnEndMap();

    EXPECT_EQ("{\"a\"=\"123456\";}", writer.GetResult());
}

TEST(TLimitedYsonWriterTest, LongKeyDoesNotUnderflowValueLimit)
{
    TLimitedYsonWriter writer(/*limit*/ 4, NYson::EYsonFormat::Text);

    writer.OnBeginMap();
    writer.OnKeyedItem("long-key");
    writer.OnStringScalar("value");
    writer.OnEndMap();

    EXPECT_EQ("{\"lon\"=\"\";}", writer.GetResult());
}

TEST(TLimitedYsonWriterTest, RequiredMapAfterAttributesIsClosed)
{
    TLimitedYsonWriter writer(/*limit*/ 2, NYson::EYsonFormat::Text);

    writer.OnBeginAttributes();
    writer.OnKeyedItem("a");
    writer.OnStringScalar("value");
    writer.OnEndAttributes();
    writer.OnBeginMap();
    writer.OnEndMap();

    EXPECT_EQ("<\"a\"=\"\";>{}", writer.GetResult());
}

TEST(TLimitedYsonWriterTest, RequiredListAfterAttributesIsClosed)
{
    TLimitedYsonWriter writer(/*limit*/ 2, NYson::EYsonFormat::Text);

    writer.OnBeginAttributes();
    writer.OnKeyedItem("a");
    writer.OnStringScalar("value");
    writer.OnEndAttributes();
    writer.OnBeginList();
    writer.OnEndList();

    EXPECT_EQ("<\"a\"=\"\";>[]", writer.GetResult());
}

TEST(TLimitedYsonWriterTest, BufferedAndFlushedOutputHaveTheSameCutoff)
{
    for (auto format : {NYson::EYsonFormat::Text, NYson::EYsonFormat::Binary}) {
        for (int limit = 0; limit <= 256; ++limit) {
            TLimitedYsonWriter bufferedWriter(limit, format);
            TLimitedYsonWriter flushedWriter(limit, format);
            auto emit = [&] (auto callback) {
                callback(bufferedWriter);
                callback(flushedWriter);
                flushedWriter.GetResult();
            };

            emit([] (auto& writer) { writer.OnBeginAttributes(); });
            emit([] (auto& writer) { writer.OnKeyedItem("attr"); });
            emit([] (auto& writer) { writer.OnStringScalar("\n\t\"\\"); });
            emit([] (auto& writer) { writer.OnEndAttributes(); });
            emit([] (auto& writer) { writer.OnBeginMap(); });
            emit([] (auto& writer) { writer.OnKeyedItem("items"); });
            emit([] (auto& writer) { writer.OnBeginList(); });
            for (const auto& value : {std::string("\n\t\"\\"), std::string(128, 'a'), std::string("tail")}) {
                emit([] (auto& writer) { writer.OnListItem(); });
                emit([&] (auto& writer) { writer.OnStringScalar(value); });
            }
            emit([] (auto& writer) { writer.OnListItem(); });
            emit([] (auto& writer) { writer.OnRaw("[1;2;]", NYson::EYsonType::Node); });
            emit([] (auto& writer) { writer.OnEndList(); });
            emit([] (auto& writer) { writer.OnKeyedItem("tail"); });
            emit([] (auto& writer) { writer.OnInt64Scalar(42); });
            emit([] (auto& writer) { writer.OnEndMap(); });

            EXPECT_EQ(flushedWriter.GetResult(), bufferedWriter.GetResult())
                << "format: " << static_cast<int>(format) << ", limit: " << limit;
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NPython
