#include <yt/yt/flow/library/cpp/flea_delta/columns.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <library/cpp/yt/error/error.h>

#include <util/random/fast.h>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

std::string Pack(std::initializer_list<ui64> values, ui32 width)
{
    TOutput bytes(MaxValueSize);
    for (auto v : values) {
        AppendNumber(bytes, v, width);
    }
    return std::move(bytes).Take();
}

TEST(TFleaDeltaColumnsTest, ReusePositionsAcrossDifferentRepresentations)
{
    struct TColumn
    {
        ui32 Width;
        std::string From;
        std::string To;
    };

    const TColumn columns[] = {
        {0, Pack({1, 200, 300, 400, 500}, 0), Pack({1, 201, 202, 300, 500}, 0)},
        {4, Pack({10, 11, 12, 13, 14}, 4), Pack({10, 0x7fc01234, 0x80000000, 12, 14}, 4)},
        {8, Pack({15, 16, 17, 18, 19}, 8), Pack({15, ~ui64{0}, 0, 17, 19}, 8)},
        {0, "", Pack({0, 127, 128, ~ui64{0}}, 0)},
        {4, Pack({0x3f800000}, 4), ""},
    };

    TColumns writer;
    TRangeWriter encoder(EMode::Fields);
    for (const auto& col : columns) {
        ASSERT_TRUE(writer.WriteArray(encoder, col.From, col.To, col.Width));
    }
    const auto body = std::move(encoder).Finish();
    TRangeReader decoder(body);
    TColumns reader;
    for (const auto& col : columns) {
        TOutput out(col.To.size());
        reader.ReadArray(decoder, out, col.From, col.Width);
        ASSERT_EQ(std::move(out).Take(), col.To);
    }
    decoder.Finish();
}

TEST(TFleaDeltaColumnsTest, SparseAndDensePositions)
{
    for (ui32 count : {2, 3, 5, 16, 63, 64, 65}) {
        for (ui32 width : {4, 8}) {
            for (ui32 step : {1, 2, 3, 4, 7, 64, 65}) {
                std::string base;
                std::string target;
                for (ui32 i = 0; i < count; ++i) {
                    base += Pack({i}, width);
                    const bool changed = (count - i - 1) % step == 0;
                    target += Pack({changed ? 1000 + i : i}, width);
                }
                TColumns writer;
                TRangeWriter encoder(EMode::Fields);
                ASSERT_TRUE(writer.WriteArray(encoder, base, target, width));
                const auto body = std::move(encoder).Finish();
                TRangeReader decoder(body);
                TColumns reader;
                TOutput out(target.size());
                reader.ReadArray(decoder, out, base, width);
                ASSERT_EQ(std::move(out).Take(), target);
                decoder.Finish();
            }
        }
    }
}

TEST(TFleaDeltaColumnsTest, ReplacesCellsSelectedByRowAndMask)
{
    for (ui32 count : {1u, 2u, 5u, 16u, 32u}) {
        const auto row = [] (ui32 i, ui32 v) {
            const auto word = Pack({v}, 4);
            if (i % 2) {
                return std::string("\x0d") + word;
            }
            return std::string("\x12\x07\x08\x01\x1d") + word;
        };
        for (ui32 mask : {1u, 1u << (count - 1), 0x55555555u, ~0u}) {
            std::string base;
            std::string target;
            ui32 changed = 0;
            for (ui32 i = 0; i < count; ++i) {
                const bool edit = mask & (1u << i);
                base += row(i, 0xfffffff0u - i);
                target += row(i, edit ? 17u : 0xfffffff0u - i);
                changed += edit;
            }
            const auto frame = EncodeColumn(base, target);
            ASSERT_FALSE(frame.empty());
            EXPECT_EQ(FrameMode(frame.front()), changed == 1 ? EMode::Row : EMode::Broadcast);
            TOutput out(target.size());
            DecodeColumn(base, frame, out);
            EXPECT_EQ(std::move(out).Take(), target);
            const auto patch = ComputePatch(base, target);
            ASSERT_TRUE(patch);
            EXPECT_LE(patch->size(), frame.size() + 1 + sizeof(ui64));
            EXPECT_EQ(ApplyPatch(base, patch, target.size()), target);
        }
    }
}

TEST(TFleaDeltaColumnsTest, ChecksTheProjectionBeforeUsingIt)
{
    const std::string row = std::string("\x0d") + Pack({0}, 4);
    const auto one = std::string("\x0d") + Pack({1}, 4);
    const auto two = std::string("\x0d") + Pack({2}, 4);
    ASSERT_TRUE(EncodeColumn(row + row, one + two).empty());
    ASSERT_TRUE(EncodeColumn(row, std::string("\x15") + Pack({0}, 4)).empty());
    ASSERT_TRUE(EncodeColumn(row, row).empty());

    TOutput out(64);
    EXPECT_THROW(DecodeColumn(row, EncodeCode(EMode::Broadcast, 1), out), TErrorException);
    EXPECT_THROW(DecodeColumn(row + row, EncodeCode(EMode::Broadcast, 0), out), TErrorException);
    EXPECT_THROW(DecodeColumn(row, EncodeCode(EMode::Row, 0xffffffffu), out), TErrorException);
    EXPECT_THROW(DecodeColumn("\x08\x01", EncodeCode(EMode::Row, 0), out), TErrorException);
    EXPECT_THROW(DecodeColumn("", EncodeCode(EMode::Row, 0), out), TErrorException);
}

TEST(TFleaDeltaColumnsTest, PreservesEveryBit)
{
    TFastRng64 random(1027);
    TFastRng64 expected(1027);
    TRangeWriter stream(EMode::Fields);
    TColumns writer;
    const ui32 widths[] = {0, 4, 8};
    for (ui32 i = 0; i < 10'000; ++i) {
        const auto width = widths[i % 3];
        const ui64 mask = width == 4 ? 0xffffffffu : ~ui64{0};
        const auto base = random.GenRand() & mask;
        const auto value = random.GenRand() & mask;
        writer.WriteNumber(stream, base, value, width);
    }
    const auto body = std::move(stream).Finish();
    TRangeReader decoder(body);
    TColumns reader;
    for (ui32 i = 0; i < 10'000; ++i) {
        const auto width = widths[i % 3];
        const ui64 mask = width == 4 ? 0xffffffffu : ~ui64{0};
        const auto base = expected.GenRand() & mask;
        const auto value = expected.GenRand() & mask;
        TOutput out(10);
        reader.ReadNumber(decoder, out, base, width);
        ASSERT_EQ(std::move(out).Take(), Pack({value}, width));
    }
    decoder.Finish();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
