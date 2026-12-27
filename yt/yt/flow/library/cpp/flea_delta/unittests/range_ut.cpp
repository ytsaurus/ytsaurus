#include <yt/yt/flow/library/cpp/flea_delta/range.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <library/cpp/yt/error/error.h>

#include <util/random/fast.h>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TFleaDeltaRangeTest, InterleavedAdaptiveAndUniformSymbols)
{
    for (ui64 seed = 0; seed != 32; ++seed) {
        const auto mode = seed % 2 ? EMode::Bytes : EMode::Fields;
        TRangeWriter out(mode);
        TModel<9, 96> encoder{7, 5, 1, 1, 3};
        TFastRng64 random(seed);
        const ui32 count = seed < 8 ? seed : 2048;
        for (ui32 i = 0; i < count; ++i) {
            const ui32 number = random.GenRand() & ((1u << (i % 29)) - 1);
            encoder.Integer(out, number);
            const ui32 width = i % 65;
            out.Bits(random.GenRand() & (width == 64 ? ~ui64{0} : (ui64{1} << width) - 1), width);
        }

        const auto frame = std::move(out).Finish();
        ASSERT_EQ(FrameMode(frame.front()), mode);
        TRangeReader in(frame);
        TModel<9, 96> decoder{7, 5, 1, 1, 3};
        TFastRng64 expected(seed);
        for (ui32 i = 0; i < count; ++i) {
            const ui32 number = expected.GenRand() & ((1u << (i % 29)) - 1);
            ASSERT_EQ(in.Bits(0, 0), 0u);
            ASSERT_EQ(decoder.Integer(in), number);
            const ui32 width = i % 65;
            ASSERT_EQ(in.Bits(0, width), expected.GenRand() & (width == 64 ? ~ui64{0} : (ui64{1} << width) - 1));
        }
        in.Finish();
    }
}

TEST(TFleaDeltaRangeTest, CommittingTrialsMatchesContinuousEncoding)
{
    for (auto mode : {EMode::Bytes, EMode::Fields}) {
        TRangeWriter reference(mode);
        TRangeWriter writer(mode);
        TFastRng64 rng(3097);
        for (int i = 0; i < 8192; ++i) {
            const ui32 n = 1 + rng.Uniform(500);
            const ui32 pos = rng.Uniform(n);
            const ui32 count = 1 + rng.Uniform(n - pos);
            auto trial = writer.Fork();
            trial.Write(pos, count, n);
            auto nested = trial.Fork();
            nested.Bits(255, 8);
            if (i % 3) {
                reference.Write(pos, count, n);
                if (i % 2) {
                    reference.Bits(255, 8);
                    trial.Commit(nested);
                }
                writer.Commit(trial);
            }
        }
        EXPECT_EQ(std::move(writer).Finish(), std::move(reference).Finish());
    }
}

TEST(TFleaDeltaRangeTest, RejectsOversizedLengthsAndMissingBytes)
{
    TRangeWriter out(EMode::Bytes);
    TModel<8> encoder;
    encoder.Symbol(out, 7);
    out.Bits(31, 5);
    const auto frame = std::move(out).Finish();

    TModel<8> decoder;
    TRangeReader in(frame);
    EXPECT_THROW(decoder.Integer(in), TErrorException);
    TRangeReader shortInput("\x80");
    EXPECT_THROW(shortInput.Bits(0, 64), TErrorException);
    TRangeReader longInput(
        "\x80"
        "extra bytes");
    EXPECT_THROW(longInput.Finish(), TErrorException);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
