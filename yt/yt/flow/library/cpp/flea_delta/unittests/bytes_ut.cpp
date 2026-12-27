#include <yt/yt/flow/library/cpp/flea_delta/output.h>
#include <yt/yt/flow/library/cpp/flea_delta/private.h>

#include <yt/yt/flow/library/cpp/flea_delta/unittests/proto/current.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <library/cpp/yt/error/error.h>

#include <util/random/fast.h>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

void CheckBytes(std::string_view base, std::string_view value)
{
    if (base == value) {
        return;
    }
    const auto body = EncodeBytes(base, value, MaxValueSize);
    ASSERT_FALSE(body.empty());
    TOutput out(value.size());
    DecodeBytes(base, body, out);
    ASSERT_EQ(std::move(out).Take(), value);
    if (!value.empty()) {
        TOutput shortOutput(value.size() - 1);
        EXPECT_THROW(DecodeBytes(base, body, shortOutput), TErrorException);
    }
}

TEST(TFleaDeltaBytesTest, BoundaryEdits)
{
    CheckBytes("", "abc");
    CheckBytes("abc", "");
    CheckBytes("x", "y");
    CheckBytes("repeat repeat abc", "abc repeat repeat");
    CheckBytes("0abcdefg0123456789aaaa", "abcdefg0aaaa0123456789aaaa");
    CheckBytes(std::string(4096, 'x'), std::string(4096, 'y'));

    std::string base;
    std::string value;
    for (int i = 0; i < 65536; ++i) {
        base.push_back(static_cast<char>(i));
        value.push_back(static_cast<char>(i + (i % 5) - 2));
    }
    CheckBytes(base, value);
}

TEST(TFleaDeltaBytesTest, MatchAcrossIndexWidths)
{
    TFastRng64 rng(1553);
    for (ui32 size : {65535, 65536}) {
        std::string base(size, 0);
        for (auto& ch : base) {
            ch = static_cast<char>(rng.GenRand());
        }
        const auto value = base.substr(size / 2) + base.substr(0, size / 2);
        CheckBytes(base, value);
        EXPECT_LT(EncodeBytes(base, value, MaxValueSize).size(), 64u);
        const auto alternative = EncodeBytes(base, value, 512, {.Descriptor = NTest::TCurrent::descriptor()});
        ASSERT_FALSE(alternative.empty());
        EXPECT_LT(alternative.size(), 64u);
    }
}

TEST(TFleaDeltaBytesTest, DenseOffsetsWrapAndChangeSign)
{
    TFastRng64 rng(1204);
    std::string base(2048, 0);
    std::string value;
    for (size_t i = 0; i < base.size(); ++i) {
        base[i] = static_cast<char>(rng.GenRand());
        const int offset = i < 1024 ? 5 : -3;
        value.push_back(static_cast<char>(base[i] + offset + (i % 41 == 0 ? 128 : 0)));
    }
    CheckBytes(base, value);
    EXPECT_LT(EncodeBytes(base, value, MaxValueSize).size(), base.size() / 4);
}

TEST(TFleaDeltaBytesTest, RandomEdits)
{
    TFastRng64 rng(3107);
    for (size_t i = 0; i < 5000; ++i) {
        SCOPED_TRACE(i);
        const ui32 alphabet = 1u << (1 + i % 8);
        std::string base(rng.Uniform(640), 0);
        for (auto& ch : base) {
            ch = static_cast<char>(rng.Uniform(alphabet));
        }

        auto value = base;
        for (size_t j = 0; j <= i % 13; ++j) {
            const auto pos = rng.Uniform(value.size() + 1);
            const auto len = rng.Uniform(17);
            switch (rng.Uniform(4)) {
                case 0:
                    value.erase(pos, len);
                    break;
                case 1:
                    value.insert(pos, base.substr(rng.Uniform(base.size() + 1), len));
                    break;
                case 2:
                    value.insert(pos, len, static_cast<char>(rng.Uniform(alphabet)));
                    break;
                default:
                    value.replace(pos, len, len, static_cast<char>(rng.GenRand()));
            }
        }
        CheckBytes(base, value);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
