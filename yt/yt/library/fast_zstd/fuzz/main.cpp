#define ZSTD_STATIC_LINKING_ONLY

#include <yt/yt/library/fast_zstd/decoder.h>

#include <library/cpp/yt/assert/assert.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <util/generic/size_literals.h>

#include <cstring>
#include <exception>
#include <vector>

namespace {

////////////////////////////////////////////////////////////////////////////////

size_t DecompressWithLibzstd(const std::vector<char>& input, std::vector<char>* output)
{
    static auto* Context = [] {
        auto* context = ZSTD_createDCtx();
        YT_VERIFY(context && !ZSTD_isError(ZSTD_DCtx_setParameter(context, ZSTD_d_forceIgnoreChecksum, ZSTD_d_ignoreChecksum)));
        return context;
    }();
    return ZSTD_decompressDCtx(Context, output->data(), output->size(), input.data(), input.size());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const ui8* data, size_t size)
{
    using namespace NYT::NFastZstd;
    if (!IsSupported()) {
        return 0;
    }
    static const auto Decoder = CreateFastZstdDecoder();
    std::vector<char> input(reinterpret_cast<const char*>(data), reinterpret_cast<const char*>(data) + size);
    auto contentSize = TryGetContentSize({input.data(), input.size()});
    if (!contentSize || *contentSize > 8_MBs) {
        return 0;
    }
    std::vector<char> actual(*contentSize + OutputPadding);
    i64 actualSize = 0;
    try {
        actualSize = Decoder->Decode({input.data(), input.size()}, {actual.data(), actual.size()});
    } catch (const std::exception&) {
        return 0;
    }
    std::vector<char> expected(*contentSize);
    auto expectedSize = DecompressWithLibzstd(input, &expected);
    YT_VERIFY(!ZSTD_isError(expectedSize) && static_cast<i64>(expectedSize) == actualSize && (actualSize == 0 || std::memcmp(actual.data(), expected.data(), actualSize) == 0));
    return 0;
}
