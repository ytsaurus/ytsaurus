#if defined(__clang__) && defined(__x86_64__)

    #include <util/system/types.h>

    #include <immintrin.h>
    #include <string_view>

    #pragma clang attribute push(__attribute__((target("avx2"))), apply_to = function)
    #define XXH_INLINE_ALL
    #define XXH_VECTOR XXH_AVX2
    #include <contrib/libs/xxhash/xxhash.h>

namespace NYT::NFleaDelta::NDetail {

ui64 ChecksumAVX2(std::string_view base, std::string_view frame, ui64 frameSeed)
{
    const ui64 seed = XXH3_64bits(base.data(), base.size());
    return XXH3_64bits_withSeed(frame.data(), frame.size(), seed ^ frameSeed);
}

} // namespace NYT::NFleaDelta::NDetail

    #pragma clang attribute pop

#endif
