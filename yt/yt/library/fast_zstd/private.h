#pragma once

#include <library/cpp/yt/misc/enum.h>

#include <util/generic/size_literals.h>

#include <util/system/compiler.h>
#include <util/system/types.h>

#include <cstddef>

#if defined(__x86_64__)
#define FAST_ZSTD_TARGET __attribute__((target("avx2,bmi,bmi2,lzcnt,ssse3")))
#else
#define FAST_ZSTD_TARGET
#endif

#if defined(__x86_64__) && defined(__linux__)
#define FAST_ZSTD_ENABLED 1
#else
#define FAST_ZSTD_ENABLED 0
#endif

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 FrameMagic = 0xFD2FB528;
constexpr ui32 SkippableMagic = 0x184D2A50;
constexpr size_t MaxBlockSize = 128_KB;
constexpr int MaxWindowLog = 31;
constexpr size_t LiteralPadding = 64;
constexpr size_t InPlaceLiteralPadding = 32;
constexpr int MaxHuffmanBits = 11;
constexpr i64 MaxCompressedInputSize = 4_MBs;

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EBlockType,
    ((Raw)(0))
    ((Rle)(1))
    ((Compressed)(2))
    ((Reserved)(3))
);

DEFINE_ENUM(ELiteralsType,
    ((Raw)(0))
    ((Rle)(1))
    ((Compressed)(2))
    ((Treeless)(3))
);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail
