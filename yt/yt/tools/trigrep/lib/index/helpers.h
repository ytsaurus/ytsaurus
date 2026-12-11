#pragma once

#include "private.h"

#include <util/generic/strbuf.h>

#include <util/system/unaligned_mem.h>

#include <array>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

constexpr int BitsPerLineFingerprint = 8;
constexpr ui32 LineFingerprintMask = 0xff;

TLineFingerprint GetLineFingerprint(TStringBuf line);

TPosting MakePosting(ui32 blockIndex, TLineFingerprint lineFingerprint);
ui32 BlockIndexFromPosting(TPosting posting);
TLineFingerprint LineFingerprintFromPosting(TPosting posting);

//! Assumes 4 (!) bytes are readable.
TTrigram ReadTrigram(const char* src);
TTrigram PackTrigram(const char* data);
std::array<char, 3> UnpackTrigram(TTrigram trigram);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex

#define HELPERS_INL_H_
#include "helpers-inl.h"
#undef HELPERS_INL_H_
