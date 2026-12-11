#ifndef HELPERS_INL_H_
#error "Direct inclusion of this file is not allowed, include helpers.h"
// For the sake of sane code completion.
#include "helpers.h"
#endif

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

inline TPosting MakePosting(ui32 blockIndex, TLineFingerprint lineFingerprint)
{
    return (blockIndex << BitsPerLineFingerprint) | lineFingerprint;
}

inline ui32 BlockIndexFromPosting(TPosting posting)
{
    return posting >> BitsPerLineFingerprint;
}

inline TLineFingerprint LineFingerprintFromPosting(TPosting posting)
{
    return posting & LineFingerprintMask;
}

inline TTrigram ReadTrigram(const char* src)
{
    return ReadUnaligned<TTrigram>(src) & 0xffffff;
}

inline TTrigram PackTrigram(const char* data)
{
    return static_cast<ui8>(data[0]) |
        (static_cast<TTrigram>(static_cast<ui8>(data[1])) << 8) |
        (static_cast<TTrigram>(static_cast<ui8>(data[2])) << 16);
}

inline std::array<char, 3> UnpackTrigram(TTrigram trigram)
{
    return {
        static_cast<char>(trigram & 0xff),
        static_cast<char>((trigram >> 8) & 0xff),
        static_cast<char>(trigram >> 16),
    };
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
