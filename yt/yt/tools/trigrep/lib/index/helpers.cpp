#include "helpers.h"

#include <util/digest/city.h>

namespace NYT::NTrigrep::NIndex {

////////////////////////////////////////////////////////////////////////////////

TLineFingerprint GetLineFingerprint(TStringBuf line)
{
    return TLineFingerprint(CityHash64(line) & LineFingerprintMask);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIndex
