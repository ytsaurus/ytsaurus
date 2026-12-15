#include "codec.h"

namespace NYT::NLogParser {

////////////////////////////////////////////////////////////////////////////////

EInputCodec DetectInputCodec(TStringBuf path)
{
    if (path.ends_with(DefaultZstdExtension) || path.ends_with(AlternateZstdExtension)) {
        return EInputCodec::Zstd;
    }
    if (path.ends_with(DefaultGzipExtension)) {
        return EInputCodec::Gzip;
    }
    return EInputCodec::Uncompressed;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NLogParser
