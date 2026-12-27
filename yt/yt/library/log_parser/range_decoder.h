#pragma once

#include "public.h"

#include <util/generic/function_ref.h>

#include <util/stream/input.h>

#include <util/system/file.h>

#include <functional>
#include <memory>

namespace NYT::NLogParser {

////////////////////////////////////////////////////////////////////////////////

//! |input| must outlive the decoder.
std::unique_ptr<IInputStream> OpenZstdDecoder(
    IInputStream* input,
    size_t bufferSize);

//! Opens a decoder for the byte range [start, end). The file must outlive the stream.
std::unique_ptr<IInputStream> OpenDecodedRange(
    EInputCodec codec,
    const TFile& file,
    i64 start,
    i64 end);

//! Returns file bytes read, before decompression.
using TReadCallback = TFunctionRef<i64()>;

struct TDecodeOptions
{
    //! Wraps each decoded chunk read. Call |readCallback| once on the calling thread.
    std::function<void(TReadCallback readCallback)> OnRead;

    //! True stops decoding before delivering more text.
    std::function<bool()> StopChecker;

    //! Replay after a decoder read error to recover the last decodable bytes.
    bool RecoverTruncatedTail = true;
};

//! Decodes [start, end), stopping early if |textConsumer| returns false.
//! Each decoded chunk is valid during its callback.
void DecodeRangeWhile(
    EInputCodec codec,
    const TFile& file,
    i64 start,
    i64 end,
    const std::function<bool(TStringBuf)>& textConsumer,
    const TDecodeOptions& options = {});

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NLogParser
