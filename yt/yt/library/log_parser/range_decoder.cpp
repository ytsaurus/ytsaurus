#include "range_decoder.h"

#include <library/cpp/yt/assert/assert.h>

#include <library/cpp/yt/error/error.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <util/generic/buffer.h>
#include <util/generic/size_literals.h>

#include <util/stream/zlib.h>

#include <algorithm>
#include <exception>
#include <iterator>
#include <optional>
#include <utility>
#include <vector>

namespace NYT::NLogParser {

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr i64 DecodeChunkSize = 256 << 10;

class TZstdDecoder
    : public IInputStream
{
public:
    TZstdDecoder(IInputStream* input, size_t bufferSize)
        : Input_(input)
        , Context_(ZSTD_createDStream(), ZSTD_freeDStream)
        , Buffer_(bufferSize)
    {
        THROW_ERROR_EXCEPTION_IF(!Context_, "Failed to allocate Zstd decoder");
        YT_VERIFY(bufferSize > 0);
    }

private:
    IInputStream* const Input_;
    const std::unique_ptr<ZSTD_DStream, decltype(&ZSTD_freeDStream)> Context_;
    TBuffer Buffer_;
    size_t Offset_ = 0;
    bool FrameComplete_ = true;

    size_t DoRead(void* buffer, size_t length) final
    {
        ZSTD_outBuffer output{
            .dst = buffer,
            .size = length,
            .pos = 0,
        };
        ZSTD_inBuffer input{
            .src = Buffer_.Data(),
            .size = Buffer_.Size(),
            .pos = Offset_,
        };
        while (output.pos < output.size) {
            if (input.pos == input.size) {
                input.size = Input_->Read(Buffer_.Data(), Buffer_.Capacity());
                Buffer_.Resize(input.size);
                input.pos = 0;
                if (input.size == 0 && FrameComplete_) {
                    break;
                }
            }

            auto previousOutputPosition = output.pos;
            auto result = ZSTD_decompressStream(Context_.get(), &output, &input);
            if (ZSTD_isError(result)) {
                THROW_ERROR_EXCEPTION("Zstd decompression failed: %v",
                    ZSTD_getErrorName(result));
            }
            FrameComplete_ = result == 0;
            if (input.size == 0 && output.pos == previousOutputPosition) {
                THROW_ERROR_EXCEPTION_IF(!FrameComplete_, "Incomplete block");
                break;
            }
        }
        Offset_ = input.pos;
        return output.pos;
    }
};

//! An input stream over a fixed byte range [start, end) of a file.
class TFileRangeInput
    : public IInputStream
{
public:
    TFileRangeInput(const TFile& file, i64 start, i64 end, bool recoverTruncatedTail)
        : File_(file)
        , End_(end)
        , RecoverTruncatedTail_(recoverTruncatedTail)
        , Position_(start)
    { }

    i64 GetPosition() const
    {
        return Position_;
    }

private:
    const TFile& File_;
    const i64 End_;
    const bool RecoverTruncatedTail_;

    i64 Position_;

    size_t DoRead(void* buf, size_t length) override
    {
        if (Position_ >= End_) {
            return 0;
        }
        i64 toRead = std::min<i64>(length, End_ - Position_);
        i64 bytesRead = File_.Pread(buf, toRead, Position_);
        Position_ += bytesRead;
        if (bytesRead < toRead && !RecoverTruncatedTail_) {
            THROW_ERROR_EXCEPTION("Unexpected end of input at offset %v", Position_);
        }
        return bytesRead;
    }
};

std::unique_ptr<IInputStream> CreateDecompressor(
    EInputCodec codec,
    IInputStream* raw,
    bool recoverTruncatedTail)
{
    switch (codec) {
        case EInputCodec::Uncompressed:
            return nullptr;
        case EInputCodec::Zstd:
            return OpenZstdDecoder(raw, /*bufferSize*/ 8_KB);
        case EInputCodec::Gzip: {
            auto decoder = std::make_unique<TZLibDecompress>(raw, ZLib::GZip);
            decoder->SetRequireCompleteStreams(!recoverTruncatedTail);
            return decoder;
        }
    }
    YT_ABORT();
}

class TDecodedRangeInput
    : public IInputStream
{
public:
    TDecodedRangeInput(
        EInputCodec codec,
        const TFile& file,
        i64 start,
        i64 end,
        bool recoverTruncatedTail)
        : Raw_(file, start, end, recoverTruncatedTail)
        , Decoder_(CreateDecompressor(codec, &Raw_, recoverTruncatedTail))
    { }

    i64 GetInputPosition() const
    {
        return Raw_.GetPosition();
    }

private:
    TFileRangeInput Raw_;
    const std::unique_ptr<IInputStream> Decoder_;

    size_t DoRead(void* buffer, size_t length) final
    {
        return Decoder_ ? Decoder_->Read(buffer, length) : Raw_.Read(buffer, length);
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<IInputStream> OpenZstdDecoder(IInputStream* input, size_t bufferSize)
{
    return std::make_unique<TZstdDecoder>(input, bufferSize);
}

std::unique_ptr<IInputStream> OpenDecodedRange(
    EInputCodec codec,
    const TFile& file,
    i64 start,
    i64 end)
{
    return std::make_unique<TDecodedRangeInput>(codec, file, start, end, /*recoverTruncatedTail*/ true);
}

void DecodeRangeWhile(
    EInputCodec codec,
    const TFile& file,
    i64 start,
    i64 end,
    const std::function<bool(TStringBuf)>& textConsumer,
    const TDecodeOptions& options)
{
    if (start >= end) {
        return;
    }

    const auto onRead = options.OnRead ? options.OnRead : [] (TReadCallback readCallback) {
        readCallback();
    };
    auto readChunk = [&] (TDecodedRangeInput& decoder, void* data, size_t size) {
        std::optional<size_t> bytesDecoded;
        onRead([&] () -> i64 {
            auto inputPosition = decoder.GetInputPosition();
            try {
                bytesDecoded = decoder.Read(data, size);
            } catch (const TFileError&) {
                throw;
            } catch (const std::exception&) {
                if (!options.RecoverTruncatedTail) {
                    throw;
                }
            }
            return decoder.GetInputPosition() - inputPosition;
        });
        return bytesDecoded;
    };
    auto checkStopped = [&] {
        return options.StopChecker && options.StopChecker();
    };
    std::vector<char> buffer(DecodeChunkSize);
    i64 cleanBytes = 0;
    bool truncated = false;
    {
        TDecodedRangeInput decoder(codec, file, start, end, options.RecoverTruncatedTail);
        while (!checkStopped()) {
            auto read = readChunk(decoder, buffer.data(), buffer.size());
            if (!read) {
                truncated = true;
                break;
            }
            if (*read == 0 || checkStopped() || !textConsumer(TStringBuf(buffer.data(), *read))) {
                return;
            }
            cleanBytes += static_cast<i64>(*read);
        }
    }
    if (!truncated || checkStopped()) {
        return;
    }

    // Recover the tail the throwing read discarded: replay the bytes already
    // delivered (without re-delivering them), then read the remainder one byte
    // at a time so the last decodable byte arrives before the decoder raises.
    TDecodedRangeInput decoder(codec, file, start, end, options.RecoverTruncatedTail);
    i64 skipped = 0;
    while (skipped < cleanBytes && !checkStopped()) {
        i64 want = std::min<i64>(std::ssize(buffer), cleanBytes - skipped);
        size_t read = readChunk(decoder, buffer.data(), want).value_or(0);
        if (read == 0) {
            return;
        }
        skipped += static_cast<i64>(read);
    }
    char byte;
    while (!checkStopped() && readChunk(decoder, &byte, sizeof(byte)).value_or(0) != 0) {
        if (checkStopped() || !textConsumer(TStringBuf(&byte, 1))) {
            return;
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NLogParser
