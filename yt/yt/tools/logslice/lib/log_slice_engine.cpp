#include "log_slice_engine.h"

#include "time_parser.h"

#include <library/cpp/streams/zstd/zstd.h>

#include <library/cpp/yt/error/error.h>

#include <library/cpp/yt/assert/assert.h>

#include <util/generic/size_literals.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>

#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/stream/zlib.h>

#include <util/system/shellcommand.h>

#include <algorithm>
#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <vector>

namespace NYT::NLogSlice {

////////////////////////////////////////////////////////////////////////////////

namespace {

//! Magic number that starts every zstd data frame. A zstd log is a sequence of
//! such data frames interleaved with 32-byte skippable "sync tag" frames; the
//! streaming decoder transparently skips the latter.
constexpr TStringBuf ZstdFrameMagic = TStringBuf("\x28\xb5\x2f\xfd", 4);

//! Magic number that starts every gzip member. A gzip log is a sequence of
//! independent gzip members (each carrying its own block size in a "YT" extra
//! subfield); the decompressor concatenates them transparently.
constexpr TStringBuf GzipMemberMagic = TStringBuf("\x1f\x8b", 2);

//! Upper bound on how many bytes we read while probing a candidate block start
//! for its first timestamp. The first decompressed bytes always appear well
//! within this prefix.
constexpr i64 ProbeLimit = 1 << 20;

//! Upper bound on how far past a position a plain-text probe looks for a timestamped line.
constexpr i64 LineProbeLimit = 1_MB;

//! Upper bound on how far past a position a compressed probe looks for a frame whose
//! head is timestamped; a YT log frame holds at most a few megabytes of text.
constexpr i64 FrameProbeLimit = 16_MB;

//! Upper bound on how much decoded text we read from a block's head: enough for
//! its leading "Logging started" lines and the timestamp of the line after them.
constexpr i64 HeadProbeLimit = 4_KB;

//! The message of the event a log writer puts first into a file it opens.
constexpr TStringBuf LogStartMessage = "Logging started";
constexpr TStringBuf JsonLogStartField = R"("message":"Logging started)";
constexpr TStringBuf YsonLogStartField = R"("message"="Logging started)";

//! Window used when scanning the file for a boundary marker.
constexpr i64 ScanWindowSize = 1 << 20;

//! Buffer size for the final decode pass.
constexpr i64 DecodeChunkSize = 256 << 10;

TString ReadFileRange(TFile& file, i64 offset, i64 size)
{
    TString buffer;
    buffer.ReserveAndResize(size);
    i64 done = 0;
    while (done < size) {
        size_t read = file.Pread(buffer.begin() + done, size - done, offset + done);
        if (read == 0) {
            break;
        }
        done += static_cast<i64>(read);
    }
    buffer.resize(done);
    return buffer;
}

bool IsLogStartLine(TStringBuf line)
{
    if (line.StartsWith('{')) {
        return line.Contains(JsonLogStartField) || line.Contains(YsonLogStartField);
    }

    TStringBuf message = line;
    message.NextTok('\t');
    message.NextTok('\t');
    message.NextTok('\t');
    return message.StartsWith(LogStartMessage);
}

void EmitIfInRange(TStringBuf line, TInstant from, TInstant to, IOutputStream& output)
{
    auto instant = ParseLogLineTime(line);
    if (!instant) {
        return;
    }
    if (*instant < from || *instant > to) {
        return;
    }
    output.Write(line.data(), line.size());
    output.Write('\n');
}

////////////////////////////////////////////////////////////////////////////////

//! An input stream over a fixed byte range [start, end) of a file.
class TFileRangeInput
    : public IInputStream
{
public:
    TFileRangeInput(TFile& file, i64 start, i64 end)
        : File_(file)
        , Position_(start)
        , End_(end)
    { }

private:
    TFile& File_;
    i64 Position_;
    const i64 End_;

    size_t DoRead(void* buf, size_t length) override
    {
        if (Position_ >= End_) {
            return 0;
        }
        size_t toRead = std::min<i64>(length, End_ - Position_);
        size_t read = File_.Pread(buf, toRead, Position_);
        Position_ += static_cast<i64>(read);
        return read;
    }
};

//! A trivial pass-through used as the "decoder" for plain-text logs.
class TPassThroughInput
    : public IInputStream
{
public:
    explicit TPassThroughInput(IInputStream* underlying)
        : Underlying_(underlying)
    { }

private:
    IInputStream* const Underlying_;

    size_t DoRead(void* buf, size_t length) override
    {
        return Underlying_->Read(buf, length);
    }
};

////////////////////////////////////////////////////////////////////////////////

//! Base for all engines: binary-searches over format-specific block boundaries to
//! locate the slice and then decodes only the overlapping byte range.
/*!
 *  Subclasses provide three format-specific operations:
 *    - FindBlockAtOrAfter: the first timestamped block at or after a position;
 *    - FindLastBlock: the last timestamped block before a position;
 *    - MakeDecoder: how to turn a raw byte range into a decompressed stream.
 *
 *  A compressed block is found by its magic number and validated by decoding its
 *  head (see TryDecodeBlockInfo), which both rejects spurious matches inside
 *  compressed data and yields the per-block timestamp the binary search needs.
 *  A plain-text block is a line. A probe looks at most LineProbeLimit bytes ahead
 *  for a line and FrameProbeLimit bytes for a frame. A probe that gives up that way
 *  counts as older than any key, so a stretch without timestamps, such as lines of
 *  an older format, is searched past. The end search first counts it as newer than
 *  the key, so it finds a window's end before such a stretch.
 */
class TBlockSliceEngine
    : public ILogSliceEngine
{
public:
    void Slice(TFile& file, TInstant from, TInstant to, TDuration seekMargin, IOutputStream& output) final
    {
        auto range = FindRange(file, from, to, seekMargin);
        if (!range || range->second <= range->first) {
            return;
        }

        DecodeAndFilter(file, range->first, range->second, from, to, output);
    }

    std::optional<std::pair<i64, i64>> FindRange(TFile& file, TInstant from, TInstant to, TDuration seekMargin) final
    {
        i64 fileSize = file.GetLength();
        if (fileSize == 0) {
            return std::pair<i64, i64>(0, 0);
        }

        auto firstBlock = FindBlockAtOrAfter(file, /*pos*/ 0, fileSize);
        auto lastBlock = FindLastBlock(file, /*endPos*/ fileSize, fileSize);
        if (!firstBlock && !lastBlock) {
            return std::nullopt;
        }

        i64 startOffset = FindStartOffset(file, fileSize, from - seekMargin, to + seekMargin, firstBlock);
        i64 endOffset = FindEndOffset(file, fileSize, startOffset, to + seekMargin, lastBlock);
        return std::pair(startOffset, std::max(startOffset, endOffset));
    }

    void Decode(TFile& file, i64 start, i64 end, const std::function<void(TStringBuf)>& consumer) final
    {
        if (start >= end) {
            return;
        }
        DecodeRange(file, start, end, [&] (const char* data, size_t size) {
            consumer(TStringBuf(data, size));
        });
    }

    std::optional<std::pair<TInstant, TInstant>> GetTimeRange(TFile& file) final
    {
        i64 fileSize = file.GetLength();
        if (fileSize == 0) {
            return std::nullopt;
        }

        auto first = FindFirstBlock(file, fileSize);
        if (!first) {
            return std::nullopt;
        }

        // The last log line lives in the physically last decodable block. Find
        // that block directly by scanning backward from the end of the file for
        // a boundary marker, one probe reach at a time -- no need to walk the
        // whole file or binary-search.
        std::optional<TBlockInfo> lastBlock;
        for (i64 endPos = fileSize; !lastBlock && endPos > first->Offset; endPos -= GetProbeReach()) {
            lastBlock = FindLastBlock(file, endPos, fileSize);
        }
        auto last = DecodeLastTime(file, lastBlock.value_or(*first).Offset, fileSize);

        return std::make_pair(first->FirstTime, last.value_or(first->FirstTime));
    }

    std::optional<TInstant> FindFirstTime(TFile& file) final
    {
        i64 fileSize = file.GetLength();
        if (fileSize == 0) {
            return std::nullopt;
        }

        auto first = FindFirstBlock(file, fileSize);
        return first ? std::optional(first->FirstTime) : std::nullopt;
    }

protected:
    struct TBlockInfo
    {
        i64 Offset = 0;
        TInstant FirstTime;
        std::optional<TInstant> LogStartTime;
    };

    //! The first timestamped block starting at or after [pos], or null if the probe finds none.
    virtual std::optional<TBlockInfo> FindBlockAtOrAfter(TFile& file, i64 pos, i64 fileSize) = 0;

    //! The physically last timestamped block starting before [endPos], or null if the probe finds none.
    virtual std::optional<TBlockInfo> FindLastBlock(TFile& file, i64 endPos, i64 fileSize) = 0;

    //! Wraps a raw byte stream into a stream of decompressed log text.
    virtual std::unique_ptr<IInputStream> MakeDecoder(IInputStream* raw) = 0;

    //! How far past its position a probe looks for a block before it gives up.
    virtual i64 GetProbeReach() const
    {
        return FrameProbeLimit;
    }

    //! The block of [head], the text starting at [offset]. Its first time is the
    //! earlier of its leading "Logging started" line and the first line after it,
    //! since lines queued before the log was opened follow that line but are
    //! stamped earlier. Returns null if [head] does not start with a timestamped line.
    static std::optional<TBlockInfo> ParseBlockHead(TStringBuf head, i64 offset)
    {
        std::optional<TInstant> logStartTime;
        TStringBuf rest = head;
        while (!rest.empty()) {
            TStringBuf line = rest.NextTok('\n');
            if (line.empty()) {
                continue;
            }

            auto time = ParseLogLineTime(line);
            if (IsLogStartLine(line)) [[unlikely]] {
                if (!logStartTime) {
                    logStartTime = time;
                }
            } else if (time) {
                return TBlockInfo{
                    .Offset = offset,
                    .FirstTime = std::min(*time, logStartTime.value_or(*time)),
                    .LogStartTime = logStartTime,
                };
            } else {
                break;
            }
        }

        if (logStartTime) {
            return TBlockInfo{
                .Offset = offset,
                .FirstTime = *logStartTime,
                .LogStartTime = logStartTime,
            };
        }

        return std::nullopt;
    }

    //! The first block starting within the probe reach at or after [pos] that starts
    //! with [magic] and decodes into a timestamped line, or null if none.
    std::optional<TBlockInfo> FindFramedBlockAtOrAfter(TFile& file, i64 pos, i64 fileSize, TStringBuf magic)
    {
        i64 cursor = std::max<i64>(pos, 0);
        i64 scanEnd = std::min<i64>(cursor + GetProbeReach() + std::ssize(magic) - 1, fileSize);
        while (cursor < scanEnd) {
            auto candidate = FindBytes(file, cursor, scanEnd, magic);
            if (!candidate) {
                break;
            }
            if (auto block = TryDecodeBlockInfo(file, *candidate, fileSize)) {
                return block;
            }
            cursor = *candidate + 1;
        }
        return std::nullopt;
    }

    //! The physically last block starting within the probe reach before [endPos] that
    //! starts with [magic] and decodes into a timestamped line, located by scanning
    //! backward. Returns null if none.
    std::optional<TBlockInfo> FindLastFramedBlock(TFile& file, i64 endPos, i64 fileSize, TStringBuf magic)
    {
        i64 begin = std::max<i64>(endPos - GetProbeReach(), 0);
        while (endPos > begin) {
            auto candidate = FindBytesBackward(file, begin, std::min<i64>(endPos + std::ssize(magic) - 1, fileSize), magic);
            if (!candidate) {
                break;
            }
            if (auto block = TryDecodeBlockInfo(file, *candidate, fileSize)) {
                return block;
            }
            // Spurious marker (or undecodable tail): keep looking before it.
            endPos = *candidate;
        }
        return std::nullopt;
    }

    //! Scans the file for the next occurrence of [pattern] at or after [pos] that
    //! ends by [end].
    static std::optional<i64> FindBytes(TFile& file, i64 pos, i64 end, TStringBuf pattern)
    {
        i64 overlap = static_cast<i64>(pattern.size()) - 1;
        i64 scan = std::max<i64>(pos, 0);
        while (scan < end) {
            i64 length = std::min<i64>(ScanWindowSize, end - scan);
            TString window = ReadFileRange(file, scan, length);
            size_t idx = TStringBuf(window).find(pattern);
            if (idx != TStringBuf::npos) {
                return scan + static_cast<i64>(idx);
            }
            if (length < ScanWindowSize) {
                break;
            }
            scan += ScanWindowSize - overlap;
        }
        return std::nullopt;
    }

    //! Scans the file for the last occurrence of [pattern] that lies within
    //! [begin, endPos), i.e. the boundary nearest the end of that range. Mirrors
    //! FindBytes but walks the file backward window by window.
    static std::optional<i64> FindBytesBackward(TFile& file, i64 begin, i64 endPos, TStringBuf pattern)
    {
        i64 overlap = static_cast<i64>(pattern.size()) - 1;
        i64 scanEnd = endPos;
        while (scanEnd > begin) {
            i64 length = std::min<i64>(ScanWindowSize, scanEnd - begin);
            i64 scanStart = scanEnd - length;
            TString window = ReadFileRange(file, scanStart, length);
            size_t idx = TStringBuf(window).rfind(pattern);
            if (idx != TStringBuf::npos) {
                return scanStart + static_cast<i64>(idx);
            }

            if (scanStart == begin) {
                break;
            }
            // Overlap with the just-scanned window so a pattern straddling the
            // boundary is not missed.
            scanEnd = scanStart + overlap;
        }
        return std::nullopt;
    }

private:
    //! Decodes the head of the block supposedly starting at [offset] (see
    //! ParseBlockHead). Returns null if the bytes there do not decode into a
    //! timestamped line (which is how spurious boundary matches are rejected).
    std::optional<TBlockInfo> TryDecodeBlockInfo(TFile& file, i64 offset, i64 fileSize)
    {
        i64 end = std::min<i64>(offset + ProbeLimit, fileSize);
        TFileRangeInput raw(file, offset, end);

        std::unique_ptr<IInputStream> decoder;
        try {
            decoder = MakeDecoder(&raw);
        } catch (const std::exception&) {
            return std::nullopt;
        }

        TString head;
        char buffer[256];
        while (std::ssize(head) < HeadProbeLimit) {
            size_t read = 0;
            try {
                read = decoder->Read(buffer, sizeof(buffer));
            } catch (const std::exception&) {
                break;
            }
            if (read == 0) {
                break;
            }
            head.append(buffer, read);
        }

        return ParseBlockHead(head, offset);
    }

    //! The first block of the file. When the head has none within the probe reach but
    //! the tail has one, the file starts with lines of another format, and the first
    //! block is binary-searched for past them.
    std::optional<TBlockInfo> FindFirstBlock(TFile& file, i64 fileSize)
    {
        auto firstBlock = FindBlockAtOrAfter(file, /*pos*/ 0, fileSize);
        if (firstBlock || GetProbeReach() >= fileSize) {
            return firstBlock;
        }

        auto lastBlock = FindLastBlock(file, /*endPos*/ fileSize, fileSize);
        if (!lastBlock) {
            return std::nullopt;
        }

        if (auto block = FindBlockAtOrAfter(file, FindFirstPositionAfter(file, fileSize, TInstant::Zero()), fileSize)) {
            return block;
        }

        return lastBlock;
    }

    //! The first position whose probe finds a block with the first timestamp > [key],
    //! or [fileSize] if none. A probe that finds no block counts as one finding a
    //! block before every key when its reach ends before the end of the file, so a
    //! stretch without timestamps is searched past, and as one after every key
    //! otherwise, since no block follows it.
    i64 FindFirstPositionAfter(TFile& file, i64 fileSize, TInstant key)
    {
        return *std::ranges::partition_point(std::views::iota(i64{0}, fileSize), [&] (i64 pos) {
            auto block = FindBlockAtOrAfter(file, pos, fileSize);
            return block ? block->FirstTime <= key : fileSize - pos > GetProbeReach();
        });
    }

    //! Start of the last block before the first one stamped after [startKey], or of
    //! the head block when it begins with a "Logging started" line within
    //! [startKey, endKey]; 0 when the first block starts after [startKey], or that
    //! last block is missing or is stamped after [startKey] too.
    i64 FindStartOffset(
        TFile& file,
        i64 fileSize,
        TInstant startKey,
        TInstant endKey,
        const std::optional<TBlockInfo>& firstBlock)
    {
        if (firstBlock && firstBlock->FirstTime > startKey) {
            return 0;
        }

        auto startBlock = FindLastBlock(file, FindFirstPositionAfter(file, fileSize, startKey), fileSize);
        if (!startBlock || startBlock->FirstTime > startKey) {
            return 0;
        }

        bool startsLogInWindow = firstBlock &&
            firstBlock->Offset < startBlock->Offset &&
            firstBlock->LogStartTime &&
            *firstBlock->LogStartTime >= startKey &&
            *firstBlock->LogStartTime <= endKey;

        return startsLogInWindow ? firstBlock->Offset : startBlock->Offset;
    }

    //! [fileSize] when the last block's first timestamp is <= [key]; otherwise the
    //! offset of the first block whose first timestamp is > [key], or [fileSize].
    i64 FindEndOffset(
        TFile& file,
        i64 fileSize,
        i64 startOffset,
        TInstant key,
        const std::optional<TBlockInfo>& lastBlock)
    {
        if (lastBlock && lastBlock->FirstTime <= key) {
            return fileSize;
        }

        if (auto block = FindBlockRightAfter(file, startOffset, fileSize, key)) {
            return block->Offset;
        }

        auto block = FindBlockAtOrAfter(file, FindFirstPositionAfter(file, fileSize, key), fileSize);
        return block ? block->Offset : fileSize;
    }

    //! The first block at or after [begin] with the first timestamp > [key], found by
    //! a search that stops at a stretch without timestamps; null unless the block
    //! before it has the first timestamp <= [key], which makes it the first such block.
    std::optional<TBlockInfo> FindBlockRightAfter(TFile& file, i64 begin, i64 fileSize, TInstant key)
    {
        i64 position = *std::ranges::partition_point(std::views::iota(begin, fileSize), [&] (i64 pos) {
            auto block = FindBlockAtOrAfter(file, pos, fileSize);
            return block && block->FirstTime <= key;
        });

        auto block = FindBlockAtOrAfter(file, position, fileSize);
        if (!block) {
            return std::nullopt;
        }

        auto previousBlock = FindLastBlock(file, block->Offset, fileSize);
        return previousBlock && previousBlock->FirstTime <= key ? block : std::nullopt;
    }

    //! Decodes [startOffset, endOffset) and feeds the decoded bytes, in order, to
    //! [sink] (invoked as sink(const char*, size_t)), recovering as much of a
    //! truncated tail as possible. Shared by every decode path so they stay
    //! byte-for-byte consistent.
    /*!
     *  The streaming decoders raise on a premature end (an actively written log
     *  ends mid-block) and discard the output of the very read that hit it -- which
     *  is exactly the final, most interesting line. To match what `zstd -dc` emits
     *  we decode twice on truncation: the first pass delivers everything that
     *  decodes cleanly, the second replays that prefix silently and then drains the
     *  now-isolated final chunk one byte at a time so no decodable byte is lost. A
     *  cleanly terminated range (the common case) finishes in the first pass.
     */
    template <class TSink>
    void DecodeRange(TFile& file, i64 startOffset, i64 endOffset, const TSink& sink)
    {
        i64 cleanBytes = 0;
        bool truncated = false;
        {
            TFileRangeInput raw(file, startOffset, endOffset);
            std::unique_ptr<IInputStream> decoder = MakeDecoder(&raw);
            std::vector<char> buffer(DecodeChunkSize);
            while (true) {
                size_t read = 0;
                try {
                    read = decoder->Read(buffer.data(), buffer.size());
                } catch (const TFileError&) {
                    throw;
                } catch (const std::exception&) {
                    truncated = true;
                    break;
                }
                if (read == 0) {
                    break;
                }
                sink(buffer.data(), read);
                cleanBytes += static_cast<i64>(read);
            }
        }
        if (!truncated) {
            return;
        }

        // Recover the tail the throwing read discarded: replay the bytes already
        // delivered (without re-delivering them), then read the remainder one byte
        // at a time so the last decodable byte arrives before the decoder raises.
        TFileRangeInput raw(file, startOffset, endOffset);
        std::unique_ptr<IInputStream> decoder = MakeDecoder(&raw);
        std::vector<char> buffer(DecodeChunkSize);
        auto tryRead = [&] (char* data, size_t size) -> size_t {
            try {
                return decoder->Read(data, size);
            } catch (const TFileError&) {
                throw;
            } catch (const std::exception&) {
                // Reached the premature end again: stop with what was recovered.
                return 0;
            }
        };
        i64 skipped = 0;
        while (skipped < cleanBytes) {
            i64 want = std::min<i64>(std::ssize(buffer), cleanBytes - skipped);
            size_t read = tryRead(buffer.data(), want);
            if (read == 0) {
                return;
            }
            skipped += static_cast<i64>(read);
        }
        char byte;
        while (tryRead(&byte, 1) != 0) {
            sink(&byte, 1);
        }
    }

    void DecodeAndFilter(
        TFile& file,
        i64 startOffset,
        i64 endOffset,
        TInstant from,
        TInstant to,
        IOutputStream& output)
    {
        TString carry;
        DecodeRange(file, startOffset, endOffset, [&] (const char* data, size_t size) {
            TStringBuf chunk(data, size);
            while (true) {
                size_t newline = chunk.find('\n');
                auto room = static_cast<size_t>(MaxLineLength - std::ssize(carry));
                carry.append(chunk.substr(0, std::min(newline, room)));
                if (newline == TStringBuf::npos) {
                    break;
                }
                EmitIfInRange(TStringBuf(carry), from, to, output);
                carry.clear();
                chunk = chunk.substr(newline + 1);
            }
        });

        if (!carry.empty()) {
            EmitIfInRange(TStringBuf(carry), from, to, output);
        }
    }

    //! Returns the timestamp of the last timestamped line in [text], searching for
    //! line breaks from the end. The very last line may be "broken" -- truncated
    //! mid-write so that its leading timestamp lacks the microseconds part -- in
    //! which case ParseLogLineTime rejects it and we fall back to the previous line.
    static std::optional<TInstant> FindLastLineTime(TStringBuf text)
    {
        size_t end = text.size();
        while (true) {
            size_t newline = (end == 0) ? TStringBuf::npos : text.rfind('\n', end - 1);
            size_t lineStart = (newline == TStringBuf::npos) ? 0 : newline + 1;
            if (auto instant = ParseLogLineTime(text.SubStr(lineStart, end - lineStart))) {
                return instant;
            }
            if (newline == TStringBuf::npos) {
                return std::nullopt;
            }
            end = newline;
        }
    }

    //! Decodes the last block and returns the timestamp of its last timestamped
    //! line, or null if there is none.
    std::optional<TInstant> DecodeLastTime(TFile& file, i64 startOffset, i64 fileSize)
    {
        TString text;
        DecodeRange(file, startOffset, fileSize, [&] (const char* data, size_t size) {
            text.append(data, size);
        });
        return FindLastLineTime(text);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TZstdSliceEngine
    : public TBlockSliceEngine
{
protected:
    std::optional<TBlockInfo> FindBlockAtOrAfter(TFile& file, i64 pos, i64 fileSize) override
    {
        return FindFramedBlockAtOrAfter(file, pos, fileSize, ZstdFrameMagic);
    }

    std::optional<TBlockInfo> FindLastBlock(TFile& file, i64 endPos, i64 fileSize) override
    {
        return FindLastFramedBlock(file, endPos, fileSize, ZstdFrameMagic);
    }

    std::unique_ptr<IInputStream> MakeDecoder(IInputStream* raw) override
    {
        return std::make_unique<TZstdDecompress>(raw);
    }
};

class TGzipSliceEngine
    : public TBlockSliceEngine
{
protected:
    std::optional<TBlockInfo> FindBlockAtOrAfter(TFile& file, i64 pos, i64 fileSize) override
    {
        return FindFramedBlockAtOrAfter(file, pos, fileSize, GzipMemberMagic);
    }

    std::optional<TBlockInfo> FindLastBlock(TFile& file, i64 endPos, i64 fileSize) override
    {
        return FindLastFramedBlock(file, endPos, fileSize, GzipMemberMagic);
    }

    std::unique_ptr<IInputStream> MakeDecoder(IInputStream* raw) override
    {
        return std::make_unique<TZLibDecompress>(raw, ZLib::GZip);
    }
};

class TPlainTextSliceEngine
    : public TBlockSliceEngine
{
protected:
    std::optional<TBlockInfo> FindBlockAtOrAfter(TFile& file, i64 pos, i64 fileSize) override
    {
        i64 start = std::max<i64>(pos, 0);
        for (i64 reach : {HeadProbeLimit, LineProbeLimit}) {
            i64 end = std::min(start + reach + HeadProbeLimit, fileSize);
            if (start >= end) {
                break;
            }
            i64 limit = end == fileSize ? end - start : reach;
            if (auto block = FindLineBlock(ReadFileRange(file, start, end - start), start, limit)) {
                return block;
            }
            if (end == fileSize) {
                break;
            }
        }
        return std::nullopt;
    }

    std::optional<TBlockInfo> FindLastBlock(TFile& file, i64 endPos, i64 fileSize) override
    {
        // Each line is a "block"; the candidates are the lines that start at most
        // LineProbeLimit bytes before [endPos], latest first. The empty line after a
        // terminating newline starts at the end of the file and is never one.
        i64 start = std::max<i64>(endPos - LineProbeLimit, 0);
        i64 readStart = std::max<i64>(start - 1, 0);
        TString window = ReadFileRange(file, readStart, std::min(endPos + HeadProbeLimit, fileSize) - readStart);
        TStringBuf text = window;
        auto parseLineAt = [&] (i64 lineStart) {
            return ParseBlockHead(text.substr(lineStart - readStart, HeadProbeLimit), lineStart);
        };
        for (auto searchEnd = static_cast<size_t>(endPos - 1 - readStart); searchEnd > 0;) {
            size_t newline = text.rfind('\n', searchEnd);
            if (newline == TStringBuf::npos) {
                break;
            }
            if (auto block = parseLineAt(readStart + static_cast<i64>(newline) + 1)) {
                return block;
            }
            searchEnd = newline;
        }
        return start == 0 ? parseLineAt(/*lineStart*/ 0) : std::nullopt;
    }

    std::unique_ptr<IInputStream> MakeDecoder(IInputStream* raw) override
    {
        return std::make_unique<TPassThroughInput>(raw);
    }

    i64 GetProbeReach() const override
    {
        return LineProbeLimit;
    }

private:
    //! The first timestamped line of [text], read from offset [start], that begins
    //! less than [limit] bytes past [start]. A probe rounds up to the next line start.
    static std::optional<TBlockInfo> FindLineBlock(TStringBuf text, i64 start, i64 limit)
    {
        size_t lineStart = 0;
        if (start > 0) {
            lineStart = text.find('\n');
            if (lineStart == TStringBuf::npos) {
                return std::nullopt;
            }
            ++lineStart;
        }
        while (lineStart < text.size() && static_cast<i64>(lineStart) < limit) {
            if (auto block = ParseBlockHead(text.substr(lineStart, HeadProbeLimit), start + lineStart)) {
                return block;
            }
            size_t newline = text.find('\n', lineStart);
            if (newline == TStringBuf::npos) {
                break;
            }
            lineStart = newline + 1;
        }
        return std::nullopt;
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

ECompressionCodec ParseCompressionCodec(TStringBuf name)
{
    if (name == "auto") {
        return ECompressionCodec::Auto;
    }
    if (name == "zstd" || name == "zst") {
        return ECompressionCodec::Zstd;
    }
    if (name == "gzip" || name == "gz") {
        return ECompressionCodec::Gzip;
    }
    if (name == "plain" || name == "plaintext" || name == "text" || name == "none" || name == "raw") {
        return ECompressionCodec::PlainText;
    }
    THROW_ERROR_EXCEPTION("Unknown compression codec %Qv (expected one of \"auto\", \"zstd\", \"gzip\", \"plain\")",
        name);
}

ECompressionCodec DetectCompressionCodec(TStringBuf fileName)
{
    if (fileName.EndsWith(".zst") || fileName.EndsWith(".zstd")) {
        return ECompressionCodec::Zstd;
    }
    if (fileName.EndsWith(".gz")) {
        return ECompressionCodec::Gzip;
    }
    return ECompressionCodec::PlainText;
}

std::vector<std::string> SplitCommandLine(TStringBuf line)
{
    std::vector<std::string> args;
    std::string current;
    bool inToken = false;
    enum { None, Single, Double } quote = None;

    for (size_t i = 0; i < line.size(); ++i) {
        char c = line[i];
        if (quote == Single) {
            if (c == '\'') {
                quote = None;
            } else {
                current.push_back(c);
            }
            continue;
        }
        if (quote == Double) {
            if (c == '"') {
                quote = None;
            } else if (c == '\\' && i + 1 < line.size() && (line[i + 1] == '"' || line[i + 1] == '\\')) {
                current.push_back(line[++i]);
            } else {
                current.push_back(c);
            }
            continue;
        }
        if (c == '\'') {
            quote = Single;
            inToken = true;
        } else if (c == '"') {
            quote = Double;
            inToken = true;
        } else if (c == '\\' && i + 1 < line.size()) {
            current.push_back(line[++i]);
            inToken = true;
        } else if (c == ' ' || c == '\t' || c == '\n') {
            if (inToken) {
                args.push_back(current);
                current.clear();
                inToken = false;
            }
        } else {
            current.push_back(c);
            inToken = true;
        }
    }

    if (quote != None) {
        THROW_ERROR_EXCEPTION("Unbalanced quote in grep argument string %Qv", line);
    }
    if (inToken) {
        args.push_back(current);
    }
    return args;
}

void FilterWithGrep(
    const std::vector<std::string>& grepArgs,
    const std::function<void(IOutputStream&)>& produce,
    IOutputStream& output)
{
    // TShellCommand requires TList<TString>; direct-init from std::string is fine.
    TList<TString> args(grepArgs.begin(), grepArgs.end());

    // Stream grep's stdin from [produce] and grep's stdout into [output] rather
    // than buffering the whole slice in memory: a multi-gigabyte log would
    // otherwise be materialized several times over and get the process OOM-killed
    // (SIGKILL, exit code 137). Async mode lets us feed grep's stdin from this
    // thread while a watcher thread drains grep's stdout into [output], so the two
    // pipes can never deadlock.
    TShellCommandOptions options;
    options.SetUseShell(false);
    options.SetAsync(true);
    options.PipeInput();
    options.SetOutputStream(&output);

    TShellCommand command("grep", args, options);
    command.Run();

    {
        TFileOutput grepInput(TFile(command.GetInputHandle().Release()));
        produce(grepInput);
        grepInput.Finish();
    }

    command.Wait();

    // grep exits 1 when nothing matched, which is not an error for us; only a
    // code of 2 or above (or a failure to launch) signals a real problem.
    auto exitCode = command.GetExitCode();
    if (command.GetStatus() == TShellCommand::SHELL_INTERNAL_ERROR ||
        (exitCode.Defined() && *exitCode >= 2))
    {
        THROW_ERROR_EXCEPTION("grep failed: %v", command.GetError());
    }
}

ILogSliceEnginePtr CreateLogSliceEngine(ECompressionCodec codec, TStringBuf fileName)
{
    if (codec == ECompressionCodec::Auto) {
        codec = DetectCompressionCodec(fileName);
    }
    switch (codec) {
        case ECompressionCodec::Zstd:
            return std::make_unique<TZstdSliceEngine>();
        case ECompressionCodec::Gzip:
            return std::make_unique<TGzipSliceEngine>();
        case ECompressionCodec::PlainText:
            return std::make_unique<TPlainTextSliceEngine>();
        case ECompressionCodec::Auto:
            break;
    }
    YT_ABORT();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NLogSlice
