#include "decoder.h"

#include "helpers.h"
#include "literals.h"
#include "private.h"
#include "sequences.h"

#include <library/cpp/yt/assert/assert.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <exception>
#include <limits>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TFrameHeader
{
    size_t HeaderSize = 0;
    ui64 ContentSize = 0;
    ui64 WindowSize = 0;
    bool HasChecksum = false;
};

TFrameHeader ParseFrameHeader(const ui8* data, size_t size)
{
    if (size < 6) {
        ThrowFailureException("frame header is truncated");
    }
    ui8 descriptor = data[4];
    int contentSizeFlag = descriptor >> 6;
    bool singleSegment = (descriptor >> 5) & 1;
    if ((descriptor >> 3) & 1) {
        ThrowFailureException("reserved frame header bit is set");
    }
    int dictionaryFlag = descriptor & 3;
    size_t position = 5;
    ui64 windowSize = 0;
    if (!singleSegment) {
        ui8 windowDescriptor = data[position++];
        int windowLog = 10 + (windowDescriptor >> 3);
        if (windowLog > MaxWindowLog) {
            ThrowFailureException("frame window is too large");
        }
        windowSize = 1ull << windowLog;
        windowSize += (windowSize >> 3) * (windowDescriptor & 7);
    }
    constexpr int DictionaryIdSizes[4] = {0, 1, 2, 4};
    int dictionaryIdSize = DictionaryIdSizes[dictionaryFlag];
    constexpr int ContentSizeSizes[4] = {0, 2, 4, 8};
    int contentSizeSize = contentSizeFlag == 0 && singleSegment ? 1 : ContentSizeSizes[contentSizeFlag];
    if (position + dictionaryIdSize + contentSizeSize > size) {
        ThrowFailureException("frame header is truncated");
    }
    ui32 dictionaryId = 0;
    for (int index = 0; index < dictionaryIdSize; ++index) {
        dictionaryId |= static_cast<ui32>(data[position + index]) << (8 * index);
    }
    if (dictionaryId != 0) {
        ThrowUnsupportedException("frame needs a dictionary");
    }
    position += dictionaryIdSize;
    if (contentSizeSize == 0) {
        ThrowUnsupportedException("frame does not declare its content size");
    }
    ui64 contentSize = 0;
    for (int index = 0; index < contentSizeSize; ++index) {
        contentSize |= static_cast<ui64>(data[position + index]) << (8 * index);
    }
    if (contentSizeSize == 2) {
        contentSize += 256;
    }
    position += contentSizeSize;
    return {
        .HeaderSize = position,
        .ContentSize = contentSize,
        .WindowSize = singleSegment ? contentSize : windowSize,
        .HasChecksum = static_cast<bool>((descriptor >> 2) & 1),
    };
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

#if FAST_ZSTD_ENABLED

namespace {

class TFastZstdDecoder final
    : public IFastZstdDecoder
{
public:
    i64 Decode(TRef input, TMutableRef output) override
    {
        if (input.Empty()) {
            return 0;
        }
        return static_cast<i64>(DecodeFrames(input.Begin(), input.Size(), output.Begin(), output.Size()));
    }

private:
    static constexpr int BlockRingSize = SequenceBufferCount;

    struct TBlock
    {
        TLiteralSection LiteralSection;
        TSequenceSection SequenceSection;
        TStringBuf Literals;
        int UnitSize = 0;
    };

    struct TFrame
    {
        const ui8* Data = nullptr;
        const ui8* End = nullptr;
        char* Output = nullptr;
        char* OutputStart = nullptr;
        char* OutputEnd = nullptr;
        size_t BlockSizeLimit = 0;
        bool LastHeaderRead = false;
        bool RawPending = false;
        EBlockType RawType = EBlockType::Raw;
        size_t RawSize = 0;
        int Parsed = 0;
        int LiteralsDecoded = 0;
        int Started = 0;
        int Executed = 0;
        std::array<int, 2> Lanes = {-1, -1};
    };

    TLiteralsDecoder Literals_;
    TSequencesDecoder Sequences_;
    std::array<TBlock, BlockRingSize> Blocks_;

    const char* InputBase_ = nullptr;
    const char* InputEnd_ = nullptr;

    TBlock& GetBlock(int number)
    {
        return Blocks_[number % BlockRingSize];
    }

    void ResetFrame()
    {
        Literals_.Reset();
        Sequences_.Reset();
    }

    void ParseBlock(const ui8* data, size_t size, size_t blockSizeLimit, const TSequenceSection* busySection, TBlock* block)
    {
        const auto* input = reinterpret_cast<const char*>(data);
        size_t literalsSize = Literals_.Parse(input, size, InputEnd_, &block->LiteralSection);
        if (block->LiteralSection.LiteralSize > blockSizeLimit) {
            ThrowFailureException("literals are larger than the block size limit");
        }
        Sequences_.Parse(input + literalsSize, size - literalsSize, InputBase_, busySection, &block->SequenceSection);
    }

    void ParseUnit(TFrame* frame, const TSequenceSection* busySection)
    {
        int first = frame->Parsed;
        while (frame->Parsed - first < 2 && !frame->RawPending && !frame->LastHeaderRead) {
            if (frame->End - frame->Data < 3) {
                ThrowFailureException("block header is truncated");
            }
            ui32 blockHeader = Load24(frame->Data);
            frame->Data += 3;
            frame->LastHeaderRead = blockHeader & 1;
            auto type = static_cast<EBlockType>((blockHeader >> 1) & 3);
            size_t blockSize = blockHeader >> 3;
            if (type == EBlockType::Reserved) {
                ThrowFailureException("reserved block type");
            }
            if (blockSize > frame->BlockSizeLimit) {
                ThrowFailureException("block is larger than the block size limit");
            }
            if (type != EBlockType::Compressed) {
                frame->RawPending = true;
                frame->RawType = type;
                frame->RawSize = blockSize;
                break;
            }
            if (blockSize > static_cast<size_t>(frame->End - frame->Data)) {
                ThrowFailureException("compressed block is truncated");
            }
            auto& block = GetBlock(frame->Parsed);
            block = {};
            ParseBlock(frame->Data, blockSize, frame->BlockSizeLimit, busySection, &block);
            frame->Data += blockSize;
            ++frame->Parsed;
        }
        if (frame->Parsed > first) {
            GetBlock(first).UnitSize = frame->Parsed - first;
        }
    }

    void WriteRawBlock(TFrame* frame)
    {
        frame->RawPending = false;
        size_t blockSize = frame->RawSize;
        if (blockSize > static_cast<size_t>(frame->OutputEnd - frame->Output)) {
            ThrowFailureException("block overflows the frame");
        }
        if (frame->RawType == EBlockType::Raw) {
            if (blockSize > static_cast<size_t>(frame->End - frame->Data)) {
                ThrowFailureException("raw block is truncated");
            }
            std::memcpy(frame->Output, frame->Data, blockSize);
            frame->Data += blockSize;
        } else {
            if (frame->Data == frame->End) {
                ThrowFailureException("RLE block is truncated");
            }
            std::memset(frame->Output, *frame->Data, blockSize);
            ++frame->Data;
        }
        frame->Output += blockSize;
    }

    void DecodeUnitLiterals(TFrame* frame)
    {
        auto& first = GetBlock(frame->LiteralsDecoded);
        if (first.UnitSize == 2) {
            auto& second = GetBlock(frame->LiteralsDecoded + 1);
            if (!Literals_.DecodePair(first.LiteralSection, second.LiteralSection, InputBase_, &first.Literals, &second.Literals)) {
                first.Literals = Literals_.Decode(first.LiteralSection, /*bufferIndex*/ 0, InputBase_, InputEnd_);
                second.Literals = Literals_.Decode(second.LiteralSection, /*bufferIndex*/ 1, InputBase_, InputEnd_);
            }
        } else {
            first.Literals = Literals_.Decode(first.LiteralSection, /*bufferIndex*/ 0, InputBase_, InputEnd_);
        }
        frame->LiteralsDecoded += first.UnitSize;
    }

    void ExecuteReady(TFrame* frame)
    {
        for (;;) {
            if (frame->Executed == frame->LiteralsDecoded) {
                if (frame->LiteralsDecoded == frame->Parsed) {
                    return;
                }
                DecodeUnitLiterals(frame);
            }
            auto& block = GetBlock(frame->Executed);
            const auto& section = block.SequenceSection;
            if (section.DecodedCount < section.SequenceCount) {
                return;
            }
            frame->Output = Sequences_.Execute(
                section,
                frame->Executed % BlockRingSize,
                block.Literals,
                frame->Output,
                frame->OutputStart,
                frame->OutputEnd,
                frame->BlockSizeLimit);
            ++frame->Executed;
        }
    }

    void FillLanes(TFrame* frame)
    {
        for (int lane = 0; lane < 2; ++lane) {
            while (frame->Lanes[lane] < 0) {
                if (frame->Started == frame->Parsed) {
                    if (frame->RawPending || frame->LastHeaderRead || frame->LiteralsDecoded != frame->Parsed) {
                        break;
                    }
                    int other = frame->Lanes[1 - lane];
                    ParseUnit(frame, other >= 0 ? &GetBlock(other).SequenceSection : nullptr);
                    ExecuteReady(frame);
                    if (frame->Started == frame->Parsed) {
                        break;
                    }
                }
                int number = frame->Started++;
                if (GetBlock(number).SequenceSection.SequenceCount > 0) {
                    frame->Lanes[lane] = number;
                }
            }
        }
    }

    void ReleaseLanes(TFrame* frame)
    {
        for (int& lane : frame->Lanes) {
            if (lane >= 0) {
                const auto& section = GetBlock(lane).SequenceSection;
                if (section.DecodedCount == section.SequenceCount) {
                    lane = -1;
                }
            }
        }
    }

    void DecodeBlocks(TFrame* frame)
    {
        for (;;) {
            FillLanes(frame);
            int first = frame->Lanes[0];
            int second = frame->Lanes[1];
            if (first >= 0 && second >= 0) {
                Sequences_.DecodePair(
                    &GetBlock(first).SequenceSection,
                    first % BlockRingSize,
                    &GetBlock(second).SequenceSection,
                    second % BlockRingSize);
            } else if (first >= 0 || second >= 0) {
                int number = std::max(first, second);
                Sequences_.DecodeSingle(&GetBlock(number).SequenceSection, number % BlockRingSize);
            } else {
                ExecuteReady(frame);
                if (frame->RawPending) {
                    WriteRawBlock(frame);
                    continue;
                }
                if (frame->LastHeaderRead) {
                    return;
                }
                continue;
            }
            ReleaseLanes(frame);
            ExecuteReady(frame);
        }
    }

    size_t DecodeFrames(const char* input, size_t size, char* outputBase, size_t capacity)
    {
        if (static_cast<i64>(size) > MaxCompressedInputSize) {
            ThrowUnsupportedException("compressed input is too large");
        }
        const auto* data = reinterpret_cast<const ui8*>(input);
        const ui8* end = data + size;
        InputBase_ = input;
        InputEnd_ = input + size;
        char* output = outputBase;
        while (data < end) {
            if (end - data < 8) {
                ThrowFailureException("frame is truncated");
            }
            ui32 magic = Load32(data);
            if ((magic & 0xFFFFFFF0) == SkippableMagic) {
                ui32 skippableSize = Load32(data + 4);
                if (skippableSize > static_cast<size_t>(end - data) - 8) {
                    ThrowFailureException("skippable frame is truncated");
                }
                data += 8 + skippableSize;
                continue;
            }
            if (magic != FrameMagic) {
                ThrowFailureException("unknown frame magic");
            }
            auto header = ParseFrameHeader(data, end - data);
            data += header.HeaderSize;
            size_t available = capacity - (output - outputBase);
            if (header.ContentSize > available || available - header.ContentSize < OutputPadding) {
                ThrowFailureException("output buffer is too small");
            }
            char* frameEnd = output + header.ContentSize;
            ResetFrame();
            TFrame frame{
                .Data = data,
                .End = end,
                .Output = output,
                .OutputStart = output,
                .OutputEnd = frameEnd,
                .BlockSizeLimit = std::min<ui64>(header.WindowSize, MaxBlockSize),
            };
            DecodeBlocks(&frame);
            data = frame.Data;
            output = frame.Output;
            if (output != frameEnd) {
                ThrowFailureException("frame content size does not match");
            }
            if (header.HasChecksum) {
                if (end - data < 4) {
                    ThrowFailureException("frame checksum is truncated");
                }
                data += 4;
            }
        }
        return output - outputBase;
    }
};

} // namespace

#endif

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail

namespace NYT::NFastZstd {

using namespace NDetail;

////////////////////////////////////////////////////////////////////////////////

bool IsSupported()
{
#if FAST_ZSTD_ENABLED
    return __builtin_cpu_supports("avx2") && __builtin_cpu_supports("bmi") && __builtin_cpu_supports("bmi2") && __builtin_cpu_supports("lzcnt") && __builtin_cpu_supports("ssse3");
#else
    return false;
#endif
}

std::optional<i64> TryGetContentSize(TRef input)
{
    constexpr i64 MaxTotalContentSize = std::numeric_limits<i64>::max() - static_cast<i64>(OutputPadding);
    const auto* data = reinterpret_cast<const ui8*>(input.Begin());
    const auto* end = reinterpret_cast<const ui8*>(input.End());
    i64 total = 0;
    try {
        while (data < end) {
            if (end - data < 8) {
                return std::nullopt;
            }
            ui32 magic = Load32(data);
            if ((magic & 0xFFFFFFF0) == SkippableMagic) {
                ui32 skippableSize = Load32(data + 4);
                if (skippableSize > static_cast<size_t>(end - data) - 8) {
                    return std::nullopt;
                }
                data += 8 + skippableSize;
                continue;
            }
            if (magic != FrameMagic) {
                return std::nullopt;
            }
            auto header = ParseFrameHeader(data, end - data);
            if (header.ContentSize > static_cast<ui64>(MaxTotalContentSize - total)) {
                return std::nullopt;
            }
            total += header.ContentSize;
            data += header.HeaderSize;
            for (bool last = false; !last; ) {
                if (end - data < 3) {
                    return std::nullopt;
                }
                ui32 blockHeader = Load24(data);
                last = blockHeader & 1;
                auto type = static_cast<EBlockType>((blockHeader >> 1) & 3);
                size_t blockSize = type == EBlockType::Rle ? 1 : blockHeader >> 3;
                if (blockSize > static_cast<size_t>(end - data) - 3) {
                    return std::nullopt;
                }
                data += 3 + blockSize;
            }
            if (header.HasChecksum) {
                if (end - data < 4) {
                    return std::nullopt;
                }
                data += 4;
            }
        }
    } catch (const std::exception&) {
        return std::nullopt;
    }
    return total;
}

std::unique_ptr<IFastZstdDecoder> CreateFastZstdDecoder()
{
#if FAST_ZSTD_ENABLED
    YT_VERIFY(IsSupported());
    return std::make_unique<TFastZstdDecoder>();
#else
    YT_ABORT("The fast zstd decoder is not supported on this platform");
#endif
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd
