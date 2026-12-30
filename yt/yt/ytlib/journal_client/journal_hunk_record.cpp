#include "journal_hunk_record.h"

#include "helpers.h"
#include "journal_chunk_writer.h"

#include <yt/yt/ytlib/table_client/hunks.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <yt/yt/core/misc/serialize.h>

#include <iterator>
#include <utility>

namespace NYT::NJournalClient {

using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

TJournalHunkRecord EncodeJournalHunkRecord(
    TRange<TSharedRef> payloads,
    NErasure::ECodec erasureCodec)
{
    auto* codec = erasureCodec == NErasure::ECodec::None
        ? nullptr
        : NErasure::GetCodecOrThrow(erasureCodec);
    i64 recordSize = GetByteSize(payloads) + payloads.size() * sizeof(THunkPayloadHeader);
    TJournalHunkRecord record{.Size = recordSize};
    struct TJournalHunkRecordTag
    { };

    auto writePayloads = [&] (char*& ptr) {
        for (const auto& payload : payloads) {
            WritePod(ptr, THunkPayloadHeader{.Checksum = GetChecksum(payload)});
            WriteRef(ptr, payload);
        }
    };

    if (codec) {
        const auto& params = codec->GetParams();
        i64 rowSize = sizeof(TErasureRowHeader) + recordSize;
        auto partSize = DivCeil<i64>(rowSize, params.DataPartCount);
        auto paddedSize = partSize * params.DataPartCount;
        auto paddingSize = paddedSize - rowSize;
        auto buffer = TSharedMutableRef::Allocate<TJournalHunkRecordTag>(
            paddedSize,
            {.InitializeStorage = false});
        {
            auto* ptr = buffer.Begin();
            WritePod(ptr, TErasureRowHeader{.PaddingSize = static_cast<i8>(paddingSize)});
            writePayloads(ptr);
            WriteZeroes(ptr, paddingSize);
            YT_VERIFY(ptr == buffer.End());
        }

        record.Parts.reserve(params.TotalPartCount);
        for (int index = 0; index < params.DataPartCount; ++index) {
            record.Parts.push_back(buffer.Slice(index * partSize, (index + 1) * partSize));
        }
        auto parityParts = codec->Encode(record.Parts);
        record.Parts.insert(
            record.Parts.end(),
            std::make_move_iterator(parityParts.begin()),
            std::make_move_iterator(parityParts.end()));
    } else {
        auto buffer = TSharedMutableRef::Allocate<TJournalHunkRecordTag>(
            recordSize,
            {.InitializeStorage = false});
        {
            auto* ptr = buffer.Begin();
            writePayloads(ptr);
            YT_VERIFY(ptr == buffer.End());
        }
        record.Parts.push_back(std::move(buffer));
    }
    return record;
}

namespace {

template <class TParts>
TFuture<i64> WriteJournalHunkRecordImpl(
    const IJournalChunkWriterPtr& writer,
    TParts&& parts)
{
    return parts.size() == 1
        ? writer->WriteReplicated(std::move(parts.front()))
        : writer->WriteErasureCoded(std::forward<TParts>(parts));
}

} // namespace

TFuture<i64> WriteJournalHunkRecord(
    const IJournalChunkWriterPtr& writer,
    const TJournalHunkRecord& record)
{
    return WriteJournalHunkRecordImpl(writer, record.Parts);
}

TFuture<i64> WriteJournalHunkRecord(
    const IJournalChunkWriterPtr& writer,
    TJournalHunkRecord&& record)
{
    return WriteJournalHunkRecordImpl(writer, std::move(record.Parts));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJournalClient
