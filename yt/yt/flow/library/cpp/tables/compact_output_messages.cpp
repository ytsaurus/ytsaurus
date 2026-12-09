#include "compact_output_messages.h"

#include "common.h"
#include "context.h"

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/dynamic_table_client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/compression/codec.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/ypath/helpers.h>

namespace NYT::NFlow::NTables {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

// Select results keep the column order of this projection.
constexpr TStringBuf LoadProjection = "computation_id, key, stream_id, chunk_id, data, data_codec, processed_mask";
constexpr int LoadComputationIdIndex = 0;
constexpr int LoadKeyIndex = 1;
constexpr int LoadStreamIdIndex = 2;
constexpr int LoadChunkIdIndex = 3;
constexpr int LoadDataIndex = 4;
constexpr int LoadDataCodecIndex = 5;
constexpr int LoadProcessedMaskIndex = 6;

constexpr TStringBuf SizeProjection = "computation_id, key, stream_id, chunk_id, data_size";
constexpr int SizeComputationIdIndex = 0;
constexpr int SizeKeyIndex = 1;
constexpr int SizeStreamIdIndex = 2;
constexpr int SizeChunkIdIndex = 3;
constexpr int SizeDataSizeIndex = 4;

constexpr TStringBuf KeyColumns = "(computation_id, key, stream_id, chunk_id)";

class TCompactOutputMessages
    : public ICompactOutputMessages
{
public:
    TCompactOutputMessages(TContextPtr context, TDynamicTableRequestSpecPtr dynamicSpec)
        : Context_(context->WithTableName(CompactOutputMessagesTableName))
        , DynamicSpec_(std::move(dynamicSpec))
        , TablePath_(NYPath::YPathJoin(Context_->PipelinePath.GetPath(), CompactOutputMessagesTableName))
        , Logger(Context_->Logger)
        , Tag_(Context_->Tag.value_or(std::string{CompactOutputMessagesTableName}))
        , Metrics_{.Profiler = Context_->Profiler.WithTag("tag", Tag_)}
    { }

    void Reconfigure(TDynamicTableRequestSpecPtr dynamicSpec) override
    {
        DynamicSpec_ = std::move(dynamicSpec);
    }

    TFuture<std::vector<TChunk>> LoadAll(TFilter filter) override
    {
        return BIND([this, strongThis = MakeStrong(this), filter] {
            std::vector<std::string> conditions;
            if (filter.ComputationId) {
                conditions.push_back(Format("computation_id = %Qv", *filter.ComputationId));
            }
            if (filter.ExactKey) {
                conditions.push_back(Format("key = yson_string_to_any(%Qv)",
                    ConvertToYsonString(*filter.ExactKey, EYsonFormat::Text)));
            }
            if (filter.LowerKey && *filter.LowerKey != MinKey()) {
                conditions.push_back(Format("key >= yson_string_to_any(%Qv)",
                    ConvertToYsonString(*filter.LowerKey, EYsonFormat::Text)));
            }
            if (filter.UpperKey && *filter.UpperKey != MaxKey()) {
                conditions.push_back(Format("key < yson_string_to_any(%Qv)",
                    ConvertToYsonString(*filter.UpperKey, EYsonFormat::Text)));
            }
            TSelectRowsOptions selectRowsOptions;
            selectRowsOptions.Timestamp = NTransactionClient::SyncLastCommittedTimestamp;

            HasDataSize_ = IsDataSizeColumnPresent(Context_->Client, TablePath_);
            return HasDataSize_
                ? LoadByDataSize(conditions, selectRowsOptions)
                : LoadByRowCount(conditions, selectRowsOptions);
        })
            .AsyncVia(GetCurrentInvoker())
            .Run();
    }

    void Write(
        IDynamicTableTransactionPtr transaction,
        const std::vector<TChunk>& chunks,
        NCompression::ECodec codecId) override
    {
        if (chunks.empty()) {
            return;
        }
        auto codec = NCompression::GetCodec(codecId);

        auto nameTable = New<TNameTable>();
        const i32 computationIdField = nameTable->GetIdOrRegisterName("computation_id");
        const i32 keyField = nameTable->GetIdOrRegisterName("key");
        const i32 streamIdField = nameTable->GetIdOrRegisterName("stream_id");
        const i32 chunkIdField = nameTable->GetIdOrRegisterName("chunk_id");
        const i32 dataField = nameTable->GetIdOrRegisterName("data");
        const i32 dataCodecField = nameTable->GetIdOrRegisterName("data_codec");
        const i32 processedMaskField = nameTable->GetIdOrRegisterName("processed_mask");
        const auto dataSizeField = HasDataSize_ ? std::optional(nameTable->GetIdOrRegisterName("data_size")) : std::nullopt;

        auto rowBuffer = New<TRowBuffer>();
        std::vector<TRowModification> rows;
        rows.reserve(chunks.size());
        i64 totalBytes = 0;
        // Keeps compressed buffers alive for the row's TStringBuf views.
        std::vector<TSharedRef> compressedKeepalive;
        compressedKeepalive.reserve(chunks.size());
        for (const auto& chunk : chunks) {
            compressedKeepalive.push_back(codec->Compress(chunk.Data));
            const auto dataBuf = compressedKeepalive.back().ToStringBuf();

            const auto keyYsonString = ConvertToYsonString(chunk.Key.Key.Underlying());
            TUnversionedRowBuilder builder;
            builder.AddValue(MakeUnversionedStringValue(chunk.Key.ComputationId.Underlying(), computationIdField));
            builder.AddValue(MakeUnversionedAnyValue(keyYsonString.AsStringBuf(), keyField));
            builder.AddValue(MakeUnversionedStringValue(chunk.Key.StreamId.Underlying(), streamIdField));
            builder.AddValue(MakeUnversionedInt64Value(chunk.Key.ChunkId, chunkIdField));
            builder.AddValue(MakeUnversionedStringValue(dataBuf, dataField));
            builder.AddValue(MakeUnversionedInt64Value(static_cast<i64>(codecId), dataCodecField));
            builder.AddValue(MakeUnversionedStringValue(chunk.ProcessedMask, processedMaskField));
            if (dataSizeField) {
                builder.AddValue(MakeUnversionedInt64Value(std::ssize(dataBuf), *dataSizeField));
            }
            auto row = rowBuffer->CaptureRow(builder.GetRow(), /*captureValues*/ true);
            totalBytes += GetDataWeight(row);
            rows.push_back(NRowModifications::TWriteRow(row));
        }
        transaction->ModifyRows(TablePath_, nameTable, MakeSharedRange(std::move(rows), std::move(rowBuffer)));

        Metrics_.WriteRows.Increment(std::ssize(chunks));
        Metrics_.WriteBytes.Increment(totalBytes);
    }

    void UpdateMask(
        IDynamicTableTransactionPtr transaction,
        const std::vector<TMaskUpdate>& updates) override
    {
        if (updates.empty()) {
            return;
        }

        auto nameTable = New<TNameTable>();
        const i32 computationIdField = nameTable->GetIdOrRegisterName("computation_id");
        const i32 keyField = nameTable->GetIdOrRegisterName("key");
        const i32 streamIdField = nameTable->GetIdOrRegisterName("stream_id");
        const i32 chunkIdField = nameTable->GetIdOrRegisterName("chunk_id");
        const i32 processedMaskField = nameTable->GetIdOrRegisterName("processed_mask");

        auto rowBuffer = New<TRowBuffer>();
        std::vector<TRowModification> rows;
        rows.reserve(updates.size());
        i64 totalBytes = 0;
        for (const auto& update : updates) {
            const auto keyYsonString = ConvertToYsonString(update.Key.Key.Underlying());
            TUnversionedRowBuilder builder;
            builder.AddValue(MakeUnversionedStringValue(update.Key.ComputationId.Underlying(), computationIdField));
            builder.AddValue(MakeUnversionedAnyValue(keyYsonString.AsStringBuf(), keyField));
            builder.AddValue(MakeUnversionedStringValue(update.Key.StreamId.Underlying(), streamIdField));
            builder.AddValue(MakeUnversionedInt64Value(update.Key.ChunkId, chunkIdField));
            builder.AddValue(MakeUnversionedStringValue(update.ProcessedMask, processedMaskField));
            auto row = rowBuffer->CaptureRow(builder.GetRow(), /*captureValues*/ true);
            totalBytes += GetDataWeight(row);
            rows.push_back(NRowModifications::TWriteRow(row));
        }
        transaction->ModifyRows(TablePath_, nameTable, MakeSharedRange(std::move(rows), std::move(rowBuffer)));

        Metrics_.UpdateMaskRows.Increment(std::ssize(updates));
        Metrics_.UpdateMaskBytes.Increment(totalBytes);
    }

    void Erase(
        IDynamicTableTransactionPtr transaction,
        const std::vector<TTableKey>& tableKeys) override
    {
        if (tableKeys.empty()) {
            return;
        }

        auto nameTable = New<TNameTable>();
        const i32 computationIdField = nameTable->GetIdOrRegisterName("computation_id");
        const i32 keyField = nameTable->GetIdOrRegisterName("key");
        const i32 streamIdField = nameTable->GetIdOrRegisterName("stream_id");
        const i32 chunkIdField = nameTable->GetIdOrRegisterName("chunk_id");

        auto rowBuffer = New<TRowBuffer>();
        std::vector<TRowModification> rows;
        rows.reserve(tableKeys.size());
        for (const auto& tableKey : tableKeys) {
            const auto keyYsonString = ConvertToYsonString(tableKey.Key.Underlying());
            TUnversionedRowBuilder builder;
            builder.AddValue(MakeUnversionedStringValue(tableKey.ComputationId.Underlying(), computationIdField));
            builder.AddValue(MakeUnversionedAnyValue(keyYsonString.AsStringBuf(), keyField));
            builder.AddValue(MakeUnversionedStringValue(tableKey.StreamId.Underlying(), streamIdField));
            builder.AddValue(MakeUnversionedInt64Value(tableKey.ChunkId, chunkIdField));
            auto row = rowBuffer->CaptureRow(builder.GetRow(), /*captureValues*/ true);
            rows.push_back(NRowModifications::TDeleteRow(row));
        }
        transaction->ModifyRows(TablePath_, nameTable, MakeSharedRange(std::move(rows), std::move(rowBuffer)));

        Metrics_.EraseRows.Increment(std::ssize(tableKeys));
    }

private:
    struct TMetrics
    {
        NProfiling::TProfiler Profiler;
        NProfiling::TCounter SelectRows = Profiler.WithMemOnly().Counter("/select_rows");
        NProfiling::TCounter SelectBytes = Profiler.WithMemOnly().Counter("/select_bytes");
        NProfiling::TEventTimer SelectTime = Profiler.WithMemOnly().Timer("/select_time");
        NProfiling::TCounter WriteRows = Profiler.WithMemOnly().Counter("/write_rows");
        NProfiling::TCounter WriteBytes = Profiler.WithMemOnly().Counter("/write_bytes");
        NProfiling::TCounter UpdateMaskRows = Profiler.WithMemOnly().Counter("/update_mask_rows");
        NProfiling::TCounter UpdateMaskBytes = Profiler.WithMemOnly().Counter("/update_mask_bytes");
        NProfiling::TCounter EraseRows = Profiler.WithMemOnly().Counter("/erase_rows");
    };

    const TContextPtr Context_;
    TDynamicTableRequestSpecPtr DynamicSpec_;
    const NYPath::TYPath TablePath_;
    const NLogging::TLogger Logger;
    const std::string Tag_;
    const TMetrics Metrics_;

    // Set by LoadAll, which precedes writes of a computation.
    std::atomic<bool> HasDataSize_ = false;

    std::vector<TChunk> LoadByRowCount(const std::vector<std::string>& conditions, const TSelectRowsOptions& selectRowsOptions)
    {
        std::vector<TChunk> chunks;
        TSelectLimiter limiter(DynamicSpec_);
        while (true) {
            auto pageConditions = conditions;
            if (!chunks.empty()) {
                pageConditions.push_back(Format("%v > %v", KeyColumns, FormatKey(chunks.back().Key)));
            }
            const auto limit = limiter.Get();
            if (LoadPage(MakeSelectQuery(TablePath_, LoadProjection, pageConditions, limit), selectRowsOptions, &chunks) < limit) {
                break;
            }
        }
        return chunks;
    }

    // Reads inline sizes without touching data hunks; a page may contain one oversized chunk.
    std::vector<TChunk> LoadByDataSize(const std::vector<std::string>& conditions, const TSelectRowsOptions& selectRowsOptions)
    {
        std::vector<TChunk> chunks;
        // Only the ends of the unfinished payload range are kept, so memory does not grow with the backlog.
        std::optional<TTableKey> rangeBegin;
        std::optional<TTableKey> rangeEnd;
        TDataSizeLimiter pageLimiter(DynamicSpec_->SelectMaxDataWeight);
        TSelectLimiter limiter(DynamicSpec_);
        while (true) {
            auto pageConditions = conditions;
            if (rangeEnd) {
                pageConditions.push_back(Format("%v > %v", KeyColumns, FormatKey(*rangeEnd)));
            }
            const auto limit = limiter.Get();
            auto rowset = WaitFor(Context_->Client->SelectRows(MakeSelectQuery(TablePath_, SizeProjection, pageConditions, limit), selectRowsOptions))
                .ValueOrThrow()
                .Rowset;
            for (const auto& row : rowset->GetRows()) {
                auto size = FromUnversionedValue<std::optional<i64>>(row[SizeDataSizeIndex]).value_or(MaxStringValueLength);
                if (!pageLimiter.TryAdd(size)) {
                    LoadRange(conditions, *rangeBegin, *rangeEnd, selectRowsOptions, &chunks);
                    rangeBegin.reset();
                    pageLimiter.Reset();
                    pageLimiter.TryAdd(size);
                }
                rangeEnd = TTableKey{
                    .ComputationId = FromUnversionedValue<TComputationId>(row[SizeComputationIdIndex]),
                    .Key = ConvertTo<TKey>(FromUnversionedValue<TYsonString>(row[SizeKeyIndex])),
                    .StreamId = TStreamId(FromUnversionedValue<std::string>(row[SizeStreamIdIndex])),
                    .ChunkId = FromUnversionedValue<i64>(row[SizeChunkIdIndex]),
                };
                if (!rangeBegin) {
                    rangeBegin = rangeEnd;
                }
            }
            // The server accepted this page, so a range within it fits the output row limit.
            if (rangeBegin) {
                LoadRange(conditions, *rangeBegin, *rangeEnd, selectRowsOptions, &chunks);
                rangeBegin.reset();
                pageLimiter.Reset();
            }
            if (std::ssize(rowset->GetRows()) < limit) {
                break;
            }
        }
        return chunks;
    }

    void LoadRange(
        const std::vector<std::string>& conditions,
        const TTableKey& begin,
        const TTableKey& end,
        const TSelectRowsOptions& selectRowsOptions,
        std::vector<TChunk>* chunks)
    {
        auto pageConditions = conditions;
        pageConditions.push_back(Format("%v >= %v", KeyColumns, FormatKey(begin)));
        pageConditions.push_back(Format("%v <= %v", KeyColumns, FormatKey(end)));
        LoadPage(MakeSelectQuery(TablePath_, LoadProjection, pageConditions, std::nullopt), selectRowsOptions, chunks);
    }

    i64 LoadPage(
        const std::string& query,
        const TSelectRowsOptions& selectRowsOptions,
        std::vector<TChunk>* chunks)
    {
        NProfiling::TWallTimer loadTimer;
        auto selectResult = WaitFor(Context_->Client->SelectRows(query, selectRowsOptions))
            .ValueOrThrow();
        auto selectElapsed = loadTimer.GetElapsedTime();
        const auto& rowset = selectResult.Rowset;

        std::vector<i64> sizes;
        i64 totalBytes = 0;
        {
            for (const auto& row : rowset->GetRows()) {
                if (!row) {
                    continue;
                }

                auto encodedCodec = FromUnversionedValue<std::optional<NCompression::ECodec>>(row[LoadDataCodecIndex])
                    .value_or(NCompression::ECodec::None);
                auto rawData = TSharedRef::FromString(FromUnversionedValue<std::string>(row[LoadDataIndex]));
                if (encodedCodec != NCompression::ECodec::None) {
                    rawData = NCompression::GetCodec(encodedCodec)->Decompress(rawData);
                }

                auto processedMask = FromUnversionedValue<std::optional<std::string>>(row[LoadProcessedMaskIndex])
                    .value_or(std::string{});

                auto weight = GetDataWeight(row);
                sizes.push_back(weight);
                totalBytes += weight;
                chunks->push_back(TChunk{
                    .Key = TTableKey{
                        .ComputationId = FromUnversionedValue<TComputationId>(row[LoadComputationIdIndex]),
                        .Key = ConvertTo<TKey>(FromUnversionedValue<TYsonString>(row[LoadKeyIndex])),
                        .StreamId = TStreamId(FromUnversionedValue<std::string>(row[LoadStreamIdIndex])),
                        .ChunkId = FromUnversionedValue<i64>(row[LoadChunkIdIndex]),
                    },
                    .Data = std::move(rawData),
                    .ProcessedMask = std::move(processedMask),
                });
            }
        }
        Context_->LoadThroughputThrottler->RegisterRows(Tag_, sizes);

        Metrics_.SelectRows.Increment(std::ssize(sizes));
        Metrics_.SelectBytes.Increment(totalBytes);
        Metrics_.SelectTime.Record(selectElapsed);

        return std::ssize(rowset->GetRows());
    }

    static std::string FormatKey(const TTableKey& key)
    {
        return Format("(%Qv, yson_string_to_any(%Qv), %Qv, %v)",
            key.ComputationId,
            ConvertToYsonString(key.Key, EYsonFormat::Text),
            key.StreamId.Underlying(),
            key.ChunkId);
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

ICompactOutputMessagesPtr CreateCompactOutputMessages(
    TContextPtr context,
    TDynamicTableRequestSpecPtr dynamicSpec)
{
    return New<TCompactOutputMessages>(std::move(context), std::move(dynamicSpec));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
