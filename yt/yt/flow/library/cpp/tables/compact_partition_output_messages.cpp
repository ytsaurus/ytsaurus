#include "compact_partition_output_messages.h"

#include "common.h"
#include "context.h"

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
constexpr TStringBuf LoadProjection = "partition_id, stream_id, chunk_id, data, data_codec, processed_mask, hash";
constexpr int LoadPartitionIdIndex = 0;
constexpr int LoadStreamIdIndex = 1;
constexpr int LoadChunkIdIndex = 2;
constexpr int LoadDataIndex = 3;
constexpr int LoadDataCodecIndex = 4;
constexpr int LoadProcessedMaskIndex = 5;
constexpr int LoadHashIndex = 6;

constexpr TStringBuf SizeProjection = "partition_id, stream_id, chunk_id, data_size, hash";
constexpr int SizePartitionIdIndex = 0;
constexpr int SizeStreamIdIndex = 1;
constexpr int SizeChunkIdIndex = 2;
constexpr int SizeDataSizeIndex = 3;
constexpr int SizeHashIndex = 4;

class TCompactPartitionOutputMessages
    : public ICompactPartitionOutputMessages
{
public:
    TCompactPartitionOutputMessages(TContextPtr context, TDynamicTableRequestSpecPtr dynamicSpec)
        : Context_(context->WithTableName(CompactPartitionOutputMessagesTableName))
        , DynamicSpec_(std::move(dynamicSpec))
        , TablePath_(NYPath::YPathJoin(Context_->PipelinePath.GetPath(), CompactPartitionOutputMessagesTableName))
        , Logger(Context_->Logger)
        , Tag_(Context_->Tag.value_or(std::string{CompactPartitionOutputMessagesTableName}))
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
            if (filter.PartitionId) {
                const auto partitionIdStr = ToString(*filter.PartitionId);
                conditions.push_back(Format("(hash, partition_id) = (farm_hash(%Qv), %Qv)",
                    partitionIdStr,
                    partitionIdStr));
            }
            TSelectRowsOptions selectRowsOptions;
            selectRowsOptions.Timestamp = NTransactionClient::SyncLastCommittedTimestamp;

            HasDataSize_ = IsDataSizeColumnPresent(Context_->Client, TablePath_);
            return HasDataSize_
                ? LoadByDataSize(conditions, filter.PartitionId.has_value(), selectRowsOptions)
                : LoadByRowCount(conditions, filter.PartitionId.has_value(), selectRowsOptions);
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
        const i32 partitionIdField = nameTable->GetIdOrRegisterName("partition_id");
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

            const auto partitionIdStr = ToString(chunk.Key.PartitionId);
            TUnversionedRowBuilder builder;
            builder.AddValue(MakeUnversionedStringValue(partitionIdStr, partitionIdField));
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
        const i32 partitionIdField = nameTable->GetIdOrRegisterName("partition_id");
        const i32 streamIdField = nameTable->GetIdOrRegisterName("stream_id");
        const i32 chunkIdField = nameTable->GetIdOrRegisterName("chunk_id");
        const i32 processedMaskField = nameTable->GetIdOrRegisterName("processed_mask");

        auto rowBuffer = New<TRowBuffer>();
        std::vector<TRowModification> rows;
        rows.reserve(updates.size());
        i64 totalBytes = 0;
        for (const auto& update : updates) {
            const auto partitionIdStr = ToString(update.Key.PartitionId);
            TUnversionedRowBuilder builder;
            builder.AddValue(MakeUnversionedStringValue(partitionIdStr, partitionIdField));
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
        const i32 partitionIdField = nameTable->GetIdOrRegisterName("partition_id");
        const i32 streamIdField = nameTable->GetIdOrRegisterName("stream_id");
        const i32 chunkIdField = nameTable->GetIdOrRegisterName("chunk_id");

        auto rowBuffer = New<TRowBuffer>();
        std::vector<TRowModification> rows;
        rows.reserve(tableKeys.size());
        for (const auto& tableKey : tableKeys) {
            const auto partitionIdStr = ToString(tableKey.PartitionId);
            TUnversionedRowBuilder builder;
            builder.AddValue(MakeUnversionedStringValue(partitionIdStr, partitionIdField));
            builder.AddValue(MakeUnversionedStringValue(tableKey.StreamId.Underlying(), streamIdField));
            builder.AddValue(MakeUnversionedInt64Value(tableKey.ChunkId, chunkIdField));
            auto row = rowBuffer->CaptureRow(builder.GetRow(), /*captureValues*/ true);
            rows.push_back(NRowModifications::TDeleteRow(row));
        }
        transaction->ModifyRows(TablePath_, nameTable, MakeSharedRange(std::move(rows), std::move(rowBuffer)));

        Metrics_.EraseRows.Increment(std::ssize(tableKeys));
    }

private:
    struct THashedKey
    {
        TTableKey Key;
        ui64 Hash = 0;
    };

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

    std::vector<TChunk> LoadByRowCount(const std::vector<std::string>& conditions, bool partitionFiltered, const TSelectRowsOptions& selectRowsOptions)
    {
        std::vector<TChunk> chunks;
        ui64 lastHash = 0;
        TSelectLimiter limiter(DynamicSpec_);
        while (true) {
            auto pageConditions = conditions;
            if (!chunks.empty()) {
                pageConditions.push_back(FormatCursor(">", chunks.back().Key, lastHash, partitionFiltered));
            }
            const auto limit = limiter.Get();
            if (LoadPage(MakeSelectQuery(TablePath_, LoadProjection, pageConditions, limit), selectRowsOptions, &chunks, &lastHash) < limit) {
                break;
            }
        }
        return chunks;
    }

    // Reads inline sizes without touching data hunks; a page may contain one oversized chunk.
    std::vector<TChunk> LoadByDataSize(const std::vector<std::string>& conditions, bool partitionFiltered, const TSelectRowsOptions& selectRowsOptions)
    {
        std::vector<TChunk> chunks;
        // Only the ends of the unfinished payload range are kept, so memory does not grow with the backlog.
        std::optional<THashedKey> rangeBegin;
        std::optional<THashedKey> rangeEnd;
        TDataSizeLimiter pageLimiter(DynamicSpec_->SelectMaxDataWeight);
        TSelectLimiter limiter(DynamicSpec_);
        while (true) {
            auto pageConditions = conditions;
            if (rangeEnd) {
                pageConditions.push_back(FormatCursor(">", rangeEnd->Key, rangeEnd->Hash, partitionFiltered));
            }
            const auto limit = limiter.Get();
            auto rowset = WaitFor(Context_->Client->SelectRows(MakeSelectQuery(TablePath_, SizeProjection, pageConditions, limit), selectRowsOptions))
                .ValueOrThrow()
                .Rowset;
            for (const auto& row : rowset->GetRows()) {
                auto size = FromUnversionedValue<std::optional<i64>>(row[SizeDataSizeIndex]).value_or(MaxStringValueLength);
                if (!pageLimiter.TryAdd(size)) {
                    LoadRange(conditions, *rangeBegin, *rangeEnd, partitionFiltered, selectRowsOptions, &chunks);
                    rangeBegin.reset();
                    pageLimiter.Reset();
                    pageLimiter.TryAdd(size);
                }
                rangeEnd = THashedKey{
                    .Key = TTableKey{
                        .PartitionId = FromUnversionedValue<TPartitionId>(row[SizePartitionIdIndex]),
                        .StreamId = TStreamId(FromUnversionedValue<std::string>(row[SizeStreamIdIndex])),
                        .ChunkId = FromUnversionedValue<i64>(row[SizeChunkIdIndex]),
                    },
                    .Hash = FromUnversionedValue<ui64>(row[SizeHashIndex]),
                };
                if (!rangeBegin) {
                    rangeBegin = rangeEnd;
                }
            }
            // The server accepted this page, so a range within it fits the output row limit.
            if (rangeBegin) {
                LoadRange(conditions, *rangeBegin, *rangeEnd, partitionFiltered, selectRowsOptions, &chunks);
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
        const THashedKey& begin,
        const THashedKey& end,
        bool partitionFiltered,
        const TSelectRowsOptions& selectRowsOptions,
        std::vector<TChunk>* chunks)
    {
        auto pageConditions = conditions;
        pageConditions.push_back(FormatCursor(">=", begin.Key, begin.Hash, partitionFiltered));
        pageConditions.push_back(FormatCursor("<=", end.Key, end.Hash, partitionFiltered));
        ui64 lastHash = 0;
        LoadPage(MakeSelectQuery(TablePath_, LoadProjection, pageConditions, std::nullopt), selectRowsOptions, chunks, &lastHash);
    }

    i64 LoadPage(
        const std::string& query,
        const TSelectRowsOptions& selectRowsOptions,
        std::vector<TChunk>* chunks,
        ui64* lastHash)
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
                        .PartitionId = FromUnversionedValue<TPartitionId>(row[LoadPartitionIdIndex]),
                        .StreamId = TStreamId(FromUnversionedValue<std::string>(row[LoadStreamIdIndex])),
                        .ChunkId = FromUnversionedValue<i64>(row[LoadChunkIdIndex]),
                    },
                    .Data = std::move(rawData),
                    .ProcessedMask = std::move(processedMask),
                });
                *lastHash = FromUnversionedValue<ui64>(row[LoadHashIndex]);
            }
        }
        Context_->LoadThroughputThrottler->RegisterRows(Tag_, sizes);

        Metrics_.SelectRows.Increment(std::ssize(sizes));
        Metrics_.SelectBytes.Increment(totalBytes);
        Metrics_.SelectTime.Record(selectElapsed);

        return std::ssize(rowset->GetRows());
    }

    // The cursor holds literals only: the range inferrer cannot narrow a scan by a function call,
    // so every page would reread the earlier ones.
    static std::string FormatCursor(TStringBuf op, const TTableKey& key, ui64 hash, bool partitionFiltered)
    {
        if (partitionFiltered) {
            return Format("(stream_id, chunk_id) %v (%Qv, %v)", op, key.StreamId.Underlying(), key.ChunkId);
        }
        return Format("(hash, partition_id, stream_id, chunk_id) %v (%vu, %Qv, %Qv, %v)",
            op,
            hash,
            ToString(key.PartitionId),
            key.StreamId.Underlying(),
            key.ChunkId);
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

ICompactPartitionOutputMessagesPtr CreateCompactPartitionOutputMessages(
    TContextPtr context,
    TDynamicTableRequestSpecPtr dynamicSpec)
{
    return New<TCompactPartitionOutputMessages>(std::move(context), std::move(dynamicSpec));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
