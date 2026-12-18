#include "frontier_deduplication.h"

#include "common.h"
#include "context.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/dynamic_table_client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow::NTables {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

std::optional<TYsonString> SerializeFrontierBound(const std::optional<TKey>& key)
{
    if (!key || *key == MinKey() || *key == MaxKey()) {
        return std::nullopt;
    }
    return ConvertToYsonString(key->Underlying());
}

namespace {

std::optional<TKey> FromBoundValue(const TUnversionedValue& value)
{
    if (value.Type == EValueType::Null) {
        return std::nullopt;
    }
    return ConvertTo<TKey>(FromUnversionedValue<TYsonString>(value));
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TFrontierDeduplicationTable
    : public IFrontierDeduplicationTable
{
public:
    TFrontierDeduplicationTable(TContextPtr context, TDynamicTableRequestSpecPtr dynamicSpec)
        : Context_(context->WithTableName(FrontierDeduplicationTableName))
        , DynamicSpec_(std::move(dynamicSpec))
        , StatePath_(NYPath::YPathJoin(Context_->PipelinePath.GetPath(), FrontierDeduplicationTableName))
        , RangesPath_(NYPath::YPathJoin(Context_->PipelinePath.GetPath(), FrontierDeduplicationRangesTableName))
        , StateTag_(Context_->Tag.value_or(std::string{FrontierDeduplicationTableName}))
        , RangesTag_(StateTag_ + "_ranges")
        , LookupRows_(Context_->Profiler.WithMemOnly().Counter("/lookup_rows"))
        , LookupBytes_(Context_->Profiler.WithMemOnly().Counter("/lookup_bytes"))
        , SelectRows_(Context_->Profiler.WithMemOnly().Counter("/select_rows"))
        , WriteRows_(Context_->Profiler.WithMemOnly().Counter("/write_rows"))
        , WriteBytes_(Context_->Profiler.WithMemOnly().Counter("/write_bytes"))
        , EraseRows_(Context_->Profiler.WithMemOnly().Counter("/erase_rows"))
    { }

    void Reconfigure(TDynamicTableRequestSpecPtr dynamicSpec) override
    {
        DynamicSpec_ = std::move(dynamicSpec);
    }

    TFuture<std::optional<TStateRow>> LookupState(TPartitionId partitionId) override
    {
        return BIND([this, this_ = MakeStrong(this), partitionId] () -> std::optional<TStateRow> {
            auto nameTable = New<TNameTable>();
            TUnversionedRowsBuilder builder;
            builder.AddRow(TAnnotatedValue(ToString(partitionId), nameTable->GetIdOrRegisterName("partition_id")));
            std::vector<TStateRow> rows;
            LookupStatePage(nameTable, builder.Build(), &rows, /*includeReferences*/ true);
            if (rows.empty()) {
                return std::nullopt;
            }
            YT_VERIFY(rows.size() == 1);
            return std::move(rows.front());
        })
            .AsyncVia(GetCurrentInvoker())
            .Run();
    }

    TFuture<std::vector<TStateRow>> LookupParents(std::vector<TPartitionId> partitionIds) override
    {
        if (partitionIds.empty()) {
            return MakeFuture(std::vector<TStateRow>());
        }
        return BIND([this, this_ = MakeStrong(this), partitionIds = std::move(partitionIds)] {
            auto nameTable = New<TNameTable>();
            const i32 partitionIdField = nameTable->GetIdOrRegisterName("partition_id");
            TUnversionedRowsBuilder builder;
            for (const auto& partitionId : partitionIds) {
                builder.AddRow(TAnnotatedValue(ToString(partitionId), partitionIdField));
            }
            const auto keys = builder.Build();
            std::vector<TStateRow> rows;
            TSelectLimiter limiter(DynamicSpec_);
            i64 offset = 0;
            while (offset < std::ssize(keys)) {
                const auto count = std::min<i64>(limiter.Get(), std::ssize(keys) - offset);
                LookupStatesByDataSize(nameTable, keys.Slice(offset, offset + count), &rows);
                offset += count;
            }
            return rows;
        })
            .AsyncVia(GetCurrentInvoker())
            .Run();
    }

    TFuture<std::vector<TRangeRow>> ReadRanges(TComputationId computationId) override
    {
        return BIND([this, this_ = MakeStrong(this), computationId = std::move(computationId)] {
            std::vector<TRangeRow> rows;
            TSelectLimiter limiter(DynamicSpec_);
            while (true) {
                const i64 limit = limiter.Get();
                WaitFor(Context_->LoadThroughputThrottler->ThrottleKeys(RangesTag_, limit)).ThrowOnError();
                auto query = Format("partition_id, lower_key, upper_key from [%v] where computation_id = %Qv%v limit %v",
                    RangesPath_,
                    computationId,
                    rows.empty() ? std::string() : std::string(Format(" and partition_id > %Qv", ToString(rows.back().PartitionId))),
                    limit);
                TSelectRowsOptions options;
                options.Timestamp = NTransactionClient::SyncLastCommittedTimestamp;
                // The query bounds its own page, independently of the connection defaults.
                options.InputRowLimit = std::numeric_limits<i64>::max();
                options.OutputRowLimit = limit;
                auto result = WaitFor(Context_->Client->SelectRows(query, options))
                    .ValueOrThrow();

                const auto& rowset = result.Rowset;
                const auto& schema = rowset->GetSchema();
                const i32 partitionIdIndex = schema->GetColumnIndexOrThrow("partition_id");
                const i32 lowerKeyIndex = schema->GetColumnIndexOrThrow("lower_key");
                const i32 upperKeyIndex = schema->GetColumnIndexOrThrow("upper_key");
                std::vector<i64> sizes;
                sizes.reserve(rowset->GetRows().Size());
                for (const auto& row : rowset->GetRows()) {
                    sizes.push_back(GetDataWeight(row));
                    rows.push_back({
                        .PartitionId = FromUnversionedValue<TPartitionId>(row[partitionIdIndex]),
                        .LowerKey = FromBoundValue(row[lowerKeyIndex]),
                        .UpperKey = FromBoundValue(row[upperKeyIndex]),
                    });
                }
                Context_->LoadThroughputThrottler->RegisterKeys(RangesTag_, sizes);
                SelectRows_.Increment(std::ssize(sizes));
                if (std::ssize(sizes) < limit) {
                    break;
                }
            }
            return rows;
        })
            .AsyncVia(GetCurrentInvoker())
            .Run();
    }

    void WriteState(IDynamicTableTransactionPtr transaction, const TStateRow& row) override
    {
        auto nameTable = New<TNameTable>();
        const i32 partitionIdField = nameTable->GetIdOrRegisterName("partition_id");
        const i32 maxSystemTimestampField = nameTable->GetIdOrRegisterName("max_system_timestamp");
        const i32 gcWatermarkField = nameTable->GetIdOrRegisterName("gc_watermark");
        const i32 stateCodecField = nameTable->GetIdOrRegisterName("state_codec");
        const i32 stateField = nameTable->GetIdOrRegisterName("state");
        const i32 dataSizeField = nameTable->GetIdOrRegisterName("data_size");

        const auto partitionId = ToString(row.PartitionId);
        TUnversionedRowBuilder builder;
        builder.AddValue(MakeUnversionedStringValue(partitionId, partitionIdField));
        builder.AddValue(MakeUnversionedUint64Value(row.MaxSystemTimestamp.Underlying(), maxSystemTimestampField));
        builder.AddValue(MakeUnversionedUint64Value(row.GcWatermark.Underlying(), gcWatermarkField));
        builder.AddValue(MakeUnversionedInt64Value(static_cast<i64>(row.StateCodec), stateCodecField));
        builder.AddValue(MakeUnversionedStringValue(row.State, stateField));
        builder.AddValue(MakeUnversionedInt64Value(std::ssize(row.State), dataSizeField));
        if (row.References) {
            builder.AddValue(MakeUnversionedStringValue(*row.References, nameTable->GetIdOrRegisterName("references")));
        }

        auto rowBuffer = New<TRowBuffer>();
        auto capturedRow = rowBuffer->CaptureRow(builder.GetRow());
        WriteBytes_.Increment(GetDataWeight(capturedRow));
        std::vector<TRowModification> rows{NRowModifications::TWriteRow(capturedRow)};
        transaction->ModifyRows(StatePath_, nameTable, MakeSharedRange(std::move(rows), std::move(rowBuffer)));
        WriteRows_.Increment();
    }

    void WriteRange(
        IDynamicTableTransactionPtr transaction,
        const TComputationId& computationId,
        const TRangeRow& row) override
    {
        auto nameTable = New<TNameTable>();
        const i32 computationIdField = nameTable->GetIdOrRegisterName("computation_id");
        const i32 partitionIdField = nameTable->GetIdOrRegisterName("partition_id");
        const i32 lowerKeyField = nameTable->GetIdOrRegisterName("lower_key");
        const i32 upperKeyField = nameTable->GetIdOrRegisterName("upper_key");

        const auto partitionId = ToString(row.PartitionId);
        const auto lowerKey = SerializeFrontierBound(row.LowerKey);
        const auto upperKey = SerializeFrontierBound(row.UpperKey);
        TUnversionedRowBuilder builder;
        builder.AddValue(MakeUnversionedStringValue(computationId.Underlying(), computationIdField));
        builder.AddValue(MakeUnversionedStringValue(partitionId, partitionIdField));
        builder.AddValue(lowerKey
                ? MakeUnversionedAnyValue(lowerKey->AsStringBuf(), lowerKeyField)
                : MakeUnversionedNullValue(lowerKeyField));
        builder.AddValue(upperKey
                ? MakeUnversionedAnyValue(upperKey->AsStringBuf(), upperKeyField)
                : MakeUnversionedNullValue(upperKeyField));

        auto rowBuffer = New<TRowBuffer>();
        std::vector<TRowModification> rows{NRowModifications::TWriteRow(rowBuffer->CaptureRow(builder.GetRow()))};
        transaction->ModifyRows(RangesPath_, nameTable, MakeSharedRange(std::move(rows), std::move(rowBuffer)));
        WriteRows_.Increment();
    }

    void Delete(
        IDynamicTableTransactionPtr transaction,
        const TComputationId& computationId,
        const std::vector<TPartitionId>& partitionIds) override
    {
        if (partitionIds.empty()) {
            return;
        }

        auto stateNameTable = New<TNameTable>();
        const i32 statePartitionIdField = stateNameTable->GetIdOrRegisterName("partition_id");
        auto rangesNameTable = New<TNameTable>();
        const i32 rangesComputationIdField = rangesNameTable->GetIdOrRegisterName("computation_id");
        const i32 rangesPartitionIdField = rangesNameTable->GetIdOrRegisterName("partition_id");

        auto stateRowBuffer = New<TRowBuffer>();
        auto rangesRowBuffer = New<TRowBuffer>();
        std::vector<TRowModification> stateRows;
        std::vector<TRowModification> rangesRows;
        for (const auto& partitionId : partitionIds) {
            const auto partitionIdString = ToString(partitionId);
            {
                TUnversionedRowBuilder builder;
                builder.AddValue(MakeUnversionedStringValue(partitionIdString, statePartitionIdField));
                stateRows.push_back(NRowModifications::TDeleteRow(stateRowBuffer->CaptureRow(builder.GetRow())));
            }
            {
                TUnversionedRowBuilder builder;
                builder.AddValue(MakeUnversionedStringValue(computationId.Underlying(), rangesComputationIdField));
                builder.AddValue(MakeUnversionedStringValue(partitionIdString, rangesPartitionIdField));
                rangesRows.push_back(NRowModifications::TDeleteRow(rangesRowBuffer->CaptureRow(builder.GetRow())));
            }
        }
        transaction->ModifyRows(StatePath_, stateNameTable, MakeSharedRange(std::move(stateRows), std::move(stateRowBuffer)));
        transaction->ModifyRows(RangesPath_, rangesNameTable, MakeSharedRange(std::move(rangesRows), std::move(rangesRowBuffer)));
        EraseRows_.Increment(2 * std::ssize(partitionIds));
    }

private:
    const TContextPtr Context_;
    TDynamicTableRequestSpecPtr DynamicSpec_;
    const NYPath::TYPath StatePath_;
    const NYPath::TYPath RangesPath_;
    const std::string StateTag_;
    const std::string RangesTag_;

    NProfiling::TCounter LookupRows_;
    NProfiling::TCounter LookupBytes_;
    NProfiling::TCounter SelectRows_;
    NProfiling::TCounter WriteRows_;
    NProfiling::TCounter WriteBytes_;
    NProfiling::TCounter EraseRows_;

    void LookupStatesByDataSize(
        const TNameTablePtr& nameTable,
        const TSharedRange<TLegacyKey>& keys,
        std::vector<TStateRow>* rows)
    {
        // A single parent needs no size lookup.
        if (keys.Size() == 1) {
            LookupStatePage(nameTable, keys, rows);
            return;
        }

        // Retired rows can disappear between lookups, but their state never grows.
        TLookupRowsOptions options;
        options.Timestamp = NTransactionClient::SyncLastCommittedTimestamp;
        options.ColumnFilter = TColumnFilter({nameTable->GetIdOrRegisterName("data_size")});
        options.KeepMissingRows = true;
        WaitFor(Context_->LoadThroughputThrottler->ThrottleKeys(StateTag_, std::ssize(keys))).ThrowOnError();
        auto sizes = WaitFor(Context_->Client->LookupRows(StatePath_, nameTable, keys, options))
            .ValueOrThrow()
            .Rowset;
        auto sizeRows = sizes->GetRows();
        YT_VERIFY(sizeRows.Size() == keys.Size());
        std::vector<i64> keySizes;
        keySizes.reserve(sizeRows.Size());
        for (const auto& row : sizeRows) {
            if (row) {
                keySizes.push_back(GetDataWeight(row));
            }
        }
        Context_->LoadThroughputThrottler->RegisterKeys(StateTag_, keySizes);

        TDataSizeLimiter limiter(DynamicSpec_->SelectMaxDataWeight);
        i64 begin = 0;
        for (i64 index = 0; index < std::ssize(sizeRows); ++index) {
            const auto& row = sizeRows[index];
            auto size = row ? FromUnversionedValue<std::optional<i64>>(row[0]).value_or(MaxStringValueLength) : 0;
            if (!limiter.TryAdd(size)) {
                LookupStatePage(nameTable, keys.Slice(begin, index), rows);
                begin = index;
                limiter.Reset();
                limiter.TryAdd(size);
            }
        }
        LookupStatePage(nameTable, keys.Slice(begin, keys.Size()), rows);
    }

    void LookupStatePage(
        const TNameTablePtr& nameTable,
        const TSharedRange<TLegacyKey>& keys,
        std::vector<TStateRow>* rows,
        bool includeReferences = false)
    {
        TLookupRowsOptions options;
        options.Timestamp = NTransactionClient::SyncLastCommittedTimestamp;
        if (!includeReferences) {
            options.ColumnFilter = TColumnFilter({
                nameTable->GetIdOrRegisterName("partition_id"),
                nameTable->GetIdOrRegisterName("max_system_timestamp"),
                nameTable->GetIdOrRegisterName("gc_watermark"),
                nameTable->GetIdOrRegisterName("state_codec"),
                nameTable->GetIdOrRegisterName("state"),
            });
        }
        WaitFor(Context_->LoadThroughputThrottler->ThrottleRows(StateTag_, std::ssize(keys))).ThrowOnError();
        auto result = WaitFor(Context_->Client->LookupRows(StatePath_, nameTable, keys, options))
            .ValueOrThrow();

        const auto& rowset = result.Rowset;
        const auto& schema = rowset->GetSchema();
        const i32 partitionIdIndex = schema->GetColumnIndexOrThrow("partition_id");
        const i32 maxSystemTimestampIndex = schema->GetColumnIndexOrThrow("max_system_timestamp");
        const i32 gcWatermarkIndex = schema->GetColumnIndexOrThrow("gc_watermark");
        const i32 stateCodecIndex = schema->GetColumnIndexOrThrow("state_codec");
        const i32 stateIndex = schema->GetColumnIndexOrThrow("state");
        const i32 referencesIndex = includeReferences ? schema->GetColumnIndexOrThrow("references") : -1;
        std::vector<i64> sizes;
        sizes.reserve(rowset->GetRows().Size());
        i64 bytes = 0;
        for (const auto& row : rowset->GetRows()) {
            if (!row) {
                continue;
            }
            rows->push_back({
                .PartitionId = FromUnversionedValue<TPartitionId>(row[partitionIdIndex]),
                .MaxSystemTimestamp = TSystemTimestamp(FromUnversionedValue<ui64>(row[maxSystemTimestampIndex])),
                .GcWatermark = TSystemTimestamp(FromUnversionedValue<ui64>(row[gcWatermarkIndex])),
                .StateCodec = static_cast<NCompression::ECodec>(FromUnversionedValue<i64>(row[stateCodecIndex])),
                .State = FromUnversionedValue<std::string>(row[stateIndex]),
                .References = includeReferences ? FromUnversionedValue<std::optional<std::string>>(row[referencesIndex]) : std::nullopt,
            });
            sizes.push_back(GetDataWeight(row));
            bytes += sizes.back();
        }
        Context_->LoadThroughputThrottler->RegisterRows(StateTag_, sizes);
        LookupRows_.Increment(std::ssize(sizes));
        LookupBytes_.Increment(bytes);
    }
};

////////////////////////////////////////////////////////////////////////////////

IFrontierDeduplicationTablePtr CreateFrontierDeduplicationTable(
    TContextPtr context,
    TDynamicTableRequestSpecPtr dynamicSpec)
{
    return New<TFrontierDeduplicationTable>(std::move(context), std::move(dynamicSpec));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
