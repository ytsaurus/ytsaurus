#include "simple_external_state_manager.h"

#include "external_state_timestamp.h"

#include <yt/yt/flow/library/cpp/common/companion_state_adapter.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/payload.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/state_cache.h>
#include <yt/yt/flow/library/cpp/common/yt_path_option.h>

#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/rowset.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/yt/compact_containers/compact_vector.h>

namespace NYT::NFlow {

using namespace NTableClient;
using namespace NApi;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

int GetTimestampColumnIndex(const TTableSchemaPtr& schema, const TExternalStateTimestampSpecPtr& timestampSpec)
{
    if (!timestampSpec || !schema) {
        return -1;
    }
    ValidateTimestampFilterColumn({.Column = timestampSpec->Column}, *schema);
    return schema->GetColumnIndexOrThrow(timestampSpec->Column);
}

} // namespace

TSimpleExternalState::TSimpleExternalState(
    TPayload payload,
    TTableSchemaPtr schema,
    const TExternalStateTimestampSpecPtr& timestampSpec)
    : Payload_(std::move(payload))
    , Schema_(std::move(schema))
    , TimestampFormat_(timestampSpec ? std::optional(timestampSpec->Format) : std::nullopt)
    , TimestampColumnIndex_(GetTimestampColumnIndex(Schema_, timestampSpec))
{ }

const TTableSchemaPtr& TSimpleExternalState::GetSchema() const
{
    return Schema_;
}

TSystemTimestamp TSimpleExternalState::GetTimestamp() const
{
    THROW_ERROR_EXCEPTION_UNLESS(TimestampFormat_, "State timestamp is not configured");
    if (GetColumnCount() == 0) {
        return ZeroSystemTimestamp;
    }
    return ParseToSystemTimestamp(GetColumn(TimestampColumnIndex_), *TimestampFormat_);
}

void TSimpleExternalState::SetTimestamp(TSystemTimestamp timestamp)
{
    THROW_ERROR_EXCEPTION_UNLESS(TimestampFormat_ && TimestampColumnIndex_ >= 0, "State timestamp is not configured");
    const auto& column = Schema_->Columns()[TimestampColumnIndex_];
    auto value = timestamp == ZeroSystemTimestamp
        ? MakeUnversionedNullValue()
        : MakeStateTimestampValue(timestamp, *TimestampFormat_, column.GetWireType());
    SetColumn(TimestampColumnIndex_, value);
}

int TSimpleExternalState::GetColumnCount() const
{
    return Overrides_.empty() ? Payload_.Underlying().GetCount() : std::ssize(Overrides_);
}

int TSimpleExternalState::GetColumnIndex(TStringBuf columnName) const
{
    THROW_ERROR_EXCEPTION_UNLESS(Schema_, "State schema is not configured");

    return Schema_->GetColumnIndexOrThrow(columnName);
}

void TSimpleExternalState::ValidateColumnId(int columnId) const
{
    // clang-format off
    THROW_ERROR_EXCEPTION_UNLESS(Schema_ && columnId >= 0 && columnId < Schema_->GetColumnCount(), "Invalid state column id %v",
        columnId);
    // clang-format on
}

TUnversionedValue TSimpleExternalState::GetColumn(TStringBuf columnName) const
{
    return GetColumn(GetColumnIndex(columnName));
}

TUnversionedValue TSimpleExternalState::GetColumn(int columnId) const
{
    if (columnId >= 0 && columnId < std::ssize(Overrides_) && Overrides_[columnId].Type() != EValueType::TheBottom) {
        return Overrides_[columnId];
    }

    if (columnId >= 0 && columnId < Payload_.Underlying().GetCount()) {
        return Payload_.Underlying()[columnId];
    }

    ValidateColumnId(columnId);
    return MakeUnversionedNullValue(columnId);
}

void TSimpleExternalState::SetColumn(TStringBuf columnName, TUnversionedValue value)
{
    SetColumn(GetColumnIndex(columnName), value);
}

void TSimpleExternalState::SetColumn(int columnId, TUnversionedValue value)
{
    ValidateColumnId(columnId);
    ValidateValueType(
        value,
        Schema_->Columns()[columnId],
        /*typeAnyAcceptsAllValues*/ false,
        /*ignoreRequired*/ true,
        /*validateAnyIsValidYson*/ true);

    if (Overrides_.empty()) {
        Overrides_.resize(Schema_->GetColumnCount());
    }

    value.Id = columnId;
    Overrides_[columnId] = TUnversionedOwningValue(value);
}

const TPayload& TSimpleExternalState::GetPayload() const
{
    THROW_ERROR_EXCEPTION_UNLESS(Overrides_.empty(), "State has pending column updates. Call ConstructPayload() first");

    return Payload_;
}

const TPayload& TSimpleExternalState::ConstructPayload()
{
    if (Overrides_.empty()) {
        return Payload_;
    }

    TCompactVector<TUnversionedValue, 16> values;
    values.reserve(Overrides_.size());
    for (int index = 0; index < std::ssize(Overrides_); ++index) {
        values.push_back(GetColumn(index));
    }

    SetPayload(TPayload{TPayload::TUnderlying(TRange(values.data(), values.size()))});
    return Payload_;
}

void TSimpleExternalState::SetPayload(TPayload&& payload)
{
    Payload_ = std::move(payload);
    Overrides_.clear();
}

void TSimpleExternalState::Clear()
{
    SetPayload(TPayloadBuilder(Schema_).Finish());
}

bool TSimpleExternalState::IsEmpty() const
{
    if (Overrides_.empty()) {
        return NYT::NFlow::IsEmpty(Payload_);
    }

    for (int index = 0; index < std::ssize(Overrides_); ++index) {
        if (GetColumn(index).Type != EValueType::Null) {
            return false;
        }
    }

    return true;
}

NYson::TYsonString TSimpleExternalState::ToYsonView() const
{
    if (!Schema_ || GetColumnCount() == 0) {
        return NYson::TYsonString(TStringBuf("#"));
    }

    // clang-format off
    return NYTree::BuildYsonStringFluently().DoMap([this] (auto fluent) {
        const auto count = std::min(Schema_->GetColumnCount(), GetColumnCount());
        for (int i = 0; i < count; ++i) {
            const auto& column = Schema_->Columns()[i];
            fluent.Item(column.Name()).Value(UnversionedValueToYson(GetColumn(i)));
        }
    });
    // clang-format on
}

////////////////////////////////////////////////////////////////////////////////

namespace NSimpleExternalState {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

void ValidateTableSchema(const TTableSchema& keySchema, const TTableSchema& tableSchema)
{
    THROW_ERROR_EXCEPTION_UNLESS(
        keySchema.GetColumnCount() < tableSchema.GetColumnCount(),
        "Too few columns in table schema");
    for (int i = 0; i < keySchema.GetColumnCount(); ++i) {
        const auto& keyColumn = keySchema.Columns()[i];
        const auto& column = tableSchema.Columns()[i];
        if (column.Name() != keyColumn.Name()) {
            THROW_ERROR_EXCEPTION(
                "Table schema differs from group-by schema: "
                "column name %Qv does not match group-by column name %Qv",
                column.Name(),
                keyColumn.Name());
        }
        const auto& columnType = *MakeOptionalIfNot(column.LogicalType());
        const auto& keyColumnType = *MakeOptionalIfNot(keyColumn.LogicalType());
        if (columnType != keyColumnType) {
            THROW_ERROR_EXCEPTION(
                "Table schema differs from group-by schema: "
                "column %Qv has type %v while group-by column has type %v",
                column.Name(),
                columnType,
                keyColumnType);
        }
        if (column.Expression() != keyColumn.Expression()) {
            THROW_ERROR_EXCEPTION(
                "Table schema differs from group-by schema: "
                "column %Qv has expression %v while group-by column has expression %v",
                column.Name(),
                column.Expression(),
                keyColumn.Expression());
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

struct TKeyLookupBatch
{
    TNameTablePtr NameTable;
    TSharedRange<TUnversionedRow> Rows;
};

TKeyLookupBatch BuildKeyLookupBatch(const TTableSchemaPtr& keySchema, TRange<TKey> keys)
{
    auto lookupSchema = keySchema->ToSorted(keySchema->GetColumnNames())->ToLookup();
    auto nameTable = TNameTable::FromSchema(*lookupSchema);

    auto rowBuffer = New<TRowBuffer>();
    std::vector<TUnversionedRow> rows;
    rows.reserve(keys.size());

    for (const auto& key : keys) {
        int nextId = 0;
        TUnversionedRowBuilder builder;
        for (int i = 0; i < keySchema->GetColumnCount(); ++i) {
            const auto& column = keySchema->Columns()[i];
            if (!column.Expression()) {
                auto value = key.Underlying()[i];
                value.Id = nextId;
                nextId += 1;
                builder.AddValue(value);
            }
        }
        rows.push_back(rowBuffer->CaptureRow(builder.GetRow()));
    }

    return {
        .NameTable = std::move(nameTable),
        .Rows = MakeSharedRange(std::move(rows), std::move(rowBuffer)),
    };
}

////////////////////////////////////////////////////////////////////////////////

TLoadedStates ParseKeyLookupResult(
    const TTableSchemaPtr& keySchema,
    const TTableSchemaPtr& expectedStateSchema,
    const TUnversionedLookupRowsResult& result)
{
    auto resultSchema = result.Rowset->GetSchema();
    ValidateTableSchema(*keySchema, *resultSchema);

    auto keyCount = keySchema->GetColumnCount();
    // Canonicalize the state schema so a YT-side column reorder doesn't look
    // like a real schema change.
    auto resultStateSchema = New<TTableSchema>(std::vector(
        resultSchema->Columns().begin() + keyCount,
        resultSchema->Columns().end()));
    auto canonicalStateSchema = resultStateSchema->ToCanonical();

    if (expectedStateSchema && *expectedStateSchema != *canonicalStateSchema) {
        THROW_ERROR_EXCEPTION("State schemas disagree")
            .With("expected_state_schema", expectedStateSchema)
            .With("actual_state_schema", canonicalStateSchema);
    }
    auto stateSchema = expectedStateSchema ? expectedStateSchema : canonicalStateSchema;

    std::vector<int> resultPosToCanonical(resultStateSchema->GetColumnCount());
    for (int i = 0; i < resultStateSchema->GetColumnCount(); ++i) {
        resultPosToCanonical[i] = stateSchema->GetColumnIndexOrThrow(
            resultStateSchema->Columns()[i].Name());
    }

    auto rows = result.Rowset->GetRows();
    std::vector<TPayload> payloads;
    payloads.reserve(rows.Size());
    for (const auto& row : rows) {
        TPayloadBuilder builder(stateSchema);
        for (const auto& value : row) {
            if (value.Id < keyCount) {
                continue;
            }
            builder.SetValue(value, resultPosToCanonical[value.Id - keyCount]);
        }
        payloads.push_back(builder.Finish());
    }

    return {
        .StateSchema = std::move(stateSchema),
        .Payloads = std::move(payloads),
    };
}

////////////////////////////////////////////////////////////////////////////////

void EnsureSchema(
    NTableClient::TTableSchemaPtr& slot,
    const NTableClient::TTableSchemaPtr& candidate,
    const TKey& key)
{
    if (!slot) {
        slot = candidate;
    } else if (*slot != *candidate) {
        THROW_ERROR_EXCEPTION("State schemas disagree")
            .With("expected_state_schema", slot)
            .With("cached_state_schema", candidate)
            .With("key", key);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TOperator::TOperator(
    TTableSchemaPtr keySchema,
    IClientBasePtr client,
    NYPath::TYPath path)
    : KeySchema_(std::move(keySchema))
    , Client_(std::move(client))
    , Path_(std::move(path))
{ }

TFuture<TLoadedStates> TOperator::Lookup(
    TRange<TKey> keys,
    TTableSchemaPtr expectedStateSchema) const
{
    auto batch = BuildKeyLookupBatch(KeySchema_, keys);

    TLookupRowsOptions options;
    options.KeepMissingRows = true;
    options.Timestamp = NTransactionClient::SyncLastCommittedTimestamp;
    return Client_->LookupRows(
        Path_,
        std::move(batch.NameTable),
        batch.Rows,
        options)
        .AsUnique()
        .Apply(BIND([keySchema = KeySchema_, expectedStateSchema = std::move(expectedStateSchema)] (TUnversionedLookupRowsResult&& result) {
            return ParseKeyLookupResult(keySchema, expectedStateSchema, result);
        }));
}

void TOperator::Write(
    const IRetryableTransactionPtr& tx,
    const TTableSchemaPtr& stateSchema,
    const THashMap<TKey, TPayload>& oldPayloads,
    const THashMap<TKey, TPayload>& newPayloads,
    const THashSet<TKey>& erasedKeys) const
{
    YT_VERIFY(stateSchema || oldPayloads.empty());
    YT_VERIFY(oldPayloads.size() == newPayloads.size());

    auto rowBuffer = New<TRowBuffer>();
    std::vector<TRowModification> rows;

    // Adds the non-expression key columns of |key|; returns the next value id.
    auto addKeyColumns = [&] (TUnversionedRowBuilder& builder, const TKey& key) {
        int nextId = 0;
        for (int i = 0; i < KeySchema_->GetColumnCount(); ++i) {
            const auto& column = KeySchema_->Columns()[i];
            if (!column.Expression()) {
                auto value = key.Underlying()[i];
                value.Id = nextId;
                nextId += 1;
                builder.AddValue(value);
            }
        }
        return nextId;
    };

    for (const auto& key : erasedKeys) {
        TUnversionedRowBuilder builder;
        addKeyColumns(builder, key);
        rows.push_back(NRowModifications::TDeleteRow(rowBuffer->CaptureRow(builder.GetRow())));
    }

    for (const auto& [key, oldPayload] : oldPayloads) {
        const auto& newPayload = GetOrCrash(newPayloads, key);
        if (TBitwiseUnversionedRowEqual()(oldPayload.Underlying(), newPayload.Underlying())) {
            continue;
        }

        TUnversionedRowBuilder builder;
        int nextId = addKeyColumns(builder, key);

        if (IsEmpty(newPayload)) {
            auto row = rowBuffer->CaptureRow(builder.GetRow());
            rows.push_back(NRowModifications::TDeleteRow(row));
        } else {
            YT_VERIFY(oldPayload.Underlying().GetCount() == newPayload.Underlying().GetCount());
            for (int i = 0; i < newPayload.Underlying().GetCount(); ++i) {
                const auto& oldValue = oldPayload.Underlying()[i];
                const auto& newValue = newPayload.Underlying()[i];
                if (!TBitwiseUnversionedValueEqual()(oldValue, newValue)) {
                    auto value = newValue;
                    value.Id = nextId;
                    builder.AddValue(value);
                }
                nextId += 1;
            }
            auto row = rowBuffer->CaptureRow(builder.GetRow());
            rows.push_back(NRowModifications::TWriteRow(row));
        }
    }

    if (rows.empty()) {
        return;
    }

    auto lookupKeySchema = KeySchema_->ToSorted(KeySchema_->GetColumnNames())->ToLookup();
    auto fullSchema = New<TTableSchema>(ConcatVectors(
        lookupKeySchema->Columns(),
        stateSchema ? stateSchema->Columns() : std::vector<TColumnSchema>{}));
    auto nameTable = TNameTable::FromSchema(*fullSchema);
    tx->ModifyRows(
        Path_,
        nameTable,
        MakeSharedRange(std::move(rows), std::move(rowBuffer)));
}

////////////////////////////////////////////////////////////////////////////////

void TOperator::ValidateTimestampFilter(const TExternalStateTimestampSpecPtr& spec) const
{
    ValidateTimestampFilterSchema(spec, Client_, Path_, &FutureListingSchema_);
}

TFuture<TOperator::TListedKeys> TOperator::ListKeys(
    std::optional<TKey> lowerKey,
    std::optional<TKey> upperKey,
    std::optional<TKey> offsetExclusive,
    i64 limit,
    std::optional<TTimestampFilter> timeFilter) const
{
    auto schema = timeFilter
        ? GetOrFetchListingSchema(Client_, Path_, &FutureListingSchema_)
        : MakeFuture<TTableSchemaPtr>(nullptr);
    return schema.Apply(BIND(
        &SelectStateKeys,
        KeySchema_,
        Client_,
        Path_,
        std::move(lowerKey),
        std::move(upperKey),
        std::move(offsetExclusive),
        limit,
        std::move(timeFilter)));
}

////////////////////////////////////////////////////////////////////////////////

void TCachedValue::Compress()
{ }

void TCachedValue::Decompress()
{ }

i64 TCachedValue::GetWeight()
{
    return Payload.Underlying().GetSpaceUsed();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NSimpleExternalState

////////////////////////////////////////////////////////////////////////////////

void TSimpleExternalStateManagerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("path", &TThis::Path)
        .AddOption(EYTPathOwnership::ExclusiveWrite);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicSimpleExternalStateManagerSpec::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

TSimpleExternalStateManager::TSimpleExternalStateManager(
    TExternalStateManagerContextPtr context,
    TDynamicExternalStateManagerContextPtr dynamicContext)
    : TExternalStateManagerBase<TSimpleExternalState>(context, std::move(dynamicContext))
    , StateCache_(context->StateCache)
    , Operator_(context->KeySchema, GetClient(), GetParameters()->Path.GetPath())
    , Logger(context->Logger)
{
    YT_VERIFY(StateCache_);
}

TFuture<void> TSimpleExternalStateManager::PreloadKeyStates(const THashSet<TKey>& keys)
{
    YT_TLOG_DEBUG("Preloading keys")
        .With("Count", keys.size());

    auto guard = Guard(Lock_);
    if (!EpochState_) {
        EpochState_.emplace();
    }

    std::vector<TKey> keysToLoad;
    keysToLoad.reserve(keys.size());
    i64 residentCount = 0;
    i64 cachedCount = 0;
    for (const auto& key : keys) {
        // Incremental: keys loaded or erased earlier in this epoch stay as they are.
        if (EpochState_->States.contains(key) || EpochState_->Erased.contains(key)) {
            ++residentCount;
            continue;
        }
        if (auto cached = ExtractCachedState(key)) {
            ++cachedCount;
            NSimpleExternalState::EnsureSchema(EpochState_->StateSchema, cached->Schema, key);
            auto state = New<TStateHolder>(cached->Payload, EpochState_->StateSchema, GetSpec()->Timestamp);
            EmplaceOrCrash(EpochState_->OldStates, key, cached->Payload);
            EmplaceOrCrash(EpochState_->States, key, std::move(state));
        } else {
            keysToLoad.push_back(key);
        }
    }

    if (keysToLoad.empty()) {
        YT_TLOG_DEBUG("No keys to load")
            .With("ResidentCount", residentCount)
            .With("CachedCount", cachedCount);
        return OKFuture;
    }

    YT_TLOG_DEBUG("Loading keys from YT")
        .With("ResidentCount", residentCount)
        .With("CachedCount", cachedCount)
        .With("LoadCount", keysToLoad.size());

    return Operator_.Lookup(keysToLoad, EpochState_->StateSchema)
        .AsUnique()
        .Apply(BIND([this, strongThis = MakeStrong(this), keys = std::move(keysToLoad)] (NSimpleExternalState::TLoadedStates&& loaded) {
            auto guard = Guard(Lock_);
            YT_TLOG_DEBUG("Preloaded keys")
                .With("Count", keys.size());
            YT_VERIFY(EpochState_);
            YT_VERIFY(std::ssize(keys) == std::ssize(loaded.Payloads));
            NSimpleExternalState::EnsureSchema(EpochState_->StateSchema, loaded.StateSchema, keys.front());
            for (int i = 0; i < std::ssize(keys); ++i) {
                // A concurrent preload may have landed first; never replace an epoch-resident state.
                if (EpochState_->States.contains(keys[i])) {
                    continue;
                }
                auto newState = New<TStateHolder>(loaded.Payloads[i], EpochState_->StateSchema, GetSpec()->Timestamp);
                EmplaceOrCrash(EpochState_->OldStates, keys[i], std::move(loaded.Payloads[i]));
                EmplaceOrCrash(EpochState_->States, keys[i], std::move(newState));
            }
        })
                .AsyncVia(GetCurrentInvoker()));
}

void TSimpleExternalStateManager::EraseKeyState(const TKey& key)
{
    auto guard = Guard(Lock_);
    if (!EpochState_) {
        EpochState_.emplace();
    }
    // Dropped, not cleared, so a later GetState cannot turn the deletion back into a write.
    EpochState_->States.erase(key);
    EpochState_->OldStates.erase(key);
    EpochState_->Erased.insert(key);
}

void TSimpleExternalStateManager::Sync(IRetryableTransactionPtr transaction)
{
    auto guard = Guard(Lock_);
    if (!EpochState_ || (EpochState_->OldStates.empty() && EpochState_->Erased.empty())) {
        YT_TLOG_DEBUG("Nothing to sync");
        EpochState_ = std::nullopt;
        return;
    }
    YT_TLOG_DEBUG("Syncing")
        .With("Count", EpochState_->OldStates.size())
        .With("ErasedCount", EpochState_->Erased.size());
    // An erase-only epoch has no schema and needs none: deletes carry key columns only.
    YT_VERIFY(EpochState_->StateSchema || EpochState_->OldStates.empty());

    THashMap<TKey, TPayload> newPayloads;
    newPayloads.reserve(EpochState_->States.size());
    for (const auto& [key, state] : EpochState_->States) {
        EmplaceOrCrash(newPayloads, key, state->Get().ConstructPayload());
    }

    Operator_.Write(transaction, EpochState_->StateSchema, EpochState_->OldStates, newPayloads, EpochState_->Erased);

    for (const auto& [key, payload] : newPayloads) {
        UpdateCache(key, payload, EpochState_->StateSchema);
    }
    for (const auto& key : EpochState_->Erased) {
        // Evict the cached row: it would outlive the deletion.
        StateCache_->Extract(key);
    }

    EpochState_ = std::nullopt;
}

IStateHolderPtr TSimpleExternalStateManager::GetState(const TKey& key)
{
    auto guard = Guard(Lock_);
    YT_TLOG_DEBUG("GetState")
        .With("Key", key);
    // Not preloaded: failing the job beats aborting the whole worker.
    THROW_ERROR_EXCEPTION_IF(EpochState_ && EpochState_->Erased.contains(key),
        "External state for key %v was erased in this epoch",
        key);
    THROW_ERROR_EXCEPTION_IF(!EpochState_ || !EpochState_->States.contains(key),
        "External state manager has no preloaded state for key %v; preload it via PreloadKeyStates",
        key);
    return GetOrCrash(EpochState_->States, key);
}

void TSimpleExternalStateManager::ValidateTimestampFilter() const
{
    Operator_.ValidateTimestampFilter(GetSpec()->Timestamp);
}

TFuture<IExternalStateManager::TListResult> TSimpleExternalStateManager::List(
    TFilter filter,
    i64 limit,
    std::optional<TKey> offsetExclusive)
{
    try {
        return Operator_.ListKeys(
            std::move(filter.LowerKey),
            std::move(filter.UpperKey),
            std::move(offsetExclusive),
            limit,
            BuildTimestampFilter(GetContext()->ExternalStateManagerSpec->Timestamp, filter.TimestampUpperBound));
    } catch (const std::exception& ex) {
        return MakeFuture<TListResult>(TError(ex));
    }
}

NSimpleExternalState::TCachedValuePtr TSimpleExternalStateManager::ExtractCachedState(const TKey& key)
{
    auto value = StateCache_->Extract(key);
    if (!value) {
        return nullptr;
    }
    auto cached = DynamicPointerCast<NSimpleExternalState::TCachedValue>(value);
    YT_VERIFY(cached);
    return cached;
}

void TSimpleExternalStateManager::UpdateCache(const TKey& key, const TPayload& payload, const TStateSchemaPtr& schema)
{
    auto cached = New<NSimpleExternalState::TCachedValue>();
    cached->Payload = payload;
    cached->Schema = schema;
    StateCache_->Insert(key, std::move(cached));
}

////////////////////////////////////////////////////////////////////////////////

void TSimpleExternalStateJoinerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("path", &TThis::Path)
        .AddOption(EYTPathOwnership::ReadOnly);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicSimpleExternalStateJoinerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("cache", &TThis::Cache)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

TSimpleExternalStateJoiner::TSimpleExternalStateJoiner(
    TExternalStateJoinerContextPtr context,
    TDynamicExternalStateJoinerContextPtr dynamicContext)
    : TExternalStateJoinerBase<TSimpleExternalState>(context, dynamicContext)
    , StateCache_(New<TExpiringJobNamedStateCache>(context->StateCache, GetDynamicParameters()->Cache))
    , Operator_(
        context->KeySchema,
        GetClient(GetParameters()->Path.GetCluster()),
        GetParameters()->Path.GetPath())
    , Logger(context->Logger)
{
    YT_VERIFY(StateCache_);

    SubscribeReconfigured(BIND([this] (const TDynamicExternalStateJoinerContextPtr& /*dynamicContext*/) {
        StateCache_->Reconfigure(GetDynamicParameters()->Cache);
    }));
}

TFuture<void> TSimpleExternalStateJoiner::PreloadKeyStates(const THashSet<TKey>& keys)
{
    YT_TLOG_DEBUG("Preloading keys")
        .With("Count", keys.size());

    auto guard = Guard(Lock_);

    std::vector<TKey> keysToLoad;
    keysToLoad.reserve(keys.size());
    for (const auto& key : keys) {
        if (States_.contains(key)) {
            continue;
        }
        if (auto extraction = ExtractCachedState(key)) {
            NSimpleExternalState::EnsureSchema(StateSchema_, extraction->Schema, key);
            auto state = New<TStateHolder>(std::move(extraction->Payload), StateSchema_, GetSpec()->Timestamp);
            EmplaceOrCrash(States_, key, std::move(state));
            EmplaceOrCrash(Cookies_, key, extraction->Cookie);
        } else {
            keysToLoad.push_back(key);
        }
    }

    if (keysToLoad.empty()) {
        YT_TLOG_DEBUG("All keys served from cache")
            .With("CachedCount", keys.size());
        return OKFuture;
    }

    YT_TLOG_DEBUG("Loading keys from YT")
        .With("CachedCount", keys.size() - keysToLoad.size())
        .With("LoadCount", keysToLoad.size());

    return Operator_.Lookup(keysToLoad, StateSchema_)
        .AsUnique()
        .Apply(BIND([this, strongThis = MakeStrong(this), keys = std::move(keysToLoad)] (NSimpleExternalState::TLoadedStates&& loaded) {
            auto guard = Guard(Lock_);
            YT_TLOG_DEBUG("Preloaded keys")
                .With("Count", keys.size());
            YT_VERIFY(std::ssize(keys) == std::ssize(loaded.Payloads));
            NSimpleExternalState::EnsureSchema(StateSchema_, loaded.StateSchema, keys.front());
            for (int i = 0; i < std::ssize(keys); ++i) {
                auto state = New<TStateHolder>(std::move(loaded.Payloads[i]), StateSchema_, GetSpec()->Timestamp);
                EmplaceOrCrash(States_, keys[i], std::move(state));
            }
        })
                .AsyncVia(GetCurrentInvoker()));
}

void TSimpleExternalStateJoiner::Reset()
{
    auto guard = Guard(Lock_);
    YT_TLOG_DEBUG("Resetting")
        .With("Count", States_.size());

    if (!States_.empty() && StateCache_->IsEnabled()) {
        for (const auto& [key, state] : States_) {
            std::optional<TCacheCookie> cookie;
            if (auto it = Cookies_.find(key); it != Cookies_.end()) {
                cookie = it->second;
            }
            UpdateCache(key, state->Get().ConstructPayload(), state->Get().GetSchema(), cookie);
        }
    }
    States_.clear();
    Cookies_.clear();
}

IStateHolderPtr TSimpleExternalStateJoiner::GetState(const TKey& key)
{
    auto guard = Guard(Lock_);
    YT_TLOG_DEBUG("GetState")
        .With("Key", key);
    auto it = States_.find(key);
    // A key the joiner was never asked to preload; failing the job beats aborting the whole worker.
    THROW_ERROR_EXCEPTION_IF(it == States_.end(),
        "External state joiner has no preloaded state for key %v",
        key);
    return it->second;
}

void TSimpleExternalStateJoiner::ValidateTimestampFilter() const
{
    Operator_.ValidateTimestampFilter(GetSpec()->Timestamp);
}

TFuture<IExternalStateJoiner::TListResult> TSimpleExternalStateJoiner::List(
    TFilter filter,
    i64 limit,
    std::optional<TKey> offsetExclusive)
{
    try {
        return Operator_.ListKeys(
            std::move(filter.LowerKey),
            std::move(filter.UpperKey),
            std::move(offsetExclusive),
            limit,
            BuildTimestampFilter(GetContext()->ExternalStateJoinerSpec->Timestamp, filter.TimestampUpperBound));
    } catch (const std::exception& ex) {
        return MakeFuture<TListResult>(TError(ex));
    }
}

std::optional<TSimpleExternalStateJoiner::TCachedExtraction> TSimpleExternalStateJoiner::ExtractCachedState(const TKey& key)
{
    auto extracted = StateCache_->Extract(key);
    if (!extracted) {
        return std::nullopt;
    }
    auto& [value, cookie] = *extracted;
    auto cached = DynamicPointerCast<NSimpleExternalState::TCachedValue>(value);
    YT_VERIFY(cached);
    return TCachedExtraction{
        .Payload = cached->Payload,
        .Schema = cached->Schema,
        .Cookie = cookie,
    };
}

void TSimpleExternalStateJoiner::UpdateCache(
    const TKey& key,
    const TPayload& payload,
    const TStateSchemaPtr& schema,
    const std::optional<TCacheCookie>& cookie)
{
    auto cached = New<NSimpleExternalState::TCachedValue>();
    cached->Payload = payload;
    cached->Schema = schema;
    StateCache_->Insert(key, std::move(cached), cookie);
}

////////////////////////////////////////////////////////////////////////////////

//! Companion bridge over the manager's states. Encode reproduces the wire-row
//! serialization companions have always received for simple external states.
class TSimpleExternalStateManager::TCompanionAdapter
    : public ICompanionStateAdapter
{
public:
    TCompanionAdapter(TIntrusivePtr<TSimpleExternalStateManager> manager, TStateName stateName)
        : Manager_(std::move(manager))
        , StateName_(std::move(stateName))
    { }

    TCompanionStateDescriptor Describe() const final
    {
        auto guard = Guard(Manager_->Lock_);
        return TCompanionStateDescriptor{
            .StateName = StateName_,
            .Format = EStateFormat::SimpleRow,
            .Schema = Manager_->EpochState_ ? Manager_->EpochState_->StateSchema : nullptr,
            .Timestamp = {.Spec = Manager_->GetSpec()->Timestamp},
        };
    }

    TSharedRef EncodeState(const TKey& key) final
    {
        auto state = GetTypedState(key);
        return TSharedRef::FromString(ToProto<TProtobufString>(state->Get().ConstructPayload()));
    }

    void ApplyState(const TKey& key, TSharedRef payload) final
    {
        auto state = GetTypedState(key);
        // Parses straight from the wire bytes; copying them into a protobuf
        // string first would double every returned payload.
        TCompactUnversionedOwningRow row;
        DeserializeFromBuffer(payload.Begin(), payload.End(), &row);
        state->Get().SetPayload(TPayload(std::move(row)));
    }

    void ResetState(const TKey& key) final
    {
        GetTypedState(key)->Clear();
    }

private:
    const TIntrusivePtr<TSimpleExternalStateManager> Manager_;
    const TStateName StateName_;

    TIntrusivePtr<TStateHolder> GetTypedState(const TKey& key) const
    {
        auto state = DynamicPointerCast<TStateHolder>(Manager_->GetState(key));
        YT_VERIFY(state);
        return state;
    }
};

ICompanionStateAdapterPtr TSimpleExternalStateManager::CreateCompanionAdapter(TStateName stateName)
{
    return New<TCompanionAdapter>(MakeStrong(this), std::move(stateName));
}

////////////////////////////////////////////////////////////////////////////////

class TSimpleExternalStateJoiner::TCompanionAdapter
    : public ICompanionStateAdapter
{
public:
    TCompanionAdapter(TIntrusivePtr<TSimpleExternalStateJoiner> joiner, TStateName stateName)
        : Joiner_(std::move(joiner))
        , StateName_(std::move(stateName))
    { }

    TCompanionStateDescriptor Describe() const final
    {
        auto guard = Guard(Joiner_->Lock_);
        return TCompanionStateDescriptor{
            .StateName = StateName_,
            .Format = EStateFormat::SimpleRow,
            .Schema = Joiner_->StateSchema_,
            .Timestamp = {.Spec = Joiner_->GetSpec()->Timestamp},
        };
    }

    TSharedRef EncodeState(const TKey& key) final
    {
        auto state = DynamicPointerCast<TStateHolder>(Joiner_->GetState(key));
        YT_VERIFY(state);
        return TSharedRef::FromString(ToProto<TProtobufString>(state->Get().ConstructPayload()));
    }

    void ApplyState(const TKey& key, TSharedRef /*payload*/) final
    {
        ThrowReadOnly(key);
    }

    void ResetState(const TKey& key) final
    {
        ThrowReadOnly(key);
    }

    THashSet<TKey> ExtractKeys(const IInputContextPtr& input) const final
    {
        return ExtractJoinedStateKeys(*Joiner_, input);
    }

private:
    const TIntrusivePtr<TSimpleExternalStateJoiner> Joiner_;
    const TStateName StateName_;

    [[noreturn]] void ThrowReadOnly(const TKey& key) const
    {
        THROW_ERROR_EXCEPTION("Cannot modify read-only joined state %Qv", StateName_)
            .With("key", ToString(key));
    }
};

ICompanionStateAdapterPtr TSimpleExternalStateJoiner::CreateCompanionAdapter(TStateName stateName)
{
    return New<TCompanionAdapter>(MakeStrong(this), std::move(stateName));
}

////////////////////////////////////////////////////////////////////////////////

YT_FLOW_DEFINE_EXTERNAL_STATE_MANAGER(TSimpleExternalStateManager);
YT_FLOW_DEFINE_EXTERNAL_STATE_JOINER(TSimpleExternalStateJoiner);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
