#pragma once

#include "external_state_manager_base.h"
#include "public.h"
#include "simple_external_state_manager.h"

#include <yt/yt/flow/library/cpp/common/external_state_manager.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/payload.h>

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/table_client/public.h>
#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/library/profiling/sensor.h>

#include <deque>
#include <map>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EUnavailableSourcePolicy,
    (Retry)
    (MarkUnreadable)
);

////////////////////////////////////////////////////////////////////////////////

struct TStaticTableKeyVisitorJoinerSpec
    : public IExternalStateJoiner::TParameters
{
    //! The external static sorted source table. Its key-prefix columns must hold the same values
    //! as the computation's group-by key columns (e.g. the partition column must equal
    //! ``farm_hash(key)``); a source materialized with mismatched values has every visit key
    //! silently resolve as absent.
    NYPath::TRichYPath Path;
    //! ``retry``: a failed source read fails the fill iteration and is retried; the sweep does
    //! not advance past the failed range. ``mark_unreadable``: the failure is swallowed, the
    //! sweep runs forward, and the failed range's keys resolve as unreadable (an uninitialized
    //! accessor).
    EUnavailableSourcePolicy UnavailableSourcePolicy{};

    REGISTER_YSON_STRUCT(TStaticTableKeyVisitorJoinerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStaticTableKeyVisitorJoinerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicStaticTableKeyVisitorJoinerSpec
    : public IExternalStateJoiner::TDynamicParameters
{
    //! Attempt budget for one source read; a read that exhausts it fails and is handled per
    //! ``unavailable_source_policy``.
    int ReadAttempts{};
    //! For how long a failed source read marks the source unavailable. While marked, reads are
    //! not attempted: every #List resolves immediately per ``unavailable_source_policy``; the
    //! first #List past the mark probes the source again.
    TDuration UnavailableSourceBackoff;
    //! Table reader config sent with every source read. Unset fields, or an unset config, take
    //! the library defaults. A changed value (compared by content) reopens the forward reader at
    //! the cursor on the next #List.
    NTableClient::TTableReaderConfigPtr TableReaderConfig;

    REGISTER_YSON_STRUCT(TDynamicStaticTableKeyVisitorJoinerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicStaticTableKeyVisitorJoinerSpec);

////////////////////////////////////////////////////////////////////////////////

//! A joiner that traverses a static YT table sequentially (sorted like the computation's
//! group-by key) alongside the key-visitor's own internal-state traversal, exposing each
//! row to the computation as a read-only per-key state.
//!
//! Unlike #TSimpleExternalStateJoiner it never does random access: the key-visitor fill loop
//! calls #List over each swept range, and the visitor-driven preload promotes the visited
//! keys into per-epoch states. A visited key absent from the table yields an empty state.
class TStaticTableKeyVisitorJoiner
    : public TExternalStateJoinerBase<TSimpleExternalState>
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TStaticTableKeyVisitorJoinerSpec);
    YT_FLOW_EXTEND_DYNAMIC_PARAMETERS(TDynamicStaticTableKeyVisitorJoinerSpec);

    static constexpr bool VisitorDriven = true;

    using TStateSchemaPtr = NTableClient::TTableSchemaPtr;

    TStaticTableKeyVisitorJoiner(
        TExternalStateJoinerContextPtr context,
        TDynamicExternalStateJoinerContextPtr dynamicContext);

    bool IsVisitorDriven() const final;

    TFuture<void> PreloadKeyStates(const THashSet<TKey>& keys) final;
    void Reset() final;

    IStateHolderPtr GetState(const TKey& key) final;

    TFuture<TListResult> List(TFilter filter, i64 limit, std::optional<TKey> offsetExclusive) final;

    //! Drops rows of keys skipped by the visitor.
    void RetainListed(const TKeyRange& range, const std::set<TKey>& visitKeys) final;

protected:
    //! Result of one sequential range read: row i is Keys[i] with payload Payloads[i], both
    //! described by StateSchema.
    struct TListedStates
    {
        std::vector<TKey> Keys;
        i64 NextRowIndex = 0;
        std::vector<bool> MatchesTimeFilter;
        TStateSchemaPtr StateSchema;
        std::vector<TPayload> Payloads;
    };

    struct TListedRow
    {
        TPayload Payload;
        TStateSchemaPtr Schema;
    };

    //! Node-based so that #RetainListed can take whole entries out and free them past #Lock_.
    using TListedRows = std::map<TKey, TListedRow>;

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);

    TListedRows Listed_;
    THashMap<TKey, TStateHolderPtr> States_;
    std::vector<TKeyRange> ListedRanges_;

    //! Sequential range read returning key and payload
    //! columns in key order, stopping after |limit| rows. Overridable so tests can script
    //! the read without a real YT client.
    virtual TFuture<TListedStates> DoListStates(TFilter filter, i64 limit, std::optional<i64> rowIndex);

private:
    const EUnavailableSourcePolicy UnavailableSourcePolicy_;
    const TStateSchemaPtr KeySchema_;
    const NApi::IClientPtr Client_;
    const NYPath::TRichYPath Path_;
    const NLogging::TLogger Logger;
    const NProfiling::TGauge ListedSizeGauge_;
    const NProfiling::TCounter ReaderOpensCounter_;
    //! 1 while the source is gated after a failed read, 0 while it is readable.
    const NProfiling::TGauge SourceUnavailableGauge_;
    //! Failed source reads; the immediate resolves served from the gate do not count.
    const NProfiling::TCounter FailedReadsCounter_;

    TInstant NextAttemptTime_;
    TError LastSourceError_;

    struct TColumnTarget
    {
        bool IsKey = false;
        int Position = 0;
    };

    struct TSchemaBundle
    {
        TStateSchemaPtr StateSchema;
        int KeyCount = 0;
        std::vector<std::string> ColumnNames;
        THashMap<std::string, TColumnTarget> TargetByColumnName;
    };

    struct TBufferedRow
    {
        i64 RowIndex = 0;
        TKey Key;
        TPayload Payload;
    };

    std::optional<TSchemaBundle> SchemaBundle_;
    NApi::ITableReaderPtr Reader_;
    //! The ``table_reader_config`` #Reader_ was opened with.
    NTableClient::TTableReaderConfigPtr ReaderConfig_;
    bool ReaderExhausted_ = false;
    std::optional<i64> NextRowIndex_;
    std::deque<TBufferedRow> Overshoot_;
    std::optional<TKey> ServableFrom_;

    //! Whether |key| falls in a range whose most recent list attempt succeeded.
    bool IsInListedRange(const TKey& key) const;
    //! Adds |range| to #ListedRanges_, keeping the stored ranges disjoint.
    void AddListedRange(const TKeyRange& range);
    //! Rethrows |error| for `retry`. For `mark_unreadable`, retracts the range's coverage
    //! and returns no keys with `Unreadable` set.
    TListResult HandleFailedList(TError error, const TKey& lower, const TKey& upper, bool hasPartialKey);

    //! Reads ``@schema``, checks the table is static, validates the schema against the group-by
    //! key, and derives the cached layout.
    TSchemaBundle FetchSchemaBundle();
    //! Opens a forward reader at the requested lower bound.
    NApi::ITableReaderPtr OpenForwardReader(
        const TKey& lower,
        std::optional<i64> rowIndex,
        const TSchemaBundle& bundle,
        const NTableClient::TTableReaderConfigPtr& config);
    //! Decodes a row, placing each value by its name-table column name.
    static TBufferedRow DecodeRow(
        NTableClient::TUnversionedRow row,
        const TSchemaBundle& bundle,
        const NTableClient::TNameTablePtr& nameTable);
};

DEFINE_REFCOUNTED_TYPE(TStaticTableKeyVisitorJoiner);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
