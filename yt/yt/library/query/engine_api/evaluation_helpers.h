#pragma once

#include "public.h"

#include "expression_context.h"
#include "position_independent_value.h"

#include <yt/yt/library/web_assembly/api/data_transfer.h>
#include <yt/yt/library/web_assembly/api/function.h>

#include <yt/yt/library/query/base/callbacks.h>
#include <yt/yt/library/query/base/query.h>

#include <yt/yt/library/query/misc/allocator.h>
#include <yt/yt/library/query/misc/objects_holder.h>
#include <yt/yt/library/query/misc/function_context.h>

#include <yt/yt/client/api/rowset.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <library/cpp/yt/memory/chunked_memory_pool.h>

#include <sparsehash/dense_hash_set>
#include <sparsehash/dense_hash_map>

#include <contrib/libs/re2/re2/re2.h>

namespace NYT::NQueryClient {

////////////////////////////////////////////////////////////////////////////////

class TInterruptedIncompleteException
{ };

struct TOutputBufferTag
{ };

struct TIntermediateBufferTag
{ };

struct TForeignExecutorBufferTag
{ };

////////////////////////////////////////////////////////////////////////////////

constexpr const size_t InitialGroupOpHashtableCapacity = 1024;

using THasherFunction = ui64(const TPIValue*);
using TComparerFunction = char(const TPIValue*, const TPIValue*);
using TTernaryComparerFunction = i64(const TPIValue*, const TPIValue*);
using TRowsConsumer = bool(void** closure, TExpressionContext* context, const TPIValue** rows, i64 size);

namespace NDetail {

class TGroupHasher
{
public:
    // Intentionally implicit.
    TGroupHasher(NWebAssembly::TCompartmentFunction<THasherFunction> hasher);

    ui64 operator()(const TPIValue* row) const;

private:
    NWebAssembly::TCompartmentFunction<THasherFunction> Hasher_;
};

class TRowComparer
{
public:
    enum class ESentinelType : ui64
    {
        Empty = 0,
        Deleted = 1,
    };

    static const TPIValue* MakeSentinel(ESentinelType type);
    static bool IsSentinel(const TPIValue* value);

    // Intentionally implicit.
    TRowComparer(NWebAssembly::TCompartmentFunction<TComparerFunction> comparer);

    bool operator()(const TPIValue* lhs, const TPIValue* rhs) const;

private:
    NWebAssembly::TCompartmentFunction<TComparerFunction> Comparer_;
};

} // namespace NDetail

using TGroupRows = google::dense_hash_set<
    const TPIValue*,
    NDetail::TGroupHasher,
    NDetail::TRowComparer>;

using TGroupVector = std::vector<const TPIValue*, TAllocatorOverChunkProvider<const TPIValue*>>;

using TLookupRows = google::dense_hash_set<
    const TPIValue*,
    NDetail::TGroupHasher,
    NDetail::TRowComparer>;

struct TLookupRowInRowsetWebAssemblyContext
{
    std::unique_ptr<TLookupRows> LookupTable;
    std::vector<TPIValue*> RowsInsideCompartment;
    NWebAssembly::TCopyGuard RowsInsideCompartmentGuard;
};

struct TLikeExpressionContext
{
    const std::unique_ptr<re2::RE2> PrecompiledRegex;

    explicit TLikeExpressionContext(std::unique_ptr<re2::RE2> precompiledRegex)
        : PrecompiledRegex(std::move(precompiledRegex))
    { }
};

std::string ConvertLikePatternToRegex(
    TStringBuf pattern,
    EStringMatchOp matchOp,
    TStringBuf escapeCharacter,
    bool escapeCharacterUsed);

struct TExecutionContext;

struct TArrayJoinParameters
{
    bool IsLeft;
    std::vector<NTableClient::EValueType> FlattenedTypes;
    std::vector<int> SelfJoinedColumns;
    std::vector<int> ArrayJoinedColumns;
};

struct TSingleJoinParameters
{
    size_t KeySize;
    bool IsLeft;
    bool IsPartiallySorted;
    std::vector<size_t> ForeignColumns;
    IJoinRowsProducerPtr JoinRowsProducer;
};

struct TMultiJoinParameters
{
    TCompactVector<TSingleJoinParameters, 10> Items;
    size_t PrimaryRowSize;
    size_t BatchSize;
};

struct TMultiJoinClosure
{
    struct TBufferTag
    { };

    using THashJoinLookup = google::dense_hash_set<
        TPIValue*,
        NDetail::TGroupHasher,
        NDetail::TRowComparer>;  // + slot after row

    struct TItem
    {
        struct TMultiJoinClosureItemBufferTag
        { };

        TExpressionContext Context;
        size_t KeySize;
        NWebAssembly::TCompartmentFunction<TComparerFunction> PrefixEqComparer;

        THashJoinLookup Lookup;
        std::vector<TPIValue*> OrderedKeys;  // + slot after row
        const TPIValue* LastKey = nullptr;

        TItem(
            IMemoryChunkProviderPtr chunkProvider,
            size_t keySize,
            NWebAssembly::TCompartmentFunction<TComparerFunction> prefixEqComparer,
            NWebAssembly::TCompartmentFunction<THasherFunction> lookupHasher,
            NWebAssembly::TCompartmentFunction<TComparerFunction> lookupEqComparer);
    };

    TExpressionContext Context;

    std::vector<TPIValue*> PrimaryRows;

    TCompactVector<TItem, 32> Items;

    size_t PrimaryRowSize;
    size_t BatchSize;
    std::function<void(size_t)> ProcessSegment;
    std::function<bool()> ProcessJoinBatch;
};

struct THierarchicalJoinClosure
{
    struct TBufferTag
    { };

    using TSelfSideDomainBatch = google::dense_hash_set<
        const TPIValue*,
        NDetail::TGroupHasher,
        NDetail::TRowComparer>;

    using TForeignSideLookup = google::dense_hash_map<
        const TPIValue*,
        std::vector<TPIValue*>,
        NDetail::TGroupHasher,
        NDetail::TRowComparer>;

    TExpressionContext SelfContext;
    std::vector<const TPIValue*> SelfSideRowBatch;
    TSelfSideDomainBatch SelfSideDomainBatch;

    TExpressionContext ForeignContext;
    TForeignSideLookup ForeignSideLookup;

    TExecutionContext* ExecutionContext = nullptr;
    TSingleJoinParameters* Parameters = nullptr;
    void** ConsumeJoinedRowsClosure = nullptr;
    NWebAssembly::TCompartmentFunction<TRowsConsumer> ConsumeJoinedRowsFunction;
    NWebAssembly::TCompartmentFunction<TComparerFunction> SuffixLessComparer;

    i64 PrimaryRowSize = 0;
    i64 BatchSize = 0;
};

class TGroupByClosure;

struct TWriteOpClosure
{
    TExpressionContext OutputContext;

    // Rows stored in OutputContext
    std::vector<TRow> OutputRowsBatch;
    size_t RowSize;

    explicit TWriteOpClosure(IMemoryChunkProviderPtr chunkProvider);
};

struct TSubqueryParameters
{
    std::vector<NTableClient::EValueType> FromTypes;
};

struct TSubqueryWriteOpClosure
{
    std::vector<TValue*> OutputRowsBatch;
    int RowSize;
};

struct TExecutionContext
{
    ISchemafulUnversionedReaderPtr Reader;
    IUnversionedRowsetWriterPtr Writer;

    TExecutionStatistics* Statistics = nullptr;

    // These limits prevent full scan.
    i64 InputRowLimit = std::numeric_limits<i64>::max();
    i64 OutputRowLimit = std::numeric_limits<i64>::max();
    i64 GroupRowLimit = std::numeric_limits<i64>::max();
    i64 JoinRowLimit = std::numeric_limits<i64>::max();
    i64 RowsetProcessingBatchSize = DefaultRowsetProcessingBatchSize;
    i64 WriteRowsetSize = DefaultWriteRowsetSize;
    i64 MaxJoinBatchSize = DefaultMaxJoinBatchSize;

    // Offset from OFFSET clause.
    i64 Offset = 0;
    // Limit from LIMIT clause.
    i64 Limit = std::numeric_limits<i64>::max();

    EScanOrder ScanOrder = EScanOrder::Ordered;
    bool IsMerge = false;

    IMemoryChunkProviderPtr MemoryChunkProvider;

    const TFeatureFlags* const RequestFeatureFlags;
    // NB: It is safe to read value of this future only after subquery requests are sent.
    TFuture<TFeatureFlags> ResponseFeatureFlags;
};

using TNestedGroupByClosure = TLookupRows;

class TNestedOrderByClosure
{
public:
    TNestedOrderByClosure(
        TExpressionContext* context,
        NWebAssembly::TCompartmentFunction<TComparerFunction> comparer,
        i64 limit,
        int rowSize);

    void AddRow(const TPIValue* row);
    TRange<TPIValue*> GetRows();

private:
    TExpressionContext* const Context_;
    const NWebAssembly::TCompartmentFunction<TComparerFunction> Comparer_;
    const i64 Limit_;
    const int RowSize_;

    std::vector<TPIValue*> Rows_;
    i64 RowCount_ = 0;

    void Trim();
};

struct TNestedExecutionContext
{
    TExpressionContext* ExpressionContext;
    TPIValue* FromValues;
    TPIValue Result;
};

struct TRowSchemaInformation
{
    i64 RowWeightWithNoStrings;
    std::vector<int> StringLikeIndices;
    i64 Length;
};

class TCGVariables
{
public:
    template <class T, class... TArgs>
    int AddOpaque(TArgs&&... args);

    TRange<void*> GetOpaqueData() const;
    TRange<size_t> GetOpaqueDataSizes() const;
    bool HasFunctionContext() const;

    void Clear();

    int AddLiteralValue(TOwningValue value);

    TRange<TPIValue> GetLiteralValues() const;

private:
    TObjectsHolder Holder_;
    std::vector<void*> OpaquePointers_;
    std::vector<size_t> OpaquePointeeSizes_;
    bool HasFunctionContext_ = false;
    std::vector<TOwningValue> OwningLiteralValues_;
    mutable std::unique_ptr<TPIValue[]> LiteralValues_;

    static void InitLiteralValuesIfNeeded(const TCGVariables* variables);
};

using TCGPIQuerySignature = void(const TPIValue[], void* const[], TExecutionContext*);
using TCGPIExpressionSignature = void(const TPIValue[], void* const[], TPIValue*, const TPIValue[], TExpressionContext*);
using TCGPIAggregateInitSignature = void(TExpressionContext*, TPIValue*);
using TCGPIAggregateUpdateSignature = void(TExpressionContext*, TPIValue*, const TPIValue*);
using TCGPIAggregateMergeSignature = void(TExpressionContext*, TPIValue*, const TPIValue*);
using TCGPIAggregateFinalizeSignature = void(TExpressionContext*, TPIValue*, const TPIValue*);

using TCGQuerySignature = void(TRange<TPIValue>, TRange<void*>, TRange<size_t>, TExecutionContext*, NWebAssembly::IWebAssemblyCompartment*);
using TCGExpressionSignature = void(TRange<TPIValue>, TRange<void*>, TRange<size_t>, TValue*, TRange<TValue>, const TRowBufferPtr&, NWebAssembly::IWebAssemblyCompartment*);
using TCGAggregateInitSignature = void(const TRowBufferPtr&, TValue*, NWebAssembly::IWebAssemblyCompartment*);
using TCGAggregateUpdateSignature = void(const TRowBufferPtr&, TValue*, TRange<TValue>, NWebAssembly::IWebAssemblyCompartment*);
using TCGAggregateMergeSignature = void(const TRowBufferPtr&, TValue*, const TValue*, NWebAssembly::IWebAssemblyCompartment*);
using TCGAggregateFinalizeSignature = void(const TRowBufferPtr&, TValue*, const TValue*, NWebAssembly::IWebAssemblyCompartment*);

using TCGQueryCallback = TCallback<TCGQuerySignature>;
using TCGExpressionCallback = TCallback<TCGExpressionSignature>;
using TCGAggregateInitCallback = TCallback<TCGAggregateInitSignature>;
using TCGAggregateUpdateCallback = TCallback<TCGAggregateUpdateSignature>;
using TCGAggregateMergeCallback = TCallback<TCGAggregateMergeSignature>;
using TCGAggregateFinalizeCallback = TCallback<TCGAggregateFinalizeSignature>;

struct TCGAggregateCallbacks
{
    TCGAggregateInitCallback Init;
    TCGAggregateUpdateCallback Update;
    TCGAggregateMergeCallback Merge;
    TCGAggregateFinalizeCallback Finalize;
};

////////////////////////////////////////////////////////////////////////////////

//! NB: TCGQueryInstance is NOT thread-safe.
class TCGQueryInstance
{
public:
    TCGQueryInstance() = default;

    explicit TCGQueryInstance(
        TCGQueryCallback callback,
        std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> compartment);

    void Run(
        TRange<TPIValue> literalValues,
        TRange<void*> opaqueData,
        TRange<size_t> opaqueDataSizes,
        TExecutionContext* context) const;

    void SetDeadline(TInstant deadline);

private:
    const TCGQueryCallback Callback_;
    std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> Compartment_;
};

class TCGQueryImage
{
public:
    TCGQueryImage(
        TCGQueryCallback callback,
        std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> compartment);

    TCGQueryInstance Instantiate() const;

private:
    const TCGQueryCallback Callback_;
    std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> Compartment_;
};

//! NB: TCGExpressionInstance is NOT thread-safe.
class TCGExpressionInstance
{
public:
    TCGExpressionInstance() = default;

    TCGExpressionInstance(
        TCGExpressionCallback callback,
        std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> compartment);

    void Run(
        TRange<TPIValue> literalValues,
        TRange<void*> opaqueData,
        TRange<size_t> opaqueDataSizes,
        TValue* result,
        TRange<TValue> inputRow,
        const TRowBufferPtr& buffer) const;

    operator bool() const;

private:
    TCGExpressionCallback Callback_;
    std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> Compartment_;
};

class TCGExpressionImage
{
public:
    TCGExpressionImage() = default;

    TCGExpressionImage(
        TCGExpressionCallback callback,
        std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> compartment);

    TCGExpressionInstance Instantiate() const;

    operator bool() const;

private:
    TCGExpressionCallback Callback_;
    std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> Compartment_;
};

//! NB: TCGAggregateInstance is NOT thread-safe.
class TCGAggregateInstance
{
public:
    TCGAggregateInstance() = default;

    TCGAggregateInstance(
        TCGAggregateCallbacks callbacks,
        std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> compartment);

    void RunInit(const TRowBufferPtr& buffer, TValue* state) const;
    void RunUpdate(const TRowBufferPtr& buffer, TValue* state, TRange<TValue> arguments) const;
    void RunMerge(const TRowBufferPtr& buffer, TValue* firstState, const TValue* secondState) const;
    void RunFinalize(const TRowBufferPtr& buffer, TValue* firstState, const TValue* secondState) const;

private:
    TCGAggregateCallbacks Callbacks_;
    std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> Compartment_;
};

class TCGAggregateImage
{
public:
    TCGAggregateImage() = default;

    TCGAggregateImage(
        TCGAggregateCallbacks callbacks,
        std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> compartment);

    TCGAggregateInstance Instantiate() const;

private:
    TCGAggregateCallbacks Callbacks_;
    std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> Compartment_;
};

////////////////////////////////////////////////////////////////////////////////

struct TExpressionClosure;

struct TJoinComparers
{
    TComparerFunction* PrefixEqComparer;
    THasherFunction* SuffixHasher;
    TComparerFunction* SuffixEqComparer;
    TComparerFunction* SuffixLessComparer;
    TComparerFunction* ForeignPrefixEqComparer;
    TComparerFunction* ForeignSuffixLessComparer;
    TTernaryComparerFunction* FullTernaryComparer;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryClient

#define EVALUATION_HELPERS_INL_H_
#include "evaluation_helpers-inl.h"
#undef EVALUATION_HELPERS_INL_H_
