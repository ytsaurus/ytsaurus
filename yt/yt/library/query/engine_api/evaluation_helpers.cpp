#include "evaluation_helpers.h"

#include "position_independent_value_transfer.h"

#include <yt/yt/library/numeric/util.h>
#include <yt/yt/library/query/base/helpers.h>
#include <yt/yt/library/query/base/private.h>
#include <yt/yt/library/query/base/query.h>
#include <yt/yt/library/query/base/query_helpers.h>

#include <algorithm>

namespace NYT::NQueryClient {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NWebAssembly;

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

TGroupHasher::TGroupHasher(NWebAssembly::TCompartmentFunction<THasherFunction> hasher)
    : Hasher_(hasher)
{ }

ui64 TGroupHasher::operator()(const TPIValue* row) const
{
    return Hasher_(row);
}

const TPIValue* TRowComparer::MakeSentinel(ESentinelType type)
{
    return BitCast<TPIValue*>(type);
}

bool TRowComparer::IsSentinel(const TPIValue* value)
{
    return value == MakeSentinel(ESentinelType::Empty) ||
        value == MakeSentinel(ESentinelType::Deleted);
}

TRowComparer::TRowComparer(NWebAssembly::TCompartmentFunction<TComparerFunction> comparer)
    : Comparer_(comparer)
{ }

bool TRowComparer::operator()(const TPIValue* lhs, const TPIValue* rhs) const
{
    return (lhs == rhs) ||
        (!IsSentinel(lhs) && !IsSentinel(rhs) && Comparer_(lhs, rhs));
}

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

bool IsRe2SpecialCharacter(char character)
{
    return character == '\\' ||
        character == '^' ||
        character == '$' ||
        character == '.' ||
        character == '[' ||
        character == ']' ||
        character == '|' ||
        character == '(' ||
        character == ')' ||
        character == '?' ||
        character == '*' ||
        character == '+' ||
        character == '{' ||
        character == '}';
}

std::string ConvertLikePatternToRegex(
    TStringBuf pattern,
    EStringMatchOp matchOp,
    TStringBuf escapeCharacter,
    bool escapeCharacterUsed)
{
    if (matchOp == EStringMatchOp::Regex) {
        if (escapeCharacterUsed) {
            THROW_ERROR_EXCEPTION("Nontrivial ESCAPE value should not be used together with REGEX (RLIKE) operators");
        }
        return std::string(pattern);
    }

    TStringBuilder builder;
    if (matchOp == EStringMatchOp::CaseInsensitiveLike) {
        builder.AppendString("(?is)"); // Match case-insensitively and let '.' match '\n'.
    } else if (matchOp == EStringMatchOp::Like) {
        builder.AppendString("(?s)"); // Let '.' match '\n'.
    } else {
        YT_ABORT();
    }

    char escape = '\\';
    if (escapeCharacterUsed) {
        if (escapeCharacter.size() > 1) {
            THROW_ERROR_EXCEPTION("Escape string must be empty or one character");
        }

        if (!escapeCharacter.empty()) {
            escape = escapeCharacter[0];
        } else {
            escape = '\0';
        }
    }

    builder.AppendString("^");
    auto* it = pattern.begin();
    while (it < pattern.end()) {
        if (*it == escape) {
            if (it + 1 == pattern.end()) {
                THROW_ERROR_EXCEPTION("Incomplete escape sequence at the end of LIKE pattern");
            }

            ++it;

            if (IsRe2SpecialCharacter(*it)) {
                builder.AppendChar('\\');
            }

            builder.AppendChar(*it);
        } else if (IsRe2SpecialCharacter(*it)) {
            builder.AppendChar('\\');
            builder.AppendChar(*it);
        } else if (*it == '%') {
            builder.AppendString(".*");
        } else if (*it == '_') {
            builder.AppendChar('.');
        } else {
            builder.AppendChar(*it);
        }

        ++it;
    }

    builder.AppendChar('$');
    return builder.Flush();
}

////////////////////////////////////////////////////////////////////////////////

TMultiJoinClosure::TItem::TItem(
    IMemoryChunkProviderPtr chunkProvider,
    size_t keySize,
    TCompartmentFunction<TComparerFunction> prefixEqComparer,
    TCompartmentFunction<THasherFunction> lookupHasher,
    TCompartmentFunction<TComparerFunction> lookupEqComparer)
    : Context(MakeExpressionContext(TMultiJoinClosureItemBufferTag(), std::move(chunkProvider)))
    , KeySize(keySize)
    , PrefixEqComparer(prefixEqComparer)
    , Lookup(
        InitialGroupOpHashtableCapacity,
        lookupHasher,
        lookupEqComparer)
{
    Lookup.set_empty_key(nullptr);
}

////////////////////////////////////////////////////////////////////////////////

TWriteOpClosure::TWriteOpClosure(IMemoryChunkProviderPtr chunkProvider)
    : OutputContext(MakeExpressionContext(TOutputBufferTag(), std::move(chunkProvider)))
{ }

////////////////////////////////////////////////////////////////////////////////

TNestedOrderByClosure::TNestedOrderByClosure(
    TExpressionContext* context,
    TCompartmentFunction<TComparerFunction> comparer,
    i64 limit,
    int rowSize)
    : Context_(context)
    , Comparer_(comparer)
    , Limit_(limit)
    , RowSize_(rowSize)
{ }

void TNestedOrderByClosure::AddRow(const TPIValue* row)
{
    if (Limit_ == 0) {
        return;
    }

    if (RowCount_ == std::ssize(Rows_)) {
        Rows_.push_back(AllocatePIValueRange(Context_, RowSize_, EAddressSpace::WebAssembly).Begin());
    }

    auto* compartment = GetCurrentCompartment();
    auto* destination = PtrFromVM(compartment, Rows_[RowCount_], RowSize_);
    auto* source = PtrFromVM(compartment, row, RowSize_);
    // The subquery keeps source rows and expression buffers alive until ordered rows are consumed.
    for (int index = 0; index < RowSize_; ++index) {
        CopyPositionIndependent(&destination[index], source[index]);
    }

    ++RowCount_;
    if (RowCount_ - Limit_ == Limit_) {
        Trim();
    }
}

TRange<TPIValue*> TNestedOrderByClosure::GetRows()
{
    if (RowCount_ > Limit_) {
        Trim();
    }

    std::sort(Rows_.begin(), Rows_.begin() + RowCount_, Comparer_);
    return TRange(Rows_.data(), RowCount_);
}

void TNestedOrderByClosure::Trim()
{
    YT_ASSERT(RowCount_ > Limit_);

    std::nth_element(Rows_.begin(), Rows_.begin() + Limit_, Rows_.begin() + RowCount_, Comparer_);
    RowCount_ = Limit_;
}

////////////////////////////////////////////////////////////////////////////////

TCGQueryInstance::TCGQueryInstance(
    TCGQueryCallback callback,
    std::unique_ptr<IWebAssemblyCompartment> compartment)
    : Callback_(std::move(callback))
    , Compartment_(std::move(compartment))
{ }

void TCGQueryInstance::Run(
    TRange<TPIValue> literalValues,
    TRange<void*> opaqueData,
    TRange<size_t> opaqueDataSizes,
    TExecutionContext* context) const
{
    Callback_(literalValues, opaqueData, opaqueDataSizes, context, Compartment_.get());
}

void TCGQueryInstance::SetDeadline(TInstant deadline)
{
    if (Compartment_) {
        Compartment_->SetDeadline(deadline);
    }
}

////////////////////////////////////////////////////////////////////////////////

TCGQueryImage::TCGQueryImage(
    TCGQueryCallback callback,
    std::unique_ptr<IWebAssemblyCompartment> compartment)
    : Callback_(std::move(callback))
    , Compartment_(std::move(compartment))
{ }

TCGQueryInstance TCGQueryImage::Instantiate() const
{
    return TCGQueryInstance(
        Callback_,
        Compartment_ ? Compartment_->Clone() : std::unique_ptr<IWebAssemblyCompartment>());
}

////////////////////////////////////////////////////////////////////////////////

TCGExpressionInstance::TCGExpressionInstance(
    TCGExpressionCallback callback,
    std::unique_ptr<IWebAssemblyCompartment> compartment)
    : Callback_(std::move(callback))
    , Compartment_(std::move(compartment))
{ }

void TCGExpressionInstance::Run(
    TRange<TPIValue> literalValues,
    TRange<void*> opaqueData,
    TRange<size_t> opaqueDataSizes,
    TValue* result,
    TRange<TValue> inputRow,
    const TRowBufferPtr& buffer) const
{
    Callback_(literalValues, opaqueData, opaqueDataSizes, result, inputRow, buffer, Compartment_.get());
}

TCGExpressionInstance::operator bool() const
{
    return static_cast<bool>(Callback_);
}

////////////////////////////////////////////////////////////////////////////////

TCGExpressionImage::TCGExpressionImage(
    TCGExpressionCallback callback,
    std::unique_ptr<IWebAssemblyCompartment> compartment)
    : Callback_(std::move(callback))
    , Compartment_(std::move(compartment))
{ }

TCGExpressionInstance TCGExpressionImage::Instantiate() const
{
    return TCGExpressionInstance(
        Callback_,
        Compartment_ ? Compartment_->Clone() : std::unique_ptr<IWebAssemblyCompartment>());
}

TCGExpressionImage::operator bool() const
{
    return static_cast<bool>(Callback_);
}

////////////////////////////////////////////////////////////////////////////////

TCGAggregateInstance::TCGAggregateInstance(
    TCGAggregateCallbacks callbacks,
    std::unique_ptr<IWebAssemblyCompartment> compartment)
    : Callbacks_(std::move(callbacks))
    , Compartment_(std::move(compartment))
{ }

void TCGAggregateInstance::RunInit(const TRowBufferPtr& buffer, TValue* state) const
{
    Callbacks_.Init(buffer, state, Compartment_.get());
}

void TCGAggregateInstance::RunUpdate(const TRowBufferPtr& buffer, TValue* state, TRange<TValue> arguments) const
{
    Callbacks_.Update(buffer, state, arguments, Compartment_.get());
}

void TCGAggregateInstance::RunMerge(const TRowBufferPtr& buffer, TValue* firstState, const TValue* secondState) const
{
    Callbacks_.Merge(buffer, firstState, secondState, Compartment_.get());
}

void TCGAggregateInstance::RunFinalize(const TRowBufferPtr& buffer, TValue* firstState, const TValue* secondState) const
{
    Callbacks_.Finalize(buffer, firstState, secondState, Compartment_.get());
}

////////////////////////////////////////////////////////////////////////////////

TCGAggregateImage::TCGAggregateImage(
    TCGAggregateCallbacks callbacks,
    std::unique_ptr<IWebAssemblyCompartment> compartment)
    : Callbacks_(std::move(callbacks))
    , Compartment_(std::move(compartment))
{ }

TCGAggregateInstance TCGAggregateImage::Instantiate() const
{
    return TCGAggregateInstance(
        Callbacks_,
        Compartment_ ? Compartment_->Clone() : std::unique_ptr<IWebAssemblyCompartment>());
}

////////////////////////////////////////////////////////////////////////////////

TRange<void*> TCGVariables::GetOpaqueData() const
{
    return OpaquePointers_;
}

TRange<size_t> TCGVariables::GetOpaqueDataSizes() const
{
    return OpaquePointeeSizes_;
}

bool TCGVariables::HasFunctionContext() const
{
    return HasFunctionContext_;
}

void TCGVariables::Clear()
{
    OpaquePointers_.clear();
    OpaquePointeeSizes_.clear();
    HasFunctionContext_ = false;
    Holder_.Clear();
    OwningLiteralValues_.clear();
    LiteralValues_.reset();
}

int TCGVariables::AddLiteralValue(TOwningValue value)
{
    YT_ASSERT(!LiteralValues_);
    int index = std::ssize(OwningLiteralValues_);
    OwningLiteralValues_.emplace_back(std::move(value));
    return index;
}

TRange<TPIValue> TCGVariables::GetLiteralValues() const
{
    InitLiteralValuesIfNeeded(this);
    return {LiteralValues_.get(), OwningLiteralValues_.size()};
}

void TCGVariables::InitLiteralValuesIfNeeded(const TCGVariables* variables)
{
    if (!variables->LiteralValues_) {
        variables->LiteralValues_ = std::make_unique<TPIValue[]>(variables->OwningLiteralValues_.size());
        size_t index = 0;
        for (const auto& value : variables->OwningLiteralValues_) {
            MakePositionIndependentFromUnversioned(&variables->LiteralValues_[index], value);
            ++index;
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryClient
