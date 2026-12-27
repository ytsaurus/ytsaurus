#include "cg_fragment_compiler.h"

#include "folding_profiler.h"
#include "cg_ir_builder.h"
#include "cg_helpers.h"
#include "llvm_folding_set.h"
#include "position_independent_value_caller.h"
#include "web_assembly_caller.h"

#include <yt/yt/library/query/engine/cg_routines/registry.h>

#include <yt/yt/library/codegen/module.h>

#include <yt/yt/library/query/base/private.h>

#include <yt/yt/core/crypto/crypto.h>

#include <llvm/IR/Module.h>

// TODO(sandello):
//  - Implement basic logging & profiling within evaluation code
//  - Sometimes we can write through scratch space; some simple cases:
//    * int/double/null expressions only,
//    * string expressions with references (just need to copy string data)
//    It is possible to do better memory management here.
//  - TBAA is a king

// TODO(lukyan): Remove offset from comparers and hashers to reduce its count.
// Add offset to values in other palaces instead.

namespace NYT::NQueryClient {

using namespace NTableClient;
using namespace NConcurrency;
using namespace NWebAssembly;

using NCodegen::TCGModule;
using NCodegen::EExecutionBackend;
using NCodegen::EOptimizationLevel;

////////////////////////////////////////////////////////////////////////////////
// Operator helpers
//

Value* CodegenAllocateValues(const TCGIRBuilderPtr& builder, size_t valueCount)
{
    Value* newValues = builder->CreateAlignedAlloca(
        TTypeBuilder<TPIValue>::Get(builder->getContext()),
        8,
        builder->getInt64(valueCount),
        "allocatedValues");

    return newValues;
}

Value* CodegenForEachRow(
    TCGContext& builder,
    Value* rows,
    Value* size,
    const TCodegenConsumer& codegenConsumer,
    const std::vector<int>& stringLikeColumnIndices = {})
{
    auto* loopBB = builder->CreateBBHere("loop");
    auto* condBB = builder->CreateBBHere("cond");
    auto* endLoopBB = builder->CreateBBHere("endLoop");

    // index = 0
    Type* indexType = builder->getInt64Ty();
    Value* indexPtr = builder->CreateAlloca(indexType, nullptr, "indexPtr");
    builder->CreateStore(builder->getInt64(0), indexPtr);

    builder->CreateBr(condBB);

    builder->SetInsertPoint(condBB);

    // if (index != size) ...
    Value* index = builder->CreateLoad(indexType, indexPtr, "index");
    Value* condition = builder->CreateICmpNE(index, size);
    builder->CreateCondBr(condition, loopBB, endLoopBB);

    builder->SetInsertPoint(loopBB);

    // row = rows[index]
    Value* stackState = builder->CreateStackSave("stackState");
    Type* rowPointerType = TTypeBuilder<TUnversionedValue*>::Get(builder->getContext());
    Value* rowPointer = builder->CreateGEP(rowPointerType, rows, index, "rowPointer");
    Type* rowType = TTypeBuilder<TUnversionedValue*>::Get(builder->getContext());
    Value* row = builder->CreateLoad(rowType, rowPointer, "row");

    // convert row to PI
    for (auto stringLikeColumnIndex : stringLikeColumnIndices) {
        // value = row[stringLikeColumnIndex]
        Value* valueToConvert = builder->CreateConstInBoundsGEP1_32(
            TValueTypeBuilder::Get(builder->getContext()),
            row,
            stringLikeColumnIndex,
            "unversionedValueToConvert");

        // convert value.Data to PI
        Value* dataPtr = builder->CreateConstInBoundsGEP2_32(
            TValueTypeBuilder::Get(builder->getContext()),
            valueToConvert,
            0,
            TValueTypeBuilder::Data,
            ".dataPointer");
        Value* data = builder->CreateLoad(
            TDataTypeBuilder::Get(builder->getContext()),
            dataPtr,
            ".nonPIData");
        Value* dataPtrAsInt = builder->CreatePtrToInt(
            dataPtr,
            data->getType(),
            ".nonPIDataAsInt");
        data = builder->CreateSub(data, dataPtrAsInt, ".PIdata");  // Similar to SetStringPosition.
        builder->CreateStore(data, dataPtr);
    }

    // consume(row)
    Value* finished = codegenConsumer(builder, row);
    builder->CreateStackRestore(stackState);
    loopBB = builder->GetInsertBlock();

    // index = index + 1
    builder->CreateStore(builder->CreateAdd(index, builder->getInt64(1)), indexPtr);
    builder->CreateCondBr(finished, endLoopBB, condBB);

    builder->SetInsertPoint(endLoopBB);

    return MakePhi(builder, loopBB, condBB, builder->getTrue(), builder->getFalse(), "finishedPhi");
}

////////////////////////////////////////////////////////////////////////////////
// Expressions
//

void ThrowNaNException(TCGBaseContext& builder)
{
    builder->CreateCall(
        builder.Module->GetRoutine("ThrowQueryException"),
        {
            builder->CreateGlobalStringPtr("Comparison with NaN")
        });
}

struct TValueTypeLabels
{
    Constant* OnBoolean;
    Constant* OnInt;
    Constant* OnUint;
    Constant* OnDouble;
    Constant* OnString;
    Constant* OnAny;
};

////////////////////////////////////////////////////////////////////////////////

Value* CodegenFingerprint64(const TCGIRBuilderPtr& builder, Value* x)
{
    Value* kMul = builder->getInt64(0x9ddfea08eb382d69ULL);
    Value* b = builder->CreateMul(x, kMul);
    b = builder->CreateXor(b, builder->CreateLShr(b, builder->getInt64(44)));
    b = builder->CreateMul(b, kMul);
    b = builder->CreateXor(b, builder->CreateLShr(b, builder->getInt64(41)));
    b = builder->CreateMul(b, kMul);
    return b;
}

Value* CodegenFingerprint128(const TCGIRBuilderPtr& builder, Value* x, Value* y)
{
    Value* kMul = builder->getInt64(0x9ddfea08eb382d69ULL);
    Value* a = builder->CreateMul(builder->CreateXor(x, y), kMul);
    a = builder->CreateXor(a, builder->CreateLShr(a, builder->getInt64(47)));
    Value* b = builder->CreateMul(builder->CreateXor(y, a), kMul);
    b = builder->CreateXor(b, builder->CreateLShr(b, builder->getInt64(44)));
    b = builder->CreateMul(b, kMul);
    b = builder->CreateXor(b, builder->CreateLShr(b, builder->getInt64(41)));
    b = builder->CreateMul(b, kMul);
    return b;
}

TValueTypeLabels CodegenHasherBody(
    TCGBaseContext& builder,
    Value* values,
    Value* startIndex,
    Value* finishIndex,
    Value* labelsArray)
{
    auto codegenHashCombine = [&, module = builder.Module->GetModule()] (const TCGIRBuilderPtr& builder, Value* first, Value* second) -> Value* {
        // Combine similar to xxhash: rotateLeft((lhs + rhs * Prime2), 31) * Prime1.
        // https://github.com/Cyan4973/xxHash/blob/de9d6577907d4f4f8153e96b0cb0cbdf7df649bb/xxhash.h#L3491
        auto* xxHashPrime1 = builder->getInt64(0x9E3779B185EBCA87ull);
        auto* xxHashPrime2 = builder->getInt64(0xC2B2AE3D27D4EB4Full);
        auto* funnelShiftLeft = llvm::Intrinsic::getDeclaration(module, llvm::Intrinsic::fshl, {builder->getInt64Ty()});
        auto* acc = first;
        acc = builder->CreateAdd(acc, builder->CreateMul(second, xxHashPrime2));
        acc = builder->CreateCall(funnelShiftLeft, {acc, acc, builder->getInt64(31)});
        acc = builder->CreateMul(acc, xxHashPrime1);
        return acc;
    };

    auto* entryBB = builder->GetInsertBlock();
    auto* gotoHashBB = builder->CreateBBHere("gotoHash");
    builder->CreateBr(gotoHashBB);

    builder->SetInsertPoint(gotoHashBB);
    PHINode* indexPhi = builder->CreatePHI(builder->getInt64Ty(), 2, "phiIndex");
    indexPhi->addIncoming(startIndex, entryBB);
    PHINode* result1Phi = builder->CreatePHI(builder->getInt64Ty(), 2, "result1Phi");
    result1Phi->addIncoming(builder->getInt64(0), entryBB);

    BasicBlock* gotoNextBB = builder->CreateBBHere("gotoNext");
    builder->SetInsertPoint(gotoNextBB);
    PHINode* result2Phi = builder->CreatePHI(builder->getInt64Ty(), 2, "result2Phi");

    Value* combinedResult = codegenHashCombine(builder, result1Phi, result2Phi);
    result1Phi->addIncoming(combinedResult, gotoNextBB);

    Value* nextIndex = builder->CreateAdd(indexPhi, builder->getInt64(1));
    indexPhi->addIncoming(nextIndex, gotoNextBB);

    BasicBlock* returnBB = builder->CreateBBHere("return");
    builder->CreateCondBr(builder->CreateICmpSLT(nextIndex, finishIndex), gotoHashBB, returnBB);

    builder->SetInsertPoint(returnBB);
    builder->CreateRet(combinedResult);

    // indexPhi, cmpResultPhi, returnBB, gotoNextBB

    BasicBlock* hashInt8ScalarBB = nullptr;
    {
        hashInt8ScalarBB = builder->CreateBBHere("hashNull");
        builder->SetInsertPoint(hashInt8ScalarBB);

        auto valuePtr = builder->CreateInBoundsGEP(
            TValueTypeBuilder::Get(builder->getContext()),
            values,
            indexPhi);
        auto value = TCGValue::LoadFromRowValue(
            builder,
            valuePtr,
            EValueType::Boolean);

        result2Phi->addIncoming(builder->getInt64(0), builder->GetInsertBlock());
        BasicBlock* hashDataBB = builder->CreateBBHere("hashData");
        builder->CreateCondBr(value.GetIsNull(builder), gotoNextBB, hashDataBB);

        builder->SetInsertPoint(hashDataBB);
        Value* hashResult = CodegenFingerprint64(
            builder,
            builder->CreateIntCast(value.GetTypedData(builder), builder->getInt64Ty(), /*isSigned*/ false));

        result2Phi->addIncoming(hashResult, builder->GetInsertBlock());
        builder->CreateBr(gotoNextBB);
    }

    BasicBlock* hashInt64ScalarBB = nullptr;
    {
        hashInt64ScalarBB = builder->CreateBBHere("hashNull");
        builder->SetInsertPoint(hashInt64ScalarBB);

        auto valuePtr = builder->CreateInBoundsGEP(
            TValueTypeBuilder::Get(builder->getContext()),
            values,
            indexPhi);
        auto value = TCGValue::LoadFromRowValue(
            builder,
            valuePtr,
            EValueType::Int64);

        result2Phi->addIncoming(builder->getInt64(0), builder->GetInsertBlock());
        BasicBlock* hashDataBB = builder->CreateBBHere("hashData");
        builder->CreateCondBr(value.GetIsNull(builder), gotoNextBB, hashDataBB);

        builder->SetInsertPoint(hashDataBB);
        Value* hashResult = CodegenFingerprint64(
            builder,
            value.GetTypedData(builder));

        result2Phi->addIncoming(hashResult, builder->GetInsertBlock());
        builder->CreateBr(gotoNextBB);
    }

    BasicBlock* hashStringBB = nullptr;
    {
        hashStringBB = builder->CreateBBHere("hashNull");
        builder->SetInsertPoint(hashStringBB);

        auto valuePtr = builder->CreateInBoundsGEP(
            TValueTypeBuilder::Get(builder->getContext()),
            values,
            indexPhi);
        auto value = TCGValue::LoadFromRowValue(
            builder,
            valuePtr,
            EValueType::String);

        result2Phi->addIncoming(builder->getInt64(0), builder->GetInsertBlock());
        BasicBlock* hashDataBB = builder->CreateBBHere("hashData");
        builder->CreateCondBr(value.GetIsNull(builder), gotoNextBB, hashDataBB);

        builder->SetInsertPoint(hashDataBB);
        Value* hashResult = builder->CreateCall(
            builder.Module->GetRoutine("StringXxHash64"),
            {
                value.GetTypedData(builder),
                value.GetLength()
            });

        result2Phi->addIncoming(hashResult, builder->GetInsertBlock());
        builder->CreateBr(gotoNextBB);
    }

    BasicBlock* hashAnyBB = nullptr;
    {
        hashAnyBB = builder->CreateBBHere("hashNull");
        builder->SetInsertPoint(hashAnyBB);

        auto valuePtr = builder->CreateInBoundsGEP(
            TValueTypeBuilder::Get(builder->getContext()),
            values,
            indexPhi);
        auto value = TCGValue::LoadFromRowValue(
            builder,
            valuePtr,
            EValueType::Any);

        result2Phi->addIncoming(builder->getInt64(0), builder->GetInsertBlock());
        BasicBlock* hashDataBB = builder->CreateBBHere("hashData");
        builder->CreateCondBr(value.GetIsNull(builder), gotoNextBB, hashDataBB);

        builder->SetInsertPoint(hashDataBB);
        Value* hashResult = builder->CreateCall(
            builder.Module->GetRoutine("HashYsonValueHelper"),
            {
                value.GetTypedData(builder),
                value.GetLength()
            });

        result2Phi->addIncoming(hashResult, builder->GetInsertBlock());
        builder->CreateBr(gotoNextBB);
    }

    builder->SetInsertPoint(gotoHashBB);

    Value* offsetPtr = builder->CreateGEP(builder->getPtrTy(), labelsArray, indexPhi);
    Value* offset = builder->CreateLoad(builder->getPtrTy(), offsetPtr);
    auto* indirectBranch = builder->CreateIndirectBr(offset);
    indirectBranch->addDestination(hashInt8ScalarBB);
    indirectBranch->addDestination(hashInt64ScalarBB);
    indirectBranch->addDestination(hashStringBB);
    indirectBranch->addDestination(hashAnyBB);

    return {
        llvm::BlockAddress::get(hashInt8ScalarBB),
        llvm::BlockAddress::get(hashInt64ScalarBB),
        llvm::BlockAddress::get(hashInt64ScalarBB),
        llvm::BlockAddress::get(hashInt64ScalarBB),
        llvm::BlockAddress::get(hashStringBB),
        llvm::BlockAddress::get(hashAnyBB),
    };
}

////////////////////////////////////////////////////////////////////////////////

TValueTypeLabels CodegenLessComparerBody(
    TCGBaseContext& builder,
    Value* lhsValues,
    Value* rhsValues,
    Value* startIndex,
    Value* finishIndex,
    Value* labelsArray,
    std::function<void(TCGBaseContext& builder)> onEqual,
    std::function<void(TCGBaseContext& builder, Value* result, Value* index)> onNotEqual)
{
    auto* entryBB = builder->GetInsertBlock();
    auto* gotoCmpBB = builder->CreateBBHere("gotoCmp");
    builder->CreateBr(gotoCmpBB);

    builder->SetInsertPoint(gotoCmpBB);
    PHINode* indexPhi = builder->CreatePHI(builder->getInt64Ty(), 2, "phiIndex");
    indexPhi->addIncoming(startIndex, entryBB);

    BasicBlock* gotoNextBB = builder->CreateBBHere("gotoNext");
    builder->SetInsertPoint(gotoNextBB);
    Value* nextIndex = builder->CreateAdd(indexPhi, builder->getInt64(1));
    indexPhi->addIncoming(nextIndex, gotoNextBB);

    BasicBlock* returnEqualBB = builder->CreateBBHere("returnEqual");
    builder->CreateCondBr(builder->CreateICmpSLT(nextIndex, finishIndex), gotoCmpBB, returnEqualBB);
    builder->SetInsertPoint(returnEqualBB);
    onEqual(builder);

    BasicBlock* returnBB = builder->CreateBBHere("return");
    builder->SetInsertPoint(returnBB);
    PHINode* resultPhi = builder->CreatePHI(builder->getInt1Ty(), 2, "resultPhi");

    onNotEqual(builder, resultPhi, indexPhi);

    // indexPhi, resultPhi, returnBB, gotoNextBB

    auto cmpScalar = [&] (auto cmpEqual, auto cmpLess, EValueType type, const char* name) {
        BasicBlock* cmpBB = builder->CreateBBHere(Twine("cmp.").concat(name));
        builder->SetInsertPoint(cmpBB);

        auto lhsValue = TCGValue::LoadFromRowValue(
            builder,
            builder->CreateInBoundsGEP(
                TValueTypeBuilder::Get(builder->getContext()),
                lhsValues,
                indexPhi),
            type);

        auto rhsValue = TCGValue::LoadFromRowValue(
            builder,
            builder->CreateInBoundsGEP(
                TValueTypeBuilder::Get(builder->getContext()),
                rhsValues,
                indexPhi),
            type);

        Value* lhsIsNull = lhsValue.GetIsNull(builder);
        Value* rhsIsNull = rhsValue.GetIsNull(builder);
        Value* lhsData = lhsValue.GetTypedData(builder);
        Value* rhsData = rhsValue.GetTypedData(builder);

        Value* nullEqual = builder->CreateICmpEQ(lhsIsNull, rhsIsNull);
        Value* isEqual = builder->CreateAnd(
            nullEqual,
            builder->CreateOr(
                lhsIsNull,
                cmpEqual(builder, lhsData, rhsData)));

        BasicBlock* cmpFurtherBB = builder->CreateBBHere(Twine("cmpFurther.").concat(name));
        builder->CreateCondBr(isEqual, gotoNextBB, cmpFurtherBB);

        builder->SetInsertPoint(cmpFurtherBB);

        Value* cmpResult = builder->CreateSelect(
            nullEqual,
            cmpLess(builder, lhsData, rhsData),
            builder->CreateICmpUGT(lhsIsNull, rhsIsNull));

        resultPhi->addIncoming(cmpResult, builder->GetInsertBlock());
        builder->CreateBr(returnBB);

        return cmpBB;
    };

    auto cmpScalarWithCheck = [&] (auto cmpEqual, auto cmpLess, EValueType type, const char* name) {
        BasicBlock* cmpBB = builder->CreateBBHere(Twine("cmp.").concat(name));
        builder->SetInsertPoint(cmpBB);

        auto lhsValue = TCGValue::LoadFromRowValue(
            builder,
            builder->CreateInBoundsGEP(
                TValueTypeBuilder::Get(builder->getContext()),
                lhsValues,
                indexPhi),
            type);

        auto rhsValue = TCGValue::LoadFromRowValue(
            builder,
            builder->CreateInBoundsGEP(
                TValueTypeBuilder::Get(builder->getContext()),
                rhsValues,
                indexPhi),
            type);

        Value* lhsIsNull = lhsValue.GetIsNull(builder);
        Value* rhsIsNull = rhsValue.GetIsNull(builder);

        BasicBlock* cmpNullBB = builder->CreateBBHere(Twine("cmpNull.").concat(name));
        BasicBlock* cmpDataBB = builder->CreateBBHere(Twine("cmpData.").concat(name));
        builder->CreateCondBr(builder->CreateOr(lhsIsNull, rhsIsNull), cmpNullBB, cmpDataBB);

        builder->SetInsertPoint(cmpNullBB);
        resultPhi->addIncoming(builder->CreateICmpUGT(lhsIsNull, rhsIsNull), builder->GetInsertBlock());
        builder->CreateCondBr(builder->CreateAnd(lhsIsNull, rhsIsNull), gotoNextBB, returnBB);

        builder->SetInsertPoint(cmpDataBB);
        Value* lhsData = lhsValue.GetTypedData(builder);
        Value* rhsData = rhsValue.GetTypedData(builder);

        if (type == EValueType::Double) {
            CodegenIf<TCGBaseContext>(
                builder,
                builder->CreateFCmpUNO(lhsData, rhsData),
                ThrowNaNException);
        }

        resultPhi->addIncoming(cmpLess(builder, lhsData, rhsData), builder->GetInsertBlock());
        builder->CreateCondBr(cmpEqual(builder, lhsData, rhsData), gotoNextBB, returnBB);

        return cmpBB;
    };

    BasicBlock* cmpBooleanBB = cmpScalar(
        [] (TCGBaseContext& builder, Value* lhsData, Value* rhsData) {
            return builder->CreateICmpEQ(lhsData, rhsData);
        },
        [] (TCGBaseContext& builder, Value* lhsData, Value* rhsData) {
            return builder->CreateICmpULT(lhsData, rhsData);
        },
        EValueType::Boolean,
        "bool");

    BasicBlock* cmpIntBB = cmpScalar(
        [] (TCGBaseContext& builder, Value* lhsData, Value* rhsData) {
            return builder->CreateICmpEQ(lhsData, rhsData);
        },
        [] (TCGBaseContext& builder, Value* lhsData, Value* rhsData) {
            return builder->CreateICmpSLT(lhsData, rhsData);
        },
        EValueType::Int64,
        "int64");

    BasicBlock* cmpUintBB = cmpScalar(
        [] (TCGBaseContext& builder, Value* lhsData, Value* rhsData) {
            return builder->CreateICmpEQ(lhsData, rhsData);
        },
        [] (TCGBaseContext& builder, Value* lhsData, Value* rhsData) {
            return builder->CreateICmpULT(lhsData, rhsData);
        },
        EValueType::Uint64,
        "uint64");

    BasicBlock* cmpDoubleBB = cmpScalarWithCheck(
        [] (TCGBaseContext& builder, Value* lhsData, Value* rhsData) {
            return builder->CreateFCmpUEQ(lhsData, rhsData);
        },
        [] (TCGBaseContext& builder, Value* lhsData, Value* rhsData) {
            return builder->CreateFCmpULT(lhsData, rhsData);
        },
        EValueType::Double,
        "double");

    BasicBlock* cmpStringBB = nullptr;
    {
        cmpStringBB = builder->CreateBBHere("cmp.string");
        builder->SetInsertPoint(cmpStringBB);

        auto lhsValue = TCGValue::LoadFromRowValue(
            builder,
            builder->CreateInBoundsGEP(
                TValueTypeBuilder::Get(builder->getContext()),
                lhsValues,
                indexPhi),
            EValueType::String);

        auto rhsValue = TCGValue::LoadFromRowValue(
            builder,
            builder->CreateInBoundsGEP(
                TValueTypeBuilder::Get(builder->getContext()),
                rhsValues,
                indexPhi),
            EValueType::String);

        Value* lhsIsNull = lhsValue.GetIsNull(builder);
        Value* rhsIsNull = rhsValue.GetIsNull(builder);

        Value* anyNull = builder->CreateOr(lhsIsNull, rhsIsNull);

        BasicBlock* cmpNullBB = builder->CreateBBHere("cmpNull.string");
        BasicBlock* cmpDataBB = builder->CreateBBHere("cmpData.string");
        builder->CreateCondBr(anyNull, cmpNullBB, cmpDataBB);

        builder->SetInsertPoint(cmpNullBB);
        resultPhi->addIncoming(builder->CreateICmpUGT(lhsIsNull, rhsIsNull), builder->GetInsertBlock());
        builder->CreateCondBr(builder->CreateAnd(lhsIsNull, rhsIsNull), gotoNextBB, returnBB);

        builder->SetInsertPoint(cmpDataBB);

        Value* lhsLength = lhsValue.GetLength();
        Value* rhsLength = rhsValue.GetLength();

        Value* cmpLength = builder->CreateICmpULT(lhsLength, rhsLength);

        Value* minLength = builder->CreateSelect(
            cmpLength,
            lhsLength,
            rhsLength);

        Value* lhsData = lhsValue.GetTypedData(builder);
        Value* rhsData = rhsValue.GetTypedData(builder);

        Value* cmpResult = builder->CreateCall(
            builder.Module->GetRoutine("memcmp"),
            {
                lhsData,
                rhsData,
                builder->CreateZExt(minLength, builder->getSizeType())
            });

        BasicBlock* cmpLengthBB = builder->CreateBBHere("cmpLength.string");
        BasicBlock* returnContentCmpBB = builder->CreateBBHere("returnContentCmp.string");
        builder->CreateCondBr(
            builder->CreateICmpEQ(cmpResult, builder->getInt32(0)),
            cmpLengthBB,
            returnContentCmpBB);

        builder->SetInsertPoint(returnContentCmpBB);
        resultPhi->addIncoming(
            builder->CreateICmpSLT(cmpResult, builder->getInt32(0)),
            builder->GetInsertBlock());
        builder->CreateBr(returnBB);

        builder->SetInsertPoint(cmpLengthBB);

        resultPhi->addIncoming(cmpLength, builder->GetInsertBlock());
        builder->CreateCondBr(
            builder->CreateICmpEQ(lhsLength, rhsLength),
            gotoNextBB,
            returnBB);
    }

    BasicBlock* cmpAnyBB = nullptr;
    {
        cmpAnyBB = builder->CreateBBHere("cmp.any");
        builder->SetInsertPoint(cmpAnyBB);

        auto lhsValue = TCGValue::LoadFromRowValue(
            builder,
            builder->CreateInBoundsGEP(
                TValueTypeBuilder::Get(builder->getContext()),
                lhsValues,
                indexPhi),
            EValueType::Any);

        auto rhsValue = TCGValue::LoadFromRowValue(
            builder,
            builder->CreateInBoundsGEP(
                TValueTypeBuilder::Get(builder->getContext()),
                rhsValues,
                indexPhi),
            EValueType::Any);

        Value* lhsIsNull = lhsValue.GetIsNull(builder);
        Value* rhsIsNull = rhsValue.GetIsNull(builder);

        Value* anyNull = builder->CreateOr(lhsIsNull, rhsIsNull);

        BasicBlock* cmpNullBB = builder->CreateBBHere("cmpNull.any");
        BasicBlock* cmpDataBB = builder->CreateBBHere("cmpData.any");
        builder->CreateCondBr(anyNull, cmpNullBB, cmpDataBB);

        builder->SetInsertPoint(cmpNullBB);
        resultPhi->addIncoming(builder->CreateICmpUGT(lhsIsNull, rhsIsNull), builder->GetInsertBlock());
        builder->CreateCondBr(builder->CreateAnd(lhsIsNull, rhsIsNull), gotoNextBB, returnBB);

        builder->SetInsertPoint(cmpDataBB);

        Value* lhsLength = lhsValue.GetLength();
        Value* rhsLength = rhsValue.GetLength();

        Value* lhsData = lhsValue.GetTypedData(builder);
        Value* rhsData = rhsValue.GetTypedData(builder);

        Value* cmpResult = builder->CreateCall(
            builder.Module->GetRoutine("CompareYsonValuesHelper"),
            {
                lhsData,
                lhsLength,
                rhsData,
                rhsLength,
            });

        resultPhi->addIncoming(
            builder->CreateICmpSLE(cmpResult, builder->getInt32(0)),
            builder->GetInsertBlock());

        builder->CreateCondBr(
            builder->CreateICmpEQ(cmpResult, builder->getInt32(0)),
            gotoNextBB,
            returnBB);
    }

    builder->SetInsertPoint(gotoCmpBB);

    Value* offsetPtr = builder->CreateGEP(builder->getPtrTy(), labelsArray, indexPhi);
    Value* offset = builder->CreateLoad(builder->getPtrTy(), offsetPtr);
    auto* indirectBranch = builder->CreateIndirectBr(offset);
    indirectBranch->addDestination(cmpBooleanBB);
    indirectBranch->addDestination(cmpIntBB);
    indirectBranch->addDestination(cmpUintBB);
    indirectBranch->addDestination(cmpDoubleBB);
    indirectBranch->addDestination(cmpStringBB);
    indirectBranch->addDestination(cmpAnyBB);

    return {
        llvm::BlockAddress::get(cmpBooleanBB),
        llvm::BlockAddress::get(cmpIntBB),
        llvm::BlockAddress::get(cmpUintBB),
        llvm::BlockAddress::get(cmpDoubleBB),
        llvm::BlockAddress::get(cmpStringBB),
        llvm::BlockAddress::get(cmpAnyBB),
    };
}

struct TComparerManager
    : public TRefCounted
{
    Function* Hasher;
    TValueTypeLabels HashLabels;

    Function* UniversalComparer;
    TValueTypeLabels UniversalLabels;

    THashMap<llvm::FoldingSetNodeID, llvm::GlobalVariable*> Labels;

    THashMap<llvm::FoldingSetNodeID, Function*> Hashers;
    THashMap<llvm::FoldingSetNodeID, Function*> EqComparers;
    THashMap<llvm::FoldingSetNodeID, Function*> LessComparers;
    THashMap<llvm::FoldingSetNodeID, Function*> TernaryComparers;

    llvm::GlobalVariable* GetLabelsArray(
        TCGBaseContext& builder,
        const std::vector<EValueType>& types,
        const TValueTypeLabels& valueTypeLabels);


    void GetUniversalComparer(const TCGModulePtr& cgModule)
    {
        if (!UniversalComparer) {
            UniversalComparer = MakeFunction<i64(TPIValue*, TPIValue*, size_t, size_t, char**)>(
                cgModule,
                "UniversalComparerImpl",
            [&] (
                TCGBaseContext& builder,
                Value* lhsValues,
                Value* rhsValues,
                Value* startIndex,
                Value* finishIndex,
                Value* labelsArray) {
                UniversalLabels = CodegenLessComparerBody(
                    builder,
                    lhsValues,
                    rhsValues,
                    startIndex,
                    finishIndex,
                    labelsArray,
                    [&] (TCGBaseContext& builder) {
                        builder->CreateRet(builder->getInt64(0));
                    },
                    [&] (TCGBaseContext& builder, Value* result, Value* index) {
                        index = builder->CreateAdd(index, builder->getInt64(1));
                        builder->CreateRet(
                            builder->CreateSelect(result, builder->CreateNeg(index), index));
                    });
            });
        }
    }

    Function* GetHasher(
        const std::vector<EValueType>& types,
        const TCGModulePtr& cgModule,
        size_t start,
        size_t finish);

    Function* GetHasher(
        const std::vector<EValueType>& types,
        const TCGModulePtr& cgModule);

    Function* GetEqComparer(
        const std::vector<EValueType>& types,
        const TCGModulePtr& cgModule,
        size_t start,
        size_t finish);

    Function* GetEqComparer(
        const std::vector<EValueType>& types,
        const TCGModulePtr& cgModule);

    Function* GetLessComparer(
        const std::vector<EValueType>& types,
        const TCGModulePtr& cgModule,
        size_t start,
        size_t finish);

    Function* GetLessComparer(
        const std::vector<EValueType>& types,
        const TCGModulePtr& cgModule);

    Function* GetTernaryComparer(
        const std::vector<EValueType>& types,
        const TCGModulePtr& cgModule,
        size_t start,
        size_t finish);

    Function* GetTernaryComparer(
        const std::vector<EValueType>& types,
        const TCGModulePtr& cgModule);

    Function* GetOrderByComparerFunction(
        const std::vector<EValueType>& types,
        const TCGModulePtr& cgModule,
        size_t offset,
        const std::vector<bool>& isDesc);

    Function* GetOrderByGroupByComparerComposition(
        const TCGModulePtr& cgModule,
        const std::vector<EValueType>& orderKeyTypes,
        size_t orderKeyOffset,
        const std::vector<bool>& orderKeyIsDesc,
        const std::vector<EValueType>& groupKeyTypes,
        size_t groupKeyOffset);

    std::pair<llvm::ArrayType*, llvm::GlobalVariable*> GetIsDescArray(
        TCGBaseContext& builder,
        const std::vector<bool>& isDesc);
};

DEFINE_REFCOUNTED_TYPE(TComparerManager)

TComparerManagerPtr MakeComparerManager()
{
    return New<TComparerManager>();
}

llvm::GlobalVariable* TComparerManager::GetLabelsArray(
    TCGBaseContext& builder,
    const std::vector<EValueType>& types,
    const TValueTypeLabels& valueTypeLabels)
{
    std::vector<Constant*> labels;
    labels.reserve(types.size());
    llvm::FoldingSetNodeID id;
    for (auto type : types) {
        switch (type) {
            case EValueType::Boolean:
                labels.push_back(valueTypeLabels.OnBoolean);
                break;

            case EValueType::Int64:
                labels.push_back(valueTypeLabels.OnInt);
                break;

            case EValueType::Uint64:
                labels.push_back(valueTypeLabels.OnUint);
                break;

            case EValueType::Double:
                labels.push_back(valueTypeLabels.OnDouble);
                break;

            case EValueType::String:
                labels.push_back(valueTypeLabels.OnString);
                break;

            case EValueType::Composite:
            case EValueType::Any:
                labels.push_back(valueTypeLabels.OnAny);
                break;

            default:
                THROW_ERROR_EXCEPTION("Unexpected type %Qlv encountered in comparer manager", type);
        }
        id.AddPointer(labels.back());
    }

    auto emplaced = Labels.emplace(id, nullptr);
    if (emplaced.second) {
        llvm::ArrayType* labelArrayType = llvm::ArrayType::get(
            TTypeBuilder<char*>::Get(builder->getContext()),
            types.size());

        emplaced.first->second = new llvm::GlobalVariable(
            *builder.Module->GetModule(),
            labelArrayType,
            /*isConstant*/ true,
            llvm::GlobalVariable::ExternalLinkage,
            llvm::ConstantArray::get(
                labelArrayType,
                labels));
    }

    return emplaced.first->second;
}

////////////////////////////////////////////////////////////////////////////////

Function* TComparerManager::GetHasher(
    const std::vector<EValueType>& types,
    const TCGModulePtr& cgModule,
    size_t start,
    size_t finish)
{
    llvm::FoldingSetNodeID id;
    id.AddInteger(start);
    id.AddInteger(finish);
    for (size_t index = start; index < finish; ++index)  {
        id.AddInteger(static_cast<ui16>(types[index]));
    }

    auto emplaced = Hashers.emplace(id, nullptr);
    if (emplaced.second) {
        if (!Hasher) {
            Hasher = MakeFunction<ui64(TPIValue*, size_t, size_t, char**)>(cgModule, "HasherImpl", [&] (
                TCGBaseContext& builder,
                Value* values,
                Value* startIndex,
                Value* finishIndex,
                Value* labelsArray) {
                HashLabels = CodegenHasherBody(
                    builder,
                    values,
                    startIndex,
                    finishIndex,
                    labelsArray);
            });
        }

        emplaced.first->second = MakeFunction<THasherFunction>(cgModule, "Hasher", [&] (
            TCGBaseContext& builder,
            Value* row) {
            Value* result;
            if (start == finish) {
                result = builder->getInt64(0);
            } else {
                result = builder->CreateCall(
                    Hasher,
                    {
                        row,
                        builder->getInt64(start),
                        builder->getInt64(finish),
                        builder->CreatePointerCast(
                            GetLabelsArray(builder, types, HashLabels),
                            TTypeBuilder<char**>::Get(builder->getContext())),
                    });
            }

            builder->CreateRet(result);
        });
    }

    return emplaced.first->second;
}

Function* TComparerManager::GetHasher(
    const std::vector<EValueType>& types,
    const TCGModulePtr& cgModule)
{
    return GetHasher(types, cgModule, 0, types.size());
}

////////////////////////////////////////////////////////////////////////////////

Function* TComparerManager::GetEqComparer(
    const std::vector<EValueType>& types,
    const TCGModulePtr& cgModule,
    size_t start,
    size_t finish)
{
    YT_VERIFY(finish <= types.size());

    llvm::FoldingSetNodeID id;
    id.AddInteger(start);
    id.AddInteger(finish);
    for (size_t index = start; index < finish; ++index)  {
        id.AddInteger(static_cast<ui16>(types[index]));
    }

    auto emplaced = EqComparers.emplace(id, nullptr);
    if (emplaced.second) {
        GetUniversalComparer(cgModule);

        emplaced.first->second = MakeFunction<TComparerFunction>(cgModule, "EqComparer", [&] (
            TCGBaseContext& builder,
            Value* lhsRow,
            Value* rhsRow) {
            Value* result;
            if (start == finish) {
                result = builder->getInt8(1);
            } else {
                result = builder->CreateCall(
                    UniversalComparer,
                    {
                        lhsRow,
                        rhsRow,
                        builder->getInt64(start),
                        builder->getInt64(finish),
                        builder->CreatePointerCast(
                            GetLabelsArray(builder, types, UniversalLabels),
                            TTypeBuilder<char**>::Get(builder->getContext())),
                    });
                result = builder->CreateZExt(
                    builder->CreateICmpEQ(result, builder->getInt64(0)),
                    builder->getInt8Ty());
            }

            builder->CreateRet(result);
        });
    }

    return emplaced.first->second;
}

Function* TComparerManager::GetEqComparer(
    const std::vector<EValueType>& types,
    const TCGModulePtr& cgModule)
{
    return GetEqComparer(types, cgModule, 0, types.size());
}

////////////////////////////////////////////////////////////////////////////////

Function* TComparerManager::GetLessComparer(
    const std::vector<EValueType>& types,
    const TCGModulePtr& cgModule,
    size_t start,
    size_t finish)
{
    YT_VERIFY(finish <= types.size());

    llvm::FoldingSetNodeID id;
    id.AddInteger(start);
    id.AddInteger(finish);
    for (size_t index = start; index < finish; ++index)  {
        id.AddInteger(static_cast<ui16>(types[index]));
    }

    auto emplaced = LessComparers.emplace(id, nullptr);
    if (emplaced.second) {
        GetUniversalComparer(cgModule);

        emplaced.first->second = MakeFunction<TComparerFunction>(cgModule, "LessComparer", [&] (
            TCGBaseContext& builder,
            Value* lhsRow,
            Value* rhsRow) {
            Value* result;
            if (start == finish) {
                result = builder->getInt8(0);
            } else {
                result = builder->CreateCall(
                    UniversalComparer,
                    {
                        lhsRow,
                        rhsRow,
                        builder->getInt64(start),
                        builder->getInt64(finish),
                        builder->CreatePointerCast(
                            GetLabelsArray(builder, types, UniversalLabels),
                            TTypeBuilder<char**>::Get(builder->getContext())),
                    });
                result = builder->CreateZExt(
                    builder->CreateICmpSLT(result, builder->getInt64(0)),
                    builder->getInt8Ty());
            }

            builder->CreateRet(result);
        });
    }

    return emplaced.first->second;
}

Function* TComparerManager::GetLessComparer(
    const std::vector<EValueType>& types,
    const TCGModulePtr& cgModule)
{
    return GetLessComparer(types, cgModule, 0, types.size());
}

////////////////////////////////////////////////////////////////////////////////

Function* TComparerManager::GetTernaryComparer(
    const std::vector<EValueType>& types,
    const TCGModulePtr& cgModule,
    size_t start,
    size_t finish)
{
    YT_VERIFY(finish <= types.size());

    llvm::FoldingSetNodeID id;
    id.AddInteger(start);
    id.AddInteger(finish);
    for (size_t index = start; index < finish; ++index)  {
        id.AddInteger(static_cast<ui16>(types[index]));
    }

    auto emplaced = TernaryComparers.emplace(id, nullptr);
    if (emplaced.second) {
        GetUniversalComparer(cgModule);

        emplaced.first->second = MakeFunction<TTernaryComparerFunction>(cgModule, "TernaryComparer", [&] (
            TCGBaseContext& builder,
            Value* lhsRow,
            Value* rhsRow) {
            Value* result;
            if (start == finish) {
                result = builder->getInt32(0);
            } else {
                result = builder->CreateCall(
                    UniversalComparer,
                    {
                        lhsRow,
                        rhsRow,
                        builder->getInt64(start),
                        builder->getInt64(finish),
                        builder->CreatePointerCast(
                            GetLabelsArray(builder, types, UniversalLabels),
                            TTypeBuilder<char**>::Get(builder->getContext())),
                    });
            }

            builder->CreateRet(result);
        });
    }

    return emplaced.first->second;
}

Function* TComparerManager::GetTernaryComparer(
    const std::vector<EValueType>& types,
    const TCGModulePtr& cgModule)
{
    return GetTernaryComparer(types, cgModule, 0, types.size());
}

////////////////////////////////////////////////////////////////////////////////

Function* TComparerManager::GetOrderByComparerFunction(
    const std::vector<EValueType>& types,
    const TCGModulePtr& cgModule,
    size_t offset,
    const std::vector<bool>& isDesc)
{
    GetUniversalComparer(cgModule);

    return MakeFunction<char(TPIValue*, TPIValue*)>(cgModule, "OrderByComparer", [&] (
        TCGBaseContext& builder,
        Value* lhsValues,
        Value* rhsValues) {
        Type* type = TValueTypeBuilder::Get(builder->getContext());
        lhsValues = builder->CreateGEP(type, lhsValues, builder->getInt64(offset));
        rhsValues = builder->CreateGEP(type, rhsValues, builder->getInt64(offset));

        auto [isDescArrayType, isDescArray] = GetIsDescArray(builder, isDesc);

        Value* result = builder->CreateCall(
            UniversalComparer,
            {
                lhsValues,
                rhsValues,
                builder->getInt64(0),
                builder->getInt64(types.size()),
                builder->CreatePointerCast(
                    GetLabelsArray(builder, types, UniversalLabels),
                    TTypeBuilder<char**>::Get(builder->getContext())),
            });

        auto* thenBB = builder->CreateBBHere("then");
        auto* elseBB = builder->CreateBBHere("else");
        builder->CreateCondBr(builder->CreateICmpEQ(result, builder->getInt64(0)), thenBB, elseBB);
        builder->SetInsertPoint(thenBB);
        builder->CreateRet(builder->getInt8(false));
        builder->SetInsertPoint(elseBB);

        Value* isLess = builder->CreateICmpSLT(result, builder->getInt64(0));

        Value* index = builder->CreateSub(
            builder->CreateSelect(isLess, builder->CreateNeg(result), result),
            builder->getInt64(1));

        result = builder->CreateXor(
            builder->CreateZExt(isLess, builder->getInt8Ty()),
            builder->CreateLoad(
                builder->getInt8Ty(),
                builder->CreateGEP(
                    isDescArrayType,
                    isDescArray,
                    llvm::ArrayRef<llvm::Value*>{builder->getInt64(0), index})));

        builder->CreateRet(result);
    });
}

Function* TComparerManager::GetOrderByGroupByComparerComposition(
    const TCGModulePtr& cgModule,
    const std::vector<EValueType>& orderKeyTypes,
    size_t orderKeyOffset,
    const std::vector<bool>& orderKeyIsDesc,
    const std::vector<EValueType>& groupKeyTypes,
    size_t groupKeyOffset)
{
    GetUniversalComparer(cgModule);

    return MakeFunction<char(TPIValue*, TPIValue*)>(cgModule, "OrderByGroupByComparerComposition", [&] (
        TCGBaseContext& builder,
        Value* lhsValues,
        Value* rhsValues)
    {
        auto* valueType = TValueTypeBuilder::Get(builder->getContext());
        Value* lhsOrderKey = builder->CreateGEP(valueType, lhsValues, builder->getInt64(orderKeyOffset));
        Value* rhsOrderKey = builder->CreateGEP(valueType, rhsValues, builder->getInt64(orderKeyOffset));

        auto [isDescArrayType, isDescArray] = GetIsDescArray(builder, orderKeyIsDesc);

        Value* orderCompareResult = builder->CreateCall(
            UniversalComparer,
            {
                lhsOrderKey,
                rhsOrderKey,
                builder->getInt64(0),
                builder->getInt64(orderKeyTypes.size()),
                builder->CreatePointerCast(
                    GetLabelsArray(builder, orderKeyTypes, UniversalLabels),
                    TTypeBuilder<char**>::Get(builder->getContext())),
            });

        Value* result = CodegenIf<TCGBaseContext, Value*>(
            builder,
            builder->CreateIsNotNull(orderCompareResult),
            [&] (TCGBaseContext& builder) -> Value* {
                Value* isLess = builder->CreateICmpSLT(orderCompareResult, builder->getInt64(0));

                Value* index = builder->CreateSub(
                    builder->CreateSelect(isLess, builder->CreateNeg(orderCompareResult), orderCompareResult),
                    builder->getInt64(1));

                return builder->CreateXor(
                    builder->CreateZExt(isLess, builder->getInt8Ty()),
                    builder->CreateLoad(
                        builder->getInt8Ty(),
                        builder->CreateGEP(
                            isDescArrayType,
                            isDescArray,
                            llvm::ArrayRef<llvm::Value*>{builder->getInt64(0), index})));
            },
            [&] (TCGBaseContext& builder) -> Value* {
                Value* lhsGroupKey = builder->CreateGEP(valueType, lhsValues, builder->getInt64(groupKeyOffset));
                Value* rhsGroupKey = builder->CreateGEP(valueType, rhsValues, builder->getInt64(groupKeyOffset));

                Value* groupCompareResult = builder->CreateCall(
                    UniversalComparer,
                    {
                        lhsGroupKey,
                        rhsGroupKey,
                        builder->getInt64(groupKeyOffset),
                        builder->getInt64(groupKeyOffset + groupKeyTypes.size()),
                        builder->CreatePointerCast(
                            GetLabelsArray(builder, groupKeyTypes, UniversalLabels),
                            TTypeBuilder<char**>::Get(builder->getContext())),
                    });

                return builder->CreateZExt(
                    builder->CreateICmpSLT(groupCompareResult, builder->getInt64(0)),
                    builder->getInt8Ty());
            });

        builder->CreateRet(result);
    });
}

std::pair<llvm::ArrayType*, llvm::GlobalVariable*> TComparerManager::GetIsDescArray(
    TCGBaseContext& builder,
    const std::vector<bool>& isDesc)
{
    auto isDescFlags = std::vector<Constant*>(std::ssize(isDesc));
    for (int index = 0; index < std::ssize(isDesc); ++index) {
        isDescFlags[index] = builder->getInt8(index < std::ssize(isDesc) && isDesc[index]);
    }

    auto* isDescArrayType = llvm::ArrayType::get(
        TTypeBuilder<char>::Get(builder->getContext()),
        isDesc.size());

    auto* isDescArray =
        new llvm::GlobalVariable(
            *builder.Module->GetModule(),
            isDescArrayType,
            true,
            llvm::GlobalVariable::ExternalLinkage,
            llvm::ConstantArray::get(
                isDescArrayType,
                isDescFlags));

    return std::pair(isDescArrayType, isDescArray);
}

////////////////////////////////////////////////////////////////////////////////

Value* CodegenLexicographicalCompare(
    TCGBaseContext& builder,
    Value* lhsData,
    Value* lhsLength,
    Value* rhsData,
    Value* rhsLength)
{
    Value* lhsLengthIsLess = builder->CreateICmpULT(lhsLength, rhsLength);
    Value* minLength = builder->CreateSelect(
        lhsLengthIsLess,
        lhsLength,
        rhsLength);

    Value* cmpResult = builder->CreateCall(
        builder.Module->GetRoutine("memcmp"),
        {
            lhsData,
            rhsData,
            builder->CreateZExt(minLength, builder->getSizeType())
        });

    return builder->CreateOr(
        builder->CreateICmpSLT(cmpResult, builder->getInt32(0)),
        builder->CreateAnd(
            builder->CreateICmpEQ(cmpResult, builder->getInt32(0)),
            lhsLengthIsLess));
}

////////////////////////////////////////////////////////////////////////////////

TCodegenExpression MakeCodegenLiteralExpr(
    int index,
    bool nullable,
    EValueType type)
{
    return [
            index,
            nullable,
            type
        ] (TCGExprContext& builder) {
            return TCGValue::LoadFromRowValues(
                builder,
                builder.GetLiterals(),
                index,
                nullable,
                false,
                type,
                "literal." + Twine(index))
                .Steal();
        };
}

TCodegenExpression MakeCodegenReferenceExpr(
    int index,
    EValueType type,
    bool nullable,
    const std::string& name)
{
    return [
            =
        ] (TCGExprContext& builder) {
            if (index >= 0) {
                return TCGValue::LoadFromRowValues(
                    builder,
                    builder.RowValues,
                    index,
                    nullable,
                    /*aggregate*/ false,
                    type,
                    "reference." + Twine(name.c_str()));
            } else {
                return TCGValue::LoadFromRowValues(
                    builder,
                    builder.GetBoundValues(),
                    -index - 1,
                    nullable,
                    /*aggregate*/ false,
                    type,
                    "boundRef." + Twine(name.c_str()));
            }
        };
}

TCGValue CodegenFragment(
    TCGExprContext& builder,
    size_t id)
{
    const auto& expressionFragment = builder.ExpressionFragments.Items[id];

    if (expressionFragment.IsOutOfLine()) {
        builder->CreateCall(
            builder.ExpressionFragments.Functions[expressionFragment.Index],
            {
                builder.GetExpressionClosurePtr(),
                builder.GetLiterals(),
                builder.RowValues,
                builder.GetBoundValues(),
            });

        return TCGValue::LoadFromRowValue(
            builder,
            builder.GetFragmentResult(id),
            expressionFragment.Nullable,
            expressionFragment.Type,
            "fragment." + Twine(id))
            .Steal();
    } else {
        return expressionFragment.Generator(builder);
    }
}

void CodegenFragmentBodies(
    const TCGModulePtr& cgModule,
    TCodegenFragmentInfos& fragmentInfos)
{
    const auto& namePrefix = fragmentInfos.NamePrefix;

    for (size_t id = 0; id < fragmentInfos.Items.size(); ++id) {
        if (fragmentInfos.Items[id].IsOutOfLine()) {
            auto name = Format("%v#%v", namePrefix, id);

            FunctionType* functionType = FunctionType::get(
                TTypeBuilder<void>::Get(cgModule->GetModule()->getContext()),
                {
                    llvm::PointerType::getUnqual(
                        TTypeBuilder<TExpressionClosure>::Get(
                            cgModule->GetModule()->getContext(),
                            fragmentInfos.Functions.size())),
                    TTypeBuilder<TPIValue*>::Get(cgModule->GetModule()->getContext()),
                    TTypeBuilder<TPIValue*>::Get(cgModule->GetModule()->getContext()),
                    TTypeBuilder<TPIValue*>::Get(cgModule->GetModule()->getContext()),
                },
                true);

            Function* function = Function::Create(
                functionType,
                Function::ExternalLinkage,
                name.c_str(),
                cgModule->GetModule());

            function->addFnAttr(BuildUnwindTableAttribute(cgModule->GetModule()->getContext()));
            function->addFnAttr(llvm::Attribute::AttrKind::NoInline);
            function->addFnAttr(llvm::Attribute::OptimizeForSize);

            auto args = function->arg_begin();
            Value* expressionClosure = ConvertToPointer(args++);
            Value* literals = ConvertToPointer(args++);
            Value* rowValues = ConvertToPointer(args++);
            Value* boundValues = ConvertToPointer(args++);
            {
                TCGIRBuilder irBuilder(function);
                auto innerBuilder = TCGExprContext::Make(
                    TCGBaseContext(TCGIRBuilderPtr(&irBuilder), cgModule),
                    fragmentInfos,
                    expressionClosure,
                    literals,
                    rowValues,
                    boundValues);

                Value* fragmentFlag = innerBuilder.GetFragmentFlag(id);

                auto* evaluationNeeded = innerBuilder->CreateICmpEQ(
                    innerBuilder->CreateLoad(innerBuilder->getInt8Ty(), fragmentFlag),
                    innerBuilder->getInt8(static_cast<int>(EValueType::TheBottom)));

                CodegenIf<TCGExprContext>(
                    innerBuilder,
                    evaluationNeeded,
                    [&] (TCGExprContext& builder) {
                        builder.ExpressionFragments.Items[id].Generator(builder)
                            .StoreToValue(builder, builder.GetFragmentResult(id));
                    });

                innerBuilder->CreateRetVoid();
            }

            fragmentInfos.Functions[fragmentInfos.Items[id].Index] = function;
        }
    }
}

void MakeCodegenFragmentBodies(
    TCodegenSource* codegenSource,
    TCodegenFragmentInfosPtr fragmentInfos)
{
    *codegenSource = [
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos)
    ] (TCGOperatorContext& builder) {
        CodegenFragmentBodies(builder.Module, *fragmentInfos);
        codegenSource(builder);
    };
}

TCodegenExpression MakeCodegenUnaryOpExpr(
    EUnaryOp opcode,
    size_t operandId,
    EValueType type,
    std::string name)
{
    return [
        =,
        name = std::move(name)
    ] (TCGExprContext& builder) {
        auto operandValue = CodegenFragment(builder, operandId);

        auto evaluate = [&] (const TCGIRBuilderPtr& builder) {
            auto operandType = operandValue.GetStaticType();
            Value* operandData = operandValue.GetTypedData(builder);
            Value* evalData = nullptr;

            switch (opcode) {
                case EUnaryOp::Plus:
                    evalData = operandData;
                    break;

                case EUnaryOp::Minus:
                    switch (operandType) {
                        case EValueType::Int64:
                        case EValueType::Uint64:
                            evalData = builder->CreateSub(builder->getInt64(0), operandData);
                            break;
                        case EValueType::Double:
                            evalData = builder->CreateFSub(
                                ConstantFP::get(builder->getDoubleTy(), 0.0),
                                operandData);
                            break;
                        default:
                            YT_ABORT();
                    }
                    break;


                case EUnaryOp::BitNot:
                case EUnaryOp::Not:
                    evalData = builder->CreateNot(operandData);
                    break;

                default:
                    YT_ABORT();
            }

            return TCGValue::Create(
                builder,
                builder->getFalse(),
                nullptr,
                evalData,
                type);
        };

        if (builder.ExpressionFragments.Items[operandId].Nullable) {
            return CodegenIf<TCGIRBuilderPtr, TCGValue>(
                builder,
                operandValue.GetIsNull(builder),
                [&] (const TCGIRBuilderPtr& builder) {
                    return TCGValue::CreateNull(builder, type);
                },
                evaluate,
                Twine(name.c_str()));
        } else {
            return evaluate(builder);
        }
    };
}

TCodegenExpression MakeCodegenLogicalBinaryOpExpr(
    EBinaryOp opcode,
    size_t lhsId,
    size_t rhsId,
    EValueType type,
    std::string name)
{
    return [
        =,
        name = std::move(name)
    ] (TCGExprContext& builder) {
        auto lhsValue = CodegenFragment(builder, lhsId);
        auto rhsValue = CodegenFragment(builder, rhsId);

        const auto& items = builder.ExpressionFragments.Items;

        Value* lhsIsNull = lhsValue.GetIsNull(builder);
        Value* rhsIsNull = rhsValue.GetIsNull(builder);

        if (!items[lhsId].Nullable) {
            YT_VERIFY(llvm::dyn_cast<llvm::Constant>(lhsIsNull));
        }

        if (!items[rhsId].Nullable) {
            YT_VERIFY(llvm::dyn_cast<llvm::Constant>(rhsIsNull));
        }

        Value* lhsData = lhsValue.GetTypedData(builder);
        Value* rhsData = rhsValue.GetTypedData(builder);

        Value* lhsMagic = lhsData;
        Value* rhsMagic = rhsData;

        if (opcode == EBinaryOp::Or) {
            lhsMagic = builder->CreateNot(lhsMagic);
            rhsMagic = builder->CreateNot(rhsMagic);
        }

        Value* isNull = builder->CreateOr(lhsIsNull, rhsIsNull);
        isNull = builder->CreateAnd(isNull, builder->CreateOr(lhsIsNull, lhsMagic));
        isNull = builder->CreateAnd(isNull, builder->CreateOr(rhsIsNull, rhsMagic));

        Value* result = nullptr;

        if (opcode == EBinaryOp::Or) {
            result = builder->CreateOr(lhsData, rhsData);
        } else {
            result = builder->CreateAnd(lhsData, rhsData);
        }

        return TCGValue::Create(builder, isNull, nullptr, result, type);
    };
}

TCGValue CodegenRelationalBinaryOpExpr(
    TCGExprContext& builder,
    EBinaryOp opcode,
    size_t lhsId,
    size_t rhsId,
    EValueType type,
    const char* nameTwine,
    bool useCanonicalNullRelations)
{
    auto lhsValue = CodegenFragment(builder, lhsId);
    auto rhsValue = CodegenFragment(builder, rhsId);

    Value* lhsIsNull = lhsValue.GetIsNull(builder);
    Value* rhsIsNull = rhsValue.GetIsNull(builder);

    #define CMP_OP(opcode, optype) \
        case EBinaryOp::opcode: \
            evalData = builder->Create##optype(lhsData, rhsData); \
            break;

    auto compareNulls = [&] {
        if (useCanonicalNullRelations) {
            return TCGValue::CreateNull(builder, type);
        }

        // swap args
        Value* lhsData = rhsIsNull;
        Value* rhsData = lhsIsNull;
        Value* evalData = nullptr;

        switch (opcode) {
            CMP_OP(Equal, ICmpEQ)
            CMP_OP(NotEqual, ICmpNE)
            CMP_OP(Less, ICmpULT)
            CMP_OP(LessOrEqual, ICmpULE)
            CMP_OP(Greater, ICmpUGT)
            CMP_OP(GreaterOrEqual, ICmpUGE)
            default:
                YT_ABORT();
        }

        return TCGValue::Create(
            builder,
            builder->getFalse(),
            nullptr,
            evalData,
            type);
    };

    if (!IsStringLikeType(lhsValue.GetStaticType()) && !IsStringLikeType(rhsValue.GetStaticType())) {
        YT_VERIFY(lhsValue.GetStaticType() == rhsValue.GetStaticType());

        auto operandType = lhsValue.GetStaticType();

        Value* lhsData = lhsValue.GetTypedData(builder);
        Value* rhsData = rhsValue.GetTypedData(builder);
        Value* evalData = nullptr;

        switch (operandType) {
            case EValueType::Null:
                return compareNulls();
            case EValueType::Int64:
                switch (opcode) {
                    CMP_OP(Equal, ICmpEQ)
                    CMP_OP(NotEqual, ICmpNE)
                    CMP_OP(Less, ICmpSLT)
                    CMP_OP(LessOrEqual, ICmpSLE)
                    CMP_OP(Greater, ICmpSGT)
                    CMP_OP(GreaterOrEqual, ICmpSGE)
                    default:
                        YT_ABORT();
                }
                break;
            case EValueType::Boolean:
            case EValueType::Uint64:
                switch (opcode) {
                    CMP_OP(Equal, ICmpEQ)
                    CMP_OP(NotEqual, ICmpNE)
                    CMP_OP(Less, ICmpULT)
                    CMP_OP(LessOrEqual, ICmpULE)
                    CMP_OP(Greater, ICmpUGT)
                    CMP_OP(GreaterOrEqual, ICmpUGE)
                    default:
                        YT_ABORT();
                }
                break;
            case EValueType::Double:
                switch (opcode) {
                    CMP_OP(Equal, FCmpUEQ)
                    CMP_OP(NotEqual, FCmpUNE)
                    CMP_OP(Less, FCmpULT)
                    CMP_OP(LessOrEqual, FCmpULE)
                    CMP_OP(Greater, FCmpUGT)
                    CMP_OP(GreaterOrEqual, FCmpUGE)
                    default:
                        YT_ABORT();
                }
                break;
            default:
                YT_ABORT();
        }

        Value* anyNull = builder->CreateOr(lhsIsNull, rhsIsNull);

        if (operandType == EValueType::Double) {
            CodegenIf<TCGBaseContext>(
                builder,
                builder->CreateAnd(
                    builder->CreateFCmpUNO(lhsData, rhsData),
                    builder->CreateNot(anyNull)),
                ThrowNaNException);
        }

        return CodegenIf<TCGBaseContext, TCGValue>(
            builder,
            anyNull,
            [&] (TCGBaseContext& /*builder*/) {
                return compareNulls();
            },
            [&] (TCGBaseContext& builder) {
                return TCGValue::Create(
                    builder,
                    builder->getFalse(),
                    nullptr,
                    evalData,
                    type);
            });
    }

    auto cmpResultToResult = [] (TCGBaseContext& builder, Value* cmpResult, EBinaryOp opcode) {
        Value* evalData;
        switch (opcode) {
            case EBinaryOp::Equal:
                evalData = builder->CreateIsNull(cmpResult);
                break;
            case EBinaryOp::NotEqual:
                evalData = builder->CreateIsNotNull(cmpResult);
                break;
            case EBinaryOp::Less:
                evalData = builder->CreateICmpSLT(cmpResult, builder->getInt32(0));
                break;
            case EBinaryOp::Greater:
                evalData = builder->CreateICmpSGT(cmpResult, builder->getInt32(0));
                break;
            case EBinaryOp::LessOrEqual:
                evalData = builder->CreateICmpSLE(cmpResult, builder->getInt32(0));
                break;
            case EBinaryOp::GreaterOrEqual:
                evalData = builder->CreateICmpSGE(cmpResult, builder->getInt32(0));
                break;
            default:
                YT_ABORT();
        }
        return evalData;
    };

    auto compare = [&] (TCGBaseContext& builder) {
        if (lhsValue.GetStaticType() != rhsValue.GetStaticType()) {
            auto resultOpcode = opcode;

            if (rhsValue.GetStaticType() == EValueType::Any) {
                resultOpcode = GetReversedBinaryOpcode(resultOpcode);
                std::swap(lhsValue, rhsValue);
            }

            if (lhsValue.GetStaticType() == EValueType::Any) {
                Value* lhsData = lhsValue.GetTypedData(builder);
                Value* rhsData = rhsValue.GetTypedData(builder, true);
                Value* lhsLength = lhsValue.GetLength();

                Value* cmpResult = nullptr;

                switch (rhsValue.GetStaticType()) {
                    case EValueType::Boolean: {
                        cmpResult = builder->CreateCall(
                            builder.Module->GetRoutine("CompareAnyBoolean"),
                            {
                                lhsData,
                                lhsLength,
                                rhsData,
                            });
                        break;
                    }
                    case EValueType::Int64: {
                        cmpResult = builder->CreateCall(
                            builder.Module->GetRoutine("CompareAnyInt64"),
                            {
                                lhsData,
                                lhsLength,
                                rhsData,
                            });
                        break;
                    }
                    case EValueType::Uint64: {
                        cmpResult = builder->CreateCall(
                            builder.Module->GetRoutine("CompareAnyUint64"),
                            {
                                lhsData,
                                lhsLength,
                                rhsData,
                            });
                        break;
                    }
                    case EValueType::Double: {
                        cmpResult = builder->CreateCall(
                            builder.Module->GetRoutine("CompareAnyDouble"),
                            {
                                lhsData,
                                lhsLength,
                                rhsData,
                            });
                        break;
                    }
                    case EValueType::String: {
                        cmpResult = builder->CreateCall(
                            builder.Module->GetRoutine("CompareAnyString"),
                            {
                                lhsData,
                                lhsLength,
                                rhsData,
                                rhsValue.GetLength()
                            });
                        break;
                    }
                    case EValueType::Null: {
                        cmpResult = builder->getFalse();
                        break;
                    }

                    default:
                        YT_ABORT();
                }

                return TCGValue::Create(
                    builder,
                    builder->getFalse(),
                    nullptr,
                    cmpResultToResult(builder, cmpResult, resultOpcode),
                    type);
            } else {
                YT_ABORT();
            }
        }

        YT_VERIFY(lhsValue.GetStaticType() == rhsValue.GetStaticType());

        auto operandType = lhsValue.GetStaticType();

        Value* lhsData = lhsValue.GetTypedData(builder);
        Value* rhsData = rhsValue.GetTypedData(builder);
        Value* evalData = nullptr;

        switch (operandType) {
            case EValueType::String: {
                Value* lhsLength = lhsValue.GetLength();
                Value* rhsLength = rhsValue.GetLength();

                auto codegenEqual = [&] {
                    return CodegenIf<TCGBaseContext, Value*>(
                        builder,
                        builder->CreateICmpEQ(lhsLength, rhsLength),
                        [&] (TCGBaseContext& builder) {
                            Value* minLength = builder->CreateSelect(
                                builder->CreateICmpULT(lhsLength, rhsLength),
                                lhsLength,
                                rhsLength);

                            Value* cmpResult = builder->CreateCall(
                                builder.Module->GetRoutine("memcmp"),
                                {
                                    lhsData,
                                    rhsData,
                                    builder->CreateZExt(minLength, builder->getSizeType())
                                });

                            return builder->CreateICmpEQ(cmpResult, builder->getInt32(0));
                        },
                        [&] (TCGBaseContext& builder) {
                            return builder->getFalse();
                        });
                };

                switch (opcode) {
                    case EBinaryOp::Equal:
                        evalData = codegenEqual();
                        break;
                    case EBinaryOp::NotEqual:
                        evalData = builder->CreateNot(codegenEqual());
                        break;
                    case EBinaryOp::Less:
                        evalData = CodegenLexicographicalCompare(builder, lhsData, lhsLength, rhsData, rhsLength);
                        break;
                    case EBinaryOp::Greater:
                        evalData = CodegenLexicographicalCompare(builder, rhsData, rhsLength, lhsData, lhsLength);
                        break;
                    case EBinaryOp::LessOrEqual:
                        evalData =  builder->CreateNot(
                            CodegenLexicographicalCompare(builder, rhsData, rhsLength, lhsData, lhsLength));
                        break;
                    case EBinaryOp::GreaterOrEqual:
                        evalData = builder->CreateNot(
                            CodegenLexicographicalCompare(builder, lhsData, lhsLength, rhsData, rhsLength));
                        break;
                    default:
                        YT_ABORT();
                }

                break;
            }

            case EValueType::Composite:
            case EValueType::Any: {
                Value* lhsLength = lhsValue.GetLength();
                Value* rhsLength = rhsValue.GetLength();

                Value* cmpResult = builder->CreateCall(
                    builder.Module->GetRoutine("CompareAny"),
                    {
                        lhsData,
                        lhsLength,
                        rhsData,
                        rhsLength,
                    });

                evalData = cmpResultToResult(builder, cmpResult, opcode);
                break;
            }
            default:
                YT_ABORT();
        }

        return TCGValue::Create(
            builder,
            builder->getFalse(),
            nullptr,
            evalData,
            type);
    };

    #undef CMP_OP

    return builder.ExpressionFragments.Items[lhsId].Nullable ||
        builder.ExpressionFragments.Items[rhsId].Nullable
        ? CodegenIf<TCGBaseContext, TCGValue>(
            builder,
            builder->CreateOr(lhsIsNull, rhsIsNull),
            [&] (TCGBaseContext& /*builder*/) {
                return compareNulls();
            },
            compare,
            nameTwine)
        : compare(builder);
}

TCodegenExpression MakeCodegenRelationalBinaryOpExpr(
    EBinaryOp opcode,
    size_t lhsId,
    size_t rhsId,
    EValueType type,
    std::string name,
    bool useCanonicalNullRelations)
{
    return [
        =,
        name = std::move(name)
    ] (TCGExprContext& builder) {
        return CodegenRelationalBinaryOpExpr(builder, opcode, lhsId, rhsId, type, name.c_str(), useCanonicalNullRelations);
    };
}

TCodegenExpression MakeCodegenArithmeticBinaryOpExpr(
    EBinaryOp opcode,
    size_t lhsId,
    size_t rhsId,
    EValueType type,
    std::string name)
{
    return [
        =,
        name = std::move(name)
    ] (TCGExprContext& builder) {
        auto nameTwine = Twine(name.c_str());

        auto lhsValue = CodegenFragment(builder, lhsId);
        auto rhsValue = CodegenFragment(builder, rhsId);

        YT_VERIFY(lhsValue.GetStaticType() == rhsValue.GetStaticType());
        auto operandType = lhsValue.GetStaticType();

        #define OP(opcode, optype) \
            case EBinaryOp::opcode: \
                evalData = builder->Create##optype(lhsData, rhsData); \
                break;

        Value* anyNull =
            builder.ExpressionFragments.Items[lhsId].Nullable ||
            builder.ExpressionFragments.Items[rhsId].Nullable
            ? builder->CreateOr(lhsValue.GetIsNull(builder), rhsValue.GetIsNull(builder))
            : builder->getFalse();

        if ((opcode == EBinaryOp::Divide || opcode == EBinaryOp::Modulo) &&
            (operandType == EValueType::Uint64 || operandType == EValueType::Int64))
        {
            return CodegenIf<TCGExprContext, TCGValue>(
                builder,
                anyNull,
                [&] (TCGExprContext& builder) {
                    return TCGValue::CreateNull(builder, type);
                },
                [&] (TCGBaseContext& builder) {
                    Value* lhsData = lhsValue.GetTypedData(builder);
                    Value* rhsData = rhsValue.GetTypedData(builder);
                    Value* evalData = nullptr;

                    CodegenIf<TCGBaseContext>(
                        builder,
                        builder->CreateIsNull(rhsData),
                        [] (TCGBaseContext& builder) {
                            builder->CreateCall(
                                builder.Module->GetRoutine("ThrowQueryException"),
                                {
                                    builder->CreateGlobalStringPtr("Division by zero")
                                });
                        });

                    if (operandType == EValueType::Int64) {
                        CodegenIf<TCGBaseContext>(
                            builder,
                            builder->CreateAnd(
                                builder->CreateICmpEQ(lhsData, builder->getInt64(std::numeric_limits<i64>::min())),
                                builder->CreateICmpEQ(rhsData, builder->getInt64(-1))),
                            [] (TCGBaseContext& builder) {
                                builder->CreateCall(
                                    builder.Module->GetRoutine("ThrowQueryException"),
                                    {
                                        builder->CreateGlobalStringPtr("Division of INT_MIN by -1")
                                    });
                            });
                    }

                    switch (operandType) {
                        case EValueType::Int64:
                            switch (opcode) {
                                OP(Divide, SDiv)
                                OP(Modulo, SRem)
                                default:
                                    YT_ABORT();
                            }
                            break;
                        case EValueType::Uint64:
                            switch (opcode) {
                                OP(Divide, UDiv)
                                OP(Modulo, URem)
                                default:
                                    YT_ABORT();
                            }
                            break;
                        default:
                            YT_ABORT();
                    }

                    return TCGValue::Create(
                        builder,
                        builder->getFalse(),
                        nullptr,
                        evalData,
                        type);
                },
                nameTwine);
        } else {
            Value* lhsData = lhsValue.GetTypedData(builder);
            Value* rhsData = rhsValue.GetTypedData(builder);
            Value* evalData = nullptr;

            switch (operandType) {
                case EValueType::Int64:
                    switch (opcode) {
                        OP(Plus, Add)
                        OP(Minus, Sub)
                        OP(Multiply, Mul)
                        OP(BitAnd, And)
                        OP(BitOr, Or)
                        OP(LeftShift, Shl)
                        OP(RightShift, AShr)
                        default:
                            YT_ABORT();
                    }
                    break;
                case EValueType::Uint64:
                    switch (opcode) {
                        OP(Plus, Add)
                        OP(Minus, Sub)
                        OP(Multiply, Mul)
                        OP(BitAnd, And)
                        OP(BitOr, Or)
                        OP(And, And)
                        OP(Or, Or)
                        OP(LeftShift, Shl)
                        OP(RightShift, LShr)
                        default:
                            YT_ABORT();
                    }
                    break;
                case EValueType::Double:
                    switch (opcode) {
                        OP(Plus, FAdd)
                        OP(Minus, FSub)
                        OP(Multiply, FMul)
                        OP(Divide, FDiv)
                        default:
                            YT_ABORT();
                    }
                    break;
                default:
                    YT_ABORT();
            }

            return TCGValue::Create(
                builder,
                anyNull,
                nullptr,
                evalData,
                type);
        }

        #undef OP
    };
}

TCodegenExpression MakeCodegenStringBinaryOpExpr(
    EBinaryOp opcode,
    size_t lhsId,
    size_t rhsId,
    EValueType type,
    std::string name)
{
    YT_VERIFY(type == EValueType::String);
    YT_VERIFY(opcode == EBinaryOp::Concatenate);

    return [
        =,
        name = std::move(name)
    ] (TCGExprContext& builder) {
        auto nameTwine = Twine(name.c_str());

        auto lhsValue = CodegenFragment(builder, lhsId);
        auto rhsValue = CodegenFragment(builder, rhsId);

        YT_VERIFY(lhsValue.GetStaticType() == EValueType::String);
        YT_VERIFY(rhsValue.GetStaticType() == EValueType::String);

        Value* anyNull =
            builder.ExpressionFragments.Items[lhsId].Nullable ||
            builder.ExpressionFragments.Items[rhsId].Nullable
            ? builder->CreateOr(lhsValue.GetIsNull(builder), rhsValue.GetIsNull(builder))
            : builder->getFalse();

        return CodegenIf<TCGExprContext, TCGValue>(
            builder,
            anyNull,
            [&] (TCGExprContext& builder) {
                return TCGValue::CreateNull(builder, type);
            },
            [&] (TCGExprContext& builder) {
                Value* lhsData = lhsValue.GetTypedData(builder);
                Value* rhsData = rhsValue.GetTypedData(builder);

                Value* lhsLength = lhsValue.GetLength();
                Value* rhsLength = rhsValue.GetLength();
                Value* totalLength = builder->CreateAdd(lhsLength, rhsLength);

                Value* concatenation = builder->CreateCall(
                    builder.Module->GetRoutine("AllocateBytes"),
                    {
                        builder.Buffer,
                        builder->CreateIntCast(totalLength, builder->getInt64Ty(), /*isSigned*/ false),
                    });

                builder->CreateMemCpy(
                    concatenation,
                    llvm::Align(1),
                    lhsData,
                    llvm::Align(1),
                    lhsLength);

                builder->CreateMemCpy(
                    builder->CreateInBoundsGEP(
                        TTypeBuilder<char>::Get(builder->getContext()),
                        concatenation,
                        lhsLength),
                    llvm::Align(1),
                    rhsData,
                    llvm::Align(1),
                    rhsLength);

                return TCGValue::Create(
                    builder,
                    anyNull,
                    totalLength,
                    concatenation,
                    type);
            },
            nameTwine);
    };
}

TCodegenExpression MakeCodegenBinaryOpExpr(
    EBinaryOp opcode,
    size_t lhsId,
    size_t rhsId,
    EValueType type,
    std::string name,
    bool useCanonicalNullRelations)
{
    if (IsLogicalBinaryOp(opcode)) {
        return MakeCodegenLogicalBinaryOpExpr(
            opcode,
            lhsId,
            rhsId,
            type,
            std::move(name));
    } else if (IsRelationalBinaryOp(opcode)) {
        return MakeCodegenRelationalBinaryOpExpr(
            opcode,
            lhsId,
            rhsId,
            type,
            std::move(name),
            useCanonicalNullRelations);
    } else if (IsArithmeticalBinaryOp(opcode) || IsIntegralBinaryOp(opcode)) {
        return MakeCodegenArithmeticBinaryOpExpr(
            opcode,
            lhsId,
            rhsId,
            type,
            std::move(name));
    } else if (IsStringBinaryOp(opcode)) {
        return MakeCodegenStringBinaryOpExpr(
            opcode,
            lhsId,
            rhsId,
            type,
            std::move(name));
    } else {
        YT_ABORT();
    }
}

TCodegenExpression MakeCodegenInExpr(
    std::vector<size_t> argIds,
    int arrayIndex,
    int hashtableIndex,
    TComparerManagerPtr comparerManager)
{
    return [
        =,
        argIds = std::move(argIds),
        comparerManager = std::move(comparerManager)
    ] (TCGExprContext& builder) {
        auto keySize = std::ssize(argIds);

        Value* newValues = CodegenAllocateValues(builder, keySize);

        std::vector<EValueType> keyTypes(keySize);
        for (int index = 0; index < keySize; ++index) {
            auto value = CodegenFragment(builder, argIds[index]);
            keyTypes[index] = value.GetStaticType();
            value.StoreToValues(builder, newValues, index);
        }

        Value* result = builder->CreateCall(
            builder.Module->GetRoutine("IsRowInRowset"),
            {
                comparerManager->GetLessComparer(keyTypes, builder.Module),
                comparerManager->GetHasher(keyTypes, builder.Module),
                comparerManager->GetEqComparer(keyTypes, builder.Module),
                newValues,
                builder.GetOpaqueValue(arrayIndex),
                builder.GetOpaqueValue(hashtableIndex)
            });

        return TCGValue::Create(
            builder,
            builder->getFalse(),
            nullptr,
            builder->CreateTrunc(result, builder->getInt1Ty()),
            EValueType::Boolean);
    };
}

TCodegenExpression MakeCodegenBetweenExpr(
    std::vector<size_t> argIds,
    int arrayIndex,
    TComparerManagerPtr comparerManager)
{
    return [
        =,
        argIds = std::move(argIds),
        comparerManager = std::move(comparerManager)
    ] (TCGExprContext& builder) {
        auto keySize = std::ssize(argIds);

        Value* newValues = CodegenAllocateValues(builder, keySize);

        for (int index = 0; index < keySize; ++index) {
            auto value = CodegenFragment(builder, argIds[index]);
            value.StoreToValues(builder, newValues, index);
        }

        Value* result = builder->CreateCall(
            builder.Module->GetRoutine("IsRowInRanges"),
            {
                builder->getInt32(keySize),
                newValues,
                builder.GetOpaqueValue(arrayIndex)
            });

        return TCGValue::Create(
            builder,
            builder->getFalse(),
            nullptr,
            builder->CreateTrunc(result, builder->getInt1Ty()),
            EValueType::Boolean);
    };
}

TCodegenExpression MakeCodegenTransformExpr(
    std::vector<size_t> argIds,
    std::optional<size_t> defaultExprId,
    int arrayIndex,
    int hashtableIndex,
    EValueType resultType,
    TComparerManagerPtr comparerManager)
{
    return [
        =,
        argIds = std::move(argIds),
        comparerManager = std::move(comparerManager)
    ] (TCGExprContext& builder) {
        auto keySize = std::ssize(argIds);

        Value* newValues = CodegenAllocateValues(builder, keySize);

        std::vector<EValueType> keyTypes(keySize);
        for (int index = 0; index < keySize; ++index) {
            auto value = CodegenFragment(builder, argIds[index]);
            keyTypes[index] = value.GetStaticType();
            value.StoreToValues(builder, newValues, index);
        }

        Value* result = builder->CreateCall(
            builder.Module->GetRoutine("TransformTuple"),
            {
                comparerManager->GetLessComparer(keyTypes, builder.Module),
                comparerManager->GetHasher(keyTypes, builder.Module),
                comparerManager->GetEqComparer(keyTypes, builder.Module),
                newValues,
                builder.GetOpaqueValue(arrayIndex),
                builder.GetOpaqueValue(hashtableIndex)
            });

        return CodegenIf<TCGExprContext, TCGValue>(
            builder,
            builder->CreateIsNotNull(result),
            [&] (TCGExprContext& builder) {
                return TCGValue::LoadFromRowValues(
                    builder,
                    result,
                    keySize,
                    resultType,
                    "transformResult");
            },
            [&] (TCGExprContext& builder) {
                if (defaultExprId) {
                    return CodegenFragment(builder, *defaultExprId);
                } else {
                    return TCGValue::CreateNull(builder, resultType);
                }
            });
    };
}

namespace NDetail {

TCGValue CodegenCaseExpr(
    const std::function<TCGValue(TCGExprContext& builder, size_t condition)>& eqRelation,
    Value* optionalOperand,
    TRange<std::pair<size_t, size_t>> whenThenExpressionIds,
    std::optional<size_t> defaultId,
    EValueType resultType,
    bool nullable,
    TCGExprContext& builder)
{
    auto* resultPtr = CodegenAllocateValues(builder, /*valueCount*/ 1);
    auto* endBB = builder->CreateBBHere("endCase");

    for (auto [conditionId, resultId] : whenThenExpressionIds) {
        Value* canJump = nullptr;
        if (optionalOperand) {
            auto value = eqRelation(builder, conditionId);
            canJump = builder->CreateAnd(
                value.GetTypedData(builder),
                builder->CreateNot(value.IsNull()));
        } else {
            auto condition = CodegenFragment(builder, conditionId);
            YT_ASSERT(condition.GetStaticType() == EValueType::Boolean);

            Value* predicateDataIsTrue = builder->CreateICmpEQ(
                condition.GetTypedData(builder),
                builder->getTrue());
            canJump = builder->CreateAnd(
                predicateDataIsTrue,
                builder->CreateNot(condition.GetIsNull(builder)),
                "canJump");
        }

        auto* thenBB = builder->CreateBBHere("then");
        auto* elseBB = builder->CreateBBHere("else");
        builder->CreateCondBr(canJump, thenBB, elseBB);

        builder->SetInsertPoint(thenBB);
        auto result = CodegenFragment(builder, resultId);
        YT_ASSERT(result.GetStaticType() == resultType);
        result.StoreToValue(builder, resultPtr);
        builder->CreateBr(endBB);

        builder->SetInsertPoint(elseBB);
    }

    auto result = defaultId
        ? CodegenFragment(builder, *defaultId)
        : TCGValue::CreateNull(builder, resultType);
    YT_ASSERT(result.GetStaticType() == resultType);
    result.StoreToValue(builder, resultPtr);
    builder->CreateBr(endBB);

    builder->SetInsertPoint(endBB);
    return TCGValue::LoadFromRowValue(builder, resultPtr, nullable, resultType);
}

} // namespace NDetail

TCodegenExpression MakeCodegenCaseExpr(
    std::optional<size_t> optionalOperandId,
    std::vector<std::pair<size_t, size_t>> whenThenExpressionIds,
    std::optional<size_t> defaultId,
    EValueType resultType,
    bool nullable,
    TComparerManagerPtr comparerManager,
    bool useCanonicalNullRelations)
{
    return [
        =,
        whenThenExpressionIds = std::move(whenThenExpressionIds),
        comparerManager = std::move(comparerManager)
    ] (TCGExprContext& builder) {
        std::function<TCGValue(TCGExprContext& builder, size_t condition)> eqRelation;
        if (optionalOperandId) {
            eqRelation = [=] (TCGExprContext& builder, size_t condition) {
                return CodegenRelationalBinaryOpExpr(
                    builder,
                    EBinaryOp::Equal,
                    *optionalOperandId,
                    condition,
                    EValueType::Boolean,
                    "caseExpr",
                    useCanonicalNullRelations);
            };
        }

        Value* optionalOperand = nullptr;
        if (optionalOperandId) {
            optionalOperand = builder->CreateAlignedAlloca(
                TTypeBuilder<TPIValue>::Get(builder->getContext()),
                8,
                builder->getInt64(1),
                "optionalOperand");
            CodegenFragment(builder, *optionalOperandId)
                .StoreToValue(builder, optionalOperand);
        }

        return NDetail::CodegenCaseExpr(
            eqRelation,
            optionalOperand,
            whenThenExpressionIds,
            defaultId,
            resultType,
            nullable,
            builder);
    };
}

TCodegenExpression MakeCodegenLikeExpr(
    size_t textId,
    EStringMatchOp opcode,
    size_t patternId,
    std::optional<size_t> escapeCharacterId,
    int contextIndex,
    bool nullable)
{
    return [
        =
    ] (TCGExprContext& builder) {
        auto text = builder->CreateAlignedAlloca(
            TTypeBuilder<TPIValue>::Get(builder->getContext()),
            8,
            builder->getInt64(1),
            "text");
        CodegenFragment(builder, textId)
            .StoreToValue(builder, text);

        Value* matchOp = builder->getInt32(static_cast<int>(opcode));

        auto pattern = builder->CreateAlignedAlloca(
            TTypeBuilder<TPIValue>::Get(builder->getContext()),
            8,
            builder->getInt64(1),
            "pattern");
        CodegenFragment(builder, patternId)
            .StoreToValue(builder, pattern);

        Value* useEscapeCharacter = builder->getInt8(escapeCharacterId.has_value());

        auto escapeCharacter = builder->CreateAlignedAlloca(
            TTypeBuilder<TPIValue>::Get(builder->getContext()),
            8,
            builder->getInt64(1),
            "escapeCharacter");
        if (escapeCharacterId) {
            CodegenFragment(builder, *escapeCharacterId)
                .StoreToValue(builder, escapeCharacter);
        }

        auto result = builder->CreateAlignedAlloca(
            TTypeBuilder<TPIValue>::Get(builder->getContext()),
            8,
            builder->getInt64(1),
            "result");

        builder->CreateCall(
            builder.Module->GetRoutine("LikeOpHelper"),
            {
                result,
                text,
                matchOp,
                pattern,
                useEscapeCharacter,
                escapeCharacter,
                builder.GetOpaqueValue(contextIndex),
            });

        return TCGValue::LoadFromRowValue(builder, result, nullable, EValueType::Boolean);
    };
}

TCodegenExpression MakeCodegenCompositeMemberAccessorExpr(
    size_t compositeId,
    int nestedStructOrTupleItemAccessorOpaqueIndex,
    std::optional<size_t> dictOrListItemAccessorId,
    EValueType resultType)
{
    return [=] (TCGExprContext& builder) {
        auto composite = builder->CreateAlignedAlloca(
            TTypeBuilder<TPIValue>::Get(builder->getContext()),
            8,
            builder->getInt64(1),
            "composite");
        CodegenFragment(builder, compositeId)
            .StoreToValue(builder, composite);

        Value* hasDictOrListItemAccessor = builder->getInt8(dictOrListItemAccessorId.has_value());

        auto dictOrListItemAccessor = builder->CreateAlignedAlloca(
            TTypeBuilder<TPIValue>::Get(builder->getContext()),
            8,
            builder->getInt64(1),
            "composite");
        if (dictOrListItemAccessorId) {
            CodegenFragment(builder, *dictOrListItemAccessorId)
                .StoreToValue(builder, dictOrListItemAccessor);
        }

        auto result = builder->CreateAlignedAlloca(
            TTypeBuilder<TPIValue>::Get(builder->getContext()),
            8,
            builder->getInt64(1),
            "result");

        builder->CreateCall(
            builder.Module->GetRoutine("CompositeMemberAccessorHelper"),
            {
                builder.Buffer,
                result,
                builder->getInt8(static_cast<ui8>(resultType)),
                composite,
                builder.GetOpaqueValue(nestedStructOrTupleItemAccessorOpaqueIndex),
                hasDictOrListItemAccessor,
                dictOrListItemAccessor,
            });

        return TCGValue::LoadFromRowValue(builder, result, resultType);
    };
}

////////////////////////////////////////////////////////////////////////////////
// Operators
//

void CodegenEmptyOp(TCGOperatorContext& /*builder*/)
{ }

TLlvmClosure MakeConsumer(TCGOperatorContext& builder, llvm::Twine name, size_t consumerSlot)
{
    return MakeClosure<bool(TExpressionContext*, TPIValue**, i64)>(builder, name,
        [&] (
            TCGOperatorContext& builder,
            Value* buffer,
            Value* rows,
            Value* size) {
            TCGContext innerBuilder(builder, buffer);
            Value* more = CodegenForEachRow(
                innerBuilder,
                rows,
                size,
                builder[consumerSlot]);

            Value* casted = innerBuilder->CreateIntCast(
                more,
                innerBuilder->getInt8Ty(),
                false);

            innerBuilder->CreateRet(casted);
        });
}

TLlvmClosure MakeConsumerWithPIConversion(
    TCGOperatorContext& builder,
    llvm::Twine name,
    size_t consumerSlot,
    const std::vector<int>& stringLikeColumnIndices)
{
    return MakeClosure<bool(TExpressionContext*, TValue**, i64)>(builder, name, [
            consumerSlot,
            stringLikeColumnIndices = std::move(stringLikeColumnIndices)
        ] (
            TCGOperatorContext& builder,
            Value* buffer,
            Value* rows,
            Value* size) {
            TCGContext innerBuilder(builder, buffer);
            Value* more = CodegenForEachRow(
                innerBuilder,
                rows,
                size,
                builder[consumerSlot],
                stringLikeColumnIndices);

            Value* casted = innerBuilder->CreateIntCast(
                more,
                innerBuilder->getInt8Ty(),
                false);

            innerBuilder->CreateRet(casted);
        });
}

////////////////////////////////////////////////////////////////////////////////

size_t MakeCodegenSubqueryScanOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    int subqueryParametersIndex)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        consumerSlot,
        subqueryParametersIndex
    ] (TCGOperatorContext& builder) {
        auto consume = MakeConsumer(
            builder,
            "SubqueryOpInner",
            consumerSlot);

        builder->CreateCall(
            builder.Module->GetRoutine("SubqueryExprHelper"),
            {
                builder.GetExecutionContext(),
                builder.GetOpaqueValue(subqueryParametersIndex),
                consume.ClosurePtr,
                consume.Function,
            });
    };

    return consumerSlot;
}

size_t MakeCodegenNestedGroupOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    TCodegenFragmentInfosPtr fragmentInfos,
    std::vector<size_t> groupExprsIds,
    std::vector<std::vector<size_t>> aggregateExprIds,
    std::vector<TCodegenAggregate> codegenAggregates,
    std::vector<EValueType> keyTypes,
    std::vector<EValueType> stateTypes,
    TComparerManagerPtr comparerManager)
{
    size_t newSlot = (*slotCount)++;

    i64 groupKeySize = std::ssize(keyTypes);
    i64 groupStateSize = std::ssize(stateTypes);
    i64 rowSize = groupKeySize + groupStateSize;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos),
        groupExprsIds = std::move(groupExprsIds),
        aggregateExprIds = std::move(aggregateExprIds),
        codegenAggregates = std::move(codegenAggregates),
        keyTypes = std::move(keyTypes),
        stateTypes = std::move(stateTypes),
        comparerManager = std::move(comparerManager)
    ] (TCGOperatorContext& builder) {
        auto collect = MakeClosure<void(TGroupByClosure*, TExpressionContext*)>(builder, "NestedGroupCollect", [&] (
            TCGOperatorContext& builder,
            Value* groupByClosure,
            Value* buffer) {
            Value* newValuesPtr = builder->CreateAlloca(TTypeBuilder<TPIValue*>::Get(builder->getContext()));

            builder->CreateCall(
                builder.Module->GetRoutine("AllocatePermanentRow"),
                {
                    builder.GetExecutionContext(),
                    buffer,
                    builder->getInt32(rowSize),
                    newValuesPtr,
                });

            Type* closureType = TClosureTypeBuilder::Get(
                builder->getContext(),
                fragmentInfos->Functions.size());
            Value* groupExpressionClosurePtr = builder->CreateAlloca(
                closureType,
                nullptr,
                "expressionClosurePtr");

            builder[producerSlot] = [&] (TCGContext& builder, Value* values) -> Value* {
                Value* bufferRef = builder->ViaClosure(buffer);
                Value* newValuesPtrRef = builder->ViaClosure(newValuesPtr);
                Value* newValuesRef = builder->CreateLoad(
                    TTypeBuilder<TValue*>::Get(builder->getContext()),
                    newValuesPtrRef);

                auto innerBuilder = TCGExprContext::Make(
                    builder,
                    *fragmentInfos,
                    values,
                    builder.Buffer,
                    builder->ViaClosure(groupExpressionClosurePtr));

                Value* dstValues = newValuesRef;

                for (i64 index = 0; index < std::ssize(groupExprsIds); index++) {
                    CodegenFragment(innerBuilder, groupExprsIds[index])
                        .StoreToValues(builder, dstValues, index);
                }

                Value* groupByClosureRef = builder->ViaClosure(groupByClosure);

                Value* groupValues = builder->CreateCall(
                    builder.Module->GetRoutine("SubqueryInsertGroupRow"),
                    {
                        builder.GetExecutionContext(),
                        groupByClosureRef,
                        newValuesRef,
                    });

                Value* incomingRowIsNew = builder->CreateICmpEQ(groupValues, newValuesRef);

                CodegenIf<TCGContext>(builder, incomingRowIsNew, [&] (TCGContext& builder) {
                    for (i64 index = 0; index < std::ssize(codegenAggregates); index++) {
                        codegenAggregates[index].Initialize(builder, bufferRef)
                            .StoreToValues(builder, groupValues, groupKeySize + index);
                    }

                    builder->CreateCall(
                        builder.Module->GetRoutine("AllocatePermanentRow"),
                        {
                            builder.GetExecutionContext(),
                            bufferRef,
                            builder->getInt32(rowSize),
                            newValuesPtrRef,
                        });
                });

                for (i64 index = 0; index < std::ssize(codegenAggregates); index++) {
                    auto aggState = TCGValue::LoadFromRowValues(
                        builder,
                        groupValues,
                        groupKeySize + index,
                        stateTypes[index],
                        "nestedGroupAggregate");

                    std::vector<TCGValue> newValues;
                    for (size_t argId : aggregateExprIds[index]) {
                        newValues.emplace_back(CodegenFragment(innerBuilder, argId));
                    }
                    codegenAggregates[index].Update(builder, bufferRef, aggState, newValues)
                        .StoreToValues(builder, groupValues, groupKeySize + index);
                }

                return builder->getFalse();
            };

            codegenSource(builder);

            builder->CreateRetVoid();
        });

        auto consumeRows = MakeConsumer(builder, "SubqueryConsumeGroupedRows", newSlot);

        builder->CreateCall(
            builder.Module->GetRoutine("SubqueryGroupOpHelper"),
            {
                builder.GetExecutionContext(),
                comparerManager->GetHasher(keyTypes, builder.Module, 0, keyTypes.size()),
                comparerManager->GetEqComparer(keyTypes, builder.Module, 0, keyTypes.size()),
                collect.ClosurePtr,
                collect.Function,
                consumeRows.ClosurePtr,
                consumeRows.Function,
            });
    };

    return newSlot;
}

size_t MakeCodegenNestedOrderOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    TCodegenFragmentInfosPtr fragmentInfos,
    std::vector<size_t> exprIds,
    std::vector<EValueType> orderColumnTypes,
    std::vector<EValueType> sourceSchema,
    std::vector<bool> isDesc,
    TComparerManagerPtr comparerManager,
    int offsetId,
    int limitId)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos),
        exprIds = std::move(exprIds),
        orderColumnTypes = std::move(orderColumnTypes),
        sourceSchema = std::move(sourceSchema),
        isDesc = std::move(isDesc),
        comparerManager = std::move(comparerManager)
    ] (TCGOperatorContext& builder) {
        i64 schemaSize = std::ssize(sourceSchema);
        i64 rowSize = schemaSize + std::ssize(exprIds);

        auto collect = MakeClosure<void(TNestedOrderByClosure*)>(builder, "NestedOrderCollect", [&] (
            TCGOperatorContext& builder,
            Value* orderByClosure) {
            Value* newValues = CodegenAllocateValues(builder, rowSize);

            Type* closureType = TClosureTypeBuilder::Get(
                builder->getContext(),
                fragmentInfos->Functions.size());
            Value* expressionClosurePtr = builder->CreateAlloca(
                closureType,
                nullptr,
                "expressionClosurePtr");

            builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
                Value* newValuesRef = builder->ViaClosure(newValues);
                for (i64 index = 0; index < std::ssize(sourceSchema); ++index) {
                    TCGValue::LoadFromRowValues(builder, values, index, sourceSchema[index], "orderedRow")
                        .StoreToValues(builder, newValuesRef, index);
                }

                auto innerBuilder = TCGExprContext::Make(
                    builder,
                    *fragmentInfos,
                    values,
                    builder.Buffer,
                    builder->ViaClosure(expressionClosurePtr));

                for (i64 index = 0; index < std::ssize(exprIds); ++index) {
                    CodegenFragment(innerBuilder, exprIds[index])
                        .StoreToValues(builder, newValuesRef, schemaSize + index);
                }

                builder->CreateCall(
                    builder.Module->GetRoutine("SubqueryAddOrderRow"),
                    {
                        builder->ViaClosure(orderByClosure),
                        newValuesRef,
                    });

                return builder->getFalse();
            };

            codegenSource(builder);

            builder->CreateRetVoid();
        });

        auto consumeRows = MakeConsumer(builder, "SubqueryConsumeOrderedRows", consumerSlot);

        builder->CreateCall(
            builder.Module->GetRoutine("SubqueryOrderOpHelper"),
            {
                builder.GetExecutionContext(),
                comparerManager->GetOrderByComparerFunction(orderColumnTypes, builder.Module, schemaSize, isDesc),
                collect.ClosurePtr,
                collect.Function,
                consumeRows.ClosurePtr,
                consumeRows.Function,
                builder->getInt32(rowSize),
                builder->CreateLoad(builder->getInt64Ty(), builder.GetOpaqueValue(offsetId)),
                builder->CreateLoad(builder->getInt64Ty(), builder.GetOpaqueValue(limitId)),
            });
    };

    return consumerSlot;
}

void MakeCodegenSubqueryWriteOp(
    TCodegenSource* codegenSource,
    size_t producerSlot,
    size_t rowSize)
{
    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource)
    ] (TCGOperatorContext& builder) {
        auto collect = MakeClosure<void(TSubqueryWriteOpClosure*)>(builder, "SubqueryWriteOpInner", [&] (
            TCGOperatorContext& builder,
            Value* writeRowClosure) {
            builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
                Value* writeRowClosureRef = builder->ViaClosure(writeRowClosure);

                Value* finished = builder->CreateCall(
                    builder.Module->GetRoutine("SubqueryWriteRow"),
                    {builder.GetExecutionContext(), writeRowClosureRef, values});

                return builder->CreateIsNotNull(finished);
            };

            codegenSource(builder);

            builder->CreateRetVoid();
        });

        builder->CreateCall(
            builder.Module->GetRoutine("SubqueryWriteHelper"),
            {
                builder.GetExecutionContext(),
                builder->getInt32(rowSize),
                collect.ClosurePtr,
                collect.Function,
            });
    };
}

TCodegenExpression MakeCodegenSubqueryExpr(
    TCodegenSource codegenSource,
    std::vector<size_t> fromExprIds,
    std::vector<size_t> boundExprIds,
    size_t slotCount,
    bool producesValue)
{
    return [
        fromExprIds = std::move(fromExprIds),
        boundExprIds = std::move(boundExprIds),
        slotCount,
        producesValue,
        codegenSource = std::move(codegenSource)
    ] (TCGExprContext& builder) -> TCGValue {
        Value* fromValues = CodegenAllocateValues(builder, std::ssize(fromExprIds));
        for (int index = 0; index < std::ssize(fromExprIds); ++index) {
            CodegenFragment(builder, fromExprIds[index])
                .StoreToValues(builder, fromValues, index);
        }

        Value* boundValues = CodegenAllocateValues(builder, std::ssize(boundExprIds));
        for (int index = 0; index < std::ssize(boundExprIds); ++index) {
            CodegenFragment(builder, boundExprIds[index])
                .StoreToValues(builder, boundValues, index);
        }

        Type* nestedContextType = TTypeBuilder<TNestedExecutionContext>::Get(builder->getContext());
        Value* nestedContext = builder->CreateAlignedAlloca(nestedContextType, 8);
        using TFields = TTypeBuilder<TNestedExecutionContext>::Fields;

        builder->CreateStore(
            builder.Buffer,
            builder->CreateConstGEP2_32(nestedContextType, nestedContext, 0, TFields::ExpressionContext));

        builder->CreateStore(
            fromValues,
            builder->CreateConstGEP2_32(nestedContextType, nestedContext, 0, TFields::FromValues));

        std::vector<std::shared_ptr<TCodegenConsumer>> consumers(slotCount);
        TCGOperatorContext operatorBuilder(
            TCGOpaqueValuesContext(
                builder,
                builder.GetLiterals(),
                builder.GetOpaqueValues(),
                boundValues),
            nestedContext,
            &consumers);

        codegenSource(operatorBuilder);

        if (producesValue) {
            return TCGValue::LoadFromRowValue(
                builder,
                builder->CreateConstGEP2_32(nestedContextType, nestedContext, 0, TFields::Result),
                EValueType::Any);
        }

        return TCGValue::Create(builder, builder->getTrue(), nullptr, builder->getFalse(), EValueType::Null);
    };
}

////////////////////////////////////////////////////////////////////////////////

namespace NHierarchicalJoin::NBuildDomainSubquery {

void MakeCodegenWriteOp(
    TCodegenSource* codegenSource,
    size_t producerSlot,
    int buildDomainClosurePtrOpaqueIndex)
{
    *codegenSource = [
        producerSlot,
        buildDomainClosurePtrOpaqueIndex,
        codegenSource = std::move(*codegenSource)
    ] (TCGOperatorContext& builder) {
        builder[producerSlot] = [buildDomainClosurePtrOpaqueIndex] (TCGContext& builder, Value* values) -> Value* {
            Value* closureRef = builder->CreateLoad(
                TTypeBuilder<THierarchicalJoinClosure*>::Get(builder->getContext()),
                builder.GetOpaqueValue(buildDomainClosurePtrOpaqueIndex));
            builder->CreateCall(
                builder.Module->GetRoutine("SubqueryHierarchicalJoinWriteDomainRow"),
                {closureRef, values});
            return builder->getFalse();
        };
        codegenSource(builder);
    };
}

} // namespace NHierarchicalJoin::NBuildDomainSubquery

namespace NHierarchicalJoin::NJoiningSubquery {

size_t MakeCodegenHashJoinOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    int closurePtrIndex,
    int parametersIndex,
    size_t primaryRowSize,
    std::vector<size_t> selfKeyExprIds,
    TCodegenFragmentInfosPtr selfKeyFragmentInfos)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        selfKeyExprIds = std::move(selfKeyExprIds),
        selfKeyFragmentInfos = std::move(selfKeyFragmentInfos)
    ] (TCGOperatorContext& builder) {
        auto lookupConsumer = MakeConsumer(builder, "HierarchicalJoinLookupConsumer", consumerSlot);

        Type* selfKeyClosureType = TClosureTypeBuilder::Get(
            builder->getContext(),
            selfKeyFragmentInfos->Functions.size());
        Value* selfKeyClosurePtr = builder->CreateAlloca(
            selfKeyClosureType, nullptr, "selfKeyClosurePtr");

        builder[producerSlot] = [&] (TCGContext& builder, Value* primaryRow) -> Value* {
            auto selfKeyExprBuilder = TCGExprContext::Make(
                builder,
                *selfKeyFragmentInfos,
                primaryRow,
                builder.Buffer,
                builder->ViaClosure(selfKeyClosurePtr));

            Value* keyRow = CodegenAllocateValues(builder, std::ssize(selfKeyExprIds));
            for (int index = 0; index < std::ssize(selfKeyExprIds); ++index) {
                CodegenFragment(selfKeyExprBuilder, selfKeyExprIds[index])
                    .StoreToValues(selfKeyExprBuilder, keyRow, index);
            }

            Value* closurePtr = builder->CreateLoad(
                TTypeBuilder<THierarchicalJoinClosure*>::Get(builder->getContext()),
                builder.GetOpaqueValue(closurePtrIndex));

            Value* finished = builder->CreateCall(
                builder.Module->GetRoutine("SubqueryHierarchicalJoinLookupRows"),
                {
                    builder.Buffer,
                    builder.GetOpaqueValue(parametersIndex),
                    closurePtr,
                    primaryRow,
                    builder->getInt64(primaryRowSize),
                    keyRow,
                    builder->ViaClosure(lookupConsumer.ClosurePtr),
                    lookupConsumer.Function,
                });

            return builder->CreateIsNotNull(finished);
        };

        codegenSource(builder);
    };

    return consumerSlot;
}

} // namespace NHierarchicalJoin::NJoiningSubquery

namespace NHierarchicalJoin {

namespace {

Value* InitSelfKeyComparers(
    TCGOperatorContext& builder,
    const TComparerManagerPtr& comparerManager,
    const std::vector<EValueType>& selfKeyTypes)
{
    using TFields = TTypeBuilder<TJoinComparers>::Fields;
    const auto& cgModule = builder.Module;

    auto* joinComparersType = TTypeBuilder<TJoinComparers>::Get(builder->getContext());
    auto* joinComparers = builder->CreateAlloca(joinComparersType);

    auto nullComparer = llvm::Constant::getNullValue(TTypeBuilder<TComparerFunction*>::Get(builder->getContext()));
    auto nullTernaryComparer = llvm::Constant::getNullValue(TTypeBuilder<TTernaryComparerFunction*>::Get(builder->getContext()));

    builder->CreateStore(
        nullComparer,
        builder->CreateConstGEP2_32(joinComparersType, joinComparers, 0, TFields::PrefixEqComparer));
    builder->CreateStore(
        comparerManager->GetHasher(selfKeyTypes, cgModule, 0, selfKeyTypes.size()),
        builder->CreateConstGEP2_32(joinComparersType, joinComparers, 0, TFields::SuffixHasher));
    builder->CreateStore(
        comparerManager->GetEqComparer(selfKeyTypes, cgModule, 0, selfKeyTypes.size()),
        builder->CreateConstGEP2_32(joinComparersType, joinComparers, 0, TFields::SuffixEqComparer));
    builder->CreateStore(
        comparerManager->GetLessComparer(selfKeyTypes, cgModule, 0, selfKeyTypes.size()),
        builder->CreateConstGEP2_32(joinComparersType, joinComparers, 0, TFields::SuffixLessComparer));
    builder->CreateStore(
        comparerManager->GetEqComparer(selfKeyTypes, cgModule, 0, selfKeyTypes.size()),
        builder->CreateConstGEP2_32(joinComparersType, joinComparers, 0, TFields::ForeignPrefixEqComparer));
    builder->CreateStore(
        nullComparer,
        builder->CreateConstGEP2_32(joinComparersType, joinComparers, 0, TFields::ForeignSuffixLessComparer));
    builder->CreateStore(
        nullTernaryComparer,
        builder->CreateConstGEP2_32(joinComparersType, joinComparers, 0, TFields::FullTernaryComparer));

    return joinComparers;
}

TLlvmClosure MakeCollectRows(
    TCGOperatorContext& builder,
    const TCodegenSource& codegenSource,
    size_t producerSlot,
    const TCodegenFragmentInfosPtr& buildDomainFragmentInfos,
    size_t buildDomainSubqueryExprId)
{
    return MakeClosure<void(THierarchicalJoinClosure*)>(builder, "HierarchicalCollectRows", [&] (
        TCGOperatorContext& builder,
        Value* joinClosure) {

        Type* domainClosureType = TClosureTypeBuilder::Get(
            builder->getContext(),
            buildDomainFragmentInfos->Functions.size());
        Value* domainExprClosurePtr = builder->CreateAlloca(
            domainClosureType, nullptr, "domainExprClosurePtr");

        builder[producerSlot] = [&] (TCGContext& builder, Value* outerValues) -> Value* {
            Value* joinClosureRef = builder->ViaClosure(joinClosure);

            builder->CreateCall(
                builder.Module->GetRoutine("StoreSelfRowIntoHierarchicalJoinBatch"),
                {
                    builder.GetExecutionContext(),
                    joinClosureRef,
                    outerValues,
                });

            auto domainExprBuilder = TCGExprContext::Make(
                builder,
                *buildDomainFragmentInfos,
                outerValues,
                builder.Buffer,
                builder->ViaClosure(domainExprClosurePtr));
            CodegenFragment(domainExprBuilder, buildDomainSubqueryExprId);

            Value* finished = builder->CreateCall(
                builder.Module->GetRoutine("FlushHierarchicalJoinBatchIfNeeded"),
                {
                    builder.GetExecutionContext(),
                    joinClosureRef,
                });

            return builder->CreateIsNotNull(finished);
        };

        codegenSource(builder);
        builder->CreateRetVoid();
    });
}

TLlvmClosure MakeEnrichAndConsume(
    TCGOperatorContext& builder,
    size_t consumerSlot,
    const TCodegenFragmentInfosPtr& joiningSubqueryFragmentInfos,
    size_t joiningSubqueryExprId,
    const std::vector<EValueType>& primaryRowTypes)
{
    return MakeClosure<bool(TExpressionContext*, const TPIValue**, i64)>(
        builder, "HierarchicalEnrichAndConsumeRows",
        [&] (
            TCGOperatorContext& builder,
            Value* buffer,
            Value* rows,
            Value* size) {

            // Allocate expression closure INSIDE this MakeClosure so it dominates all uses.
            Type* joinSubqueryClosureType = TClosureTypeBuilder::Get(
                builder->getContext(),
                joiningSubqueryFragmentInfos->Functions.size());
            Value* joinSubqueryExprClosurePtr = builder->CreateAlloca(
                joinSubqueryClosureType, nullptr, "joinSubqueryExprClosurePtr");

            TCGContext innerBuilder(builder, buffer);

            TCodegenConsumer enrichConsumer = [&] (TCGContext& rowBuilder, Value* rowToBeEnriched) -> Value* {
                auto joinExprBuilder = TCGExprContext::Make(
                    rowBuilder,
                    *joiningSubqueryFragmentInfos,
                    rowToBeEnriched,
                    rowBuilder.Buffer,
                    joinSubqueryExprClosurePtr);

                Value* enrichedRow = CodegenAllocateValues(rowBuilder, std::ssize(primaryRowTypes) + 1);

                for (i64 index = 0; index < std::ssize(primaryRowTypes); ++index) {
                    auto value = TCGValue::LoadFromRowValues(
                        rowBuilder,
                        rowToBeEnriched,
                        index,
                        primaryRowTypes[index]);
                    value.StoreToValues(rowBuilder, enrichedRow, index);
                }

                auto listValue = CodegenFragment(joinExprBuilder, joiningSubqueryExprId);
                listValue.StoreToValues(rowBuilder, enrichedRow, std::ssize(primaryRowTypes));

                return builder[consumerSlot](rowBuilder, enrichedRow);
            };

            Value* more = CodegenForEachRow(innerBuilder, rows, size, enrichConsumer);
            Value* casted = innerBuilder->CreateIntCast(more, innerBuilder->getInt8Ty(), false);
            innerBuilder->CreateRet(casted);
        });
}

} // namespace

size_t MakeCodegenJoinOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    int parametersIndex,
    TCodegenFragmentInfosPtr buildDomainFragmentInfos,
    size_t buildDomainSubqueryExprId,
    std::vector<EValueType> selfKeyTypes,
    TComparerManagerPtr comparerManager,
    std::vector<EValueType> primaryRowTypes,
    int closurePtrIndex,
    size_t joiningSubqueryExprId,
    TCodegenFragmentInfosPtr joiningSubqueryFragmentInfos)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        buildDomainFragmentInfos = std::move(buildDomainFragmentInfos),
        selfKeyTypes = std::move(selfKeyTypes),
        comparerManager = std::move(comparerManager),
        primaryRowTypes = std::move(primaryRowTypes)
    ] (TCGOperatorContext& builder) {
        auto collectRows = MakeCollectRows(
            builder,
            codegenSource,
            producerSlot,
            buildDomainFragmentInfos,
            buildDomainSubqueryExprId);

        auto consumeJoinedRows = MakeEnrichAndConsume(
            builder,
            consumerSlot,
            joiningSubqueryFragmentInfos,
            joiningSubqueryExprId,
            primaryRowTypes);

        const auto& cgModule = builder.Module;
        auto* joinComparers = InitSelfKeyComparers(builder, comparerManager, selfKeyTypes);

        builder->CreateCall(
            cgModule->GetRoutine("HierarchicalJoinOpHelper"),
            {
                builder.GetExecutionContext(),
                builder.GetOpaqueValue(parametersIndex),
                joinComparers,
                collectRows.ClosurePtr,
                collectRows.Function,
                consumeJoinedRows.ClosurePtr,
                consumeJoinedRows.Function,
                builder->getInt64(std::ssize(primaryRowTypes)),
                builder.GetOpaqueValue(closurePtrIndex),
            });
    };

    return consumerSlot;
}

} // namespace NHierarchicalJoin

////////////////////////////////////////////////////////////////////////////////

size_t MakeCodegenScanOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    const std::vector<int>& stringLikeColumnIndices,
    int rowSchemaInformationIndex,
    EExecutionBackend executionBackend)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        consumerSlot,
        codegenSource = std::move(*codegenSource),
        stringLikeColumnIndices,
        rowSchemaInformationIndex,
        executionBackend
    ] (TCGOperatorContext& builder) {
        codegenSource(builder);

        auto consume = TLlvmClosure();

        // TODO(dtorilov): This is a fix of YT-21907. Should use consumer with PI conversion here.
        Y_UNUSED(stringLikeColumnIndices);
        Y_UNUSED(executionBackend);
        consume = MakeConsumer(
            builder,
            "ScanOpInner",
            consumerSlot);

        builder->CreateCall(
            builder.Module->GetRoutine("ScanOpHelper"),
            {
                builder.GetExecutionContext(),
                consume.ClosurePtr,
                consume.Function,
                builder.GetOpaqueValue(rowSchemaInformationIndex),
            });
    };

    return consumerSlot;
}

size_t MakeCodegenMultiJoinOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    int index,
    TCodegenFragmentInfosPtr fragmentInfos,
    std::vector<TSingleJoinCGParameters> parameters,
    std::vector<std::pair<size_t, EValueType>> primaryColumns,
    TComparerManagerPtr comparerManager)
{
    size_t consumerSlot = (*slotCount)++;
    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos),
        parameters = std::move(parameters),
        primaryColumns = std::move(primaryColumns),
        comparerManager = std::move(comparerManager)
    ] (TCGOperatorContext& builder) {
        auto collectRows = MakeClosure<void(TMultiJoinClosure*, TExpressionContext*)>(builder, "CollectRows", [&] (
            TCGOperatorContext& builder,
            Value* joinClosure,
            Value* /*buffer*/) {
            Value* keyPtrs = builder->CreateAlloca(
                TTypeBuilder<TPIValue*>::Get(builder->getContext()),
                builder->getInt64(parameters.size()));

            Value* primaryValuesPtr = builder->CreateAlloca(TTypeBuilder<TPIValue*>::Get(builder->getContext()));

            builder->CreateStore(
                builder->CreateCall(
                    builder.Module->GetRoutine("AllocateJoinKeys"),
                    {
                        builder.GetExecutionContext(),
                        joinClosure,
                        keyPtrs
                    }),
                primaryValuesPtr);

            Type* closureType = TClosureTypeBuilder::Get(
                builder->getContext(),
                fragmentInfos->Functions.size());
            Value* expressionClosurePtr = builder->CreateAlloca(
                closureType,
                nullptr,
                "expressionClosurePtr");

            builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
                Value* joinClosureRef = builder->ViaClosure(joinClosure);
                Value* keyPtrsRef = builder->ViaClosure(keyPtrs);

                auto rowBuilder = TCGExprContext::Make(
                    builder,
                    *fragmentInfos,
                    values,
                    builder.Buffer,
                    builder->ViaClosure(expressionClosurePtr));

                for (size_t index = 0; index < parameters.size(); ++index) {
                    Type* type = TTypeBuilder<TValue*>::Get(builder->getContext());
                    Value* keyValuesPtr = builder->CreateConstGEP1_32(type, keyPtrsRef, index);
                    Value* keyValues = builder->CreateLoad(type, keyValuesPtr);

                    const auto& equations = parameters[index].Equations;
                    for (size_t column = 0; column < equations.size(); ++column) {
                        auto joinKeyValue = CodegenFragment(rowBuilder, equations[column]);
                        joinKeyValue.StoreToValues(rowBuilder, keyValues, column);
                    }
                }

                Value* primaryValuesPtrRef = builder->ViaClosure(primaryValuesPtr);
                Value* primaryValues = builder->CreateLoad(
                    TTypeBuilder<TValue*>::Get(builder->getContext()),
                    primaryValuesPtrRef);
                for (size_t column = 0; column < primaryColumns.size(); ++column) {
                    TCGValue::LoadFromRowValues(
                        builder,
                        values,
                        primaryColumns[column].first,
                        primaryColumns[column].second,
                        "multijoinPrimaryRow")
                        .StoreToValues(builder, primaryValues, column);
                }

                Value* finished = builder->CreateCall(
                    builder.Module->GetRoutine("StorePrimaryRow"),
                    {
                        builder.GetExecutionContext(),
                        joinClosureRef,
                        primaryValuesPtrRef,
                        keyPtrsRef,
                    });

                return builder->CreateIsNotNull(finished);
            };

            codegenSource(builder);

            builder->CreateRetVoid();
        });

        auto consumeJoinedRows = MakeConsumer(builder, "ConsumeJoinedRows", consumerSlot);

        const auto& cgModule = builder.Module;

        Type* joinComparersType = TTypeBuilder<TJoinComparers>::Get(builder->getContext());

        Value* joinComparers = builder->CreateAlloca(
            joinComparersType,
            builder->getInt64(parameters.size()));

        using TFields = TTypeBuilder<TJoinComparers>::Fields;

        for (size_t index = 0; index < parameters.size(); ++index) {
            const auto& lookupKeyTypes = parameters[index].LookupKeyTypes;
            const auto& commonKeyPrefix = parameters[index].CommonKeyPrefix;
            const auto& foreignKeyPrefix = parameters[index].ForeignKeyPrefix;

            builder->CreateStore(
                comparerManager->GetEqComparer(lookupKeyTypes, cgModule, 0, commonKeyPrefix),
                builder->CreateConstGEP2_32(joinComparersType, joinComparers, index, TFields::PrefixEqComparer));

            builder->CreateStore(
                comparerManager->GetHasher(lookupKeyTypes, cgModule, commonKeyPrefix, lookupKeyTypes.size()),
                builder->CreateConstGEP2_32(joinComparersType, joinComparers, index, TFields::SuffixHasher));

            builder->CreateStore(
                comparerManager->GetEqComparer(lookupKeyTypes, cgModule, commonKeyPrefix, lookupKeyTypes.size()),
                builder->CreateConstGEP2_32(joinComparersType, joinComparers, index, TFields::SuffixEqComparer));

            builder->CreateStore(
                comparerManager->GetLessComparer(lookupKeyTypes, cgModule, commonKeyPrefix, lookupKeyTypes.size()),
                builder->CreateConstGEP2_32(joinComparersType, joinComparers, index, TFields::SuffixLessComparer));

            builder->CreateStore(
                comparerManager->GetEqComparer(lookupKeyTypes, cgModule, 0, foreignKeyPrefix),
                builder->CreateConstGEP2_32(joinComparersType, joinComparers, index, TFields::ForeignPrefixEqComparer));

            builder->CreateStore(
                comparerManager->GetLessComparer(lookupKeyTypes, cgModule, foreignKeyPrefix, lookupKeyTypes.size()),
                builder->CreateConstGEP2_32(joinComparersType, joinComparers, index, TFields::ForeignSuffixLessComparer));

            builder->CreateStore(
                comparerManager->GetTernaryComparer(lookupKeyTypes, cgModule),
                builder->CreateConstGEP2_32(joinComparersType, joinComparers, index, TFields::FullTernaryComparer));
        }

        builder->CreateCall(
            cgModule->GetRoutine("MultiJoinOpHelper"),
            {
                builder.GetExecutionContext(),
                builder.GetOpaqueValue(index),
                joinComparers,

                collectRows.ClosurePtr,
                collectRows.Function,

                consumeJoinedRows.ClosurePtr,
                consumeJoinedRows.Function,
            });
    };

    return consumerSlot;
}

size_t MakeCodegenFilterOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    TCodegenFragmentInfosPtr fragmentInfos,
    size_t predicateId)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos)
    ] (TCGOperatorContext& builder) {
        Type* closureType = TClosureTypeBuilder::Get(
            builder->getContext(),
            fragmentInfos->Functions.size());
        Value* expressionClosurePtr = builder->CreateAlloca(
            closureType,
            nullptr,
            "expressionClosurePtr");

        builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
            auto rowBuilder = TCGExprContext::Make(
                builder,
                *fragmentInfos,
                values,
                builder.Buffer,
                builder->ViaClosure(expressionClosurePtr));

            auto predicateResult = CodegenFragment(rowBuilder, predicateId);

            auto* ifBB = builder->CreateBBHere("if");
            auto* endIfBB = builder->CreateBBHere("endIf");

            auto* notIsNull = builder->CreateNot(predicateResult.GetIsNull(builder));
            auto* isTrue = predicateResult.GetTypedData(builder);

            builder->CreateCondBr(
                builder->CreateAnd(notIsNull, isTrue),
                ifBB,
                endIfBB);

            auto* condBB = builder->GetInsertBlock();

            builder->SetInsertPoint(ifBB);
            Value* result = builder[consumerSlot](builder, values);
            ifBB = builder->GetInsertBlock();
            builder->CreateBr(endIfBB);

            builder->SetInsertPoint(endIfBB);

            return MakePhi(builder, ifBB, condBB, result, builder->getFalse(), "finishedPhi");
        };

        codegenSource(builder);
    };

    return consumerSlot;
}

// Evaluate predicate over finalized row and call consumer over initial row.
size_t MakeCodegenFilterFinalizedOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    TCodegenFragmentInfosPtr fragmentInfos,
    size_t predicateId,
    std::vector<EValueType> keyTypes,
    std::vector<TCodegenAggregate> codegenAggregates,
    std::vector<EValueType> stateTypes)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos),
        codegenAggregates = std::move(codegenAggregates),
        stateTypes = std::move(stateTypes)
    ] (TCGOperatorContext& builder) {
        Type* closureType = TClosureTypeBuilder::Get(
            builder->getContext(),
            fragmentInfos->Functions.size());
        Value* expressionClosurePtr = builder->CreateAlloca(
            closureType,
            nullptr,
            "expressionClosurePtr");

        Value* finalizedValues = CodegenAllocateValues(builder, keyTypes.size() + codegenAggregates.size());

        builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
            Value* finalizedValuesRef = builder->ViaClosure(finalizedValues);

            for (int index = 0; index < std::ssize(keyTypes); index++) {
                auto value = TCGValue::LoadFromRowValues(
                    builder,
                    values,
                    index,
                    keyTypes[index],
                    "finalizedFilterKey");

                value.StoreToValues(builder, finalizedValuesRef, index);
            }

            for (int index = 0; index < std::ssize(codegenAggregates); index++) {
                auto value = TCGValue::LoadFromRowValues(
                    builder,
                    values,
                    std::ssize(keyTypes) + index,
                    stateTypes[index],
                    "finalizedFilterValues");

                codegenAggregates[index].Finalize(builder, builder.Buffer, value)
                    .StoreToValues(builder, finalizedValuesRef, std::ssize(keyTypes) + index);
            }

            auto rowBuilder = TCGExprContext::Make(
                builder,
                *fragmentInfos,
                finalizedValuesRef,
                builder.Buffer,
                builder->ViaClosure(expressionClosurePtr));

            auto predicateResult = CodegenFragment(rowBuilder, predicateId);

            auto* ifBB = builder->CreateBBHere("if");
            auto* endIfBB = builder->CreateBBHere("endIf");

            auto* notIsNull = builder->CreateNot(predicateResult.GetIsNull(builder));
            auto* isTrue = predicateResult.GetTypedData(builder);

            builder->CreateCondBr(
                builder->CreateAnd(notIsNull, isTrue),
                ifBB,
                endIfBB);

            auto* condBB = builder->GetInsertBlock();

            builder->SetInsertPoint(ifBB);
            Value* result = builder[consumerSlot](builder, values);
            ifBB = builder->GetInsertBlock();
            builder->CreateBr(endIfBB);

            builder->SetInsertPoint(endIfBB);

            return MakePhi(builder, ifBB, condBB, result, builder->getFalse(), "finishedPhi");
        };

        codegenSource(builder);
    };

    return consumerSlot;
}

size_t MakeCodegenAddStreamOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    size_t rowSize,
    EStreamTag value,
    const std::vector<EValueType>& stateTypes)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource)
    ] (TCGOperatorContext& builder) {
        Value* newValues = CodegenAllocateValues(builder, rowSize + 1);

        builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
            Value* newValuesRef = builder->ViaClosure(newValues);

            for (size_t index = 0; index < rowSize; index++) {
                auto value = TCGValue::LoadFromRowValues(
                    builder,
                    values,
                    index,
                    stateTypes[index],
                    "addStream");

                value.StoreToValues(builder, newValuesRef, index);
            }

            TCGValue::Create(
                builder,
                builder->getFalse(),
                nullptr,
                builder->getInt64(static_cast<ui64>(value)),
                EValueType::Uint64,
                "streamIndex")
                .StoreToValues(builder, newValuesRef, rowSize);

            return builder[consumerSlot](builder, newValuesRef);
        };

        codegenSource(builder);
    };

    return consumerSlot;
}

size_t MakeCodegenArrayJoinOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    TCodegenFragmentInfosPtr fragmentInfos,
    std::vector<size_t> arrayIds,
    int parametersIndex,
    size_t predicateId)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos),
        arrayIds = std::move(arrayIds)
    ] (TCGOperatorContext& builder) {
        Type* closureType = TClosureTypeBuilder::Get(
            builder->getContext(),
            fragmentInfos->Functions.size());
        Value* expressionClosurePtr = builder->CreateAlloca(
            closureType,
            nullptr,
            "expressionClosurePtr");

        builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
            auto predicate = MakeClosure<bool(TExpressionContext*, TPIValue*)>(builder, "arrayJoinPredicate", [&] (
                TCGOperatorContext& builder,
                Value* buffer,
                Value* unfoldedValues) {
                TCGContext innerBuilder(builder, buffer);

                auto rowBuilder = TCGExprContext::Make(
                    innerBuilder,
                    *fragmentInfos,
                    unfoldedValues,
                    innerBuilder.Buffer,
                    innerBuilder->ViaClosure(expressionClosurePtr));

                auto predicateResult = CodegenFragment(rowBuilder, predicateId);

                auto* notIsNull = builder->CreateNot(predicateResult.GetIsNull(builder));
                auto* isTrue = predicateResult.GetTypedData(builder);

                Value* result = builder->CreateAnd(notIsNull, isTrue);
                Value* casted = innerBuilder->CreateIntCast(result, innerBuilder->getInt8Ty(), /*isSigned*/ false);
                innerBuilder->CreateRet(casted);
            });

            int arrayCount = arrayIds.size();

            auto consumeArrayJoinedRows = MakeConsumer(builder, "ConsumeArrayJoinedRows", consumerSlot);

            Value* arrayValues = CodegenAllocateValues(builder, arrayCount);
            auto innerBuilder = TCGExprContext::Make(
                builder,
                *fragmentInfos,
                values,
                builder.Buffer,
                builder->ViaClosure(expressionClosurePtr));

            for (int index = 0; index < arrayCount; ++index) {
                CodegenFragment(innerBuilder, arrayIds[index])
                    .StoreToValues(innerBuilder, arrayValues, index);
            }

            return builder->CreateIsNotNull(
                builder->CreateCall(
                    builder.Module->GetRoutine("ArrayJoinOpHelper"),
                    {
                        builder.Buffer,
                        builder.GetOpaqueValue(parametersIndex),
                        values,
                        arrayValues,
                        consumeArrayJoinedRows.ClosurePtr,
                        consumeArrayJoinedRows.Function,
                        predicate.ClosurePtr,
                        predicate.Function,
                    }));
        };

        return codegenSource(builder);
    };

    return consumerSlot;
}

size_t MakeCodegenProjectOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    TCodegenFragmentInfosPtr fragmentInfos,
    std::vector<size_t> argIds)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos),
        argIds = std::move(argIds)
    ] (TCGOperatorContext& builder) {
        int projectionCount = argIds.size();

        Value* newValues = CodegenAllocateValues(builder, projectionCount);

        Type* closureType = TClosureTypeBuilder::Get(
            builder->getContext(),
            fragmentInfos->Functions.size());
        Value* expressionClosurePtr = builder->CreateAlloca(
            closureType,
            nullptr,
            "expressionClosurePtr");

        builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
            Value* newValuesRef = builder->ViaClosure(newValues);

            auto innerBuilder = TCGExprContext::Make(
                builder,
                *fragmentInfos,
                values,
                builder.Buffer,
                builder->ViaClosure(expressionClosurePtr));

            for (int index = 0; index < projectionCount; ++index) {
                CodegenFragment(innerBuilder, argIds[index])
                    .StoreToValues(innerBuilder, newValuesRef, index);
            }

            return builder[consumerSlot](builder, newValuesRef);
        };

        codegenSource(builder);
    };

    return consumerSlot;
}

std::tuple<size_t, size_t> MakeCodegenDuplicateOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot)
{
    size_t firstSlot = (*slotCount)++;
    size_t secondSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource)
    ] (TCGOperatorContext& builder) {
        builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
            Value* finish1 = builder[firstSlot](builder, values);
            Value* finish2 = builder[secondSlot](builder, values);
            return builder->CreateAnd(finish1, finish2);
        };

        codegenSource(builder);
    };

    return std::tuple(firstSlot, secondSlot);
}

size_t MakeCodegenMergeOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t firstSlot,
    size_t secondSlot)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource)
    ] (TCGOperatorContext& builder) {
        builder[firstSlot] = builder[consumerSlot];
        builder[secondSlot] = builder[consumerSlot];

        codegenSource(builder);
    };

    return consumerSlot;
}

size_t MakeCodegenOnceOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource)
    ] (TCGOperatorContext& builder) {
        using TBool = NCodegen::TTypes::i<1>;
        auto onceWrapper = MakeClosure<TBool(TExpressionContext*, TPIValue*)>(builder, "OnceWrapper", [&] (
            TCGOperatorContext& builder,
            Value* buffer,
            Value* values) {
            TCGContext innerBuilder(builder, buffer);
            innerBuilder->CreateRet(builder[consumerSlot](innerBuilder, values));
        });

        builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
            return builder->CreateCall(
                onceWrapper.Function,
                {
                    builder->ViaClosure(onceWrapper.ClosurePtr),
                    builder.Buffer,
                    values,
                });
        };

        codegenSource(builder);
    };

    return consumerSlot;
}

TGroupOpSlots MakeCodegenGroupOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    TCodegenFragmentInfosPtr fragmentInfos,
    std::vector<size_t> groupExprsIds,
    std::vector<std::vector<size_t>> aggregateExprIds,
    std::vector<TCodegenAggregate> codegenAggregates,
    std::vector<EValueType> keyTypes,
    std::vector<EValueType> stateTypes,
    std::vector<EValueType> aggregatedTypes,
    bool allAggregatesFirst,
    bool isMerge,
    bool checkForNullGroupKey,
    i64 commonPrefixWithPrimaryKey,
    const TCodegenOrderOpInfosPtr& combineGroupOpWithOrderOp,
    TComparerManagerPtr comparerManager)
{
    size_t intermediateSlot = (*slotCount)++;
    size_t aggregatedSlot = (*slotCount)++;
    size_t deltaSlot = (*slotCount)++;
    size_t totalsSlot = (*slotCount)++;

    i64 groupKeySize = std::ssize(keyTypes);
    i64 groupStateSize = std::ssize(stateTypes);
    i64 groupKeyWithStateSize = groupKeySize + groupStateSize;
    i64 orderKeySize = combineGroupOpWithOrderOp ? std::ssize(combineGroupOpWithOrderOp->ExprIds) : 0;
    i64 rowSize = groupKeyWithStateSize + orderKeySize;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos),
        groupExprsIds = std::move(groupExprsIds),
        aggregateExprIds = std::move(aggregateExprIds),
        codegenAggregates = std::move(codegenAggregates),
        keyTypes = std::move(keyTypes),
        stateTypes = std::move(stateTypes),
        aggregatedTypes = std::move(aggregatedTypes),
        comparerManager = std::move(comparerManager)
    ] (TCGOperatorContext& builder) {
        auto collect = MakeClosure<void(TGroupByClosure*, TExpressionContext*)>(builder, "GroupCollect", [&] (
            TCGOperatorContext& builder,
            Value* groupByClosure,
            Value* buffer) {
            Value* newValuesPtr = builder->CreateAlloca(TTypeBuilder<TPIValue*>::Get(builder->getContext()));

            builder->CreateCall(
                builder.Module->GetRoutine("AllocatePermanentRow"),
                {
                    builder.GetExecutionContext(),
                    buffer,
                    builder->getInt32(rowSize),
                    newValuesPtr,
                });

            if (combineGroupOpWithOrderOp) {
                // Group state variables should be initialized before top collector captures them.
                Value* newValues = builder->CreateLoad(TTypeBuilder<TValue*>::Get(builder->getContext()), newValuesPtr);

                for (i64 index = 0; index < std::ssize(codegenAggregates); index++) {
                    TCGValue::CreateNull(builder, stateTypes[index])
                        .StoreToValues(builder, newValues, groupKeySize + index);
                }
            }

            Type* groupClosureType = TClosureTypeBuilder::Get(
                builder->getContext(),
                fragmentInfos->Functions.size());
            Value* groupExpressionClosurePtr = builder->CreateAlloca(
                groupClosureType,
                nullptr,
                "expressionClosurePtr");

            Value* orderExpressionClosurePtr = nullptr;
            if (combineGroupOpWithOrderOp) {
                auto& orderFragmentInfos = combineGroupOpWithOrderOp->FragmentInfos;

                Type* orderClosureType = TClosureTypeBuilder::Get(
                    builder->getContext(),
                    orderFragmentInfos->Functions.size());
                orderExpressionClosurePtr = builder->CreateAlloca(
                    orderClosureType,
                    nullptr,
                    "expressionClosurePtr");
            }

            builder[producerSlot] = [&] (TCGContext& builder, Value* values) -> Value* {
                Value* bufferRef = builder->ViaClosure(buffer);
                Value* newValuesPtrRef = builder->ViaClosure(newValuesPtr);
                Value* newValuesRef = builder->CreateLoad(
                    TTypeBuilder<TValue*>::Get(builder->getContext()),
                    newValuesPtrRef);

                auto innerBuilder = TCGExprContext::Make(
                    builder,
                    *fragmentInfos,
                    values,
                    builder.Buffer,
                    builder->ViaClosure(groupExpressionClosurePtr));

                Value* dstValues = newValuesRef;

                for (i64 index = 0; index < std::ssize(groupExprsIds); index++) {
                    CodegenFragment(innerBuilder, groupExprsIds[index])
                        .StoreToValues(builder, dstValues, index);
                }

                YT_VERIFY(commonPrefixWithPrimaryKey <= groupKeySize);

                for (i64 index = std::ssize(groupExprsIds); index < groupKeySize; ++index) {
                    TCGValue::CreateNull(builder, keyTypes[index])
                        .StoreToValues(builder, dstValues, index);
                }

                if (combineGroupOpWithOrderOp) {
                    auto& orderExprIds = combineGroupOpWithOrderOp->ExprIds;
                    auto& orderFragmentInfos = combineGroupOpWithOrderOp->FragmentInfos;

                    auto orderExpressionInnerBuilder = TCGExprContext::Make(
                        builder,
                        *orderFragmentInfos,
                        dstValues,
                        builder.Buffer,
                        builder->ViaClosure(orderExpressionClosurePtr));

                    for (i64 index = 0; index < orderKeySize; ++index) {
                        CodegenFragment(orderExpressionInnerBuilder, orderExprIds[index])
                            .StoreToValues(builder, dstValues, groupKeyWithStateSize + index);
                    }
                }

                Value* groupByClosureRef = builder->ViaClosure(groupByClosure);

                bool shouldReadStreamTagFromRow = isMerge;
                Value* streamTag = nullptr;
                Value* streamTagIsAggregated = nullptr;
                Value* streamTagIsTotals = nullptr;
                Value* streamTagIsIntermediate = nullptr;

                if (shouldReadStreamTagFromRow) {
                    // NB: This streamIndex is an index inside of the incoming row. It is equal to group key length + group state length.
                    i64 streamIndex = groupKeyWithStateSize;
                    auto streamIndexValue = TCGValue::LoadFromRowValues(
                        builder,
                        values,
                        streamIndex,
                        EValueType::Uint64,
                        "reference.streamIndex");
                    streamTag = streamIndexValue.GetTypedData(builder);

                    streamTagIsAggregated = builder->CreateICmpEQ(streamTag, builder->getInt64(static_cast<ui64>(EStreamTag::Aggregated)));
                    streamTagIsIntermediate = builder->CreateICmpEQ(streamTag, builder->getInt64(static_cast<ui64>(EStreamTag::Intermediate)));
                    streamTagIsTotals = builder->CreateICmpEQ(streamTag, builder->getInt64(static_cast<ui64>(EStreamTag::Totals)));

                    CodegenIf<TCGContext>(builder, streamTagIsAggregated, [&] (TCGContext& builder) {
                        for (i64 index = 0; index < std::ssize(codegenAggregates); index++) {
                            TCGValue::LoadFromRowValues(builder, values, groupKeySize + index, aggregatedTypes[index], "groupOp.finalizedInput")
                                .StoreToValues(builder, dstValues, groupKeySize + index);
                        }
                    });
                    CodegenIf<TCGContext>(builder, streamTagIsTotals, [&] (TCGContext& builder) {
                        for (i64 index = 0; index < std::ssize(codegenAggregates); index++) {
                            TCGValue::LoadFromRowValues(builder, values, groupKeySize + index, stateTypes[index], "groupOp.totalsStates")
                                .StoreToValues(builder, dstValues, groupKeySize + index);
                        }
                    });
                } else {
                    // We consider all incoming rows as intermediate for NodeThread and Non-Coordinated queries.
                    streamTag = builder->getInt64(static_cast<ui64>(EStreamTag::Intermediate));

                    streamTagIsAggregated = builder->getFalse();
                    streamTagIsTotals = builder->getFalse();
                    streamTagIsIntermediate = builder->getTrue();
                    // TODO(dtorilov): If query is disjoint, we can set Aggregated tag here.
                }

                Value* groupValues = builder->CreateCall(
                    builder.Module->GetRoutine("InsertGroupRow"),
                    {
                        builder.GetExecutionContext(),
                        groupByClosureRef,
                        newValuesRef,
                        streamTag,
                    });

                if (combineGroupOpWithOrderOp) {
                    Value* flag = builder->getInt64(1ULL << 48);
                    Value* mask = builder->getInt64((1ULL << 48) - 1);
                    Value* rowPtrAsUint = builder->CreatePtrToInt(groupValues, TTypeBuilder<ui64>::Get(builder->getContext()));
                    groupValues = builder->CreateIntToPtr(builder->CreateAnd(rowPtrAsUint, mask), TTypeBuilder<TPIValue*>::Get(builder->getContext()));
                    Value* incomingRowIsNew = builder->CreateIsNotNull(builder->CreateAnd(rowPtrAsUint, flag));

                    CodegenIf<TCGContext>(builder, incomingRowIsNew, [&] (TCGContext& builder) {
                        for (i64 index = 0; index < std::ssize(codegenAggregates); index++) {
                            codegenAggregates[index].Initialize(builder, bufferRef)
                                .StoreToValues(builder, groupValues, groupKeySize + index);
                        }
                    });
                } else {
                    Value* incomingRowIsNew = builder->CreateICmpEQ(groupValues, newValuesRef);

                    CodegenIf<TCGContext>(builder, incomingRowIsNew, [&] (TCGContext& builder) {
                        CodegenIf<TCGContext>(builder, streamTagIsIntermediate, [&] (TCGContext& builder) {
                            for (i64 index = 0; index < std::ssize(codegenAggregates); index++) {
                                codegenAggregates[index].Initialize(builder, bufferRef)
                                    .StoreToValues(builder, groupValues, groupKeySize + index);
                            }
                        });

                        builder->CreateCall(
                            builder.Module->GetRoutine("AllocatePermanentRow"),
                            {
                                builder.GetExecutionContext(),
                                bufferRef,
                                builder->getInt32(rowSize),
                                newValuesPtrRef,
                            });
                    });
                }

                // Rows over limit are skipped
                Value* shouldSkip = builder->CreateIsNull(groupValues);

                auto codegenMergeOrUpdate = [&] (TCGContext& builder) {
                    CodegenIf<TCGContext>(builder, builder->CreateNot(shouldSkip), [&] (TCGContext& builder) {
                        for (i64 index = 0; index < std::ssize(codegenAggregates); index++) {
                            auto aggState = TCGValue::LoadFromRowValues(
                                builder,
                                groupValues,
                                groupKeySize + index,
                                stateTypes[index],
                                "groupOp.currentState");

                            if (isMerge) {
                                auto dstAggState = TCGValue::LoadFromRowValues(
                                    builder,
                                    innerBuilder.RowValues,
                                    groupKeySize + index,
                                    stateTypes[index],
                                    "groupOp.incomingState");
                                auto mergeResult = (codegenAggregates[index].Merge)(builder, bufferRef, aggState, dstAggState);
                                mergeResult.StoreToValues(builder, groupValues, groupKeySize + index);
                            } else {
                                std::vector<TCGValue> newValues;
                                for (size_t argId : aggregateExprIds[index]) {
                                    newValues.emplace_back(CodegenFragment(innerBuilder, argId));
                                }
                                auto updateResult = (codegenAggregates[index].Update)(builder, bufferRef, aggState, newValues);
                                updateResult.StoreToValues(builder, groupValues, groupKeySize + index);
                            }
                        }
                    });
                };

                if (combineGroupOpWithOrderOp) {
                    // NB: In case of combined `GROUP BY` and `ORDER BY` we do not use aggregated stream.
                    codegenMergeOrUpdate(builder);
                    // NB: Here the query is not ordered, so allAggregatesFirst is useless.
                    return builder->getFalse();
                } else {
                    CodegenIf<TCGContext>(builder, streamTagIsIntermediate, [&] (TCGContext& builder) {
                        codegenMergeOrUpdate(builder);
                    });

                    return shouldSkip;
                }
            };

            codegenSource(builder);

            builder->CreateRetVoid();
        });

        auto consumeIntermediate = MakeConsumer(builder, "ConsumeGroupedIntermediateRows", intermediateSlot);
        auto consumeAggregated = TLlvmClosure();
        auto consumeDelta = MakeConsumer(builder, "ConsumeGroupedDeltaRows", deltaSlot);
        auto consumeTotals = TLlvmClosure();

        if (isMerge) {
            // Totals and final streams do not appear in inputs of NodeTread and Non-Coordinated queries.
            consumeAggregated = MakeConsumer(builder, "ConsumeGroupedAggregatedRows", aggregatedSlot);
            consumeTotals = MakeConsumer(builder, "ConsumeGroupedTotalsRows", totalsSlot);
        }

        Value* orderOpComparer = nullptr;
        if (combineGroupOpWithOrderOp) {
            orderOpComparer = comparerManager->GetOrderByGroupByComparerComposition(
                builder.Module,
                combineGroupOpWithOrderOp->OrderColumnTypes,
                groupKeyWithStateSize,
                combineGroupOpWithOrderOp->IsDesc,
                keyTypes,
                0);
        } else {
            orderOpComparer = llvm::ConstantPointerNull::get(builder->getPtrTy());
        }

        builder->CreateCall(
            builder.Module->GetRoutine("GroupOpHelper"),
            {
                builder.GetExecutionContext(),

                comparerManager->GetEqComparer(keyTypes, builder.Module, 0, commonPrefixWithPrimaryKey),
                comparerManager->GetHasher(keyTypes, builder.Module, commonPrefixWithPrimaryKey, keyTypes.size()),
                comparerManager->GetEqComparer(keyTypes, builder.Module, commonPrefixWithPrimaryKey, keyTypes.size()),

                builder->getInt32(groupKeySize),
                builder->getInt32(groupStateSize),

                builder->getInt8(combineGroupOpWithOrderOp != nullptr),
                builder->getInt32(orderKeySize),
                orderOpComparer,

                builder->getInt8(checkForNullGroupKey),
                builder->getInt8(allAggregatesFirst),

                collect.ClosurePtr,
                collect.Function,

                consumeIntermediate.ClosurePtr,
                consumeIntermediate.Function,

                isMerge ? consumeAggregated.ClosurePtr : ConstantInt::getNullValue(builder->getPtrTy()),
                isMerge ? consumeAggregated.Function : ConstantInt::getNullValue(builder->getPtrTy()),

                consumeDelta.ClosurePtr,
                consumeDelta.Function,

                isMerge ? consumeTotals.ClosurePtr : ConstantInt::getNullValue(builder->getPtrTy()),
                isMerge ? consumeTotals.Function : ConstantInt::getNullValue(builder->getPtrTy()),
            });
    };

    return {intermediateSlot, aggregatedSlot, deltaSlot, totalsSlot};
}

size_t MakeCodegenGroupTotalsOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    std::vector<TCodegenAggregate> codegenAggregates,
    std::vector<EValueType> keyTypes,
    std::vector<EValueType> stateTypes)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        codegenAggregates = std::move(codegenAggregates),
        keyTypes = std::move(keyTypes),
        stateTypes = std::move(stateTypes)
    ] (TCGOperatorContext& builder) {
        auto collect = MakeClosure<void(TExpressionContext*)>(builder, "GroupTotalsCollect", [&] (
            TCGOperatorContext& builder,
            Value* buffer) {
            Value* newValuesPtr = builder->CreateAlloca(TTypeBuilder<TPIValue*>::Get(builder->getContext()));

            auto keySize = std::ssize(keyTypes);
            auto groupRowSize = keySize + std::ssize(stateTypes);

            builder->CreateCall(
                builder.Module->GetRoutine("AllocatePermanentRow"),
                {
                    builder.GetExecutionContext(),
                    buffer,
                    builder->getInt32(groupRowSize),
                    newValuesPtr,
                });

            Value* groupValues = builder->CreateLoad(TTypeBuilder<TValue*>::Get(builder->getContext()), newValuesPtr);

            for (int index = 0; index < keySize; ++index) {
                TCGValue::CreateNull(builder, keyTypes[index])
                    .StoreToValues(builder, groupValues, index);
            }

            for (int index = 0; index < std::ssize(codegenAggregates); index++) {
                codegenAggregates[index].Initialize(builder, buffer)
                    .StoreToValues(builder, groupValues, keySize + index);
            }

            Value* hasRows = builder->CreateAlloca(builder->getInt1Ty());
            builder->CreateStore(builder->getFalse(), hasRows);

            builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
                Value* bufferRef = builder->ViaClosure(buffer);
                Value* groupValuesRef = builder->ViaClosure(groupValues);

                builder->CreateStore(
                    builder->getTrue(),
                    builder->ViaClosure(hasRows));

                for (int index = 0; index < std::ssize(codegenAggregates); index++) {
                    auto aggState = TCGValue::LoadFromRowValues(
                        builder,
                        groupValuesRef,
                        keySize + index,
                        stateTypes[index],
                        "groupTotals.currentState");

                    auto newValue = TCGValue::LoadFromRowValues(
                        builder,
                        values,
                        keySize + index,
                        stateTypes[index],
                        "groupTotals.incomingState");

                    codegenAggregates[index].Merge(builder, bufferRef, aggState, newValue)
                        .StoreToValues(builder, groupValuesRef, keySize + index);
                }

                return builder->getFalse();
            };

            codegenSource(builder);

            CodegenIf<TCGOperatorContext>(
                builder,
                builder->CreateLoad(builder->getInt1Ty(), hasRows),
                [&] (TCGOperatorContext& builder) {
                    TCGContext innerBuilder(builder, buffer);
                    builder[consumerSlot](innerBuilder, groupValues);
                });

            builder->CreateRetVoid();
        });

        builder->CreateCall(
            builder.Module->GetRoutine("GroupTotalsOpHelper"),
            {
                builder.GetExecutionContext(),
                collect.ClosurePtr,
                collect.Function,
            });
    };

    return consumerSlot;
}

size_t MakeCodegenFinalizeOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    size_t keySize,
    std::vector<TCodegenAggregate> codegenAggregates,
    std::vector<EValueType> stateTypes)
{
    // codegenFinalize calls the aggregates' finalize functions if needed

    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        codegenAggregates = std::move(codegenAggregates),
        stateTypes = std::move(stateTypes)
    ] (TCGOperatorContext& builder) {
        builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
            for (int index = 0; index < std::ssize(codegenAggregates); index++) {
                auto value = TCGValue::LoadFromRowValues(
                    builder,
                    values,
                    keySize + index,
                    stateTypes[index],
                    "finalize");

                codegenAggregates[index].Finalize(builder, builder.Buffer, value)
                    .StoreToValues(builder, values, keySize + index);
            }

            return builder[consumerSlot](builder, values);
        };

        codegenSource(builder);
    };

    return consumerSlot;
}

size_t MakeCodegenOrderOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    TCodegenFragmentInfosPtr fragmentInfos,
    std::vector<size_t> exprIds,
    std::vector<EValueType> orderColumnTypes,
    std::vector<EValueType> sourceSchema,
    const std::vector<bool>& isDesc,
    TComparerManagerPtr comparerManager)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource),
        fragmentInfos = std::move(fragmentInfos),
        exprIds = std::move(exprIds),
        orderColumnTypes = std::move(orderColumnTypes),
        sourceSchema = std::move(sourceSchema),
        comparerManager = std::move(comparerManager)
    ] (TCGOperatorContext& builder) {
        auto schemaSize = sourceSchema.size();

        auto collectRows = MakeClosure<void(TTopCollector*)>(builder, "CollectRows", [&] (
            TCGOperatorContext& builder,
            Value* topCollector) {
            Value* newValues = CodegenAllocateValues(builder, schemaSize + exprIds.size());

            Type* closureType = TClosureTypeBuilder::Get(
                builder->getContext(),
                fragmentInfos->Functions.size());
            Value* expressionClosurePtr = builder->CreateAlloca(
                closureType,
                nullptr,
                "expressionClosurePtr");

            builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
                Value* topCollectorRef = builder->ViaClosure(topCollector);

                Value* newValuesRef = builder->ViaClosure(newValues);

                for (size_t index = 0; index < schemaSize; index++) {
                    auto value = TCGValue::LoadFromRowValues(
                        builder,
                        values,
                        index,
                        sourceSchema[index],
                        "orderedRow");

                    value.StoreToValues(builder, newValuesRef, index);
                }

                auto innerBuilder = TCGExprContext::Make(
                    builder,
                    *fragmentInfos,
                    values,
                    builder.Buffer,
                    builder->ViaClosure(expressionClosurePtr));

                for (size_t index = 0; index < exprIds.size(); ++index) {
                    auto columnIndex = schemaSize + index;

                    CodegenFragment(innerBuilder, exprIds[index])
                        .StoreToValues(builder, newValuesRef, columnIndex);
                }

                builder->CreateCall(
                    builder.Module->GetRoutine("AddRowToCollector"),
                    {
                        topCollectorRef,
                        newValuesRef,
                    });

                return builder->getFalse();
            };

            codegenSource(builder);

            builder->CreateRetVoid();
        });

        auto consumeOrderedRows = MakeConsumer(builder, "ConsumeOrderedRows", consumerSlot);

        auto comparator = comparerManager->GetOrderByComparerFunction(
            orderColumnTypes,
            builder.Module,
            schemaSize,
            isDesc);

        builder->CreateCall(
            builder.Module->GetRoutine("OrderOpHelper"),
            {
                builder.GetExecutionContext(),
                comparator,

                collectRows.ClosurePtr,
                collectRows.Function,

                consumeOrderedRows.ClosurePtr,
                consumeOrderedRows.Function,
                builder->getInt64(schemaSize + exprIds.size())
            });
    };

    return consumerSlot;
}

size_t MakeCodegenOffsetLimiterOp(
    TCodegenSource* codegenSource,
    size_t* slotCount,
    size_t producerSlot,
    size_t offsetId,
    size_t limitId)
{
    size_t consumerSlot = (*slotCount)++;

    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource)
    ] (TCGOperatorContext& builder) {
        // index = 0
        Value* indexPtr = builder->CreateAlloca(builder->getInt64Ty(), nullptr, "indexPtr");
        builder->CreateStore(builder->getInt64(0), indexPtr);

        builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
            Value* indexPtrRef = builder->ViaClosure(indexPtr);

            auto* ifBB = builder->CreateBBHere("if");
            auto* endIfBB = builder->CreateBBHere("endIf");

            Value* offsetRef = builder->CreatePointerCast(
                builder.GetOpaqueValue(offsetId),
                builder->getInt64Ty()->getPointerTo());
            Value* offset = builder->CreateLoad(builder->getInt64Ty(), offsetRef);

            Value* limitRef = builder->CreatePointerCast(
                builder.GetOpaqueValue(limitId),
                builder->getInt64Ty()->getPointerTo());
            Value* limit = builder->CreateLoad(builder->getInt64Ty(), limitRef);

            Value* end = builder->CreateAdd(offset, limit);

            Value* index = builder->CreateLoad(builder->getInt64Ty(), indexPtrRef, "index");

            // index = index + 1
            index = builder->CreateAdd(index, builder->getInt64(1));
            builder->CreateStore(index, indexPtrRef);

            Value* skip = builder->CreateOr(
                builder->CreateICmpULE(index, offset),
                builder->CreateICmpUGT(index, end));

            Value* finish = builder->CreateICmpUGE(index, end);

            builder->CreateCondBr(skip, endIfBB, ifBB);

            auto* condBB = builder->GetInsertBlock();

            builder->SetInsertPoint(ifBB);
            Value* result = builder[consumerSlot](builder, values);
            result = builder->CreateOr(result, finish);

            ifBB = builder->GetInsertBlock();
            builder->CreateBr(endIfBB);

            builder->SetInsertPoint(endIfBB);

            return MakePhi(builder, ifBB, condBB, result, finish, "finishedPhi");
        };

        codegenSource(builder);
    };

    return consumerSlot;
}

void MakeCodegenWriteOp(
    TCodegenSource* codegenSource,
    size_t producerSlot,
    size_t rowSize)
{
    *codegenSource = [
        =,
        codegenSource = std::move(*codegenSource)
    ] (TCGOperatorContext& builder) {
        auto collect = MakeClosure<void(TWriteOpClosure*)>(builder, "WriteOpInner", [&] (
            TCGOperatorContext& builder,
            Value* writeRowClosure) {
            builder[producerSlot] = [&] (TCGContext& builder, Value* values) {
                Value* writeRowClosureRef = builder->ViaClosure(writeRowClosure);

                Value* finished = builder->CreateCall(
                    builder.Module->GetRoutine("WriteRow"),
                    {builder.GetExecutionContext(), writeRowClosureRef, values});

                return builder->CreateIsNotNull(finished);
            };

            codegenSource(builder);

            builder->CreateRetVoid();
        });

        builder->CreateCall(
            builder.Module->GetRoutine("WriteOpHelper"),
            {
                builder.GetExecutionContext(),
                builder->getInt64(rowSize),
                collect.ClosurePtr,
                collect.Function,
            });
    };
}

////////////////////////////////////////////////////////////////////////////////

template <typename TSignature, typename TPISignature>
TCallback<TSignature> BuildCGEntrypoint(
    TCGModulePtr cgModule,
    const std::string& entryFunctionName,
    EExecutionBackend executionBackend)
{
    if (executionBackend == EExecutionBackend::WebAssembly) {
        auto caller = New<TCGWebAssemblyCaller<TSignature, TPISignature>>(
    #ifdef YT_ENABLE_BIND_LOCATION_TRACKING
            YT_CURRENT_SOURCE_LOCATION,
    #endif
            cgModule,
            entryFunctionName);

        auto* staticInvoke = &TCGWebAssemblyCaller<TSignature, TPISignature>::StaticInvoke;
        return TCallback<TSignature>(caller, staticInvoke);
    }

    auto piFunction = cgModule->GetCompiledFunction<TPISignature>(entryFunctionName);
    auto caller = New<TCGPICaller<TSignature, TPISignature>>(
#ifdef YT_ENABLE_BIND_LOCATION_TRACKING
        YT_CURRENT_SOURCE_LOCATION,
#endif
        piFunction);

    auto* staticInvoke = &TCGPICaller<TSignature, TPISignature>::StaticInvoke;
    return TCallback<TSignature>(caller, staticInvoke);
}

std::unique_ptr<NWebAssembly::IWebAssemblyCompartment> BuildImage(
    const TCGModulePtr& cgModule,
    EExecutionBackend executionBackend,
    const TModuleBytecode& sdk,
    const TModuleBytecodeHashSet& usedWebAssemblyFiles)
{
    if (executionBackend == EExecutionBackend::WebAssembly) {
        cgModule->BuildWebAssembly();
        auto bytecode = cgModule->GetWebAssemblyBytecode();
        auto compartment = NWebAssembly::CreateImageFromSdk(sdk);
        for (auto& file : usedWebAssemblyFiles) {
            compartment->AddModule(file.Data);
        }
        compartment->AddModule(bytecode);
        compartment->Strip();
        return compartment;
    }

    return {};
}

TCGQueryImage CodegenQuery(
    const TCodegenSource* codegenSource,
    size_t slotCount,
    const TQueryFoldingProfilerOptions& options,
    const TModuleBytecode& sdk,
    const TModuleBytecodeHashSet& usedWebAssemblyFiles)
{
    auto cgModule = TCGModule::Create(
        GetQueryRoutineRegistry(options.ExecutionBackend),
        options.ExecutionBackend,
        options.OptimizationLevel,
        /*moduleName*/ "module",
        options.MaxJitStackFrameSize);
    const auto entryFunctionName = std::string("EvaluateQuery");

    auto* queryFunction = MakeFunction<TCGPIQuerySignature>(cgModule, entryFunctionName.c_str(), [&] (
        TCGBaseContext& baseBuilder,
        Value* literals,
        Value* opaqueValuesPtr,
        Value* executionContextPtr) {
        std::vector<std::shared_ptr<TCodegenConsumer>> consumers(slotCount);

        TCGOperatorContext builder(
            TCGOpaqueValuesContext(baseBuilder, literals, opaqueValuesPtr),
            executionContextPtr,
            &consumers);

        (*codegenSource)(builder);

        builder->CreateRetVoid();
    });

    cgModule->ExportSymbol(entryFunctionName);

    if (options.ExecutionBackend == EExecutionBackend::WebAssembly) {
        queryFunction->addFnAttr("wasm-export-name", entryFunctionName.c_str());
    }

    return {
        BuildCGEntrypoint<TCGQuerySignature, TCGPIQuerySignature>(cgModule, entryFunctionName, options.ExecutionBackend),
        BuildImage(cgModule, options.ExecutionBackend, sdk, usedWebAssemblyFiles),
    };
}

TCGExpressionImage CodegenStandaloneExpression(
    const TCodegenFragmentInfosPtr& fragmentInfos,
    size_t exprId,
    EExecutionBackend executionBackend,
    const TModuleBytecode& sdk,
    const TModuleBytecodeHashSet& usedWebAssemblyFiles)
{
    auto cgModule = TCGModule::Create(GetQueryRoutineRegistry(executionBackend), executionBackend);
    const auto entryFunctionName = std::string("EvaluateExpression");

    CodegenFragmentBodies(cgModule, *fragmentInfos);

    auto* expressionFunction = MakeFunction<TCGPIExpressionSignature>(cgModule, entryFunctionName.c_str(), [&] (
        TCGBaseContext& baseBuilder,
        Value* literals,
        Value* opaqueValuesPtr,
        Value* resultPtr,
        Value* inputRow,
        Value* buffer) {
        auto builder = TCGExprContext::Make(
            TCGOpaqueValuesContext(baseBuilder, literals, opaqueValuesPtr),
            *fragmentInfos,
            inputRow,
            buffer);

        CodegenFragment(builder, exprId)
            .StoreToValue(builder, resultPtr, "writeResult");
        builder->CreateRetVoid();
    });

    cgModule->ExportSymbol(entryFunctionName);

    if (executionBackend == EExecutionBackend::WebAssembly) {
        expressionFunction->addFnAttr("wasm-export-name", entryFunctionName.c_str());
    }

    return {
        BuildCGEntrypoint<TCGExpressionSignature, TCGPIExpressionSignature>(cgModule, entryFunctionName, executionBackend),
        BuildImage(cgModule, executionBackend, sdk, usedWebAssemblyFiles),
    };
}

TCGAggregateImage CodegenAggregate(
    TCodegenAggregate codegenAggregate,
    std::vector<EValueType> argumentTypes,
    EValueType stateType,
    EExecutionBackend executionBackend,
    const TModuleBytecode& sdk,
    const TModuleBytecodeHashSet& usedWebAssemblyFiles)
{
    auto cgModule = TCGModule::Create(GetQueryRoutineRegistry(executionBackend), executionBackend);

    static const auto initName = std::string("init");
    {
        auto* initFunction = MakeFunction<TCGPIAggregateInitSignature>(cgModule, initName.c_str(), [&] (
            TCGBaseContext& builder,
            Value* buffer,
            Value* resultPtr) {
            codegenAggregate.Initialize(builder, buffer)
                .StoreToValue(builder, resultPtr, "writeResult");
            builder->CreateRetVoid();
        });

        cgModule->ExportSymbol(initName);

        if (executionBackend == EExecutionBackend::WebAssembly) {
            initFunction->addFnAttr("wasm-export-name", initName.c_str());
        }
    }

    static const auto updateName = std::string("update");
    {
        auto* updateFunction = MakeFunction<TCGPIAggregateUpdateSignature>(cgModule, updateName.c_str(), [&] (
            TCGBaseContext& builder,
            Value* buffer,
            Value* statePtr,
            Value* newValuesPtr) {
            auto state = TCGValue::LoadFromAggregate(builder, statePtr, stateType);
            std::vector<TCGValue> newValues;
            newValues.reserve(argumentTypes.size());
            Type* type = TValueTypeBuilder::Get(builder->getContext());
            for (int index = 0; index < std::ssize(argumentTypes); ++index) {
                Value* newIthValuePtr = builder->CreateGEP(type, newValuesPtr, builder->getInt64(index));
                newValues.push_back(TCGValue::LoadFromAggregate(builder, newIthValuePtr, argumentTypes[index]));
            }

            codegenAggregate.Update(builder, buffer, state, std::move(newValues))
                .StoreToValue(builder, statePtr, "writeResult");
            builder->CreateRetVoid();
        });

        cgModule->ExportSymbol(updateName);

        if (executionBackend == EExecutionBackend::WebAssembly) {
            updateFunction->addFnAttr("wasm-export-name", updateName.c_str());
        }
    }

    static const auto mergeName = std::string("merge");
    {
        auto* mergeFunction = MakeFunction<TCGPIAggregateMergeSignature>(cgModule, mergeName.c_str(), [&] (
            TCGBaseContext& builder,
            Value* buffer,
            Value* dstStatePtr,
            Value* statePtr) {
            auto state = TCGValue::LoadFromAggregate(builder, statePtr, stateType);
            auto dstState = TCGValue::LoadFromAggregate(builder, dstStatePtr, stateType);

            codegenAggregate.Merge(builder, buffer, dstState, state)
                .StoreToValue(builder, dstStatePtr, "writeResult");
            builder->CreateRetVoid();
        });

        cgModule->ExportSymbol(mergeName);

        if (executionBackend == EExecutionBackend::WebAssembly) {
            mergeFunction->addFnAttr("wasm-export-name", mergeName.c_str());
        }
    }

    static const auto finalizeName = std::string("finalize");
    {
        auto* finalizeFunction = MakeFunction<TCGPIAggregateFinalizeSignature>(cgModule, finalizeName.c_str(), [&] (
            TCGBaseContext& builder,
            Value* buffer,
            Value* resultPtr,
            Value* statePtr) {
            auto result = codegenAggregate.Finalize(
                builder,
                buffer,
                TCGValue::LoadFromAggregate(builder, statePtr, stateType));
            result.StoreToValue(builder, resultPtr, "writeResult");
            builder->CreateRetVoid();
        });

        cgModule->ExportSymbol(finalizeName);

        if (executionBackend == EExecutionBackend::WebAssembly) {
            finalizeFunction->addFnAttr("wasm-export-name", finalizeName.c_str());
        }
    }

    return {
        TCGAggregateCallbacks{
            BuildCGEntrypoint<TCGAggregateInitSignature, TCGPIAggregateInitSignature>(cgModule, initName, executionBackend),
            BuildCGEntrypoint<TCGAggregateUpdateSignature, TCGPIAggregateUpdateSignature>(cgModule, updateName, executionBackend),
            BuildCGEntrypoint<TCGAggregateMergeSignature, TCGPIAggregateMergeSignature>(cgModule, mergeName, executionBackend),
            BuildCGEntrypoint<TCGAggregateFinalizeSignature, TCGPIAggregateFinalizeSignature>(cgModule, finalizeName, executionBackend),
        },
        BuildImage(cgModule, executionBackend, sdk, usedWebAssemblyFiles),
    };
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryClient
