#pragma once

#include <yt/yt/flow/library/cpp/common/public.h>

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/ypath/public.h>

#include <yt/yt/core/logging/public.h>

#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/library/query/engine_api/public.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

struct TFailedMessageActionArg
    : public NYTree::TYsonStructLite
{
    TComputationId ComputationId;
    std::optional<TStreamId> StreamId;
    std::optional<TKey> Key;
    TMessageId MessageId;
    std::optional<NYson::TYsonString> Payload;
    std::optional<ui64> EventTimestamp;

    REGISTER_YSON_STRUCT_LITE(TFailedMessageActionArg);

    static void Register(TRegistrar registrar);
};

//! Resolves optional stream and key filters to one complete failed-message key.
TFailedMessageActionArg ResolveFailedMessageActionArg(
    const NApi::ITransactionPtr& transaction,
    const NYPath::TYPath& pipelinePath,
    const TFailedMessageActionArg& argument);

//! Reads the current status and stages an atomic repair or discard in |transaction|.
//! Requires the complete key returned by #ResolveFailedMessageActionArg().
//! Identical Queued/Discarded actions leave the audit unchanged; Failed accepts a new action.
std::string ApplyFailedMessageAction(
    const NApi::ITransactionPtr& transaction,
    const NYPath::TYPath& pipelinePath,
    const TFailedMessageActionArg& argument,
    bool repair,
    const TComputationStreamSpecStoragePtr& streamSpecs,
    const NQueryClient::IColumnEvaluatorCachePtr& evaluatorCache,
    const NLogging::TLogger& logger);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
