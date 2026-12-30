#pragma once

#include "private.h"

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/core/misc/error.h>

#include <library/cpp/yt/memory/ref.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

struct TQueryExecutionOptions
{
    std::string Query;
    std::string User;
    TQueryId QueryId;
    std::vector<std::pair<std::string, std::string>> Settings;
    std::optional<i64> RowCountLimit;
    std::optional<NTransactionClient::TTransactionId> ParentTransactionId;
    bool AnnotateResultSchemaWithNativeTypes = false;
    //! The caller must verify the query user's write access and supply a transaction on the target cluster.
    NApi::ITransactionPtr WriteTransaction;
    std::optional<TDuration> Timeout;
};

struct TQueryRowset
{
    TSharedRef Rowset;
    bool IsTruncated = false;
};

struct IQueryExecution
    : public virtual TRefCounted
{
    //! May be called only once per execution object.
    virtual TErrorOr<std::vector<TQueryRowset>> Execute() = 0;
    virtual void Cancel() = 0;
};

DEFINE_REFCOUNTED_TYPE(IQueryExecution)

////////////////////////////////////////////////////////////////////////////////

IQueryExecutionPtr CreateQueryExecution(THost* host, TQueryExecutionOptions options);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
