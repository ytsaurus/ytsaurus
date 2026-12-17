#pragma once

#include "private.h"

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/core/actions/public.h>

#include <Interpreters/Context_fwd.h>

#include <Parsers/IAST_fwd.h>

#include <Storages/IStorage_fwd.h>

#include <memory>
#include <optional>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

inline constexpr auto BrokerTopicEngineName = "BrokerTopic";

struct TBrokerReadRange
{
    int PartitionIndex = 0;
    i64 StartOffset = 0;
    i64 EndOffset = 0;
};

struct TBrokerTopicSnapshot
{
    std::optional<std::string> TopicId;
    //! Sorted by partition index.
    std::vector<TBrokerReadRange> Ranges;
};

struct TPersistedBrokerTableSource
{
    NObjectClient::TObjectId ObjectId;
    std::string SourceIdentity;
};

void RegisterStorageBrokerTopic(DB::StorageFactory& factory);

DB::StoragePtr CreateStorageBrokerTable(
    const DB::StorageID& storageId,
    const DB::ASTCreateQuery& createQuery,
    NObjectClient::TObjectId objectId,
    DB::ContextPtr context);

class TBrokerMetadataFetcher
    : public TRefCounted
{
public:
    TBrokerMetadataFetcher(IInvokerPtr invoker, TDuration timeout);
    ~TBrokerMetadataFetcher();

    TFuture<TBrokerTopicSnapshot> FetchSnapshot(const DB::StoragePtr& storage);
    TFuture<std::optional<std::string>> FetchTopicId(const DB::StoragePtr& storage);

private:
    const IInvokerPtr Invoker_;
    const TDuration Timeout_;

    class TImpl;
    const std::unique_ptr<TImpl> Impl_;
};

DEFINE_REFCOUNTED_TYPE(TBrokerMetadataFetcher)

std::optional<TPersistedBrokerTableSource> TryGetPersistedBrokerTableSource(const DB::StoragePtr& storage);

DB::ASTPtr BuildBrokerTopicRangeTableFunction(
    const DB::StorageID& storageId,
    NObjectClient::TObjectId objectId,
    const std::string& sourceIdentity,
    const TBrokerReadRange& range);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
