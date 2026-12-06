#pragma once

#include "private.h"
#include "config.h"

#include <yt/yt/client/api/client.h>

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/core/ypath/public.h>

namespace NYT::NQueryTracker {

////////////////////////////////////////////////////////////////////////////////

class TQueryTrackerProxy
    : public TRefCounted
{
public:
    TQueryTrackerProxy(
        NApi::IClientPtr stateClient,
        NYPath::TYPath stateRoot,
        TQueryTrackerDynamicConfigPtr config,
        std::unordered_map<EQueryEngine, IProxyEngineProviderPtr> engineProviders,
        int expectedTablesVersion,
        std::optional<std::string> adminsGroup);

    void Reconfigure(const TQueryTrackerDynamicConfigPtr& config);

    TQueryId StartQuery(
        const TQueryId queryId,
        const EQueryEngine engine,
        const std::string& query,
        const NApi::TStartQueryOptions& options,
        const std::string& user);

    void AbortQuery(
        const TQueryId queryId,
        const NApi::TAbortQueryOptions& options,
        const std::string& user);

    NApi::TQueryResult GetQueryResult(
        const TQueryId queryId,
        const i64 resultIndex,
        const NApi::TGetQueryResultOptions& options,
        const std::string& user);

    NApi::IUnversionedRowsetPtr ReadQueryResult(
        const TQueryId queryId,
        const i64 resultIndex,
        const NApi::TReadQueryResultOptions& options,
        const std::string& user);

    NApi::TQuery GetQuery(
        const TQueryId queryId,
        const NApi::TGetQueryOptions& options,
        const std::string& user);

    NApi::TListQueriesResult ListQueries(
        const NApi::TListQueriesOptions& options,
        const std::string& user);

    void AlterQuery(
        const TQueryId queryId,
        const NApi::TAlterQueryOptions& options,
        const std::string& user);

    NApi::TGetQueryTrackerInfoResult GetQueryTrackerInfo(
        const NApi::TGetQueryTrackerInfoOptions& options);

    NApi::TGetQueryDeclaredParametersInfoResult GetQueryDeclaredParametersInfo(
        const NApi::TGetQueryDeclaredParametersInfoOptions& options);

private:
    const NApi::IClientPtr StateClient_;
    const NYPath::TYPath StateRoot_;
    const std::optional<std::string> AdminsGroup_;
    TQueryTrackerDynamicConfigPtr DynamicConfig_;
    std::unordered_map<EQueryEngine, IProxyEngineProviderPtr> EngineProviders_;
    const int ExpectedTablesVersion_;
    ISearchIndexPtr TimeBasedIndex_;
    ISearchIndexPtr TokenBasedIndex_;
};

DEFINE_REFCOUNTED_TYPE(TQueryTrackerProxy)

////////////////////////////////////////////////////////////////////////////////

TQueryTrackerProxyPtr CreateQueryTrackerProxy(
    NApi::IClientPtr stateClient,
    NYPath::TYPath stateRoot,
    TQueryTrackerDynamicConfigPtr config,
    std::unordered_map<EQueryEngine, IProxyEngineProviderPtr> engineProviders,
    int expectedTablesVersion,
    std::optional<std::string> adminsGroup);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryTracker
