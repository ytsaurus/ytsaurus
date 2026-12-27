#include "yql_ytflow_prepare_yt.h"
#include "yql_ytflow_pipeline_ownership.h"
#include "yql_ytflow_prepare.h"
#include "yql_ytflow_prepare_common.h"
#include "yql_ytflow_schema.h"
#include "yql_ytflow_yt_clients_cache.h"
#include "yql_ytflow_utils.h"
#include "yql_ytflow_worker_config.h"

#include <library/cpp/yt/misc/enum.h>
#include <library/cpp/yt/string/enum.h>

#include <yql/essentials/providers/common/schema/expr/yql_expr_schema.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/utils/yql_panic.h>

#include <yt/yql/providers/ytflow/expr_nodes/yql_ytflow_expr_nodes.h>
#include <yt/yql/providers/ytflow/integration/interface/yql_ytflow_integration.h>
#include <yt/yql/providers/ytflow/integration/proto/yt.pb.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_utils.h>
#include <yt/yt/flow/library/cpp/pipeline_tables/public.h>
#include <yt/yt/client/api/client.h>
#include <yt/yt/client/cypress_client/public.h>
#include <yt/yt/client/tablet_client/public.h>
#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/misc/backoff_strategy.h>
#include <yt/yt/core/ytree/fluent.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/join.h>
#include <util/system/guard.h>
#include <util/system/spinlock.h>

#include <google/protobuf/any.pb.h>

#include <functional>


namespace NYql::NYtflow::NPrepare::NPrivate {

using namespace NNodes;


class TYtMixin
    : public virtual TConfigMixin
    , public virtual TPrepareAction
{
public:
    using TPrepareAction::Init;

    explicit TYtMixin(IYtClientsCachePtr clientsCache)
        : ClientsCache(std::move(clientsCache))
    { }

    struct TField
    {
        TString Name;
        TString Type;
        TString Expression;

        bool IsKeyField = false;
        bool IsRequired = false;

        std::optional<i64> MaxInlineHunkSize;
    };

public:
    void Init(TContext& prepareCtx)
    {
        TConfigMixin::Init(prepareCtx);
        ConfigClusters = prepareCtx.ConfigClusters;

        auto rpcTimeout = GetConfig()->_RpcTimeout.Get();
        YQL_ENSURE(rpcTimeout, "Ytflow._RpcTimeout system setting is not set");

        RpcTimeout = *rpcTimeout;

        YQL_ENSURE(ClientsCache);
    }

    uint64_t GetYtPartitionCount() const
    {
        auto value = GetConfig()->YtPartitionCount.Get();
        YQL_ENSURE(value, "Ytflow.YtPartitionCount pragma is not set");
        return *value;
    }

    TString GetAuth(const TString& cluster) const
    {
        return ::NYql::NYtflow::NPrivate::GetAuth(
            cluster,
            *GetConfig(),
            *ConfigClusters,
            GetYtTokenResolver(),
            GetCredentials());
    }

    NYT::TFuture<void> EnsureExpectedYtNode(
        TString path,
        NYT::NObjectClient::EObjectType type,
        NYT::NYTree::IAttributeDictionaryPtr extraAttributes,
        NYT::NApi::IClientPtr client,
        const std::pair<TString, TString>& logCtx,
        NYT::IInvokerPtr invoker) const
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

        YQL_CLOG(INFO, ProviderYtflow)
            << "Requesting attributes of yt node " << path << " ...";

        auto attributeKeyFilter = std::vector<std::string>{"type"};
        for (const auto& key : extraAttributes->ListKeys()) {
            attributeKeyFilter.push_back(key);
        }

        auto options = NYT::NApi::TGetNodeOptions();
        options.Attributes = NYT::NYTree::TAttributeFilter(
            std::move(attributeKeyFilter));

        options.Timeout = RpcTimeout;

        return WrapRequest(BIND([&] {
            return client->GetNode(path, options);
        }))()
            .Apply(WrapRequest(BIND([
                =,
                rpcTimeout = RpcTimeout
            ](const NYT::NYson::TYsonString& value) {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                auto node = NYT::NYTree::ConvertTo<NYT::NYTree::INodePtr>(value);
                auto typeAttribute = node->Attributes().Get<TString>("type");
                auto decodedType = NYT::DecodeEnumValue(typeAttribute);

                auto realType = NYT::TEnumTraits<
                    NYT::NObjectClient::EObjectType>::FromString(decodedType);

                YQL_ENSURE(realType == type);

                auto updateAttributes = NYT::NYTree::CreateEphemeralAttributes();
                for (const auto& [key, value] : extraAttributes->ListPairs()) {
                    if (!node->Attributes().FindYson(key)) {
                        updateAttributes->SetYson(key, value);
                    }
                }

                if (updateAttributes->ListKeys().empty()) {
                    YQL_CLOG(INFO, ProviderYtflow)
                        << "Skipped updating attributes of yt node " << path;

                    return NYT::OKFuture;
                }

                YQL_CLOG(INFO, ProviderYtflow)
                    << "Updating attributes of yt node " << path << " ...";

                NYT::NApi::TMultisetAttributesNodeOptions multisetAttributesNodeOptions;
                multisetAttributesNodeOptions.Timeout = rpcTimeout;

                return client->MultisetAttributesNode(
                    NYT::Format("%v/@", path),
                    updateAttributes->ToMap(),
                    std::move(multisetAttributesNodeOptions))
                    .Apply(BIND([=] {
                        YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                        YQL_CLOG(INFO, ProviderYtflow)
                            << "Updated attributes of yt node " << path;
                    }).AsyncVia(invoker));
            })).AsyncVia(invoker));
    }

    NYT::TFuture<void> EnsureYtTableMounted(
        TString path,
        NYT::NApi::IClientPtr client,
        const std::pair<TString, TString>& logCtx,
        NYT::IInvokerPtr invoker) const
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

        auto options = NYT::NApi::TGetNodeOptions();
        options.Attributes = NYT::NYTree::TAttributeFilter({"tablet_state"});
        options.Timeout = RpcTimeout;

        return WrapRequest(BIND([&] {
            return client->GetNode(path, std::move(options));
        }))()
            .Apply(WrapRequest(BIND([
                =,
                this,
                this_ = NYT::MakeStrong(this)
            ](const NYT::NYson::TYsonString& value) mutable {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                auto node = NYT::NYTree::ConvertTo<NYT::NYTree::INodePtr>(value);
                auto tabletState = node->Attributes().Get<
                    NYT::NTabletClient::ETabletState
                >("tablet_state", NYT::NTabletClient::ETabletState::Unmounted);

                if (tabletState == NYT::NTabletClient::ETabletState::Mounted) {
                    YQL_CLOG(INFO, ProviderYtflow) << "Skipped mounting table " << path;

                    return NYT::OKFuture;
                }

                YQL_CLOG(INFO, ProviderYtflow)
                    << NYT::Format(
                        "Mounting table %v with tablet state %v ...",
                        path,
                        tabletState);

                NYT::NApi::TMountTableOptions mountTableOptions;
                mountTableOptions.Timeout = RpcTimeout;

                return client->MountTable(path, std::move(mountTableOptions))
                    .Apply(BIND([path, logCtx] {
                        YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                        YQL_CLOG(INFO, ProviderYtflow)
                            << "Mounted table " << path;
                    }).AsyncVia(invoker));
            })).AsyncVia(invoker));
    }

    NYT::TFuture<void> CreateYtNode(
        NYT::NObjectClient::EObjectType type,
        TString path,
        NYT::NYTree::IAttributeDictionaryPtr attributes,
        NYT::NYTree::IAttributeDictionaryPtr extraAttributes,
        TString cluster,
        const TYtflowSettings& config,
        bool force,
        const std::pair<TString, TString>& logCtx,
        NYT::IInvokerPtr invoker)
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

        if (auto tabletCellBundle = config.TabletCellBundle.Get()) {
            attributes->Set("tablet_cell_bundle", *tabletCellBundle);
        }

        if (auto account = config.Account.Get()) {
            attributes->Set("account", *account);
        }

        if (auto primaryMedium = config.PrimaryMedium.Get()) {
            attributes->Set("primary_medium", *primaryMedium);
        }

        auto client = GetClient(
            ConfigClusters->GetRealName(cluster),
            GetAuth(cluster));

        path = ::NYql::NYtflow::NPrivate::CanonizeYtPath(
            std::move(path), config);

        YQL_CLOG(INFO, ProviderYtflow)
            << "Creating yt node " << path
            << " ...";

        NYT::NApi::TNodeExistsOptions nodeExistsOptions;
        nodeExistsOptions.Timeout = RpcTimeout;

        return WrapRequest(BIND([&] {
            return client->NodeExists(path, std::move(nodeExistsOptions));
        }))()
            .Apply(WrapRequest(BIND([
                =,
                this,
                this_ = NYT::MakeStrong(this)
            ](bool value) mutable {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                bool isDynamic = attributes->Get<bool>("dynamic", false);

                if (value && !force) {
                    return EnsureExpectedYtNode(
                        path,
                        type,
                        extraAttributes,
                        client,
                        logCtx,
                        invoker)
                        .Apply(WrapRequest(BIND([
                            =,
                            this,
                            this_ = NYT::MakeStrong(this)
                        ]() mutable {
                            YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                            YQL_CLOG(INFO, ProviderYtflow)
                                << "Skipped creation of yt node " << path;

                            if (isDynamic) {
                                return EnsureYtTableMounted(
                                    std::move(path),
                                    std::move(client),
                                    std::move(logCtx),
                                    std::move(invoker));
                            }

                            return NYT::OKFuture;
                        })));
                }

                auto combinedAttributes = NYT::NYTree::CreateEphemeralAttributes();
                combinedAttributes->MergeFrom(*attributes);
                combinedAttributes->MergeFrom(*extraAttributes);

                auto createNodeOptions = NYT::NApi::TCreateNodeOptions();
                createNodeOptions.Attributes = std::move(combinedAttributes);
                createNodeOptions.Force = force;
                createNodeOptions.Recursive = true;
                createNodeOptions.Timeout = RpcTimeout;

                return client->CreateNode(path, type, std::move(createNodeOptions))
                    .Apply(WrapRequest(BIND([
                        =,
                        this,
                        this_ = NYT::MakeStrong(this)
                    ](const NYT::NCypressClient::TNodeId& /*value*/) {
                        if (isDynamic) {
                            NYT::NApi::TMountTableOptions mountTableOptions;
                            mountTableOptions.Timeout = RpcTimeout;

                            return client->MountTable(path, std::move(mountTableOptions));
                        }

                        return NYT::OKFuture;
                    })).AsyncVia(invoker))
                    .Apply(BIND([=] {
                        YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                        YQL_CLOG(INFO, ProviderYtflow)
                            << "Created yt node " << path;
                    }).AsyncVia(invoker));
            })).AsyncVia(invoker));
    }

    static NYT::NYTree::IAttributeDictionaryPtr BuildTableAttributes(
        TVector<TField> fields,
        NYT::NYTree::INodePtr extraAttributes = {})
    {
        auto schemaBuilder = NYT::NYTree::BuildYsonNodeFluently()
            .BeginList();

        bool isSorted = false;

        for (const auto& field : fields) {
            auto listItem = schemaBuilder.Item();
            auto map = listItem.BeginMap()
                .Item("name").Value(field.Name)
                .Item("type").Value(field.Type)
                .Item("required").Value(field.IsRequired);

            if (field.IsKeyField) {
                map.Item("sort_order").Value("ascending");

                isSorted = true;
            }

            if (field.Expression) {
                map.Item("expression").Value(field.Expression);
            }

            if (field.MaxInlineHunkSize) {
                map.Item("max_inline_hunk_size").Value(*field.MaxInlineHunkSize);
            }

            map.EndMap();
        }

        auto schema = schemaBuilder
            .EndList();

        auto* schemaAttributes = schema->MutableAttributes();
        schemaAttributes->Set("strict", true);
        schemaAttributes->Set("unique_keys", isSorted);

        auto attributes = NYT::NYTree::CreateEphemeralAttributes();
        if (extraAttributes) {
            attributes->MergeFrom(extraAttributes->AsMap());
        }

        attributes->Set("dynamic", true);
        attributes->Set("schema", schema);

        return attributes;
    }

protected:
    NYT::NApi::IClientPtr GetClient(const TString& cluster, const TString& token)
    {
        return ClientsCache->GetClient(cluster, token);
    }

    NYT::NYPath::TRichYPath GetYtQueueRichPath(const NProto::TYtQueueSourceMessage& settings) const
    {
        auto path = NYT::NYPath::TRichYPath(::NYql::NYtflow::NPrivate::CanonizeYtPath(
            settings.GetPath(), *GetConfig()));
        path.SetCluster(ConfigClusters->GetRealName(settings.GetCluster()));
        return path;
    }

protected:
    TConfigClusters::TPtr ConfigClusters;
    TDuration RpcTimeout;

private:
    const IYtClientsCachePtr ClientsCache;
};

class TCancelableYtMixin
    : public TYtMixin
    , public TResultRunConfigMixin
    , public TCancelableAction
{
public:
    using TYtMixin::TYtMixin;
    using IAction::Init;

    void Init(TContext& prepareCtx)
    {
        InitCancelationContext(prepareCtx.CancelationContext);
        TYtMixin::Init(prepareCtx);
    }
};

template <class TMixin>
class TOutputTablesActionBase
    : public TMixin
{
public:
    using TMixin::AwaitRequests;
    using TMixin::ConfigClusters;
    using TMixin::CreateYtNode;
    using TMixin::EnsureYtTableMounted;
    using TMixin::GetAuth;
    using TMixin::GetClient;
    using TMixin::GetConfig;
    using TMixin::GetSessionId;
    using TMixin::TMixin;

    struct TOutputTable
    {
        TString Cluster;
        TString Path;
        // Set only when the table needs to be created or recreated.
        TMaybe<ui64> TabletCount;
        TVector<TString> KeyColumns;
        NYT::NTableClient::TTableSchemaPtr Schema;
    };

    void Init(TExprNode::TPtr node, TContext& prepareCtx) override
    {
        TMixin::Init(prepareCtx);
        OutputTables = GetOutputTables(node, prepareCtx);
    }

    NYT::TFuture<void> Run(NYT::IInvokerPtr invoker) override
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

        TVector<NYT::TFuture<void>> futures;

        YQL_CLOG(INFO, ProviderYtflow)
            << "Preparing output tables...";

        for (ssize_t index = 0; index < std::ssize(OutputTables); ++index) {
            auto future = BIND(
                &TOutputTablesActionBase::PrepareYtOutputTable,
                NYT::MakeStrong(this),
                index,
                invoker
            )
                .AsyncVia(invoker)
                .Run();

            futures.push_back(std::move(future));
        }

        return AwaitRequests(std::move(futures))
            .Apply(BIND([
                this,
                this_ = NYT::MakeStrong(this)
            ] {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

                YQL_CLOG(INFO, ProviderYtflow)
                    << "Prepared output tables";
            }).AsyncVia(invoker));
    }

protected:
    virtual TVector<TOutputTable> GetOutputTables(
        const TExprNode::TPtr& node,
        TContext& prepareCtx) const = 0;

private:
    TVector<TOutputTable> OutputTables;

    NYT::TFuture<void> PrepareYtOutputTable(ssize_t sinkIndex, NYT::IInvokerPtr invoker)
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

        const auto& settings = OutputTables[sinkIndex];
        const auto& keyColumns = settings.KeyColumns;

        const TStringBuf tableKind = keyColumns ? "sorted" : "ordered";

        YQL_CLOG(INFO, ProviderYtflow)
            << "Preparing output yt " << tableKind << " table " << settings.Path
            << " ...";

        if (!settings.TabletCount) {
            YQL_CLOG(INFO, ProviderYtflow)
                << "Skipped prepare of output yt " << tableKind << " table " << settings.Path;

            auto client = GetClient(
                ConfigClusters->GetRealName(settings.Cluster),
                GetAuth(settings.Cluster));

            auto path = ::NYql::NYtflow::NPrivate::CanonizeYtPath(
                settings.Path, *GetConfig());

            return EnsureYtTableMounted(
                path,
                std::move(client),
                NYql::NLog::CurrentLogContextPath(),
                invoker);
        }

        auto schema = keyColumns
            ? ConvertToSortedTableCreateSchema(settings.Schema, keyColumns)
            : ConvertToQueueCreateSchema(settings.Schema);

        auto attributes = NYT::NYTree::CreateEphemeralAttributes();
        attributes->Set("dynamic", true);
        attributes->Set("schema", schema);
        attributes->Set("tablet_count", *settings.TabletCount);

        if (auto ttl = GetConfig()->YtTtl.Get()) {
            attributes->Set("max_data_versions", 1);
            attributes->Set("min_data_versions", 0);
            attributes->Set("max_data_ttl", ttl->MilliSeconds());
            attributes->Set("min_data_ttl", 0);
            attributes->Set(
                "auto_compaction_period",
                static_cast<ui64>(ttl->MilliSeconds() / 2));
        }

        return CreateYtNode(
            NYT::NObjectClient::EObjectType::Table,
            settings.Path,
            std::move(attributes),
            NYT::NYTree::CreateEphemeralAttributes(),
            settings.Cluster,
            *GetConfig(),
            /*force*/ true,
            NYql::NLog::CurrentLogContextPath(),
            invoker
        )
            .Apply(BIND([
                this,
                this_ = NYT::MakeStrong(this),
                settings,
                tableKind,
                invoker
            ] {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

                YQL_CLOG(INFO, ProviderYtflow)
                    << "Prepared output yt " << tableKind << " table " << settings.Path;
            }).AsyncVia(invoker));
    }
};

class TOutputTablesAction
    : public TOutputTablesActionBase<TYtMixin>
{
public:
    using TOutputTablesActionBase<TYtMixin>::TOutputTablesActionBase;

protected:
    TVector<TOutputTable> GetOutputTables(
        const TExprNode::TPtr& node,
        TContext& prepareCtx) const override
    {
        YQL_ENSURE(!IsResultRun());

        TVector<TOutputTable> outputTables;

        VisitPersistentSinkSettings(node, prepareCtx, [&](const ::google::protobuf::Any& sinkSettings) {
            if (sinkSettings.Is<NProto::TYtQueueSinkMessage>()) {
                NProto::TYtQueueSinkMessage settings;
                sinkSettings.UnpackTo(&settings);

                outputTables.push_back({
                    .Cluster = settings.GetCluster(),
                    .Path = settings.GetPath(),
                    .TabletCount = GetOutputTabletCount(settings.GetDoesExist(), settings.GetTruncate()),
                    .Schema = BuildTableSchema(::NYql::NCommon::ParseTypeFromYson(
                        TStringBuf(settings.GetRowType()),
                        prepareCtx.ExprContext)),
                });
            } else if (sinkSettings.Is<NProto::TYtSortedTableSinkMessage>()) {
                NProto::TYtSortedTableSinkMessage settings;
                sinkSettings.UnpackTo(&settings);

                outputTables.push_back({
                    .Cluster = settings.GetCluster(),
                    .Path = settings.GetPath(),
                    .TabletCount = GetOutputTabletCount(settings.GetDoesExist(), settings.GetTruncate()),
                    .KeyColumns = {settings.GetKeyColumns().begin(), settings.GetKeyColumns().end()},
                    .Schema = BuildTableSchema(::NYql::NCommon::ParseTypeFromYson(
                        TStringBuf(settings.GetRowType()),
                        prepareCtx.ExprContext)),
                });
            }
        });

        return outputTables;
    }

private:
    TMaybe<ui64> GetOutputTabletCount(bool doesExist, bool truncate) const
    {
        if (doesExist && !truncate) {
            return Nothing();
        }

        return GetYtPartitionCount();
    }
};

class TResultOutputTablesAction
    : public TOutputTablesActionBase<TCancelableYtMixin>
{
public:
    using TOutputTablesActionBase<TCancelableYtMixin>::TOutputTablesActionBase;

protected:
    TVector<TOutputTable> GetOutputTables(
        const TExprNode::TPtr& node,
        TContext& prepareCtx) const override
    {
        TVector<TOutputTable> outputTables;

        ::NYql::NYtflow::NPrivate::VisitExprCurrentEpoch(node, [&](const TExprNode::TPtr& child) {
            if (auto sink = TMaybeNode<TYtflowResultSink>(child)) {
                const auto* rowType = sink.Cast().Output().Ref().GetTypeAnn()->Cast<TListExprType>()->GetItemType();
                outputTables.push_back({
                    .Cluster = GetCluster(),
                    .Path = GetResultOutputPath(prepareCtx.RunOptions, sink.Cast().OutputName().Value()),
                    .TabletCount = 1,
                    .Schema = BuildTableSchema(rowType),
                });
            }

            return true;
        });

        return outputTables;
    }
};

TVector<std::pair<TString, NYT::NFlow::TPipelineNodeDefinition>> BuildYqlPipelineNodeDefinitions()
{
    TVector<std::pair<TString, NYT::NFlow::TPipelineNodeDefinition>> result;
    const auto& definitions = NYT::NFlow::GetPipelineTableDefinitions();
    for (const auto& [name, definition] : NYT::NFlow::BuildPipelineNodeDefinitions(definitions)) {
        result.emplace_back(TString(name), NYT::NFlow::TPipelineNodeDefinition{
            .Type = definition.Type,
            .Attributes = definition.Attributes->Clone(),
        });
    }
    return result;
}

TVector<std::pair<TString, NYT::NYTree::IAttributeDictionaryPtr>> BuildYqlPipelineTableAttributes(
    bool createWorkerLogsTable)
{
    TVector<std::pair<TString, NYT::NYTree::IAttributeDictionaryPtr>> result;

    auto appendDefinitions = [&] (const auto& definitions) {
        for (const auto& [name, definition] : definitions) {
            result.emplace_back(
                TString(name),
                NYT::NFlow::BuildPipelineTableAttributes(definition));
        }
    };

    const auto& definitions = NYT::NFlow::GetPipelineTableDefinitions();
    appendDefinitions(definitions.Tables);
    appendDefinitions(definitions.Queues);
    if (createWorkerLogsTable) {
        result.emplace_back(
            TString(WORKER_LOGS_TABLE),
            NYT::NFlow::BuildPipelineTableAttributes(
                definitions.Queues.at(std::string(CONTROLLER_LOGS_TABLE))));
    }

    return result;
}

template <class TMixin>
class TPipelineNodeActionBase
    : public TMixin
{
public:
    using TMixin::AwaitRequests;
    using TMixin::CreateYtNode;
    using TMixin::GetCluster;
    using TMixin::GetConfig;
    using TMixin::GetSessionId;
    using TMixin::TMixin;

    void Init(TExprNode::TPtr /*node*/, TContext& prepareCtx) override
    {
        TMixin::Init(prepareCtx);
    }

    NYT::TFuture<void> Run(NYT::IInvokerPtr invoker) override
    {
        return PreparePipeline(GetPipelinePath(), invoker);
    }

protected:
    virtual TString GetPipelinePath() const = 0;

private:
    NYT::TFuture<void> PreparePipeline(const TString& path, NYT::IInvokerPtr invoker)
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

        YQL_CLOG(INFO, ProviderYtflow)
            << "Preparing pipeline node...";

        auto logCtx = NYql::NLog::CurrentLogContextPath();

        auto future = BIND([
            =,
            this,
            this_ = NYT::MakeStrong(this),
            cluster = GetCluster(),
            config = GetConfig()
        ]() mutable {
            auto attributes = NYT::NYTree::CreateEphemeralAttributes();
            if (this->IsResultRun()) {
                attributes = ::NYql::NYtflow::NPrivate::MakeYqlPipelineRootAttributes();
            }
            auto extraAttributes = NYT::NYTree::CreateEphemeralAttributes();

            if (auto monitoringProject = config->_MonitoringProject.Get()) {
                extraAttributes->Set("monitoring_project", *monitoringProject);
            }

            if (auto monitoringCluster = config->_MonitoringCluster.Get()) {
                extraAttributes->Set("monitoring_cluster", *monitoringCluster);
            }

            return CreateYtNode(
                NYT::NObjectClient::EObjectType::MapNode,
                std::move(path),
                std::move(attributes),
                std::move(extraAttributes),
                std::move(cluster),
                *config,
                /*force*/ false,
                logCtx,
                invoker);
        })
            .AsyncVia(invoker)
            .Run();

        return future
            .Apply(BIND([
                =,
                this,
                this_ = NYT::MakeStrong(this),
                cluster = GetCluster(),
                config = GetConfig()
            ] {
                auto future = NYT::OKFuture;
                for (auto& [name, definition] : BuildYqlPipelineNodeDefinitions()) {
                    future = future.Apply(BIND([
                        =,
                        this,
                        this_ = NYT::MakeStrong(this),
                        nodePath = Join('/', path, name),
                        type = definition.Type,
                        attributes = std::move(definition.Attributes)
                    ]() mutable {
                        return CreateYtNode(
                            type,
                            std::move(nodePath),
                            NYT::NYTree::CreateEphemeralAttributes(),
                            std::move(attributes),
                            cluster,
                            *config,
                            /*force*/ false,
                            logCtx,
                            invoker);
                    }).AsyncVia(invoker));
                }
                return future;
            }).AsyncVia(invoker))
            .Apply(BIND([
                =,
                this,
                this_ = NYT::MakeStrong(this),
                cluster = GetCluster(),
                config = GetConfig()
            ] {
                bool createWorkerLogsTable = false;
                if (auto maybeWorkerWriteLogsToYT = config->_WorkerWriteLogsToYT.Get()) {
                    createWorkerLogsTable = *maybeWorkerWriteLogsToYT;
                }

                TVector<NYT::TFuture<void>> futures;

                for (auto& [table, attributes] : GetTableAttributesList(createWorkerLogsTable)) {
                    auto future = BIND([
                        =,
                        this,
                        this_ = NYT::MakeStrong(this),
                        table = std::move(table),
                        attributes = std::move(attributes)
                    ]() mutable {
                        return CreateYtNode(
                            NYT::NObjectClient::EObjectType::Table,
                            Join('/', path, table),
                            std::move(attributes),
                            NYT::NYTree::CreateEphemeralAttributes(),
                            cluster,
                            *config,
                            /*force*/ false,
                            logCtx,
                            invoker);
                    })
                        .AsyncVia(invoker)
                        .Run();

                    futures.push_back(std::move(future));
                }

                return AwaitRequests(std::move(futures));
            }).AsyncVia(invoker))
            .Apply(BIND([logCtx] {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                YQL_CLOG(INFO, ProviderYtflow)
                    << "Prepared pipeline node";
            }).AsyncVia(invoker));
    }

    TVector<std::pair<TString, NYT::NYTree::IAttributeDictionaryPtr>>
    GetTableAttributesList(bool createWorkerLogsTable)
    {
        return BuildYqlPipelineTableAttributes(createWorkerLogsTable);
    }
};

class TPipelineNodeAction
    : public TPipelineNodeActionBase<TYtMixin>
{
public:
    using TPipelineNodeActionBase<TYtMixin>::TPipelineNodeActionBase;

protected:
    TString GetPipelinePath() const override
    {
        YQL_ENSURE(!IsResultRun());

        return TConfigMixin::GetPipelinePath();
    }
};

class TResultPipelineNodeAction
    : public TPipelineNodeActionBase<TCancelableYtMixin>
{
public:
    using TPipelineNodeActionBase<TCancelableYtMixin>::TPipelineNodeActionBase;

    void Init(TExprNode::TPtr node, TContext& prepareCtx) override
    {
        TPipelineNodeActionBase<TCancelableYtMixin>::Init(std::move(node), prepareCtx);
        YQL_ENSURE(prepareCtx.RunOptions.IsResultRun());

        CleanupBackoffOptions_ = GetResultCleanupBackoffOptions(*GetConfig());
        CleanupPath_ = ::NYql::NYtflow::NPrivate::CanonizeYtPath(
            GetPipelinePath(), *GetConfig());

        const auto cluster = GetCluster();
        CleanupClient_ = GetClient(ConfigClusters->GetRealName(cluster), GetAuth(cluster));
    }

    NYT::TFuture<void> Cleanup(NYT::IInvokerPtr invoker)
    {
        YQL_ENSURE(CleanupClient_);
        return BIND(
            &TResultPipelineNodeAction::RemovePipeline,
            NYT::MakeStrong(this),
            invoker,
            NYT::TBackoffStrategy(CleanupBackoffOptions_)
        )
            .AsyncVia(invoker)
            .Run()
            .ToUncancelable();
    }

protected:
    TString GetPipelinePath() const override
    {
        return GetTemporaryPipelinePath();
    }

private:
    NYT::TFuture<void> RemovePipeline(
        NYT::IInvokerPtr invoker,
        NYT::TBackoffStrategy backoff)
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

        NYT::NApi::TRemoveNodeOptions options;
        options.Recursive = true;
        options.Force = true;
        options.Timeout = RpcTimeout;

        return CleanupClient_->RemoveNode(CleanupPath_, options)
            .Apply(BIND([
                this,
                this_ = NYT::MakeStrong(this),
                invoker,
                backoff = std::move(backoff)
            ](const NYT::TError& error) mutable {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

                if (error.IsOK()) {
                    YQL_CLOG(INFO, ProviderYtflow)
                        << "Cleaned up result pipeline " << CleanupPath_;

                    return NYT::OKFuture;
                }

                if (!error.FindMatching(NYT::NCypressClient::EErrorCode::ConcurrentTransactionLockConflict)
                    && !error.FindMatching(NYT::NCypressClient::EErrorCode::PendingLockConflict)
                ) {
                    return NYT::MakeFuture<void>(NYT::TError("Failed to clean up result pipeline %v", CleanupPath_)
                        .With(error));
                }

                if (!backoff.Next()) {
                    return NYT::MakeFuture<void>(NYT::TError("Retry limit exceeded cleaning up result pipeline %v", CleanupPath_)
                        .With(error));
                }

                YQL_CLOG(DEBUG, ProviderYtflow)
                    << "Result pipeline is locked, retrying cleanup: " << CleanupPath_;

                return NYT::NConcurrency::TDelayedExecutor::MakeDelayed(backoff.GetBackoff())
                    .Apply(BIND(
                        &TResultPipelineNodeAction::RemovePipeline,
                        this_,
                        invoker,
                        std::move(backoff)
                    ).AsyncVia(invoker));
            }).AsyncVia(invoker));
    }

private:
    NYT::TExponentialBackoffOptions CleanupBackoffOptions_;
    NYT::NApi::IClientPtr CleanupClient_;
    TString CleanupPath_;
};

template <class TMixin>
class TYtConsumersActionBase
    : public TMixin
{
public:
    using TMixin::AwaitRequests;
    using TMixin::BuildTableAttributes;
    using TMixin::ConfigClusters;
    using TMixin::CreateYtNode;
    using TMixin::GetAuth;
    using TMixin::GetClient;
    using TMixin::GetCluster;
    using TMixin::GetConfig;
    using TMixin::GetSessionId;
    using TMixin::GetYtQueueRichPath;
    using TMixin::RpcTimeout;
    using TMixin::TMixin;
    using TMixin::WrapRequest;
    using TField = typename TMixin::TField;

    void Init(TExprNode::TPtr node, TContext& prepareCtx) override
    {
        TMixin::Init(prepareCtx);

        using TQueueIdentity = std::pair<TString, TString>;
        THashSet<std::pair<TQueueIdentity, TQueueIdentity>> registrations;
        VisitPersistentSourceSettings(node, prepareCtx, [this, &registrations](const ::google::protobuf::Any& sourceSettings) {
            if (sourceSettings.Is<NProto::TYtQueueSourceMessage>()) {
                NProto::TYtQueueSourceMessage settings;
                sourceSettings.UnpackTo(&settings);
                auto consumerPath = GetYtConsumerRichPath(settings);

                bool isConsumerOnPipelineCluster =
                    ConfigClusters->GetRealName(GetCluster()) == *consumerPath.GetCluster();

                auto clusterAlias = isConsumerOnPipelineCluster
                    ? GetCluster()
                    : ConfigClusters->GetAlias(TString(*consumerPath.GetCluster()));

                ConsumerPaths.emplace(
                    std::pair(
                        TString(*consumerPath.GetCluster()),
                        TString(consumerPath.GetPath())),
                    std::move(clusterAlias));

                // Deduplicate registrations, while allowing different consumers for the same queue.
                auto queueIdentity = TQueueIdentity(
                    ConfigClusters->GetRealName(settings.GetCluster()),
                    ::NYql::NYtflow::NPrivate::CanonizeYtPath(settings.GetPath(), *GetConfig()));
                auto consumerIdentity = TQueueIdentity(
                    TString(*consumerPath.GetCluster()),
                    TString(consumerPath.GetPath()));
                if (registrations.emplace(std::move(queueIdentity), std::move(consumerIdentity)).second) {
                    YtQueueSourceSettings.push_back(std::move(settings));
                }
            }
        });
    }

    NYT::TFuture<void> Run(NYT::IInvokerPtr invoker) override
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

        YQL_CLOG(INFO, ProviderYtflow)
            << "Preparing yt consumers...";

        auto logCtx = NYql::NLog::CurrentLogContextPath();

        TVector<NYT::TFuture<void>> futures;
        for (const auto& [consumerPath, clusterAlias] : ConsumerPaths) {
            futures.push_back(
                PrepareYtConsumer(clusterAlias, consumerPath.second, invoker));
        }

        return AwaitRequests(std::move(futures)).Apply(BIND([
            =,
            this,
            this_ = NYT::MakeStrong(this)
        ] {
            TVector<NYT::TFuture<void>> futures;

            for (ssize_t index = 0; index < std::ssize(YtQueueSourceSettings); ++index) {
                auto future = BIND(
                    &TYtConsumersActionBase::RegisterYtConsumer,
                    NYT::MakeStrong(this),
                    index,
                    invoker
                )
                    .AsyncVia(invoker)
                    .Run();

                futures.push_back(std::move(future));
            }

            return AwaitRequests(std::move(futures));
        }).AsyncVia(invoker))
        .Apply(BIND([=] {
            YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

            YQL_CLOG(INFO, ProviderYtflow)
                << "Prepared yt consumers";
        }).AsyncVia(invoker));
    }

protected:
    virtual NYT::NYPath::TRichYPath GetYtConsumerRichPath(const NProto::TYtQueueSourceMessage& settings) const = 0;
    virtual bool GetYtConsumerVital() const = 0;

private:
    NYT::TFuture<void> PrepareYtConsumer(TString cluster, TString path, NYT::IInvokerPtr invoker)
    {
        auto logCtx = NYql::NLog::CurrentLogContextPath();

        return BIND([
            this,
            this_ = NYT::MakeStrong(this),
            path = std::move(path),
            cluster = std::move(cluster),
            config = GetConfig(),
            logCtx,
            invoker
        ]() mutable {
            return CreateYtNode(
                NYT::NObjectClient::EObjectType::Table,
                std::move(path),
                BuildTableAttributes(
                    {
                        TField{
                            .Name = "queue_cluster",
                            .Type = "string",
                            .IsKeyField = true,
                            .IsRequired = true
                        },
                        TField{
                            .Name = "queue_path",
                            .Type = "string",
                            .IsKeyField = true,
                            .IsRequired = true
                        },
                        TField{
                            .Name = "partition_index",
                            .Type = "uint64",
                            .IsKeyField = true,
                            .IsRequired = true
                        },
                        TField{
                            .Name = "offset",
                            .Type = "uint64",
                            .IsRequired = true
                        },
                        TField{
                            .Name = "meta",
                            .Type = "any"
                        }
                    },
                    NYT::NYTree::BuildYsonNodeFluently()
                        .BeginMap()
                            .Item("treat_as_queue_consumer").Value(true)
                        .EndMap()
                ),
                NYT::NYTree::CreateEphemeralAttributes(),
                std::move(cluster),
                *config,
                /*force*/ false,
                logCtx,
                invoker);
        })
            .AsyncVia(invoker)
            .Run();
    }

    NYT::TFuture<void> RegisterYtConsumer(ssize_t sourceIndex, NYT::IInvokerPtr invoker)
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

        const auto& settings = YtQueueSourceSettings[sourceIndex];

        auto richSourcePath = GetYtQueueRichPath(settings);
        auto richConsumerPath = GetYtConsumerRichPath(settings);

        YQL_CLOG(INFO, ProviderYtflow)
            << "Registering yt consumer " << richConsumerPath.GetPath()
            << " to queue " << richSourcePath.GetPath()
            << " ...";

        auto client = GetClient(
            TString(*richSourcePath.GetCluster()),
            GetAuth(settings.GetCluster()));

        NYT::NApi::TListQueueConsumerRegistrationsOptions listQueueConsumerRegistrationsOptions;
        listQueueConsumerRegistrationsOptions.Timeout = RpcTimeout;

        return WrapRequest(BIND([&] {
            return client->ListQueueConsumerRegistrations(
                richSourcePath,
                richConsumerPath,
                std::move(listQueueConsumerRegistrationsOptions));
        }))()
            .Apply(WrapRequest(BIND([
                this,
                this_ = NYT::MakeStrong(this),
                richSourcePath = std::move(richSourcePath),
                richConsumerPath = std::move(richConsumerPath),
                vital = GetYtConsumerVital(),
                client,
                invoker,
                logCtx = NYql::NLog::CurrentLogContextPath()
            ](
                const std::vector<NYT::NApi::TListQueueConsumerRegistrationsResult>& value
            ) {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                if (!value.empty()) {
                    YQL_CLOG(INFO, ProviderYtflow)
                        << "Skipped registration of yt consumer " << richConsumerPath.GetPath()
                        << " to queue " << richSourcePath.GetPath();

                    return NYT::OKFuture;
                }

                NYT::NApi::TRegisterQueueConsumerOptions registerQueueConsumerOptions;
                registerQueueConsumerOptions.Timeout = RpcTimeout;

                return client->RegisterQueueConsumer(
                    richSourcePath,
                    richConsumerPath,
                    vital,
                    std::move(registerQueueConsumerOptions))
                    .Apply(BIND([richSourcePath, richConsumerPath, logCtx] {
                        YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                        YQL_CLOG(INFO, ProviderYtflow)
                            << "Registered yt consumer " << richConsumerPath.GetPath()
                            << " to queue " << richSourcePath.GetPath();
                    }).AsyncVia(invoker));
            })).AsyncVia(invoker));
    }

protected:
    TVector<NProto::TYtQueueSourceMessage> YtQueueSourceSettings;
    THashMap<std::pair<TString, TString>, TString> ConsumerPaths;
};

class TYtConsumersAction
    : public TYtConsumersActionBase<TYtMixin>
{
public:
    using TYtConsumersActionBase<TYtMixin>::TYtConsumersActionBase;

protected:
    NYT::NYPath::TRichYPath GetYtConsumerRichPath(const NProto::TYtQueueSourceMessage& settings) const override
    {
        YQL_ENSURE(!IsResultRun());

        return ::NYql::NYtflow::NPrivate::MakeYtConsumerRichPath(
            *GetConfig(), *ConfigClusters, settings.GetConsumerPath());
    }

    bool GetYtConsumerVital() const override
    {
        return GetConfig()->GetYtConsumerVital();
    }
};

class TResultYtConsumersAction
    : public TYtConsumersActionBase<TCancelableYtMixin>
{
public:
    using TYtConsumersActionBase<TCancelableYtMixin>::TYtConsumersActionBase;

    NYT::TFuture<void> Cleanup(NYT::IInvokerPtr invoker)
    {
        std::vector<NYT::TFuture<void>> futures;
        for (const auto& settings : YtQueueSourceSettings) {
            auto future = BIND([
                this,
                this_ = NYT::MakeStrong(this),
                settings,
                invoker
            ] {
                auto queuePath = GetYtQueueRichPath(settings);
                auto consumerPath = GetYtConsumerRichPath(settings);

                auto client = GetClient(
                    TString(*queuePath.GetCluster()),
                    GetAuth(settings.GetCluster()));

                NYT::NApi::TListQueueConsumerRegistrationsOptions listQueueConsumerRegistrationsOptions;
                listQueueConsumerRegistrationsOptions.Timeout = RpcTimeout;

                return client->ListQueueConsumerRegistrations(
                    queuePath,
                    consumerPath,
                    std::move(listQueueConsumerRegistrationsOptions))
                    .Apply(BIND([
                        client,
                        queuePath = std::move(queuePath),
                        consumerPath = std::move(consumerPath),
                        timeout = RpcTimeout
                    ](
                        const std::vector<NYT::NApi::TListQueueConsumerRegistrationsResult>& registrations
                    ) {
                        if (registrations.empty()) {
                            return NYT::OKFuture;
                        }

                        NYT::NApi::TUnregisterQueueConsumerOptions unregisterQueueConsumerOptions;
                        unregisterQueueConsumerOptions.Timeout = timeout;

                        return client->UnregisterQueueConsumer(
                            queuePath,
                            consumerPath,
                            std::move(unregisterQueueConsumerOptions));
                    }).AsyncVia(invoker));
            })
                .AsyncVia(invoker)
                .Run();

            futures.push_back(std::move(future));
        }

        return NYT::AllSet(std::move(futures))
            .Apply(BIND([](const std::vector<NYT::TError>& errors) {
                auto result = NYT::TError("Failed to unregister temporary YT consumers");
                for (const auto& error : errors) {
                    if (!error.IsOK()) {
                        result = result.With(error);
                    }
                }

                auto resultFuture = NYT::OKFuture;
                if (!result.InnerErrors().empty()) {
                    resultFuture = NYT::MakeFuture<void>(result);
                }

                return resultFuture;
            }));
    }

protected:
    NYT::NYPath::TRichYPath GetYtConsumerRichPath(const NProto::TYtQueueSourceMessage& /*settings*/) const override
    {
        auto path = NYT::NYPath::TRichYPath(::NYql::NYtflow::NPrivate::CanonizeYtPath(
            GetResultConsumerPath(),
            *GetConfig()));

        path.SetCluster(::NYql::NYtflow::NPrivate::ResolvePipelineClusterName(
            *GetConfig(),
            *ConfigClusters));
        return path;
    }

    bool GetYtConsumerVital() const override
    {
        return false;
    }
};

class TYtProducersAction
    : public TYtMixin
{
public:
    using TYtMixin::TYtMixin;

    void Init(TExprNode::TPtr node, TContext& prepareCtx) override
    {
        TYtMixin::Init(prepareCtx);
        YQL_ENSURE(!IsResultRun());

        VisitPersistentSinkSettings(node, prepareCtx, [this](const ::google::protobuf::Any& sinkSettings) {
            if (!sinkSettings.Is<NProto::TYtQueueSinkMessage>()) {
                return;
            }

            NProto::TYtQueueSinkMessage settings;
            sinkSettings.UnpackTo(&settings);
            if (ConfigClusters->GetRealName(settings.GetCluster()) !=
                ::NYql::NYtflow::NPrivate::ResolvePipelineClusterName(
                    *GetConfig(),
                    *ConfigClusters))
            {
                auto producerPath = ::NYql::NYtflow::NPrivate::MakeYtProducerRichPath(
                    settings.GetProducerPath(),
                    ConfigClusters->GetRealName(settings.GetCluster()),
                    *GetConfig());

                ProducerPaths.emplace(
                    std::pair(
                        TString(*producerPath.GetCluster()),
                        TString(producerPath.GetPath())),
                    settings.GetCluster());
            }
        });
    }

    NYT::TFuture<void> Run(NYT::IInvokerPtr invoker) override
    {
        if (ProducerPaths.empty()) {
            return NYT::OKFuture;
        }

        YQL_LOG_CTX_ROOT_SESSION_SCOPE(GetSessionId());

        YQL_CLOG(INFO, ProviderYtflow)
            << "Preparing yt producers...";

        auto logCtx = NYql::NLog::CurrentLogContextPath();

        TVector<NYT::TFuture<void>> futures;
        for (const auto& [producerPath, clusterAlias] : ProducerPaths) {
            futures.push_back(
                PrepareYtProducer(clusterAlias, producerPath.second, invoker));
        }

        return NYT::AllSucceeded(std::move(futures))
            .Apply(BIND([=] {
                YQL_LOG_CTX_ROOT_SESSION_SCOPE(logCtx);

                YQL_CLOG(INFO, ProviderYtflow)
                    << "Prepared yt producers";
            }).AsyncVia(invoker));
    }

private:
    NYT::TFuture<void> PrepareYtProducer(TString cluster, TString path, NYT::IInvokerPtr invoker)
    {
        auto logCtx = NYql::NLog::CurrentLogContextPath();

        return BIND([
            =,
            this,
            this_ = NYT::MakeStrong(this),
            path = std::move(path),
            cluster = std::move(cluster),
            config = GetConfig()
        ]() mutable {
            return CreateYtNode(
                NYT::NObjectClient::EObjectType::Table,
                std::move(path),
                BuildTableAttributes(
                    {
                        TField{
                            .Name = "queue_cluster",
                            .Type = "string",
                            .IsKeyField = true
                        },
                        TField{
                            .Name = "queue_path",
                            .Type = "string",
                            .IsKeyField = true
                        },
                        TField{
                            .Name = "session_id",
                            .Type = "string",
                            .IsKeyField = true
                        },
                        TField{
                            .Name = "sequence_number",
                            .Type = "int64"
                        },
                        TField{
                            .Name = "epoch",
                            .Type = "int64"
                        },
                        TField{
                            .Name = "user_meta",
                            .Type = "any"
                        },
                        TField{
                            .Name = "system_meta",
                            .Type = "any"
                        }
                    },
                    NYT::NYTree::BuildYsonNodeFluently()
                        .BeginMap()
                            .Item("treat_as_queue_producer").Value(true)
                        .EndMap()
                ),
                NYT::NYTree::CreateEphemeralAttributes(),
                std::move(cluster),
                *config,
                /*force*/ false,
                logCtx,
                invoker);
        })
            .AsyncVia(invoker)
            .Run();
    }

private:
    THashMap<std::pair<TString, TString>, TString> ProducerPaths;
};

class TYtPrepareAction
    : public IAction
{
public:
    explicit TYtPrepareAction(IYtClientsCachePtr clientsCache)
        : IndependentActions{
            CreatePipelineNodeAction(clientsCache),
            CreateOutputTablesAction(clientsCache)
        }
        , DependentActions{
            CreateYtConsumersAction(clientsCache),
            CreateYtProducersAction(clientsCache)
        }
    { }

    void Init(TExprNode::TPtr node, TContext& prepareCtx) override
    {
        YQL_ENSURE(!prepareCtx.RunOptions.IsResultRun());

        for (const auto& action : IndependentActions) {
            action->Init(node, prepareCtx);
        }
        for (const auto& action : DependentActions) {
            action->Init(node, prepareCtx);
        }
    }

    NYT::TFuture<void> Run(NYT::IInvokerPtr invoker) override
    {
        return RunActions(IndependentActions, invoker)
            .Apply(BIND([
                this,
                this_ = NYT::MakeStrong(this),
                invoker
            ] {
                return RunActions(DependentActions, invoker);
            }).AsyncVia(invoker));
    }

private:
    const TVector<IActionPtr> IndependentActions;
    const TVector<IActionPtr> DependentActions;

    static NYT::TFuture<void> RunActions(const TVector<IActionPtr>& actions, NYT::IInvokerPtr invoker)
    {
        TVector<NYT::TFuture<void>> futures;
        for (const auto& action : actions) {
            futures.push_back(
                BIND([action, invoker] {
                    return action->Run(invoker);
                }).AsyncVia(invoker)
                    .Run());
        }

        return NYT::AllSucceeded(std::move(futures));
    }
};

class TResultYtPrepareAction
    : public IResultPrepareAction
    , public TCancelableAction
{
public:
    explicit TResultYtPrepareAction(IYtClientsCachePtr clientsCache)
        : PipelineNode(NYT::New<TResultPipelineNodeAction>(clientsCache))
        , Consumers(NYT::New<TResultYtConsumersAction>(clientsCache))
        , Actions{
            PipelineNode,
            CreateResultOutputTablesAction(std::move(clientsCache)),
            Consumers
        }
    { }

    void Init(TExprNode::TPtr node, TContext& prepareCtx) override
    {
        YQL_ENSURE(prepareCtx.RunOptions.IsResultRun());
        InitCancelationContext(prepareCtx.CancelationContext);

        for (const auto& action : Actions) {
            action->Init(node, prepareCtx);
        }
    }

    NYT::TFuture<void> Run(NYT::IInvokerPtr invoker) override
    {
        auto future = NYT::OKFuture;
        for (const auto& action : Actions) {
            future = future.Apply(WrapRequest(BIND([action, invoker] {
                return action->Run(invoker);
            })).AsyncVia(invoker));
        }

        return AwaitRequests({std::move(future)});
    }

    NYT::TFuture<void> Cleanup(NYT::IInvokerPtr invoker) override
    {
        return Consumers->Cleanup(invoker).Apply(BIND([pipelineNode = PipelineNode, invoker] (const NYT::TError& registrationError) {
            return pipelineNode->Cleanup(invoker).Apply(BIND([registrationError] (const NYT::TError& pipelineError) {
                if (!registrationError.IsOK() && !pipelineError.IsOK()) {
                    return NYT::MakeFuture<void>(NYT::TError("Failed to clean up temporary YT resources")
                        .With(registrationError)
                        .With(pipelineError));
                }

                auto resultFuture = NYT::OKFuture;
                if (!registrationError.IsOK()) {
                    resultFuture = NYT::MakeFuture<void>(registrationError);
                }
                if (!pipelineError.IsOK()) {
                    resultFuture = NYT::MakeFuture<void>(pipelineError);
                }

                return resultFuture;
            }));
        })
            .AsyncVia(invoker))
            .ToUncancelable();
    }

private:
    const NYT::TIntrusivePtr<TResultPipelineNodeAction> PipelineNode;
    const NYT::TIntrusivePtr<TResultYtConsumersAction> Consumers;
    const TVector<IActionPtr> Actions;
};

} // namespace NYql::NYtflow::NPrepare::NPrivate

namespace NYql::NYtflow::NPrepare {

DEFINE_REFCOUNTED_TYPE(IAction);

IActionPtr CreateYtPrepareAction(IYtClientsCachePtr clientsCache)
{
    return NYT::New<NPrivate::TYtPrepareAction>(std::move(clientsCache));
}

IResultPrepareActionPtr CreateResultYtPrepareAction(IYtClientsCachePtr clientsCache)
{
    return NYT::New<NPrivate::TResultYtPrepareAction>(std::move(clientsCache));
}

IActionPtr CreateOutputTablesAction(IYtClientsCachePtr clientsCache)
{
    return NYT::New<NPrivate::TOutputTablesAction>(std::move(clientsCache));
}

IActionPtr CreateResultOutputTablesAction(IYtClientsCachePtr clientsCache)
{
    return NYT::New<NPrivate::TResultOutputTablesAction>(std::move(clientsCache));
}

IActionPtr CreatePipelineNodeAction(IYtClientsCachePtr clientsCache)
{
    return NYT::New<NPrivate::TPipelineNodeAction>(std::move(clientsCache));
}

IActionPtr CreateResultPipelineNodeAction(IYtClientsCachePtr clientsCache)
{
    return NYT::New<NPrivate::TResultPipelineNodeAction>(std::move(clientsCache));
}

IActionPtr CreateYtConsumersAction(IYtClientsCachePtr clientsCache)
{
    return NYT::New<NPrivate::TYtConsumersAction>(std::move(clientsCache));
}

IActionPtr CreateResultYtConsumersAction(IYtClientsCachePtr clientsCache)
{
    return NYT::New<NPrivate::TResultYtConsumersAction>(std::move(clientsCache));
}

IActionPtr CreateYtProducersAction(IYtClientsCachePtr clientsCache)
{
    return NYT::New<NPrivate::TYtProducersAction>(std::move(clientsCache));
}

} // namespace NYql::NYtflow::NPrepare
