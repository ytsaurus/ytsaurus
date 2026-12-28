#include "dq_manager.h"
#include "dq_gateway_with_offloading.h"
#include "plugin.h"

#include "provider_load.h"
#include "secret_masker.h"

#include <yt/yql/plugin/config.h>
#include <yt/yql/plugin/lib/error_helpers.h>
#include <yt/yql/plugin/lib/progress_merger.h>

#include <yt/yql/providers/yt/common/yql_names.h>
#include <yt/yql/providers/yt/comp_nodes/dq/dq_yt_factory.h>
#include <yt/yql/providers/yt/gateway/native/yql_yt_native.h>
#include <yt/yql/providers/yt/lib/access_provider/full/yt_access_provider.h>
#include <yt/yql/providers/yt/lib/log/yt_logger.h>
#include <yt/yql/providers/yt/lib/res_pull/res_or_pull.h>
#include <yt/yql/providers/yt/lib/row_spec/yql_row_spec.h>
#include <yt/yql/providers/yt/lib/schema/schema.h>
#include <yt/yql/providers/yt/lib/skiff/yql_skiff_schema.h>
#include <yt/yql/providers/yt/lib/tvm_client/full/tvm_client.h>
#include <yt/yql/providers/yt/lib/yt_download/yt_download.h>
#include <yt/yql/providers/yt/lib/yt_url_lister/yt_url_lister.h>
#include <yt/yql/providers/yt/provider/yql_yt_provider.h>

#include <yt/yql/library/token_resolver/yt_token_resolver.h>

#include <yql/essentials/parser/pg_wrapper/interface/comp_factory.h>

#include <yql/essentials/providers/common/codec/yql_codec_type_flags.h>
#include <yql/essentials/providers/common/codec/yql_codec.h>
#include <yql/essentials/providers/common/comp_nodes/yql_factory.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/providers/common/proto/static_gateways_config.pb.h>
#include <yql/essentials/providers/common/gateways_utils/gateways_utils.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>

#include <yt/yql/providers/dq/common/yql_dq_clique.h>
#include <contrib/ydb/library/yql/providers/dq/provider/yql_dq_gateway.h>
#include <yt/yql/providers/dq/gateway/yql_dq_gateway_factory.h>
#include <contrib/ydb/library/yql/providers/dq/provider/yql_dq_provider.h>
#include <contrib/ydb/library/yql/providers/dq/provider/yql_dq_state.h>
#include <contrib/ydb/library/yql/providers/dq/provider/exec/yql_dq_exectransformer.h>
#include <contrib/ydb/library/yql/providers/dq/helper/yql_dq_helper_impl.h>
#include <yt/yql/providers/dq/clique/yql_dq_clique_routing_gateway.h>
#include <yt/yql/providers/dq/global_worker_manager/dq_gateway_with_uploader.h>

#include <yql/essentials/ast/yql_expr.h>
#include <contrib/ydb/library/yql/dq/comp_nodes/yql_common_dq_factory.h>
#include <contrib/ydb/library/yql/dq/opt/dq_opt_join_cbo_factory.h>
#include <yql/essentials/core/facade/yql_facade.h>
#include <yql/essentials/core/file_storage/impl/file_storage.h>
#include <yql/essentials/core/file_storage/proto/file_storage.pb.h>
#include <yql/essentials/core/services/mounts/yql_mounts.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/url_preprocessing/url_preprocessing.h>
#include <yql/essentials/core/yql_library_compiler.h>
#include <yql/essentials/core/yql_type_helpers.h>
#include <yql/essentials/core/url_lister/url_lister_manager.h>

#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/utils/backtrace/backtrace.h>
#include <yql/essentials/utils/log/context.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/sql/v1/translation/sql.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4_ansi/proto_parser.h>
#include <yql/essentials/parser/pg_wrapper/interface/parser.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/concurrency/coroutine.h>
#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/library/program/config.h>
#include <yt/yt/library/program/helpers.h>

#include <yt/cpp/mapreduce/interface/config.h>
#include <yt/cpp/mapreduce/interface/logging/logger.h>

#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/yson/protobuf_interop.h>

#include <library/cpp/yt/system/rw_spin_lock.h>

#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/yson/parser.h>
#include <library/cpp/yson/writer.h>

#include <library/cpp/digest/md5/md5.h>

#include <library/cpp/resource/resource.h>

#include <util/datetime/base.h>

#include <util/folder/path.h>

#include <util/stream/file.h>

#include <util/string/builder.h>

#include <util/generic/ptr.h>
#include <util/system/env.h>
#include <util/system/fs.h>
#include <util/thread/pool.h>

namespace NYT::NYqlPlugin {
namespace NNative {

using namespace NYson;
using namespace NKikimr::NMiniKQL;

static const TString YqlAgent = "yql_agent";

////////////////////////////////////////////////////////////////////////////////

std::optional<TString> MaybeToOptional(const TMaybe<TString>& maybeStr)
{
    if (!maybeStr) {
        return std::nullopt;
    }
    return *maybeStr;
};

TString CalculateMD5Checksum(const TString& filename)
{
    if (GetEnv("YT_LOCAL") == "1") {
        return MD5::Calc(filename);
    }

    return MD5::File(filename);
}

////////////////////////////////////////////////////////////////////////////////

struct TQueryRepresentations
    : public TRefCounted
{
    std::optional<TString> Plan;
    std::optional<TString> Ast;
    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, ReprSpinLock);
};
DECLARE_REFCOUNTED_TYPE(TQueryRepresentations)
DEFINE_REFCOUNTED_TYPE(TQueryRepresentations)

////////////////////////////////////////////////////////////////////////////////

class TQueryPipelineConfigurator
    : public NYql::IPipelineConfigurator
    , public TRefCounted
{
public:
    const TQueryRepresentationsPtr Repr;

    TQueryPipelineConfigurator(NYql::TProgramPtr program)
        : Repr(New<TQueryRepresentations>())
        , Program_(std::move(program))
    { }

    void AfterCreate(NYql::TTransformationPipeline* /*pipeline*/) const override
    { }

    void AfterTypeAnnotation(NYql::TTransformationPipeline* /*pipeline*/) const override
    { }

    void AfterOptimize(NYql::TTransformationPipeline* pipeline) const override
    {
        auto transformer = [this](NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& /*ctx*/) {
            output = input;

            auto guard = WriterGuard(Repr->ReprSpinLock);
            Repr->Plan = MaybeToOptional(Program_->GetQueryPlan());
            Repr->Ast = MaybeToOptional(Program_->GetQueryAst());

            return NYql::IGraphTransformer::TStatus::Ok;
        };

        pipeline->Add(NYql::CreateFunctorTransformer(transformer), "PlanAndAstOutput");
    }

private:
    NYql::TProgramPtr Program_;
};
DECLARE_REFCOUNTED_TYPE(TQueryPipelineConfigurator)
DEFINE_REFCOUNTED_TYPE(TQueryPipelineConfigurator)

////////////////////////////////////////////////////////////////////////////////

struct TDynamicConfig
    : public TRefCounted
{
    NYql::TGatewaysConfig GatewaysConfig;
    THashMap<TString, TString> Clusters;
    THashMap<TString, TString> ClusterAddresses;
    std::optional<TString> DefaultCluster;
    NYql::TExprContext ExprContext;
    NYql::IModuleResolver::TPtr ModuleResolver;
};
DECLARE_REFCOUNTED_TYPE(TDynamicConfig)
DEFINE_REFCOUNTED_TYPE(TDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

enum class EAbortState
{
    Pending,
    Started,
    Finished
};

struct TActiveQueryConfig
    : public TRefCounted
{
    TActiveQueryConfig(
        TDynamicConfigPtr dynamicConfig,
        std::optional<TString> defaultCluster)
        : DynamicConfig(std::move(dynamicConfig))
        , DefaultCluster(std::move(defaultCluster))
    { }

    // Store shared data for TProgram after dyn config changing.
    TDynamicConfigPtr DynamicConfig;

    std::optional<TString> DefaultCluster;
};
DECLARE_REFCOUNTED_TYPE(TActiveQueryConfig)
using TConstActiveQueryConfigPtr = TIntrusivePtr<const TActiveQueryConfig>;
DEFINE_REFCOUNTED_TYPE(TActiveQueryConfig)

struct TActiveQuery
{
    using TConfig = TActiveQueryConfig;

    TConstActiveQueryConfigPtr Config;

    NYql::TProgramFactoryPtr ProgramFactory;

    NYql::TProgramPtr Program;

    bool Started = false;
    bool Compiled = false;
    bool ExecutionStarted = false;
    bool Finished = false;

    std::optional<EAbortState> AbortState;

    TProgressMerger ProgressMerger;
    TQueryPipelineConfiguratorPtr PipelineConfigurator;
    std::optional<TString> Plan;
    std::optional<TString> Ast;
};

////////////////////////////////////////////////////////////////////////////////

class TSkiffConverter
    : public ISkiffConverter
{
public:
    TString ConvertNodeToSkiff(
        const TDqStatePtr state,
        const IDataProvider::TFillSettings& fillSettings,
        const NYT::TNode& rowSpec,
        const NYT::TNode& item,
        const TVector<TString>& columns) override
    {
        TMemoryUsageHolder memInfo("DqResOrPull");
        TScopedAlloc alloc(__LOCATION__);
        THolderFactory holderFactory(alloc.Ref(), memInfo, state->FunctionRegistry);
        TTypeEnvironment env(alloc);
        NYql::NCommon::TCodecContext codecCtx(env, &holderFactory);

        auto skiffBuilder = MakeHolder<TSkiffExecuteResOrPull>(fillSettings.RowsLimitPerWrite, fillSettings.AllResultsBytesLimit, codecCtx, holderFactory, rowSpec, state->TypeCtx->OptLLVM.GetOrElse("OFF"), columns);
        if (item.IsList()) {
            skiffBuilder->SetListResult();
            for (auto& node : item.AsList()) {
                skiffBuilder->WriteNext(node);
            }
        } else {
            skiffBuilder->WriteNext(item);
        }

        return skiffBuilder->Finish();
    }

    TYtType ParseYTType(const TExprNode& node, TExprContext& ctx, const TMaybe<NYql::TColumnOrder>& columns) override
    {
        const auto sequenceItemType = GetSequenceItemType(node.Pos(), node.GetTypeAnn(), false, ctx);

        auto rowSpecInfo = MakeIntrusive<TYqlRowSpecInfo>();
        rowSpecInfo->SetType(sequenceItemType->Cast<TStructExprType>(), NTCF_ALL);
        rowSpecInfo->SetColumnOrder(columns);

        NYT::TNode tableSpec = NYT::TNode::CreateMap();
        rowSpecInfo->FillCodecNode(tableSpec[YqlRowSpecAttribute]);

        auto resultYTType = NodeToYsonString(RowSpecToYTSchema(tableSpec[YqlRowSpecAttribute], NTCF_ALL).ToNode());
        auto resultRowSpec = NYT::TNode::CreateMap()(TString{YqlIOSpecTables}, NYT::TNode::CreateList().Add(tableSpec));
        auto resultSkiffType = NodeToYsonString(TablesSpecToOutputSkiff(resultRowSpec));

        return {
            .Type = resultYTType,
            .SkiffType = resultSkiffType,
            .RowSpec = resultRowSpec
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

namespace {

void MergeRepeatedFields(google::protobuf::Message& message);

void MergeRepeatedFields(google::protobuf::Message& message, const google::protobuf::FieldDescriptor& field)
{
    const auto fieldMessageType = field.message_type();
    if (!fieldMessageType) {
        // Plain field - nothing to merge.
        return;
    }

    const auto reflection = message.GetReflection();
    if (!field.is_repeated()) {
        if (reflection->HasField(message, &field)) {
            const auto submessage = reflection->MutableMessage(&message, &field);
            MergeRepeatedFields(*submessage);
        }
        return;
    }

    const auto nameField = fieldMessageType->FindFieldByName("Name");
    if (!nameField || nameField->type() != google::protobuf::FieldDescriptor::TYPE_STRING) {
        // Skip messages without 'string Name' field.
        return;
    }

    const int repeatedCount = reflection->FieldSize(message, &field);
    if (!repeatedCount) {
        return;
    }

    THashMap<TString, int> map;
    for (int i = 0; i < repeatedCount; ++i) {
        const auto& nextMessage = reflection->GetRepeatedMessage(message, &field, i);
        const TString name = nextMessage.GetReflection()->GetString(nextMessage, nameField);
        const auto it = map.find(name);
        if (it != map.end()) {
            const auto uniqueMessage = reflection->MutableRepeatedMessage(&message, &field, it->second);
            uniqueMessage->MergeFrom(nextMessage);
            // Could have more repeated submessages with 'Name', so we need to merge them too.
            MergeRepeatedFields(*uniqueMessage);
        } else {
            const int unique = map.ysize();
            if (unique != i) {
                // Move first values with unique names to the left (leave removed ones on the right).
                reflection->SwapElements(&message, &field, unique, i);
            }
            map[name] = unique;
        }
    }
    for (int i = map.ysize(); i < repeatedCount; ++i) {
        reflection->RemoveLast(&message, &field);
    }
}

void MergeRepeatedFields(google::protobuf::Message& message)
{
    const auto description = message.GetDescriptor();
    for (int i = 0; i < description->field_count(); ++i) {
        const auto field = description->field(i);
        MergeRepeatedFields(message, *field);
    }
}

void MergeGatewaysConfig(NYql::TGatewaysConfig& target, const NYql::TGatewaysConfig& source)
{
    target.MergeFrom(source);
    MergeRepeatedFields(target);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TYqlPlugin
    : public IYqlPlugin
{
public:
    TYqlPlugin(TYqlNativePluginOptions options)
        : DqManagerConfig_(options.DqManagerConfig ? NYTree::ConvertTo<TDqManagerConfigPtr>(options.DqManagerConfig) : nullptr)
        , StartDqManager_(options.StartDqManager)
        , EnableClique_(options.EnableClique)
    {
        try {
            if (StartDqManager_) {
                if (!DqManagerConfig_) {
                    ythrow yexception() << "DQ manager cannot be started without DQ manager config";
                }
                if (DqManagerConfig_->YtBackends.empty()) {
                    ythrow yexception() << "DQ manager cannot be started without YT backends";
                }
            }

            NYql::NLog::InitLogger(std::move(options.LogBackend));

            auto& logger = NYql::NLog::YqlLogger();

            logger.SetDefaultPriority(ELogPriority::TLOG_DEBUG);
            for (int i = 0; i < NYql::NLog::TComponentHelpers::ToInt(NYql::NLog::EComponent::MaxValue); ++i) {
                logger.SetComponentLevel(NYql::NLog::EComponent(i), NYql::NLog::ELevel::DEBUG);
            }

            NYql::SetYtLoggerGlobalBackend(NYT::ILogger::ELevel::DEBUG);
            if (NYT::TConfig::Get()->Prefix.empty()) {
                NYT::TConfig::Get()->Prefix = "//";
            }

            NYson::TProtobufWriterOptions protobufWriterOptions;
            protobufWriterOptions.ConvertSnakeToCamelCase = true;

            auto* gatewayDqConfig = GatewaysConfigInitial_.MutableDq();
            if (DqManagerConfig_) {
                gatewayDqConfig->ParseFromStringOrThrow(NYson::YsonStringToProto(
                    options.DqGatewayConfig,
                    NYson::ReflectProtobufMessageType<NYql::TDqGatewayConfig>(),
                    protobufWriterOptions));

                DqGatewayOffloadThreadPool_ = MakeHolder<TThreadPool>();
            }

            auto* gatewayYtConfig = GatewaysConfigInitial_.MutableYt();
            gatewayYtConfig->ParseFromStringOrThrow(NYson::YsonStringToProto(
                options.GatewayConfig,
                NYson::ReflectProtobufMessageType<NYql::TYtGatewayConfig>(),
                protobufWriterOptions));

            auto* gatewayYtflowConfig = GatewaysConfigInitial_.MutableYtflow();
            gatewayYtflowConfig->ParseFromStringOrThrow(NYson::YsonStringToProto(
                options.YtflowGatewayConfig,
                NYson::ReflectProtobufMessageType<NYql::TYtflowGatewayConfig>(),
                protobufWriterOptions));

            auto* gatewayPqConfig = GatewaysConfigInitial_.MutablePq();
            gatewayPqConfig->ParseFromStringOrThrow(NYson::YsonStringToProto(
                options.PqGatewayConfig,
                NYson::ReflectProtobufMessageType<NYql::TPqGatewayConfig>(),
                protobufWriterOptions));

            auto* gatewaySolomonConfig = GatewaysConfigInitial_.MutableSolomon();
            gatewaySolomonConfig->ParseFromStringOrThrow(NYson::YsonStringToProto(
                options.SolomonGatewayConfig,
                NYson::ReflectProtobufMessageType<NYql::TSolomonGatewayConfig>(),
                protobufWriterOptions));

            // TODO(aneporada): Add static gatewaays config to TYqlNativePluginOptions
            SyncWithStaticGateways(StaticGatewaysConfig_, GatewaysConfigInitial_);

            YtClusters_ = MakeIntrusive<TConfigClusters>(GatewaysConfigInitial_.GetYt());

            NYql::TFileStorageConfig fileStorageConfig;
            fileStorageConfig.ParseFromStringOrThrow(NYson::YsonStringToProto(
                options.FileStorageConfig,
                NYson::ReflectProtobufMessageType<NYql::TFileStorageConfig>(),
                protobufWriterOptions));

            FileStorage_ = WithAsync(CreateFileStorage(fileStorageConfig, {MakeYtDownloader(fileStorageConfig, YtClusters_)}));

            NYql::TYtTvmConfig tvmConfig;
            tvmConfig.ParseFromStringOrThrow(NYson::YsonStringToProto(
                options.TvmConfig,
                NYson::ReflectProtobufMessageType<NYql::TYtTvmConfig>(),
                protobufWriterOptions));

            TvmClient_ = CreateTvmClient(tvmConfig);

            NYql::TYtAccessProviderConfig ytAccessProviderConfig;
            ytAccessProviderConfig.ParseFromStringOrThrow(NYson::YsonStringToProto(
                options.YtAccessProviderConfig,
                NYson::ReflectProtobufMessageType<NYql::TYtAccessProviderConfig>(),
                protobufWriterOptions));

            YtAccessProvider_ = CreateYtAccessProvider(TvmClient_, ytAccessProviderConfig);

            NYql::TYtTokenResolverConfig ytTokenResolverConfig;
            if (options.YtTokenResolverConfig) {
                ytTokenResolverConfig.ParseFromStringOrThrow(NYson::YsonStringToProto(
                    options.YtTokenResolverConfig,
                    NYson::ReflectProtobufMessageType<NYql::TYtTokenResolverConfig>(),
                    protobufWriterOptions));
            }

            YtTokenResolver_ = NYql::CreateYtTokenResolver(ytTokenResolverConfig);

            FuncRegistry_ = NKikimr::NMiniKQL::CreateFunctionRegistry(
                NKikimr::NMiniKQL::CreateBuiltinRegistry())->Clone();
            const NKikimr::NMiniKQL::TUdfModuleRemappings emptyRemappings;
            FuncRegistry_->SetBackTraceCallback(&NYql::NBacktrace::KikimrBackTrace);

            auto* staticGatewayYtConfig = StaticGatewaysConfig_.MutableYt();
            staticGatewayYtConfig->SetMrJobBinMd5(CalculateMD5Checksum(staticGatewayYtConfig->GetMrJobBin()));
            for (auto& entry : *staticGatewayYtConfig->MutableMrJobBinaries()) {
                auto& binary = *entry.MutableBinary();
                binary.SetMd5(CalculateMD5Checksum(binary.GetFile()));
            }
            YQL_LOG(DEBUG) <<  "SetMrJobBinMd5 ready";

            TVector<TString> udfPaths;
            NKikimr::NMiniKQL::FindUdfsInDir(staticGatewayYtConfig->GetMrJobUdfsDir(), &udfPaths);
            for (const auto& path : udfPaths) {
                ui32 flags = 0;
                // System Python UDFs are not used locally so we only need types.
                if (path.Contains("systempython") && path.Contains(TString("udf") + MKQL_UDF_LIB_SUFFIX)) {
                    flags |= NUdf::IRegistrator::TFlags::TypesOnly;
                }
                FuncRegistry_->LoadUdfs(path, emptyRemappings, flags);
                if (DqManagerConfig_) {
                    DqManagerConfig_->UdfsWithMd5.emplace(path, CalculateMD5Checksum(path));
                }
            }
            staticGatewayYtConfig->ClearMrJobUdfsDir();
            NKikimr::NMiniKQL::TUdfModulePathsMap systemModules;
            for (const auto& m : FuncRegistry_->GetAllModuleNames()) {
                TMaybe<TString> path = FuncRegistry_->FindUdfPath(m);
                if (!path) {
                    YQL_LOG(FATAL) << "Unable to detect UDF path for module " << m;
                    exit(1);
                }
                systemModules.emplace(m, *path);
            }
            FuncRegistry_->SetSystemModulePaths(systemModules);

            if (DqManagerConfig_ && !DqManagerConfig_->YtBackends.empty()) {
                DqManagerConfig_->FileStorage = FileStorage_;
                DqManager_ = New<TDqManager>(DqManagerConfig_, options.DqProfiler);
            }

            LoadYqlDefaultMounts(UserDataTable_);

            const auto libraries = NYTree::ConvertTo<THashMap<TString, TString>>(options.Libraries);
            TVector<NYql::NUserData::TUserData> userData;
            userData.reserve(libraries.size());
            for (const auto& [module, path] : libraries) {
                userData.emplace_back(NYql::NUserData::EType::LIBRARY, NYql::NUserData::EDisposition::FILESYSTEM, path, path);
                Modules_[to_lower(module)] = path;

                auto& block = UserDataTable_[TUserDataKey::File(path)];
                block.Data = path;
                block.Type = EUserDataType::PATH;
                block.Usage.Set(EUserDataBlockUsage::Library, true);
            }

            NYql::NUserData::TUserData::UserDataToLibraries(userData, Modules_);

            OperationAttributes_ = options.OperationAttributes;

            if (options.YTTokenPath) {
                TFsPath path(options.YTTokenPath);
                YqlAgentToken_ = TIFStream(path).ReadAll();
            } else if (!NYT::TConfig::Get()->Token.empty()) {
                YqlAgentToken_ = NYT::TConfig::Get()->Token;
            }

            // do not use token from .yt/token or env in queries
            NYT::TConfig::Get()->Token = {};

            TLangVersionBuffer buf;
            TStringBuf versionStringBuf;

            DefaultYqlApiLangVersion_ = MinLangVersion;
            FormatLangVersion(DefaultYqlApiLangVersion_, buf, versionStringBuf);
            YQL_LOG(INFO) << Format("Default YQL version for API and CLI is set (Version: %v)", versionStringBuf);

            auto initialDynamicConfig = New<TYqlPluginDynamicConfig>();
            initialDynamicConfig->Load(NYTree::ConvertToNode(options.InitialDynamicConfig));
            YT_VERIFY(initialDynamicConfig->MaxSupportedYqlVersion);

            OnDynamicConfigChanged(std::move(initialDynamicConfig));
            MaxYqlLangVersionInitial_ = MaxYqlLangVersion_;

        } catch (const std::exception& ex) {
            // NB: YQL_LOG may be not initialized yet (for example, during singletons config parse),
            // so we use std::cerr instead of it.
            std::cerr << "Unexpected exception while initializing YQL plugin: " << ex.what() << std::endl;
            exit(1);
        }
        YQL_LOG(INFO) << "YQL plugin initialized";
    }

    ~TYqlPlugin() override
    {
        if (DqGateway_) {
            DqGateway_->Stop();
            DqGateway_.Reset();
        }
    }

    void Start() override
    {
        if (DqManager_ && StartDqManager_) {
            DqManager_->Start();
        }
        if (DqGatewayOffloadThreadPool_) {
            // This pool is required for all DQ queries
            DqGatewayOffloadThreadPool_->Start(1);
        }
        InitializeDqGateway();
    }

    TClustersResult GuardedGetUsedClusters(
        TQueryId queryId,
        TUserContext userContext,
        TString queryText,
        TYsonString settings,
        std::vector<TQueryFile> files)
    {
        const auto queryConfig = GetQueryConfig(queryId);
        const auto& dynamicConfig = queryConfig->DynamicConfig;
        auto fictionalQueryId = TQueryId::Create();
        auto factory = CreateProgramFactory(fictionalQueryId, *dynamicConfig, userContext);
        auto program = factory->Create("-memory-", queryText, ToString(fictionalQueryId));

        program->AddCredentials({
            {"default_yt", NYql::TCredential("yt", "", YqlAgentToken_)},
            {"default_ytflow", NYql::TCredential("ytflow", "", YqlAgentToken_)}
        });

        program->SetOperationAttrsYson(PatchQueryAttributes(OperationAttributes_, settings));

        auto ysonSettings = NodeFromYsonString(settings.ToString()).AsMap();

        SetProgramYqlVersion(program, ysonSettings);

        auto userDataTable = FilesToUserTable(files);
        program->AddUserDataTable(userDataTable);

        NSQLTranslation::TTranslationSettings sqlSettings;
        sqlSettings.ClusterMapping = dynamicConfig->Clusters;
        sqlSettings.ModuleMapping = Modules_;
        if (queryConfig->DefaultCluster) {
            sqlSettings.DefaultCluster = *queryConfig->DefaultCluster;
        }
        sqlSettings.SyntaxVersion = 1;
        sqlSettings.V0Behavior = NSQLTranslation::EV0Behavior::Disable;
        for (const auto& flag : dynamicConfig->GatewaysConfig.GetSqlCore().GetTranslationFlags()) {
            sqlSettings.Flags.insert(flag);
        }

        if (!program->ParseSql(sqlSettings)) {
            return TClustersResult{
                .YsonError = IssuesToYtErrorYson(program->Issues()),
            };
        }

        if (!program->Compile(YqlAgent)) {
            return TClustersResult{
                .YsonError = IssuesToYtErrorYson(program->Issues()),
            };
        }

        auto usedClusters = program->GetUsedClusters();
        if (!usedClusters) {
            return TClustersResult{
                .YsonError = MessageToYtErrorYson("Can't get clusters from query"),
            };
        }

        // Default cluster for execution. It may differ from default cluster for user artifacts
        if (dynamicConfig->DefaultCluster) {
            usedClusters->insert(*dynamicConfig->DefaultCluster);
        }

        // Default cluster for user artifacts.
        if (queryConfig->DefaultCluster) {
            usedClusters->insert(*queryConfig->DefaultCluster);
        }

        const auto& clusterAddresses = dynamicConfig->ClusterAddresses;
        std::vector<std::pair<TString, TString>> clustersList;
        clustersList.reserve(usedClusters->size());
        for (const auto& cluster : *usedClusters) {
            clustersList.emplace_back(cluster, clusterAddresses.Value(cluster, TString()));
        }

        return TClustersResult{
            .Clusters = std::move(clustersList),
            .DefaultCluster = queryConfig->DefaultCluster,
        };
    }

    TQueryResult GuardedRun(
        TQueryId queryId,
        TUserContext userContext,
        TString queryIdentityToken,
        TYsonString credentialsStr,
        TString queryText,
        TYsonString settings,
        std::vector<TQueryFile> files,
        int executeMode,
        NYqlClient::EQueryType queryType)
    {
        if (queryType != NYqlClient::EQueryType::Regular) {
            return TQueryResult{
                .YsonError = MessageToYtErrorYson(
                    Format("Unsupported query type: %v", queryType)),
            };
        }

        const auto queryConfig = GetQueryConfig(queryId);
        const auto& dynamicConfig = queryConfig->DynamicConfig;
        auto factory = CreateProgramFactory(queryId, *dynamicConfig, userContext);
        factory->SetUrlListerManager(MakeUrlListerManager({
            MakeYtUrlLister(MakeIntrusive<TConfigClusters>(dynamicConfig->GatewaysConfig.GetYt()))
        }));
        auto [program, sqlSettings] = CreateProgramAndSqlSettingsFromParameters(
            queryId,
            queryText,
            settings,
            credentialsStr,
            queryIdentityToken,
            *queryConfig,
            factory);

        auto pipelineConfigurator = New<TQueryPipelineConfigurator>(program);
        {
            auto guard = WriterGuard(ProgressSpinLock_);

            auto& activeQuery = GetActiveQuery(queryId);
            YT_VERIFY(!activeQuery.Started);
            YT_VERIFY(!activeQuery.Program);

            activeQuery.ProgramFactory = factory;
            activeQuery.Program = program;
            activeQuery.PipelineConfigurator = pipelineConfigurator;
            activeQuery.Started = true;
        }

        auto userDataTable = FilesToUserTable(files);
        program->AddUserDataTable(userDataTable);

        auto queryRepr = pipelineConfigurator->Repr;
        program->SetProgressWriter([queryRepr, queryId, this] (const NYql::TOperationProgress& progress) {
            std::optional<TString> plan;
            std::optional<TString> ast;
            {
                auto guard = ReaderGuard(queryRepr->ReprSpinLock);
                plan.swap(queryRepr->Plan);
                ast.swap(queryRepr->Ast);
            }

            auto guard = WriterGuard(ProgressSpinLock_);
            if (auto* activeQuery = GetActiveQueryPtr(queryId)) {
                activeQuery->ProgressMerger.MergeWith(progress);
                if (plan) {
                    activeQuery->Plan.swap(plan);
                }

                if (ast) {
                    activeQuery->Ast.swap(ast);
                }
            }
        });

        if (DqManager_) {
            sqlSettings.DqDefaultAuto = NSQLTranslation::ISqlFeaturePolicy::MakeAlwaysAllow();
        }

        program->SetOperationId(ToString(queryId));
        program->SetOperationUrl(sqlSettings.DefaultCluster);
        program->SetAuthenticatedUser(userContext.User);
        program->SetIsAgent(userContext.IsAgent());
        if (auto owner = userContext.GetAgentOwner()) {
            program->SetAgentOwner(*owner);
        }

        auto settingsMap = NodeFromYsonString(settings.ToString()).AsMap();
        if (auto parameters = settingsMap.FindPtr("declared_parameters")) {
            program->SetParametersYson(parameters->AsString());
        }

        if (!program->ParseSql(sqlSettings)) {
            return TQueryResult{
                .YsonError = IssuesToYtErrorYson(program->Issues()),
            };
        }

        if (!program->Compile(userContext.User)) {
            return TQueryResult{
                .YsonError = IssuesToYtErrorYson(program->Issues()),
            };
        }

        {
            auto guard = WriterGuard(ProgressSpinLock_);

            auto& activeQuery = GetActiveQuery(queryId);
            activeQuery.Compiled = true;
        }

        ::NThreading::TFuture<NYql::TProgram::TStatus> futureStatus;

        // NYT::NYqlClient::EExecuteMode (yt/yt/ytlib/yql_client/public.h)
        switch (executeMode) {
        case 0: // Validate.
            futureStatus = program->ValidateAsync(userContext.User, nullptr);
            break;
        case 1: // Optimize.
            futureStatus = program->OptimizeAsyncWithConfig(userContext.User, *pipelineConfigurator);
            break;
        case 2: // Run.
            futureStatus = program->RunAsyncWithConfig(userContext.User, *pipelineConfigurator);
            break;
        default: // Unknown.
            return TQueryResult{
                .YsonError = MessageToYtErrorYson(
                    Format("Unknown execution mode: %v", executeMode)),
            };
        }

        std::optional<EAbortState> abortState;

        {
            auto guard = WriterGuard(ProgressSpinLock_);

            auto& activeQuery = GetActiveQuery(queryId);
            activeQuery.ExecutionStarted = true;
            abortState = activeQuery.AbortState;
        }

        if (abortState) {
            auto abortQueryResult = DoAbort(std::move(queryId), std::move(program));
            return TQueryResult{
                .YsonError = abortQueryResult.YsonError,
            };
        }

        auto status = WaitExecution(program, futureStatus);

        if (status == NYql::TProgram::TStatus::Error) {
            return TQueryResult{
                .YsonError = IssuesToYtErrorYson(program->Issues()),
            };
        }

        TStringStream result;
        if (program->HasResults()) {
            ::NYson::TYsonWriter yson(&result, EYsonFormat::Binary);
            yson.OnBeginList();
            for (const auto& result : program->Results()) {
                yson.OnListItem();
                yson.OnRaw(result);
            }
            yson.OnEndList();
        }

        TString progress;

        {
            auto guard = WriterGuard(ProgressSpinLock_);

            auto& activeQuery = GetActiveQuery(queryId);
            progress = activeQuery.ProgressMerger.ToYsonString();
        }

        YQL_LOG(DEBUG) << "Query " << ToString(queryId) << " finished successfully";

        return {
            .YsonResult = result.Empty() ? std::nullopt : std::make_optional(result.Str()),
            .Plan = MaybeToOptional(program->GetQueryPlan()),
            .Statistics = MaybeToOptional(program->GetStatistics()),
            .TaskInfo = MaybeToOptional(program->GetTasksInfo()),
            .Ast = MaybeToOptional(program->GetQueryAst()),
            .YsonIssues = program->Issues().Empty() ? std::nullopt : std::make_optional(IssuesToYtErrorYson(program->Issues())),
        };
    }

    TGetDeclaredParametersInfoResult GetDeclaredParametersInfo(
        TQueryId queryId,
        TUserContext userContext,
        TString queryIdentityToken,
        TString queryText,
        TYsonString settingsStr,
        TYsonString credentialsStr) override
    {
        const auto queryConfig = GetQueryConfig(queryId);
        const auto& dynamicConfig = queryConfig->DynamicConfig;
        auto factory = CreateProgramFactory(queryId, *dynamicConfig, userContext);
        auto [program, sqlSettings] = CreateProgramAndSqlSettingsFromParameters(
            queryId,
            queryText,
            settingsStr,
            credentialsStr,
            queryIdentityToken,
            *queryConfig,
            factory);

        if (!program->ParseSql(sqlSettings)) {
            ythrow yexception() << IssuesToYtErrorYson(program->Issues());
        }

        if (!program->Compile(userContext.User, true)) {
            ythrow yexception() << IssuesToYtErrorYson(program->Issues());
        }

        if (!program->ExtractQueryParametersMetadata()) {
            ythrow yexception() << IssuesToYtErrorYson(program->Issues());
        }

        return TGetDeclaredParametersInfoResult{
            .YsonParameters = program->GetExtractedQueryParametersMetadataYson(),
        };
    }

    TClustersResult GetUsedClusters(
        TQueryId queryId,
        TUserContext userContext,
        TString queryText,
        TYsonString settings,
        std::vector<TQueryFile> files) noexcept override
    {
        TClustersResult result;

        auto coroutine = NConcurrency::TCoroutine<void()>(
            BIND([&](NConcurrency::TCoroutine<void()>& /*self*/){
                try {
                    result = GuardedGetUsedClusters(queryId, std::move(userContext), queryText, settings, files);
                } catch (const std::exception& ex) {
                    result = TClustersResult{
                        .YsonError = MessageToYtErrorYson(ex.what()),
                    };
                }
            }),
            NConcurrency::EExecutionStackKind::Large);

        coroutine.Run();
        YT_VERIFY(coroutine.IsCompleted());

        return result;
    }

    TClustersResult GetClustersInfo(TQueryId queryId) noexcept override
    {
        try {
            const auto queryConfig = GetQueryConfig(queryId);
            const auto& dynamicConfig = queryConfig->DynamicConfig;
            std::vector<std::pair<TString, TString>> clusters;
            clusters.reserve(dynamicConfig->ClusterAddresses.size());
            for (const auto& [name, address] : dynamicConfig->ClusterAddresses) {
                clusters.emplace_back(name, address);
            }
            return TClustersResult{
                .Clusters = std::move(clusters),
                .DefaultCluster = queryConfig->DefaultCluster,
            };
        } catch (const std::exception& ex) {
            return TClustersResult{
                .YsonError = MessageToYtErrorYson(ex.what()),
            };
        }
    }

    TQueryResult Run(
        TQueryId queryId,
        TUserContext userContext,
        TString queryIdentityToken,
        TYsonString credentials,
        TString queryText,
        TYsonString settings,
        std::vector<TQueryFile> files,
        int executeMode,
        NYqlClient::EQueryType queryType) noexcept override
    {
        TQueryResult result;

        auto coroutine = NConcurrency::TCoroutine<void()>(
            BIND([&](NConcurrency::TCoroutine<void()>& /*self*/){
                auto finalCleaning = Finally([&] {
                    auto guard = WriterGuard(ProgressSpinLock_);

                    auto& activeQuery = GetActiveQuery(queryId);
                    // The final response must carry progress even when execution fails;
                    // otherwise the query tracker retains the last polled snapshot.
                    if (result.YsonError) {
                        activeQuery.ProgressMerger.AbortAllUnfinishedNodes();
                    }
                    result.Progress = activeQuery.ProgressMerger.ToYsonString();
                    if (!result.Plan) {
                        result.Plan = activeQuery.Plan;
                    }
                    if (!result.Ast) {
                        result.Ast = activeQuery.Ast;
                    }
                    activeQuery.Finished = true;

                    YQL_LOG(DEBUG) << "Query " << ToString(queryId) << " finished";
                });

                try {
                    result = GuardedRun(queryId, std::move(userContext), queryIdentityToken, credentials, queryText, settings, files, executeMode, queryType);
                } catch (const std::exception& ex) {
                    YQL_LOG(DEBUG) << "Query " << ToString(queryId) << " finished with errors";
                    result = TQueryResult{
                        .YsonError = MessageToYtErrorYson(ex.what()),
                    };
                }
            }),
            NConcurrency::EExecutionStackKind::Large);

        coroutine.Run();
        YT_VERIFY(coroutine.IsCompleted());

        return result;
    }

    TQueryResult GetProgress(TQueryId queryId, TProgressOptions /*progressOptions*/) noexcept override
    {
        auto guard = WriterGuard(ProgressSpinLock_);
        if (auto* activeQuery = GetActiveQueryPtr(queryId)) {
            TQueryResult result;
            if (activeQuery->ProgressMerger.HasChangesSinceLastFlush()) {
                result.Plan = activeQuery->Plan;
                result.Progress = activeQuery->ProgressMerger.ToYsonString();
                result.Ast = activeQuery->Ast;
            }
            return result;
        } else {
            return TQueryResult{
                .YsonError = MessageToYtErrorYson(Format("No progress for queryId: %v", queryId)),
            };
        }
    }

    /* TODO(ngc224): retry aborts from QT, it will allow to simplify current messy logic.
     *
     * Currently we have several tools to properly handle aborts:
     * - AbortState in active query allows to preserve aborts which happen at inappropriate time
     *   (before program's execution start - we cannot abort query's parsing / compilation)
     * - RegisterQuery injects query into active queries on yql agent's StartQuery start, thus
     *   allowing us to preserve also aborts before plugin's Run call
     *
     * To keep things not overly complicated, Abort call returns error whenever it cannot
     * start sync abort or guarantee that it already completed.
     *
     * Regardless of returned error, actual abort will wait until program's execution start,
     * and then it will be performed.
     */
    TAbortResult Abort(TQueryId queryId) noexcept override
    {
        NYql::TProgramPtr program;
        {
            auto guard = WriterGuard(ProgressSpinLock_);
            auto* activeQuery = GetActiveQueryPtr(queryId);

            if (!activeQuery) {
                return TAbortResult{
                    .YsonError = MessageToYtErrorYson(
                        Format("Query %v is not found", queryId)),
                };
            }

            if (activeQuery->AbortState) {
                if (auto abortResult = ValidateAbortState(*activeQuery, queryId)) {
                    return *abortResult;
                }
            }

            activeQuery->AbortState = EAbortState::Pending;

            if (!activeQuery->Started) {
                return TAbortResult{
                    .YsonError = MessageToYtErrorYson(
                        Format("Query %v is not started", queryId)),
                };
            }

            if (!activeQuery->Compiled) {
                return TAbortResult{
                    .YsonError = MessageToYtErrorYson(
                        Format("Query %v is not compiled", queryId)),
                };
            }

            if (!activeQuery->ExecutionStarted) {
                return TAbortResult{
                    .YsonError = MessageToYtErrorYson(
                        Format("Query %v execution is not started", queryId)),
                };
            }

            program = activeQuery->Program;
        }

        return DoAbort(std::move(queryId), std::move(program));
    }

    TAbortResult DoAbort(TQueryId queryId, NYql::TProgramPtr program)
    {
        // Method is called outside of guards, so it may be reached
        // simultaneously by Abort and Run branches, hence more locking
        // is needed..
        {
            auto guard = WriterGuard(ProgressSpinLock_);

            auto& activeQuery = GetActiveQuery(queryId);
            if (auto abortResult = ValidateAbortState(activeQuery, queryId)) {
                return *abortResult;
            }

            activeQuery.AbortState = EAbortState::Started;
        }

        try {
            YQL_LOG(DEBUG) << "Query " << ToString(queryId) << " is aborting";
            program->Abort().GetValueSync();
            YQL_LOG(DEBUG) << "Query " << ToString(queryId) << " is aborted";

            auto guard = WriterGuard(ProgressSpinLock_);

            // This section may be called after query unregistration,
            // hence additional check is required.
            if (auto* activeQuery = GetActiveQueryPtr(queryId)) {
                activeQuery->AbortState = EAbortState::Finished;
            }
        } catch (...) {
            return TAbortResult{
                .YsonError = MessageToYtErrorYson(
                    Format("Failed to abort query %v: %v", queryId, CurrentExceptionMessage())),
            };
        }

        return {};
    }

    void OnDynamicConfigChanged(TYqlPluginDynamicConfigPtr config) noexcept override
    {
        YQL_LOG(INFO) << "Dynamic config update started";
        YQL_LOG(DEBUG) << __FUNCTION__ << ": config.GatewaysConfig = " << config->GatewaysConfig.AsStringBuf();

        NYson::TProtobufWriterOptions protobufWriterOptions;
        protobufWriterOptions.ConvertSnakeToCamelCase = true;

        NYql::TGatewaysConfig dynamicGatewaysConfig;
        dynamicGatewaysConfig.ParseFromStringOrThrow(NYson::YsonStringToProto(
            config->GatewaysConfig,
            NYson::ReflectProtobufMessageType<NYql::TGatewaysConfig>(),
            protobufWriterOptions));

        // Ignore TDqGatewayConfig without DqManagerConfig_.
        if (!DqManagerConfig_) {
            dynamicGatewaysConfig.ClearDq();
        }

        auto newGatewaysConfig = GatewaysConfigInitial_;
        MergeGatewaysConfig(newGatewaysConfig, dynamicGatewaysConfig);

        YQL_LOG(DEBUG) << __FUNCTION__ << ": GatewaysConfigInitial_ = " << GatewaysConfigInitial_.ShortDebugString();
        YQL_LOG(DEBUG) << __FUNCTION__ << ": dynamicGatewaysConfig = " << dynamicGatewaysConfig.ShortDebugString();
        YQL_LOG(DEBUG) << __FUNCTION__ << ": newGatewaysConfig = " << newGatewaysConfig.ShortDebugString();

        DynamicConfig_.Store(CreateDynamicConfig(std::move(newGatewaysConfig)));

        if (!config->MaxSupportedYqlVersion) {
            MaxYqlLangVersion_ = MaxYqlLangVersionInitial_;
        } else {
            YQL_LOG(DEBUG) << __FUNCTION__ << ": config.MaxSupportedYqlVersion = " << config->MaxSupportedYqlVersion;
            TLangVersion maxVersion;
            if (ParseLangVersion(config->MaxSupportedYqlVersion, maxVersion)) {
                MaxYqlLangVersion_ = maxVersion;
            } else {
                YQL_LOG(DEBUG) << __FUNCTION__ << ": cannot parse config.MaxSupportedYqlVersion";
                MaxYqlLangVersion_ = MaxYqlLangVersionInitial_;
            }
        }
        YQL_LOG(INFO) << "Dynamic config update finished";
    }

    void OnUdfMetaChanged(TUdfMetaPtr /*udfMeta*/) override
    {
        // Not implemented
    }

    void RegisterQuery(TQueryId queryId, TYsonString settings) override
    {
        auto dynamicConfig = DynamicConfig_.Acquire();
        auto defaultCluster = dynamicConfig->DefaultCluster;
        auto settingsMap = NodeFromYsonString(settings.ToString()).AsMap();
        if (auto cluster = settingsMap.FindPtr("cluster")) {
            defaultCluster = cluster->AsString();
        }

        auto guard = WriterGuard(ProgressSpinLock_);
        // There should not be known query before registration.
        YT_VERIFY(!ActiveQueriesProgress_.contains(queryId));

        ActiveQueriesProgress_.emplace(queryId, TActiveQuery{
            .Config = New<TActiveQuery::TConfig>(
                std::move(dynamicConfig),
                std::move(defaultCluster)),
            .Started = false,
        });
    }

    void UnregisterQuery(TQueryId queryId) noexcept override
    {
        // NB: TProgram destructor must be called without locking.
        std::optional<TActiveQuery> activeQuery;

        {
            auto guard = WriterGuard(ProgressSpinLock_);

            auto iterator = ActiveQueriesProgress_.find(queryId);
            YT_VERIFY(iterator != ActiveQueriesProgress_.end());

            activeQuery.emplace(std::move(iterator->second));
            ActiveQueriesProgress_.erase(iterator);

            YQL_LOG(DEBUG) << "Query " << ToString(queryId) << " is removed";
        }

        // Unregister may happen before query run (query is not started yet)
        // or after execution complete (successful or not).
        YT_VERIFY(!activeQuery->Started || activeQuery->Finished);
    }

private:
    const TDqManagerConfigPtr DqManagerConfig_;
    const bool StartDqManager_;
    const bool EnableClique_;
    TDqManagerPtr DqManager_;
    NYql::IDqGateway::TPtr DqGateway_;
    TVector<NYql::NProto::TDqConfig::TYtBackend> CliqueBackends_;
    THolder<IThreadPool> DqGatewayOffloadThreadPool_;
    TConfigClusters::TPtr YtClusters_;
    NYql::TFileStoragePtr FileStorage_;
    ::TIntrusivePtr<NKikimr::NMiniKQL::IMutableFunctionRegistry> FuncRegistry_;
    TAtomicIntrusivePtr<TDynamicConfig> DynamicConfig_;
    NYql::TGatewaysConfig GatewaysConfigInitial_;
    NYql::TStaticGatewaysConfig StaticGatewaysConfig_;
    THashMap<TString, TString> Modules_;
    TYsonString OperationAttributes_;
    TString YqlAgentToken_;
    NYql::ITvmClient::TPtr TvmClient_;
    NYql::IYtAccessProvider::TPtr YtAccessProvider_;
    NYql::IYtTokenResolver::TPtr YtTokenResolver_;

    std::atomic<TLangVersion> MaxYqlLangVersion_;
    TLangVersion MaxYqlLangVersionInitial_;
    TLangVersion DefaultYqlApiLangVersion_;

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, ProgressSpinLock_);
    THashMap<TQueryId, TActiveQuery> ActiveQueriesProgress_;
    TUserDataTable UserDataTable_;

    // NOTE: must be called under locked ProgressSpinLock_
    TActiveQuery* GetActiveQueryPtr(TQueryId queryId)
    {
        auto iterator = ActiveQueriesProgress_.find(queryId);
        if (iterator != ActiveQueriesProgress_.end()) {
            return &iterator->second;
        }

        return nullptr;
    }

    // NOTE: must be called under locked ProgressSpinLock_
    TActiveQuery& GetActiveQuery(TQueryId queryId)
    {
        auto* activeQuery = GetActiveQueryPtr(queryId);
        YT_VERIFY(activeQuery);
        return *activeQuery;
    }

    TConstActiveQueryConfigPtr GetQueryConfig(TQueryId queryId)
    {
        auto guard = ReaderGuard(ProgressSpinLock_);
        return GetActiveQuery(queryId).Config;
    }

    std::optional<TAbortResult> ValidateAbortState(
        const TActiveQuery& activeQuery,
        const TQueryId& queryId)
    {
        YT_VERIFY(activeQuery.AbortState);

        switch (*activeQuery.AbortState) {
            case EAbortState::Started:
                return TAbortResult{
                    .YsonError = MessageToYtErrorYson(
                        Format("Query %v is already being aborted", queryId)),
                };

            case EAbortState::Finished:
                return TAbortResult{};

            case EAbortState::Pending:
                break;
        }

        return std::nullopt;
    }

    static TString PatchQueryAttributes(TYsonString configAttributes, TYsonString querySettings)
    {
        auto querySettingsMap = NodeFromYsonString(querySettings.ToString());
        auto resultAttributesMap = NodeFromYsonString(configAttributes.ToString());

        for (const auto& item : querySettingsMap.AsMap()) {
            resultAttributesMap[item.first] = item.second;
        }

        return NodeToYsonString(resultAttributesMap);
    }

    static NYql::TUserDataTable FilesToUserTable(const std::vector<TQueryFile>& files)
    {
        NYql::TUserDataTable table;

        for (const auto& file : files) {
            NYql::TUserDataBlock& block = table[NYql::TUserDataKey::File(NYql::GetDefaultFilePrefix() + file.Name)];

            block.Data = file.Content;
            switch (file.Type) {
                case EQueryFileContentType::RawInlineData: {
                    block.Type = NYql::EUserDataType::RAW_INLINE_DATA;
                    break;
                }
                case EQueryFileContentType::Url: {
                    block.Type = NYql::EUserDataType::URL;
                    break;
                }
                default: {
                    ythrow yexception() << "Unexpected file content type";
                }
            }
        }

        return table;
    }

    TDynamicConfigPtr CreateDynamicConfig(NYql::TGatewaysConfig&& gatewaysConfig) const {
        YQL_LOG(DEBUG) << __FUNCTION__ << ": start";

        auto dynamicConfig = New<TDynamicConfig>();
        dynamicConfig->GatewaysConfig = std::move(gatewaysConfig);
        const auto& gatewayYtConfig = dynamicConfig->GatewaysConfig.GetYt();
        auto* gatewayPqConfig = dynamicConfig->GatewaysConfig.MutablePq();
        auto* gatewaySolomonConfig = dynamicConfig->GatewaysConfig.MutableSolomon();

        for (const auto& mapping : gatewayYtConfig.GetClusterMapping()) {
            dynamicConfig->Clusters.insert({mapping.name(), TString(NYql::YtProviderName)});
            dynamicConfig->ClusterAddresses.insert({mapping.name(), mapping.cluster()});
            if (mapping.GetDefault()) {
                dynamicConfig->DefaultCluster = mapping.name();
            }
        }
        for (const auto& mapping : gatewayPqConfig->GetClusterMapping()) {
            dynamicConfig->Clusters.insert({mapping.name(), TString(NYql::PqProviderName)});
            dynamicConfig->ClusterAddresses.insert({mapping.name(), mapping.endpoint()});
        }
        for (const auto& mapping : gatewaySolomonConfig->GetClusterMapping()) {
            dynamicConfig->Clusters.insert({mapping.name(), TString(NYql::SolomonProviderName)});
            dynamicConfig->ClusterAddresses.insert({mapping.name(), mapping.cluster()});
        }
        YQL_LOG(DEBUG) << __FUNCTION__ << ": Clusters ready";

        NSQLTranslationV1::TLexers lexers;
        lexers.Antlr4 = NSQLTranslationV1::MakeAntlr4LexerFactory();
        lexers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiLexerFactory();
        NSQLTranslationV1::TParsers parsers;
        parsers.Antlr4 = NSQLTranslationV1::MakeAntlr4ParserFactory();
        parsers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiParserFactory();

        NSQLTranslation::TTranslators translators(
            nullptr,
            NSQLTranslationV1::MakeTranslator(lexers, parsers),
            NSQLTranslationPG::MakeTranslator()
        );

        TModulesTable modulesTable;
        if (!CompileLibraries(translators, UserDataTable_, dynamicConfig->ExprContext, modulesTable, true)) {
            TStringStream err;
            dynamicConfig->ExprContext.IssueManager
                .GetIssues()
                .PrintTo(err);
            YQL_LOG(FATAL) << "Failed to compile modules:\n" << err.Str();
            exit(1);
        }
        YQL_LOG(DEBUG) << __FUNCTION__ << ": CompileLibraries ready";

        dynamicConfig->ModuleResolver = std::make_shared<NYql::TModuleResolver>(
            translators,
            std::move(modulesTable),
            dynamicConfig->ExprContext.NextUniqueId,
            dynamicConfig->Clusters,
            NSQLTranslation::TExtendedSqlFlags{});

        YQL_LOG(DEBUG) << __FUNCTION__ << ": ModuleResolver ready";

        YQL_LOG(DEBUG) << __FUNCTION__ << ": done";
        return std::move(dynamicConfig);
    }

    void InitializeDqGateway()
    {
        if (!DqManagerConfig_) {
            return;
        }

        NYql::NProto::TDqConfig dqConfig;
        dqConfig.SetHost("localhost");
        dqConfig.SetPort(DqManagerConfig_->GrpcPort);
        dqConfig.SetOpenSessionTimeoutMs(TDuration::Minutes(60).MilliSeconds());
        dqConfig.SetRequestTimeoutMs(TDuration::Max().MilliSeconds());

        if (DqManager_) {
            if (const auto& vanillaJobLite = DqManager_->GetVanillaJobLite()) {
                auto* ytBackend = dqConfig.AddYtBackends();
                ytBackend->SetVanillaJobLite(vanillaJobLite->GetPath());
                ytBackend->SetVanillaJobLiteMd5(vanillaJobLite->GetMd5());
            }
            if (EnableClique_) {
                const auto& backends = DqManager_->GetYtBackends();
                CliqueBackends_.assign(backends.begin(), backends.end());
            }
        }

        DqGateway_ = NYql::CreateDqGateway(dqConfig);
        if (CliqueBackends_.empty()) {
            return;
        }

        const auto resolveYtCluster = NYql::MakeYtBackendResolver(CliqueBackends_);
        DqGateway_ = NYql::CreateDqCliqueRoutingGateway(DqGateway_, resolveYtCluster);

        if (!StartDqManager_) {
            return;
        }

        TResourceManagerOptions uploadOptions;
        uploadOptions.YtBackend = CliqueBackends_.front();
        uploadOptions.UploadPrefix = NYql::GetDqCliqueUploadPrefix(uploadOptions.YtBackend);

        auto resolveUploadCluster = [backends = CliqueBackends_] (
            TResourceManagerOptions* options,
            const NYql::TDqSettings::TPtr& settings)
        {
            if (!settings || !settings->Clique.Get()) {
                return false;
            }
            NYql::ConfigureDqCliqueUploadOptions(backends, *settings->Clique.Get(), options);
            return true;
        };

        DqGateway_ = NYql::CreateDqGatewayWithUploader(
            DqGateway_,
            DqManager_->GetActorSystem(),
            std::move(uploadOptions),
            DqManager_->GetCoordinator(),
            std::move(resolveUploadCluster));
    }

    NYql::TProgramFactoryPtr CreateProgramFactory(
        TQueryId queryId,
        TDynamicConfig& dynamicConfig,
        const TUserContext& userContext)
    {
        YQL_LOG_CTX_ROOT_SESSION_SCOPE(ToString(queryId));

        YQL_LOG(DEBUG) << __FUNCTION__ << ": start";

        NYql::TYtNativeServices ytServices;
        ytServices.FunctionRegistry = FuncRegistry_.Get();
        ytServices.FileStorage = FileStorage_;
        ytServices.Config = std::make_shared<NYql::TYtGatewayConfig>(dynamicConfig.GatewaysConfig.GetYt());
        if (userContext.IsExternal()) {
            for (auto& cluster : *ytServices.Config->MutableClusterMapping()) {
                cluster.ClearYTToken();
            }
        }
        ytServices.DisableAnonymousClusterAccess = userContext.IsExternal();
        ytServices.StaticConfig = std::make_shared<NYql::TYtStaticGatewayConfig>(StaticGatewaysConfig_.GetYt());
        ytServices.SecretMasker = CreateSecretMasker();
        ytServices.TvmClient = TvmClient_;
        ytServices.YtAccessProvider = YtAccessProvider_;
        ytServices.YtTokenResolver = YtTokenResolver_;

        TVector<NYql::TDataProviderInitializer> dataProvidersInit;
        if (DqManagerConfig_) {
            YT_VERIFY(DqGateway_);

            // NOTE: prevent deadlock upon thread joining
            // details in https://st.yandex-team.ru/YT-26302
            auto dqGatewayWithOffloading = CreateDqGatewayWithOffloading(
                DqGateway_,
                DqGatewayOffloadThreadPool_.Get());

            auto dqCompFactory = NKikimr::NMiniKQL::GetCompositeWithBuiltinFactory({
                NYql::GetCommonDqFactory(),
                NYql::GetDqYtFactory(),
                NKikimr::NMiniKQL::GetYqlFactory(),
                GetPgFactory()
            });

            NYql::TDqCliqueValidator cliqueValidator;
            if (!CliqueBackends_.empty()) {
                cliqueValidator = [backends = CliqueBackends_] (const TString& value) {
                    NYql::ValidateDqCliqueYtBackend(backends, value);
                };
            }

            dataProvidersInit.push_back(
                GetDqDataProviderInitializer(
                    NYql::CreateDqExecTransformerFactory(MakeIntrusive<TSkiffConverter>()),
                    std::move(dqGatewayWithOffloading),
                    std::move(dqCompFactory),
                    {},
                    FileStorage_,
                    /*externalUser*/ userContext.IsExternal(),
                    std::move(cliqueValidator)));
        }

        auto ytNativeGateway = CreateYtNativeGateway(ytServices);
        dataProvidersInit.push_back(GetYtNativeDataProviderInitializer(ytNativeGateway, NDq::MakeCBOOptimizerFactory(), MakeDqHelper()));

        ExtProviderSpecific(
            dynamicConfig.GatewaysConfig,
            StaticGatewaysConfig_,
            FuncRegistry_.Get(),
            dataProvidersInit,
            FileStorage_);

        YQL_LOG(DEBUG) << __FUNCTION__ << ": dataProvidersInit ready";

        auto factory = MakeIntrusive<NYql::TProgramFactory>(
            false, FuncRegistry_.Get(), dynamicConfig.ExprContext.NextUniqueId, dataProvidersInit, "yql-agent");
        factory->AddUserDataTable(UserDataTable_);
        auto credentials = MakeIntrusive<NYql::TCredentials>();
        credentials->SetGroups(std::unordered_set<TString>(userContext.Groups.begin(), userContext.Groups.end()));
        credentials->SetIsRobot(userContext.IsRobot());
        factory->SetCredentials(credentials);
        factory->SetModules(dynamicConfig.ModuleResolver);
        factory->SetUdfResolver(NYql::NCommon::CreateSimpleUdfResolver(FuncRegistry_.Get(), FileStorage_));
        factory->SetGatewaysConfig(&dynamicConfig.GatewaysConfig);
        factory->SetFileStorage(FileStorage_);
        auto urlPreprocessing = MakeIntrusive<NYql::TUrlPreprocessing>();
        urlPreprocessing->Configure(userContext.IsExternal(), dynamicConfig.GatewaysConfig);
        factory->SetUrlPreprocessing(urlPreprocessing);

        YQL_LOG(DEBUG) << __FUNCTION__ << ": done";
        return std::move(factory);
    }

    void SetProgramYqlVersion(TProgramPtr program, TNode::TMapType& settingsMap) {
        program->SetMaxLanguageVersion(MaxYqlLangVersion_);
        if (auto version = settingsMap.FindPtr("yql_version")) {
            TLangVersion parsedVersion;
            if (ParseLangVersion(version->AsString(), parsedVersion) && NYql::IsValidLangVersion(parsedVersion)) {
                program->SetLanguageVersion(parsedVersion);
            } else {
                ythrow yexception() << Format("Invalid YQL language version (Version: %v)", version->AsString());
            }
        } else {
            program->SetLanguageVersion(DefaultYqlApiLangVersion_);
        }
    }

    std::pair<TProgramPtr, NSQLTranslation::TTranslationSettings> CreateProgramAndSqlSettingsFromParameters(
        TQueryId queryId,
        const TString& queryText,
        const TYsonString& settingsStr,
        const TYsonString& credentialsStr,
        const TString& queryIdentityToken,
        const TActiveQuery::TConfig& queryConfig,
        TProgramFactoryPtr factory)
    {
        const auto& dynamicConfig = queryConfig.DynamicConfig;
        auto program = factory->Create("-memory-", queryText, ToString(queryId));

        TVector<std::pair<TString, NYql::TCredential>> credentials;
        const auto credentialsMap = NodeFromYsonString(credentialsStr.ToString()).AsMap();
        credentials.reserve(credentialsMap.size());
        for (const auto& item : credentialsMap) {
            credentials.emplace_back(item.first, NYql::TCredential {
                item.second.HasKey("category") ? item.second.ChildAsString("category") : "",
                item.second.HasKey("subcategory") ? item.second.ChildAsString("subcategory") : "",
                item.second.HasKey("content") ? item.second.ChildAsString("content") : ""
            });
        }
        program->AddCredentials(credentials);
        program->SetUserCredentials({.QueryIdentityToken = queryIdentityToken});

        program->SetOperationAttrsYson(PatchQueryAttributes(OperationAttributes_, settingsStr));

        auto settingsMap = NodeFromYsonString(settingsStr.ToString()).AsMap();

        SetProgramYqlVersion(program, settingsMap);

        NSQLTranslation::TTranslationSettings sqlSettings;
        sqlSettings.ClusterMapping = dynamicConfig->Clusters;
        sqlSettings.ModuleMapping = Modules_;
        if (queryConfig.DefaultCluster) {
            sqlSettings.DefaultCluster = *queryConfig.DefaultCluster;
        }
        sqlSettings.SyntaxVersion = 1;
        sqlSettings.V0Behavior = NSQLTranslation::EV0Behavior::Disable;
        for (const auto& flag : dynamicConfig->GatewaysConfig.GetSqlCore().GetTranslationFlags()) {
            sqlSettings.Flags.insert(flag);
        }

        return {program, sqlSettings};
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NNative

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<IYqlPlugin> CreateYqlPlugin(TYqlNativePluginOptions options) noexcept
{
    return std::make_unique<NNative::TYqlPlugin>(std::move(options));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlPlugin
