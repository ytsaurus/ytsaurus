#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/runtime_settings/runtime_settings_serialization.h>
#include <yt/yql/providers/yt/provider/yql_yt_provider.h>
#include <yt/yql/providers/yt/gateway/file/yql_yt_file.h>
#include <yt/yql/providers/yt/gateway/file/yql_yt_file_services.h>
#include <yql/essentials/core/cbo/simple/cbo_simple.h>
#include <yql/essentials/core/facade/yql_facade.h>
#include <yql/essentials/core/qplayer/storage/memory/yql_qstorage_memory.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/core/file_storage/impl/file_storage.h>
#include <yql/essentials/core/services/mounts/yql_mounts.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/services/yql_lineage.h>
#include <yql/essentials/utils/string/trim_indent.h>

#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/threading/future/future.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/string/printf.h>
#include <util/system/user.h>
#include <util/system/tempfile.h>

#include <stdexcept>
#include <utility>

using namespace NYql;

template <typename F>
void WithTables(const F&& f) {
    static const TStringBuf KSV_ATTRS =
        "{\"_yql_row_spec\" = {\"Type\" = [\"StructType\";["
        "[\"key\";[\"DataType\";\"String\"]];"
        "[\"subkey\";[\"DataType\";\"String\"]];"
        "[\"value\";[\"DataType\";\"String\"]]"
        "]]}}";

    TTempFileHandle inputFile;
    TTempFileHandle inputFileAttrs(inputFile.Name() + ".attr");

    TStringBuf data =
        "{\"key\"=\"075\";\"subkey\"=\".\";\"value\"=\"abc\"};\n"
        "{\"key\"=\"800\";\"subkey\"=\".\";\"value\"=\"ddd\"};\n"
        "{\"key\"=\"020\";\"subkey\"=\".\";\"value\"=\"q\"};\n"
        "{\"key\"=\"150\";\"subkey\"=\".\";\"value\"=\"qzz\"};\n"sv;

    inputFile.Write(data.data(), data.size());
    inputFile.FlushData();
    inputFileAttrs.Write(KSV_ATTRS.data(), KSV_ATTRS.size());
    inputFileAttrs.FlushData();

    THashMap<TString, TString> tables;
    tables["yt.plato.Input"] = inputFile.Name();
    f(tables);
}

enum class EDqFallbackStage {
    None,
    AfterTypeAnnotation,
    AfterOptimize,
    AfterOptimizeAsync,
};

class TAsyncBarrier final: public TAsyncCallbackTransformer<TAsyncBarrier> {
public:
    std::pair<TStatus, TAsyncTransformCallbackFuture> CallbackTransform(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext&) {
        output = input;
        return {TStatus::Async, NThreading::MakeFuture(TAsyncTransformCallback(
                                    [](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext&) {
                                        output = input;
                                        return TStatus::Ok;
                                    }))};
    }
};

struct TRunSettings {
    bool IsSql = true;
    bool IsPg = false;
    bool Lineage = false;
    bool OptimizeOnly = false;
    THashMap<TString, TString> Tables;
    TMaybe<TString> ParametersYson;
    TMaybe<TString> OperationAttrsYson;
    THashMap<TString, TString> StaticFiles, DynamicFiles;
    bool ChangeTime = false;
    TVector<std::pair<TString, TCredential>> Credentials;
    TGatewaysConfig GatewaysConfig;
    TMaybe<THashSet<TString>> ExpectedLineageFlags;
    TMaybe<bool> ExpectedMayChangeLineage;
    EDqFallbackStage DqFallbackStage = EDqFallbackStage::None;
    NYT::TNode* Statistics = nullptr;
    TString* Errors = nullptr;
};

struct TLineageContextCapture final: IPipelineConfigurator {
    mutable TIntrusivePtr<TTypeAnnotationContext> Types;
    EDqFallbackStage DqFallbackStage = EDqFallbackStage::None;
    mutable bool FallbackInjected = false;

    void AfterCreate(TTransformationPipeline* pipeline) const override {
        Types = pipeline->GetTypeAnnotationContext();
    }

    void AfterTypeAnnotation(TTransformationPipeline* pipeline) const override {
        if (DqFallbackStage == EDqFallbackStage::AfterTypeAnnotation) {
            AddDqFallback(pipeline);
        }
    }

    void AfterOptimize(TTransformationPipeline* pipeline) const override {
        if (DqFallbackStage == EDqFallbackStage::AfterOptimize || DqFallbackStage == EDqFallbackStage::AfterOptimizeAsync) {
            if (DqFallbackStage == EDqFallbackStage::AfterOptimizeAsync) {
                pipeline->Add(new TAsyncBarrier(), "WaitBeforeFallback");
            }
            AddDqFallback(pipeline);
        }
    }

    void AddDqFallback(TTransformationPipeline* pipeline) const {
        pipeline->Add(CreateFunctorTransformer([this](const TExprNode::TPtr& input,
                                                      TExprNode::TPtr& output, TExprContext& ctx) {
                          output = input;
                          if (FallbackInjected) {
                              return IGraphTransformer::TStatus::Ok;
                          }
                          FallbackInjected = true;
                          Types->DqCaptured = true;
                          Types->DqFallbackPolicy = EFallbackPolicy::Always;
                          ctx.AddError(TIssue("Injected DQ fallback")
                                           .SetCode(TIssuesIds::DQ_GATEWAY_NEED_FALLBACK_ERROR, TSeverityIds::S_ERROR));
                          return IGraphTransformer::TStatus::Error;
                      }), "InjectFallback");
    }
};

TUserDataTable MakeUserTables(const THashMap<TString, TString>& map) {
    TUserDataTable userDataTable;
    for (const auto& f : map) {
        TUserDataBlock block;
        block.Type = EUserDataType::RAW_INLINE_DATA;
        block.Data = f.second;
        userDataTable[TUserDataKey::File(GetDefaultFilePrefix() + f.first)] = block;
    }

    return userDataTable;
};

bool RunProgram(bool replay, const TString& query, const TQContext& qContext, const TRunSettings& runSettings) {
    auto functionRegistry = NKikimr::NMiniKQL::CreateFunctionRegistry(NKikimr::NMiniKQL::CreateBuiltinRegistry());
    if (!replay) {
        auto cloned = functionRegistry->Clone();
        NKikimr::NMiniKQL::FillStaticModules(*cloned);
        functionRegistry = cloned;
    }

    auto yqlNativeServices = NFile::TYtFileServices::Make(functionRegistry.Get(), runSettings.Tables, {}, "");
    auto ytGateway = CreateYtFileGateway(yqlNativeServices);

    TVector<TDataProviderInitializer> dataProvidersInit;
    dataProvidersInit.push_back(GetYtNativeDataProviderInitializer(ytGateway, MakeSimpleCBOOptimizerFactory(), {}));

    TExprContext modulesCtx;
    IModuleResolver::TPtr moduleResolver;
    if (!GetYqlDefaultModuleResolver(modulesCtx, moduleResolver)) {
        Cerr << "Errors loading default YQL libraries:" << Endl;
        modulesCtx.IssueManager.GetIssues().PrintTo(Cerr);
        return false;
    }
    TExprContext::TFreezeGuard freezeGuard(modulesCtx);

    TProgramFactory factory(!runSettings.ChangeTime, functionRegistry.Get(), 0ULL, dataProvidersInit, "ut");
    factory.SetUdfResolver(NCommon::CreateSimpleUdfResolver(functionRegistry.Get()));
    factory.SetModules(moduleResolver);
    factory.SetGatewaysConfig(&runSettings.GatewaysConfig);

    if (!replay && (!runSettings.StaticFiles.empty() || !runSettings.DynamicFiles.empty())) {
        TFileStorageConfig fsConfig;
        LoadFsConfigFromResource("fs.conf", fsConfig);
        auto storage = WithAsync(CreateFileStorage(fsConfig));
        factory.SetFileStorage(storage);
    }

    if (!replay && !runSettings.StaticFiles.empty()) {
        factory.AddUserDataTable(MakeUserTables(runSettings.StaticFiles));
    }

    if (!replay && !runSettings.Credentials.empty()) {
        auto credentials = MakeIntrusive<TCredentials>();
        for (const auto& x : runSettings.Credentials) {
            credentials->AddCredential(x.first, x.second);
        }

        factory.SetCredentials(credentials);
    }

    TProgramPtr program = factory.Create("-stdin-", query, "", EHiddenMode::Disable, qContext);
    if (runSettings.Lineage || runSettings.OptimizeOnly) {
        program->SetEnableLineage();
    }
    if (runSettings.OperationAttrsYson) {
        program->SetOperationAttrsYson(*runSettings.OperationAttrsYson);
    }
    if (!replay && runSettings.ParametersYson) {
        program->SetParametersYson(*runSettings.ParametersYson);
    }

    if (!replay && !runSettings.DynamicFiles.empty()) {
        program->AddUserDataTable(MakeUserTables(runSettings.DynamicFiles));
    }

    if (runSettings.IsSql || runSettings.IsPg) {
        NSQLTranslation::TTranslationSettings settings;
        settings.PgParser = runSettings.IsPg;
        if (!replay) {
            settings.ClusterMapping["plato"] = TString(YtProviderName);
        }

        if (!program->ParseSql(settings)) {
            program->PrintErrorsTo(Cerr);
            return false;
        }
    } else if (!program->ParseYql()) {
        program->PrintErrorsTo(Cerr);
        return false;
    }

    if (!program->Compile(GetUsername())) {
        program->PrintErrorsTo(Cerr);
        return false;
    }

    TProgram::TStatus status = TProgram::TStatus::Error;
    TLineageContextCapture lineageContext;
    lineageContext.DqFallbackStage = runSettings.DqFallbackStage;
    if (runSettings.Lineage) {
        status = program->LineageWithConfig(GetUsername(), lineageContext);
    } else if (replay || runSettings.OptimizeOnly) {
        status = program->OptimizeWithConfig(GetUsername(), lineageContext);
    } else {
        status = program->Run(GetUsername());
    }
    if (status == TProgram::TStatus::Error) {
        program->PrintErrorsTo(Cerr);
    }
    if (runSettings.Statistics) {
        const auto statistics = program->GetStatistics(true);
        UNIT_ASSERT(statistics);
        *runSettings.Statistics = NYT::NodeFromYsonString(*statistics);
    }
    if (runSettings.Errors) {
        TStringStream errors;
        program->PrintErrorsTo(errors);
        *runSettings.Errors = errors.Str();
    }

    if (runSettings.ExpectedLineageFlags) {
        UNIT_ASSERT(lineageContext.Types);
        UNIT_ASSERT(lineageContext.Types->LineageSettings.Flags == *runSettings.ExpectedLineageFlags);
    }
    if (runSettings.ExpectedMayChangeLineage) {
        UNIT_ASSERT(lineageContext.Types);
        UNIT_ASSERT_VALUES_EQUAL(lineageContext.Types->MayChangeLineage, *runSettings.ExpectedMayChangeLineage);
    }

    return status == TProgram::TStatus::Ok;
}

void CheckProgram(const TString& query, const TRunSettings& runSettings) {
    auto qStorage = MakeMemoryQStorage();
    TQContext savingCtx(qStorage->MakeWriter("foo", {}));
    UNIT_ASSERT(RunProgram(false, query, savingCtx, runSettings));
    savingCtx.GetWriter()->Commit().GetValueSync();
    TQContext loadingCtx(qStorage->MakeReader("foo", {}));
    UNIT_ASSERT(RunProgram(true, "", loadingCtx, runSettings));
}

Y_UNIT_TEST_SUITE(QPlayerTests) {
    Y_UNIT_TEST(SimpleYql) {
        auto s = R"(
(
(let world (block '(
  (let output (block '(
    (let select (block '(
      (let core (AsList (AsStruct)))
      (let core (PersistableRepr (block '(
        (let projectCoreType (TypeOf core))
        (let core (OrderedSqlProject core '((SqlProjectItem projectCoreType '"" (lambda '(row) (block '(
          (let res (Int32 '"1"))
          (return res)
        ))) '('('autoName))))))
        (return core)
      ))))
      (return core)
    )))
    (return select)
  )))
  (let output (Unordered output))
  (let world (block '(
    (let result_sink (DataSink 'result))
    (let world (Write! world result_sink (Key) output '('('type) '('autoref) '('columns '('('auto))) '('unordered))))
    (return (Commit! world result_sink))
  )))
  (return world)
)))
(let world (block '(
  (let world (CommitAll! world))
  (return world)
)))
(return world)
)
        )";

        TRunSettings runSettings;
        runSettings.IsSql = false;
        CheckProgram(s, runSettings);
    }

    Y_UNIT_TEST(SimpleSql) {
        auto s = "select 1";
        TRunSettings runSettings;
        CheckProgram(s, runSettings);
    }

    Y_UNIT_TEST(SimplePg) {
        auto s = "select 1::text";
        TRunSettings runSettings;
        runSettings.IsPg = true;
        CheckProgram(s, runSettings);
    }

    Y_UNIT_TEST(Udf) {
        auto s = "select String::AsciiToUpper('a')";
        TRunSettings runSettings;
        CheckProgram(s, runSettings);
    }

    Y_UNIT_TEST(YtGetFolder) {
        auto s = "select * from plato.folder('','_yql_row_spec')";
        WithTables([&](const auto& tables) {
            TRunSettings runSettings;
            runSettings.Tables = tables;
            CheckProgram(s, runSettings);
        });
    }

    Y_UNIT_TEST(YtGetTableInfo) {
        auto s = "select * from plato.Input";
        WithTables([&](const auto& tables) {
            TRunSettings runSettings;
            runSettings.Tables = tables;
            CheckProgram(s, runSettings);
        });
    }

    Y_UNIT_TEST(Parameters) {
        auto s = "declare $x as String; select $x";
        TRunSettings runSettings;
        runSettings.ParametersYson = NYT::NodeToYsonString(NYT::TNode()("$x", NYT::TNode()("Data", "value")));
        CheckProgram(s, runSettings);
    }

    Y_UNIT_TEST(Files) {
        auto s = "select FileContent('a'), FileContent('b')";
        TRunSettings runSettings;
        runSettings.StaticFiles["a"] = "1";
        runSettings.DynamicFiles["b"] = "2";
        CheckProgram(s, runSettings);
    }

    Y_UNIT_TEST(Libraries) {
        auto s = "pragma library('a.sql'); import a symbols $f; select $f(1)";
        TRunSettings runSettings;
        runSettings.StaticFiles["a.sql"] = "$f = ($x)->($x+1); export $f";
        CheckProgram(s, runSettings);
    }

    Y_UNIT_TEST(Evaluation) {
        auto s = "$c = select count(*) from plato.Input; select EvaluateExpr($c)";
        WithTables([&](const auto& tables) {
            TRunSettings runSettings;
            runSettings.Tables = tables;
            CheckProgram(s, runSettings);
        });
    }

    Y_UNIT_TEST(EvaluateCodeCacheHitExpandsLambdaOnReplay) {
        auto s = TrimIndent(R"sql(
            $identity = ($value) -> ($value);
            $fallback = ($value) -> (Just($value));
            $dispatch = ($value) -> {
                $type = FormatType(TypeOf($value));
                $isString = $type IN AsList('String', 'Optional<String>');
                $picked = EvaluateCode(IF($isString, QuoteCode($identity), QuoteCode($fallback)));
                RETURN $picked($value);
            };

            SELECT $dispatch($dispatch('value'));
        )sql");

        auto qStorage = MakeMemoryQStorage();
        TRunSettings captureRunSettings;
        TQContext savingCtx(qStorage->MakeWriter("foo", {}));
        UNIT_ASSERT(RunProgram(false, s, savingCtx, captureRunSettings));
        savingCtx.GetWriter()->Commit().GetValueSync();

        TRunSettings replayRunSettings;
        auto* coreFlag = replayRunSettings.GatewaysConfig.MutableYqlCore()->AddFlags();
        coreFlag->SetName("EnableEvaluateExprCache");
        TQContext loadingCtx(qStorage->MakeReader("foo", {}));
        UNIT_ASSERT(RunProgram(true, "", loadingCtx, replayRunSettings));
    }

    Y_UNIT_TEST(WalkFolders) {
        auto s = R"(
$postHandler = ($nodes, $state, $level) -> {
    $tables = ListFilter($nodes, ($x)->($x.Type = "table"));
    return ListExtend($state, ListExtract($tables, "Path"));
};

SELECT State FROM plato.WalkFolders(``, $postHandler AS PostHandler);
    )";

        WithTables([&](const auto& tables) {
            TRunSettings runSettings;
            runSettings.Tables = tables;
            CheckProgram(s, runSettings);
        });
    }

    Y_UNIT_TEST(EvaluateNow) {
        auto s = "select EvaluateExpr(CurrentUtcDate())";
        TRunSettings runSettings;
        runSettings.ChangeTime = true;
        CheckProgram(s, runSettings);
    }

    Y_UNIT_TEST(Credentials) {
        auto s = "select SecureParam('token:foo');";
        TRunSettings runSettings;
        runSettings.Credentials.push_back(std::make_pair("foo", TCredential("C", "S", "V")));
        CheckProgram(s, runSettings);
    }
} // Y_UNIT_TEST_SUITE(QPlayerTests)

Y_UNIT_TEST_SUITE(QPlayerRuntimeSettingsTests) {
    Y_UNIT_TEST(CaptureStoresActivatedFlags) {
        TGatewaysConfig config;

        auto* hostSetting = config.MutableRuntimeSettings()->AddHostSettings();
        hostSetting->SetName("TestHostSetting");
        hostSetting->SetValue("true");
        hostSetting->MutableActivation()->SetPercentage(50);

        auto* udfSettings = config.MutableRuntimeSettings()->AddUdfSettings();
        udfSettings->SetModule("TestModule");
        auto* udfSetting = udfSettings->AddRuntimeSettings();
        udfSetting->SetName("TestSetting");
        udfSetting->SetValue("TestValue");
        udfSetting->MutableActivation()->SetPercentage(50);

        TRunSettings runSettings;
        runSettings.GatewaysConfig = config;

        auto qStorage = MakeMemoryQStorage();
        {
            TQContext savingCtx(qStorage->MakeWriter("foo", {}));
            UNIT_ASSERT(RunProgram(false, "select 1", savingCtx, runSettings));
            savingCtx.GetWriter()->Commit().GetValueSync();
        }

        auto reader = qStorage->MakeReader("foo", {});
        UNIT_ASSERT(reader->Get({.Component = "Activation", .Label = "runtime_settings_$all"}).GetValueSync().Defined());
        UNIT_ASSERT(reader->Get({.Component = "Activation", .Label = "runtime_settings_udf_TestModule"}).GetValueSync().Defined());
    }
} // Y_UNIT_TEST_SUITE(QPlayerRuntimeSettingsTests)

TRunSettings MakeLineageRunSettings(bool standalone, const TVector<TString>& flags, ui32 version = 1) {
    TRunSettings settings;
    settings.Lineage = standalone;
    settings.OptimizeOnly = !standalone;
    auto* enable = settings.GatewaysConfig.MutableYqlCore()->AddFlags();
    enable->SetName(standalone ? "EnableStandaloneLineage" : "EnableLineage");
    auto* versionFlag = settings.GatewaysConfig.MutableYqlCore()->AddFlags();
    versionFlag->SetName(standalone ? "LineageStandaloneVersion" : "LineageVersion");
    versionFlag->AddArgs(ToString(version));
    if (!flags.empty()) {
        auto* lineageFlags = settings.GatewaysConfig.MutableYqlCore()->AddFlags();
        lineageFlags->SetName("LineageFlags");
        for (const auto& flag : flags) {
            lineageFlags->AddArgs(flag);
        }
    }
    return settings;
}

IQStoragePtr CopyLineageCapture(const IQStoragePtr& source, bool legacy, bool corrupt,
                                const TMaybe<NYT::TNode>& readSchema, const TMaybe<bool>& capturedDqFallback,
                                const TMaybe<NYT::TNode>& lineageSettings) {
    auto storage = MakeMemoryQStorage();
    auto writer = storage->MakeWriter("foo", {});
    auto iterator = source->MakeIterator("foo", {});
    while (auto item = iterator->Next().GetValueSync()) {
        if (item->Key.Component == "Facade" && item->Key.Label == "IsDqFallback" && (legacy || capturedDqFallback)) {
            continue;
        }
        if (item->Key.Component == "Lineage") {
            if (item->Key.Label == "LineageSettings") {
                if (legacy) {
                    continue;
                }
                if (lineageSettings) {
                    item->Value = NYT::NodeToYsonString(*lineageSettings);
                }
            } else if (item->Key.Label == "LineageFlags") {
                if (legacy && NYT::NodeFromYsonString(item->Value).AsList().empty()) {
                    continue;
                }
            } else if ((item->Key.Label == "LineageResult" || item->Key.Label == "StandaloneLineage") && (corrupt || readSchema)) {
                auto lineage = NYT::NodeFromYsonString(item->Value);
                UNIT_ASSERT(!lineage["Reads"].AsList().empty());
                auto& read = lineage["Reads"][0];
                if (corrupt) {
                    read["Name"] = "different_table";
                }
                if (readSchema) {
                    for (const TString field : {"Schema", "YtSchema"}) {
                        read.AsMap().erase(field + "Ref");
                        read[field] = (*readSchema)[field];
                    }
                }
                item->Value = NYT::NodeToYsonString(lineage);
            }
        }
        writer->Put(item->Key, item->Value).GetValueSync();
    }
    if (capturedDqFallback) {
        writer->Put({.Component = "Facade", .Label = "IsDqFallback"}, *capturedDqFallback ? "1" : "0").GetValueSync();
    }
    writer->Commit().GetValueSync();
    return storage;
}

void CheckLineageReplay(TRunSettings capture, const TRunSettings& replay, bool expected,
                        bool legacy = false, bool corrupt = true,
                        const TString& query = "SELECT key FROM plato.Input",
                        const TMaybe<NYT::TNode>& readSchema = {},
                        const TMaybe<bool>& capturedDqFallback = {},
                        const TMaybe<NYT::TNode>& lineageSettings = {}) {
    WithTables([&](const auto& tables) {
        capture.Tables = tables;
        auto storage = MakeMemoryQStorage();
        TQContext saving(storage->MakeWriter("foo", {}));
        UNIT_ASSERT(RunProgram(false, query, saving, capture));
        saving.GetWriter()->Commit().GetValueSync();
        const TString label = capture.Lineage ? "StandaloneLineage" : "LineageResult";
        auto reader = storage->MakeReader("foo", {});
        UNIT_ASSERT(reader->Get({.Component = "Lineage", .Label = label}).GetValueSync());
        const auto settings = reader->Get({.Component = "Lineage", .Label = "LineageSettings"}).GetValueSync();
        UNIT_ASSERT(settings);
        UNIT_ASSERT(NYT::NodeFromYsonString(settings->Value).IsMap());
        const auto flags = reader->Get({.Component = "Lineage", .Label = "LineageFlags"}).GetValueSync();
        UNIT_ASSERT(flags);
        const auto capturedFlags = NYT::NodeFromYsonString(flags->Value);
        UNIT_ASSERT(capturedFlags.IsList());
        UNIT_ASSERT(!capturedFlags.HasAttributes());
        auto replayStorage = CopyLineageCapture(storage, legacy, corrupt, readSchema, capturedDqFallback, lineageSettings);
        TQContext loading(replayStorage->MakeReader("foo", {}));
        UNIT_ASSERT_VALUES_EQUAL(RunProgram(true, "", loading, replay), expected);
    });
}

NYT::TNode CaptureLineage(const TString& query, TRunSettings settings, NYT::TNode* capturedSettings = nullptr) {
    NYT::TNode lineage;
    WithTables([&](const auto& tables) {
        settings.Tables = tables;
        auto storage = MakeMemoryQStorage();
        TQContext saving(storage->MakeWriter("foo", {}));
        UNIT_ASSERT(RunProgram(false, query, saving, settings));
        saving.GetWriter()->Commit().GetValueSync();
        const TString label = settings.Lineage ? "StandaloneLineage" : "LineageResult";
        const auto saved = storage->MakeReader("foo", {})->Get({.Component = "Lineage", .Label = label}).GetValueSync();
        UNIT_ASSERT(saved);
        lineage = NYT::NodeFromYsonString(saved->Value);
        if (capturedSettings) {
            const auto savedSettings = storage->MakeReader("foo", {})->Get({.Component = "Lineage", .Label = "LineageSettings"}).GetValueSync();
            UNIT_ASSERT_C(savedSettings, "LineageSettings was not captured");
            *capturedSettings = NYT::NodeFromYsonString(savedSettings->Value);
        }
    });
    return lineage;
}

const NYT::TNode& ReadLineageSchema(const NYT::TNode& lineage, const NYT::TNode& table, const TString& field = "Schema") {
    if (table.HasKey(field)) {
        return table[field];
    }
    for (const auto& schema : lineage[field + "Sets"].AsList()) {
        if (schema["Id"] == table[field + "Ref"]) {
            return schema[field];
        }
    }
    ythrow yexception() << "Missing table schema";
}

void CheckDistinctReadSchemas(const NYT::TNode& lineage) {
    const auto& reads = lineage["Reads"].AsList();
    UNIT_ASSERT_VALUES_EQUAL(reads.size(), 2);
    UNIT_ASSERT(reads[0]["Name"] == reads[1]["Name"]);
    UNIT_ASSERT(reads[0]["Id"] != reads[1]["Id"]);
    UNIT_ASSERT(ReadLineageSchema(lineage, reads[0]) != ReadLineageSchema(lineage, reads[1]));
    UNIT_ASSERT_VALUES_EQUAL(lineage["Writes"].Size(), 2);
    for (const auto& write : lineage["Writes"].AsList()) {
        for (const auto& [field, entries] : write["Lineage"].AsMap()) {
            UNIT_ASSERT_VALUES_EQUAL(entries.Size(), 1);
            const auto read = FindIf(reads, [&](const auto& candidate) {
                return candidate["Id"] == entries[0]["Input"];
            });
            UNIT_ASSERT(read != reads.end());
            UNIT_ASSERT(ReadLineageSchema(lineage, *read) == ReadLineageSchema(lineage, write));
            UNIT_ASSERT_VALUES_EQUAL(entries[0]["Field"].AsString(), field);
        }
    }
}

Y_UNIT_TEST_SUITE(QPlayerLineageFlags) {
    Y_UNIT_TEST(CapturedReplaySettings) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1U, 2U, 3U}) {
                for (bool ysonTypeFormat : {false, true}) {
                    auto capture = MakeLineageRunSettings(standalone, {}, standalone ? 1 : version);
                    capture.OperationAttrsYson = NYT::NodeToYsonString(NYT::TNode()("lineage_version", ToString(version))("lineage_yson_type", ToString(ysonTypeFormat)));
                    NYT::TNode captured;
                    CaptureLineage("SELECT 1 AS value", capture, &captured);
                    const auto expected = NYT::TNode()("Version", static_cast<i64>(version))("YsonTypeFormat", standalone && ysonTypeFormat)("MayChangeLineage", false);
                    UNIT_ASSERT(captured == expected);
                    auto replay = MakeLineageRunSettings(standalone, {});
                    replay.OperationAttrsYson = "{lineage_version=0;lineage_yson_type=0;}";
                    NYT::TNode statistics;
                    replay.Statistics = &statistics;
                    CheckLineageReplay(capture, replay, true, false, false, "SELECT 1 AS value");
                    UNIT_ASSERT_VALUES_EQUAL(statistics["ExecutionStatistics"]["Lineage"]["Version"]["count"].AsInt64(), version);
                }
            }
        }
    }

    Y_UNIT_TEST(ReplaySettingsWithoutOptimizerMarker) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1U, 2U, 3U}) {
                const auto capture = MakeLineageRunSettings(standalone, {}, version);
                const auto settings = NYT::TNode()("Version", static_cast<i64>(version))("YsonTypeFormat", false);
                CheckLineageReplay(capture, MakeLineageRunSettings(standalone, {}), true, false, false,
                                   "SELECT key FROM plato.Input", {}, {}, settings);
            }
        }
    }

    Y_UNIT_TEST(SavedVersionReplacesCurrentSettings) {
        for (bool standalone : {false, true}) {
            for (ui32 capturedVersion : {1U, 2U, 3U}) {
                const auto capture = MakeLineageRunSettings(standalone, {}, capturedVersion);
                for (ui32 currentVersion : {1U, 2U, 3U}) {
                    auto replay = MakeLineageRunSettings(standalone, {}, currentVersion);
                    NYT::TNode statistics;
                    replay.Statistics = &statistics;
                    CheckLineageReplay(capture, replay, true, false, false, "SELECT 1 AS value");
                    UNIT_ASSERT_VALUES_EQUAL(statistics["ExecutionStatistics"]["Lineage"]["Version"]["count"].AsInt64(), capturedVersion);
                    CheckLineageReplay(capture, replay, false);
                }
            }
        }
    }

    Y_UNIT_TEST(SavedVersionOverridesCurrentAttribute) {
        for (ui32 capturedVersion : {1U, 2U, 3U}) {
            auto capture = MakeLineageRunSettings(true, {});
            capture.OperationAttrsYson = Sprintf("{lineage_version=\"%u\";}", capturedVersion);
            for (const TStringBuf value : {"\"1\"", "\"2\"", "\"3\"", "%true", "#", "\"invalid\""}) {
                auto replay = MakeLineageRunSettings(true, {});
                replay.OperationAttrsYson = "{lineage_version=" + TString(value) + ";}";
                CheckLineageReplay(capture, replay, true, false, false, "SELECT 1 AS value");
            }
        }
    }

    Y_UNIT_TEST(SavedYsonTypeFormatIgnoresCurrentAttributeType) {
        for (ui32 version : {1U, 2U}) {
            for (bool ysonTypeFormat : {false, true}) {
                auto capture = MakeLineageRunSettings(true, {}, version);
                capture.OperationAttrsYson = Sprintf("{lineage_yson_type=\"%s\";}", ysonTypeFormat ? "true" : "false");
                for (const TStringBuf value : {"%true", "%false", "0", "0u", "0.0", "#", "[]", "{}", "\"invalid\""}) {
                    auto replay = MakeLineageRunSettings(true, {}, version);
                    replay.OperationAttrsYson = "{lineage_yson_type=" + TString(value) + ";}";
                    CheckLineageReplay(capture, replay, true, false, false);
                }
            }
        }
    }

    Y_UNIT_TEST(SavedYsonTypeFormat) {
        for (ui32 version : {1U, 2U}) {
            for (bool ysonTypeFormat : {false, true}) {
                auto capture = MakeLineageRunSettings(true, {}, version);
                capture.OperationAttrsYson = Sprintf("{lineage_yson_type=\"%s\";}", ysonTypeFormat ? "true" : "false");
                auto replay = MakeLineageRunSettings(true, {}, version);
                replay.OperationAttrsYson = Sprintf("{lineage_yson_type=\"%s\";}", ysonTypeFormat ? "false" : "true");
                for (const TString query : {"SELECT 1 AS value", "SELECT * FROM plato.Input",
                                            "SELECT * FROM AS_TABLE(AsList(AsStruct()))"}) {
                    CheckLineageReplay(capture, replay, true, false, false, query);
                    CheckLineageReplay(capture, replay, true, true, false, query);
                }
                CheckLineageReplay(capture, replay, false);
            }
        }
    }

    Y_UNIT_TEST(DistinctReadSchemas) {
        const TString query = "USE plato; "
                              "INSERT INTO @tmp SELECT * FROM Input WITH SCHEMA(name String, ip String); "
                              "INSERT INTO @tmp2 SELECT * FROM Input WITH SCHEMA(name String, age Int64);";
        for (bool standalone : {false, true}) {
            for (ui32 version : {1U, 2U}) {
                for (bool enabled : {false, true}) {
                    const auto settings = MakeLineageRunSettings(standalone,
                                                                 enabled ? TVector<TString>{"DistinctReadSchemas"} : TVector<TString>{}, version);
                    const auto lineage = CaptureLineage(query, settings);
                    UNIT_ASSERT_VALUES_EQUAL(lineage["Reads"].Size(), enabled ? 2 : 1);
                    if (enabled) {
                        CheckDistinctReadSchemas(lineage);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(EquivalentReadSchemasAreCombined) {
        const TString query = "USE plato; INSERT INTO @tmp SELECT key FROM Input; "
                              "INSERT INTO @tmp2 SELECT value FROM Input WITH SCHEMA Struct<key:String, subkey:String, value:String>;";
        for (bool standalone : {false, true}) {
            for (ui32 version : {1U, 2U}) {
                for (bool enabled : {false, true}) {
                    const auto settings = MakeLineageRunSettings(standalone,
                                                                 enabled ? TVector<TString>{"DistinctReadSchemas"} : TVector<TString>{}, version);
                    const auto lineage = CaptureLineage(query, settings);
                    UNIT_ASSERT_VALUES_EQUAL_C(lineage["Reads"].Size(), 1, NYT::NodeToYsonString(lineage));
                    UNIT_ASSERT_VALUES_EQUAL(lineage["Writes"].Size(), 2);
                    for (const auto& write : lineage["Writes"].AsList()) {
                        for (const auto& [field, entries] : write["Lineage"].AsMap()) {
                            UNIT_ASSERT_VALUES_EQUAL(entries.Size(), 1);
                            UNIT_ASSERT(entries[0]["Input"] == lineage["Reads"][0]["Id"]);
                            UNIT_ASSERT_VALUES_EQUAL(entries[0]["Field"].AsString(), field);
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(SavedFlagsReplaceCurrentSet) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1U, 2U}) {
                auto capture = MakeLineageRunSettings(standalone, {"SavedOne", "SavedTwo", "SharedFix"}, version);
                auto replay = MakeLineageRunSettings(standalone, {"CurrentOnly", "SharedFix"}, version);
                replay.ExpectedLineageFlags = THashSet<TString>{"savedone", "savedtwo", "sharedfix"};
                CheckLineageReplay(capture, replay, true, false, false);
                CheckLineageReplay(capture, replay, false);
            }
        }
    }

    Y_UNIT_TEST(EmptySavedFlagsReplaceCurrentSet) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1U, 2U}) {
                auto capture = MakeLineageRunSettings(standalone, {}, version);
                auto replay = MakeLineageRunSettings(standalone, {"CurrentOnly"}, version);
                replay.ExpectedLineageFlags = THashSet<TString>{};
                CheckLineageReplay(capture, replay, true, false, false);
                CheckLineageReplay(capture, replay, false);
            }
        }
    }

    Y_UNIT_TEST(QueryPragmaFlagsAreCaptured) {
        for (bool standalone : {false, true}) {
            auto settings = MakeLineageRunSettings(standalone, {});
            settings.ExpectedLineageFlags = THashSet<TString>{"fixtest"};
            const TString query = "PRAGMA config.flags('LineageFlags', 'FixTest'); SELECT key FROM plato.Input";
            CheckLineageReplay(settings, settings, true, false, false, query);
            CheckLineageReplay(settings, settings, false, false, true, query);
        }
    }

    Y_UNIT_TEST(LegacyCaptureReplaysEmptyFlags) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1U, 2U}) {
                auto capture = MakeLineageRunSettings(standalone, {}, version);
                auto replay = MakeLineageRunSettings(standalone, {"LineageFixTest"}, version);
                replay.ExpectedLineageFlags = THashSet<TString>{};
                CheckLineageReplay(capture, replay, true, true, false);
                CheckLineageReplay(capture, replay, false, true);
            }
        }
    }

    Y_UNIT_TEST(LegacyCaptureReplaysSavedFlags) {
        for (bool standalone : {false, true}) {
            const auto capture = MakeLineageRunSettings(standalone, {"SavedOnly"}, 3);
            auto replay = MakeLineageRunSettings(standalone, {"CurrentOnly"});
            replay.ExpectedLineageFlags = THashSet<TString>{"savedonly"};
            NYT::TNode statistics;
            replay.Statistics = &statistics;
            CheckLineageReplay(capture, replay, true, true, false);
            UNIT_ASSERT_VALUES_EQUAL(statistics["ExecutionStatistics"]["Lineage"]["Version"]["count"].AsInt64(), 3);
            CheckLineageReplay(capture, replay, false, true);
        }
    }

    Y_UNIT_TEST(FlagCaseOrderAndDuplicatesDoNotMatter) {
        for (bool standalone : {false, true}) {
            auto capture = MakeLineageRunSettings(standalone, {"LineageFixB", "LineageFixA"});
            auto replay = MakeLineageRunSettings(standalone, {"LINEAGEFIXA", "lineagefixb", "LineageFixA"});
            replay.ExpectedLineageFlags = THashSet<TString>{"lineagefixa", "lineagefixb"};
            CheckLineageReplay(capture, replay, true, false, false);
            CheckLineageReplay(capture, replay, false);
        }
    }

    Y_UNIT_TEST(DisabledFlagsAreRestored) {
        for (bool standalone : {false, true}) {
            auto capture = MakeLineageRunSettings(standalone, {"DisableLineageFixTest"});
            auto replay = MakeLineageRunSettings(standalone, {});
            replay.ExpectedLineageFlags = THashSet<TString>{"disablelineagefixtest"};
            CheckLineageReplay(capture, replay, true, false, false);
            CheckLineageReplay(capture, replay, false);
        }
    }

    Y_UNIT_TEST(UnrelatedOptimizerFlagsStaySeparate) {
        for (bool standalone : {false, true}) {
            auto capture = MakeLineageRunSettings(standalone, {});
            auto replay = MakeLineageRunSettings(standalone, {});
            auto* optimizerFlags = replay.GatewaysConfig.MutableYqlCore()->AddFlags();
            optimizerFlags->SetName("OptimizerFlags");
            optimizerFlags->AddArgs("LineageFixTest");
            replay.ExpectedLineageFlags = THashSet<TString>{};
            CheckLineageReplay(capture, replay, true, false, false);
            CheckLineageReplay(capture, replay, false);
        }
    }

    Y_UNIT_TEST(CalculationErrorsAreNotSkipped) {
        for (bool standalone : {false, true}) {
            auto replay = MakeLineageRunSettings(standalone, {"LineageFixTest"});
            auto* limit = replay.GatewaysConfig.MutableYqlCore()->AddFlags();
            limit->SetName("LineageOutputLimit");
            limit->AddArgs("0");
            CheckLineageReplay(MakeLineageRunSettings(standalone, {}), replay, false, false, false);
        }
    }
} // Y_UNIT_TEST_SUITE(QPlayerLineageFlags)

TRunSettings WithSomeTraitsPruning(TRunSettings settings, TMaybe<ui32> activation = {}, bool enabled = true) {
    auto* optimizerFlags = settings.GatewaysConfig.MutableYqlCore()->AddFlags();
    optimizerFlags->SetName("OptimizerFlags");
    optimizerFlags->AddArgs(enabled ? "PushdownStructSubsetFieldsOverAggregate" : "DisablePushdownStructSubsetFieldsOverAggregate");
    optimizerFlags->AddArgs(enabled ? "PropagateSomeTraitsUnusedColumns" : "DisablePropagateSomeTraitsUnusedColumns");
    if (activation) {
        optimizerFlags->MutableActivation()->SetPercentage(*activation);
    }
    return settings;
}

TRunSettings WithoutSomeTraitsPruning(TRunSettings settings) {
    return WithSomeTraitsPruning(std::move(settings), {}, false);
}

void CheckSomeTraitsReplay(const TRunSettings& capture, TRunSettings replay, bool expected,
                           const TString& query, ui64 expectedSkips,
                           bool expectedMayChangeLineage = true, bool corrupt = true) {
    NYT::TNode statistics;
    replay.Statistics = &statistics;
    replay.ExpectedMayChangeLineage = expectedMayChangeLineage;
    CheckLineageReplay(capture, replay, expected, false, corrupt, query);
    const auto& lineage = statistics["ExecutionStatistics"]["Lineage"];
    UNIT_ASSERT_VALUES_EQUAL(lineage["ReplaySkipped"]["count"].AsInt64(), expectedSkips);
}

Y_UNIT_TEST_SUITE(QPlayerLineageAggregatePruning) {
    const TString StructSomeQuery = R"sql(
        USE plato;
        PRAGMA DisableEmitAggApply;
        INSERT INTO @tmp
        SELECT row.key AS key FROM (
            SELECT SOME(TableRow()) AS row FROM plato.Input
        );
    )sql";

    Y_UNIT_TEST(StructSomeReplay) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1, 2}) {
                const auto settings = MakeLineageRunSettings(standalone, {}, version);
                const auto replay = WithSomeTraitsPruning(settings);
                for (const auto& capture : {settings, WithoutSomeTraitsPruning(settings), replay, WithSomeTraitsPruning(settings, 0), WithSomeTraitsPruning(settings, 100)}) {
                    CheckSomeTraitsReplay(capture, replay, true, StructSomeQuery, 1);
                }
            }
        }
    }

    Y_UNIT_TEST(CaptureOnlyPruningSkipsMismatch) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1, 2}) {
                const auto settings = MakeLineageRunSettings(standalone, {}, version);
                const auto replay = WithoutSomeTraitsPruning(settings);
                auto capture = WithSomeTraitsPruning(settings);
                capture.ExpectedMayChangeLineage = true;
                CheckSomeTraitsReplay(capture, replay, true, StructSomeQuery, 1);
            }
        }
    }

    Y_UNIT_TEST(FlagsWithoutPruningKeepComparison) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1, 2}) {
                const auto capture = MakeLineageRunSettings(standalone, {}, version);
                CheckSomeTraitsReplay(capture, WithSomeTraitsPruning(capture), false,
                                      "USE plato; INSERT INTO @tmp SELECT key FROM plato.Input", 0, false);
                CheckSomeTraitsReplay(capture, WithSomeTraitsPruning(capture), false, R"sql(
                    USE plato;
                    PRAGMA DisableEmitAggApply;
                    INSERT INTO @tmp SELECT SOME(TableRow()) AS row FROM plato.Input;
                )sql", 0, false);
            }
        }
    }

    Y_UNIT_TEST(DisabledPruningKeepsComparison) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1, 2}) {
                const auto settings = WithoutSomeTraitsPruning(MakeLineageRunSettings(standalone, {}, version));
                CheckSomeTraitsReplay(settings, settings, false, StructSomeQuery, 0, false);
            }
        }
    }

    Y_UNIT_TEST(PruningDoesNotSkipCalculationErrors) {
        for (bool standalone : {false, true}) {
            const auto settings = MakeLineageRunSettings(standalone, {});
            const auto withoutPruning = WithoutSomeTraitsPruning(settings);
            const auto withPruning = WithSomeTraitsPruning(settings);
            for (bool capturedPruning : {false, true}) {
                const auto capture = capturedPruning ? withPruning : withoutPruning;
                auto replay = capturedPruning ? withoutPruning : withPruning;
                TString errors;
                replay.Errors = &errors;
                auto* limit = replay.GatewaysConfig.MutableYqlCore()->AddFlags();
                limit->SetName("LineageOutputLimit");
                limit->AddArgs("0");
                CheckSomeTraitsReplay(capture, replay, false, StructSomeQuery, 0);
                UNIT_ASSERT_STRING_CONTAINS(errors, "Lineage is too large");
            }
        }
    }

    Y_UNIT_TEST(MatchingLineageIsNotSkipped) {
        for (bool standalone : {false, true}) {
            for (ui32 version : {1, 2}) {
                const auto settings = WithSomeTraitsPruning(MakeLineageRunSettings(standalone, {}, version));
                CheckSomeTraitsReplay(settings, settings, true, StructSomeQuery, 0, true, false);
            }
        }
    }
} // Y_UNIT_TEST_SUITE(QPlayerLineageAggregatePruning)

Y_UNIT_TEST_SUITE(QPlayerLineageDqFallback) {
    Y_UNIT_TEST(ReplayFallbackAfterLineageMismatch) {
        auto capture = MakeLineageRunSettings(false, {});
        capture.DqFallbackStage = EDqFallbackStage::AfterOptimize;
        auto replay = capture;
        NYT::TNode statistics;
        replay.Statistics = &statistics;
        // Keep both gateway generations, but omit the fallback marker as in old captures.
        CheckLineageReplay(capture, replay, true, true);
        UNIT_ASSERT_VALUES_EQUAL(statistics["ExecutionStatistics"]["system"]["Fallback"]["count"].AsInt64(), 1);
    }

    Y_UNIT_TEST(CalculationErrorsPreventLateFallback) {
        const auto capture = MakeLineageRunSettings(false, {});
        auto replay = capture;
        replay.DqFallbackStage = EDqFallbackStage::AfterOptimize;
        NYT::TNode statistics;
        replay.Statistics = &statistics;
        TString errors;
        replay.Errors = &errors;
        auto* limit = replay.GatewaysConfig.MutableYqlCore()->AddFlags();
        limit->SetName("LineageOutputLimit");
        limit->AddArgs("0");
        CheckLineageReplay(capture, replay, false, false, false);
        UNIT_ASSERT_STRING_CONTAINS(errors, "Lineage is too large");
        UNIT_ASSERT(!statistics["ExecutionStatistics"]["system"].HasKey("Fallback"));
    }

    Y_UNIT_TEST(CapturedFallbackIsRecorded) {
        for (bool standalone : {false, true}) {
            auto capture = MakeLineageRunSettings(standalone, {});
            capture.DqFallbackStage = EDqFallbackStage::AfterTypeAnnotation;
            NYT::TNode statistics;
            capture.Statistics = &statistics;
            CheckLineageReplay(capture, MakeLineageRunSettings(standalone, {}), true);
            UNIT_ASSERT_VALUES_EQUAL(statistics["ExecutionStatistics"]["system"]["Fallback"]["count"].AsInt64(), 1);
        }
    }

    Y_UNIT_TEST(LateCapturedFallbackIsRecorded) {
        for (auto stage : {EDqFallbackStage::AfterOptimize, EDqFallbackStage::AfterOptimizeAsync}) {
            auto capture = MakeLineageRunSettings(false, {});
            capture.DqFallbackStage = stage;
            CheckLineageReplay(capture, MakeLineageRunSettings(false, {}), true);
        }
    }

    Y_UNIT_TEST(SkipComparisonForCapturedFallback) {
        for (bool standalone : {false, true}) {
            const auto settings = MakeLineageRunSettings(standalone, {});
            for (bool fallback : {false, true}) {
                CheckLineageReplay(settings, settings, fallback, false, true,
                                   "SELECT key FROM plato.Input", {}, fallback);
            }
        }
    }

    Y_UNIT_TEST(NoMarkerKeepsComparison) {
        for (bool standalone : {false, true}) {
            const auto settings = MakeLineageRunSettings(standalone, {});
            auto replay = settings;
            TString errors;
            replay.Errors = &errors;
            CheckLineageReplay(settings, replay, false);
            UNIT_ASSERT_STRING_CONTAINS(errors, "Lineage in replay is different");
        }
    }

    Y_UNIT_TEST(CalculationErrorsAreNotSkipped) {
        for (bool standalone : {false, true}) {
            auto replay = MakeLineageRunSettings(standalone, {});
            TString errors;
            replay.Errors = &errors;
            auto* limit = replay.GatewaysConfig.MutableYqlCore()->AddFlags();
            limit->SetName("LineageOutputLimit");
            limit->AddArgs("0");
            CheckLineageReplay(MakeLineageRunSettings(standalone, {}), replay, false, false, false,
                               "SELECT key FROM plato.Input", {}, true);
            UNIT_ASSERT_STRING_CONTAINS(errors, "Lineage is too large");
        }
    }
} // Y_UNIT_TEST_SUITE(QPlayerLineageDqFallback)

NYT::TNode MakeSharedReadSetLineage(ui32 inputs, ui32 fields) {
    auto lineage = NYT::NodeFromYsonString(R"({Version=2;Reads=[];
        ReadSets=[{Id=0;Inputs=[]}];Writes=[{Id=1;Name="Output";Lineage={}}]})");
    const auto readSetId = i64(inputs) + 1;
    lineage["ReadSets"][0]["Id"] = readSetId;
    for (ui64 input = 1; input <= inputs; ++input) {
        auto read = NYT::NodeFromYsonString(R"({Id=0;Name=""})");
        read["Id"] = i64(input);
        read["Name"] = "Input" + ToString(input);
        lineage["Reads"].Add(std::move(read));
        lineage["ReadSets"][0]["Inputs"].Add(i64(input));
    }
    for (ui32 field = 0; field < fields; ++field) {
        auto dependency = NYT::NodeFromYsonString(R"([{Input=0;Field="";Transforms="Copy"}])");
        const auto name = "column" + ToString(field);
        dependency[0]["Input"] = readSetId;
        dependency[0]["Field"] = name;
        lineage["Writes"][0]["Lineage"][name] = std::move(dependency);
    }
    return lineage;
}

Y_UNIT_TEST_SUITE(QPlayerLineageSchemas) {
    Y_UNIT_TEST(SharedReadSetReferences) {
        for (ui32 inputs : {0U, 1U, 1000U}) {
            for (ui32 fields : {0U, 1U, 1000U}) {
                auto lineage = MakeSharedReadSetLineage(inputs, fields);
                const auto original = NYT::NodeToYsonString(lineage);
                const auto readSetId = i64(inputs) + 2;
                lineage["ReadSets"][0]["Id"] = readSetId;
                for (auto& [field, entries] : lineage["Writes"][0]["Lineage"].AsMap()) {
                    entries[0]["Input"] = readSetId;
                }
                CheckEquvalentLineages(original, NYT::NodeToYsonString(lineage), {}, 4 * 1024 * 1024);
            }
        }
    }

    Y_UNIT_TEST(ComparisonMemoryLimit) {
        const auto lineage = NYT::NodeToYsonString(MakeSharedReadSetLineage(1, 1));
        UNIT_ASSERT_EXCEPTION_CONTAINS(CheckEquvalentLineages(lineage, lineage, {}, 0), std::runtime_error, "Out of memory");
        CheckEquvalentLineages(lineage, lineage, {}, 64 * 1024);
        CheckEquvalentLineages(R"({Reads=[];Writes=[]})", R"({Reads=[];Writes=[]})", {}, 0);
    }

    Y_UNIT_TEST(OverlappingReadSets) {
        const TString original = R"({Version=2;Reads=[{Id=1;Name="Input"};{Id=2;Name="Input"};{Id=3;Name="OtherInput"}];
            ReadSets=[{Id=4;Inputs=[1;2]};{Id=5;Inputs=[2;3]};{Id=6;Inputs=[]}];
            Writes=[{Id=1;Name="Output";Lineage={key=[{Input=4;Field="";Transforms=#};
                {Input=5;Field="";Transforms=#};{Input=1;Field="";Transforms="Copy"};
                {Input=6;Field="unused";Transforms=#}]}}]})";
        const TString expanded = R"({Version=2;Reads=[{Id=1;Name="Input"};{Id=2;Name="Input"};{Id=3;Name="OtherInput"}];
            Writes=[{Id=1;Name="Output";Lineage={key=[{Input=3;Field="";Transforms=#};
                {Input=1;Field="";Transforms="Copy"};{Input=2;Field="";Transforms=#};
                {Input=1;Field="";Transforms=#}]}}]})";
        CheckEquvalentLineages(original, expanded);
        CheckEquvalentLineages(expanded, original);
        auto changed = NYT::NodeFromYsonString(original);
        changed["ReadSets"][1]["Inputs"].AsList().pop_back();
        UNIT_ASSERT_EXCEPTION(CheckEquvalentLineages(NYT::NodeToYsonString(changed), expanded), yexception);
        changed = NYT::NodeFromYsonString(expanded);
        changed["Writes"][0]["Lineage"]["key"][0]["Transforms"] = "";
        UNIT_ASSERT_EXCEPTION(CheckEquvalentLineages(original, NYT::NodeToYsonString(changed)), yexception);
    }

    Y_UNIT_TEST(SharedSchemaReferences) {
        for (ui32 tables : {0U, 1U, 1000U}) {
            for (ui32 fields : {0U, 1U, 1000U}) {
                auto lineage = NYT::NodeFromYsonString(R"({Version=2;Reads=[];Writes=[];
                    SchemaSets=[{Id=1;Schema={}}]})");
                for (ui32 field = 0; field < fields; ++field) {
                    lineage["SchemaSets"][0]["Schema"]["column" + ToString(field)] = "String";
                }
                for (ui32 table = 0; table < tables; ++table) {
                    auto read = NYT::NodeFromYsonString(R"({Id=0;Name="";SchemaRef=1})");
                    read["Id"] = i64(table) + 1;
                    read["Name"] = "Input" + ToString(table);
                    lineage["Reads"].Add(std::move(read));
                }
                auto changed = lineage;
                changed["SchemaSets"][0]["Id"] = 42;
                for (auto& read : changed["Reads"].AsList()) {
                    read["SchemaRef"] = 42;
                }
                CheckEquvalentLineages(NYT::NodeToYsonString(lineage), NYT::NodeToYsonString(changed));
            }
        }
    }

    Y_UNIT_TEST(DistinctReadSchemasReplay) {
        const TString query = "USE plato; "
                              "INSERT INTO @tmp SELECT * FROM Input WITH SCHEMA(name String, ip String); "
                              "INSERT INTO @tmp2 SELECT * FROM Input WITH SCHEMA(name String, age Int64);";
        for (bool standalone : {false, true}) {
            for (ui32 version : {1U, 2U}) {
                const auto withFlag = MakeLineageRunSettings(standalone, {"DistinctReadSchemas"}, version);
                const auto withoutFlag = MakeLineageRunSettings(standalone, {}, version);
                CheckLineageReplay(withFlag, withoutFlag, true, false, false, query);
                CheckLineageReplay(withFlag, withoutFlag, false, false, true, query);
                const auto variants = CaptureLineage(query, withFlag);
                for (const auto& read : variants["Reads"].AsList()) {
                    auto schema = NYT::TNode::CreateMap();
                    schema["Schema"] = ReadLineageSchema(variants, read);
                    schema["YtSchema"] = ReadLineageSchema(variants, read, "YtSchema");
                    CheckLineageReplay(withoutFlag, withFlag, true, true, false, query, schema);
                }
            }
        }
    }

    Y_UNIT_TEST(UnambiguousReadSchemasAreChecked) {
        const auto schema = NYT::NodeFromYsonString(R"({Schema={wrong="String"};YtSchema={wrong="string"}})");
        for (bool standalone : {false, true}) {
            for (ui32 version : {1U, 2U}) {
                for (const auto& flags : {TVector<TString>{}, TVector<TString>{"DistinctReadSchemas"}}) {
                    const auto settings = MakeLineageRunSettings(standalone, flags, version);
                    CheckLineageReplay(settings, settings, false, false, false, "SELECT key FROM plato.Input", schema);
                }
            }
        }
    }

    Y_UNIT_TEST(AmbiguousSchemasAreIgnored) {
        const TString original = R"({Reads=[{Id=1;Name="Input";Schema={key="String"}};
            {Id=2;Name="Input";Schema={key="Int32"}};{Id=3;Name="OtherInput";Schema={key="String"}}];Writes=[{Id=1;Name="Output";
            Schema={key="String"};Lineage={key=[{Input=1;Field="key";Transforms="Copy"}]}}]})";
        auto changed = NYT::NodeFromYsonString(original);
        std::swap(changed["Reads"][0], changed["Reads"][1]);
        changed["Reads"][0]["Schema"]["key"] = "Double";
        changed["Writes"][0]["Lineage"]["key"][0]["Input"] = 2;
        CheckEquvalentLineages(original, NYT::NodeToYsonString(changed));
        for (const TString field : {"Field", "Transforms"}) {
            auto invalid = changed;
            invalid["Writes"][0]["Lineage"]["key"][0][field] = "different";
            UNIT_ASSERT_EXCEPTION(CheckEquvalentLineages(original, NYT::NodeToYsonString(invalid)), yexception);
        }
        auto invalid = changed;
        invalid["Reads"][2]["Schema"]["key"] = "Int32";
        UNIT_ASSERT_EXCEPTION(CheckEquvalentLineages(original, NYT::NodeToYsonString(invalid)), yexception);
        invalid = changed;
        invalid["Reads"].AsList().pop_back();
        UNIT_ASSERT_EXCEPTION(CheckEquvalentLineages(original, NYT::NodeToYsonString(invalid)), yexception);
        changed["Writes"][0]["Schema"]["key"] = "Int32";
        UNIT_ASSERT_EXCEPTION(CheckEquvalentLineages(original, NYT::NodeToYsonString(changed)), yexception);
    }

    Y_UNIT_TEST(RepeatedUnambiguousSchemaIsChecked) {
        const TString original = R"({Reads=[{Id=1;Name="Input";Schema={key="String"}};
            {Id=2;Name="Input";Schema={key="String"}}];Writes=[]})";
        auto changed = NYT::NodeFromYsonString(original);
        for (auto& read : changed["Reads"].AsList()) {
            read["Schema"]["key"] = "Int32";
        }
        UNIT_ASSERT_EXCEPTION(CheckEquvalentLineages(original, NYT::NodeToYsonString(changed)), yexception);
    }

    Y_UNIT_TEST(VersionTwoReferencesAreResolved) {
        const TString referenced = R"({Version=2;
            SchemaSets=[{Id=10;Schema={key="String"}}];YtSchemaSets=[{Id=20;YtSchema={key="string"}}];
            Reads=[{Id=4;Name="Input";SchemaRef=10;YtSchemaRef=20};
                   {Id=5;Name="OtherInput";SchemaRef=10;YtSchemaRef=20}];
            ReadSets=[{Id=6;Inputs=[4;5]}];
            LineageSets=[{Id=30;Lineage=[{Input=6;Field="key";Transforms="Copy"}]}];
            Writes=[{Id=2;Name="Output";SchemaRef=10;YtSchemaRef=20;Lineage={key=[{Ref=30}]}}]})";
        const TString inlined = R"({Version=2;
            Reads=[{Id=2;Name="Input";Schema={key="String"};YtSchema={key="string"}};
                   {Id=1;Name="OtherInput";Schema={key="String"};YtSchema={key="string"}}];
            Writes=[{Id=9;Name="Output";Schema={key="String"};YtSchema={key="string"};
                Lineage={key=[{Input=2;Field="key";Transforms="Copy"};
                              {Input=1;Field="key";Transforms="Copy"}]}}]})";
        CheckEquvalentLineages(referenced, inlined);
        CheckEquvalentLineages(inlined, referenced);
        auto changed = NYT::NodeFromYsonString(referenced);
        changed["SchemaSets"][0]["Schema"]["key"] = "Int64";
        UNIT_ASSERT_EXCEPTION(CheckEquvalentLineages(inlined, NYT::NodeToYsonString(changed)), yexception);
    }

    Y_UNIT_TEST(EmptyAndUnknownLineage) {
        for (const TString lineage : {R"({Reads=[];Writes=[]})", R"({Error="calculation failed"})",
                                      R"({Reads=[];Writes=[{Id=1;Name="Output";Lineage=#}]})"}) {
            CheckEquvalentLineages(lineage, lineage);
        }
        UNIT_ASSERT_EXCEPTION(CheckEquvalentLineages(R"({Reads=[];Writes=[]})", R"({Version=2;Reads=[];Writes=[]})"), yexception);
    }
} // Y_UNIT_TEST_SUITE(QPlayerLineageSchemas)
