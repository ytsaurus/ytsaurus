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
#include <yql/essentials/utils/string/trim_indent.h>

#include <library/cpp/yson/node/node_io.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/system/user.h>
#include <util/system/tempfile.h>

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

struct TRunSettings {
    bool IsSql = true;
    bool IsPg = false;
    bool Lineage = false;
    bool OptimizeOnly = false;
    THashMap<TString, TString> Tables;
    TMaybe<TString> ParametersYson;
    THashMap<TString, TString> StaticFiles, DynamicFiles;
    bool ChangeTime = false;
    TVector<std::pair<TString, TCredential>> Credentials;
    TGatewaysConfig GatewaysConfig;
    TMaybe<THashSet<TString>> ExpectedLineageFlags;
};

struct TLineageContextCapture final: IPipelineConfigurator {
    mutable TIntrusivePtr<TTypeAnnotationContext> Types;

    void AfterCreate(TTransformationPipeline* pipeline) const override {
        Types = pipeline->GetTypeAnnotationContext();
    }

    void AfterTypeAnnotation(TTransformationPipeline*) const override {
    }

    void AfterOptimize(TTransformationPipeline*) const override {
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

    if (runSettings.ExpectedLineageFlags) {
        UNIT_ASSERT(lineageContext.Types);
        UNIT_ASSERT(lineageContext.Types->LineageSettings.Flags == *runSettings.ExpectedLineageFlags);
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

IQStoragePtr CopyLineageCapture(const IQStoragePtr& source, bool legacy, bool corrupt) {
    auto storage = MakeMemoryQStorage();
    auto writer = storage->MakeWriter("foo", {});
    auto iterator = source->MakeIterator("foo", {});
    while (auto item = iterator->Next().GetValueSync()) {
        if (item->Key.Component == "Lineage") {
            if (item->Key.Label == "LineageFlags") {
                if (legacy) {
                    continue;
                }
            } else if (corrupt) {
                auto lineage = NYT::NodeFromYsonString(item->Value);
                UNIT_ASSERT(!lineage["Reads"].AsList().empty());
                lineage["Reads"][0]["Name"] = "different_table";
                item->Value = NYT::NodeToYsonString(lineage);
            }
        }
        writer->Put(item->Key, item->Value).GetValueSync();
    }
    writer->Commit().GetValueSync();
    return storage;
}

void CheckLineageReplay(TRunSettings capture, const TRunSettings& replay, bool expected,
                        bool legacy = false, bool corrupt = true,
                        const TString& query = "SELECT key FROM plato.Input") {
    WithTables([&](const auto& tables) {
        capture.Tables = tables;
        auto storage = MakeMemoryQStorage();
        TQContext saving(storage->MakeWriter("foo", {}));
        UNIT_ASSERT(RunProgram(false, query, saving, capture));
        saving.GetWriter()->Commit().GetValueSync();
        const TString label = capture.Lineage ? "StandaloneLineage" : "LineageResult";
        auto reader = storage->MakeReader("foo", {});
        UNIT_ASSERT(reader->Get({.Component = "Lineage", .Label = label}).GetValueSync());
        UNIT_ASSERT(reader->Get({.Component = "Lineage", .Label = "LineageFlags"}).GetValueSync());
        auto replayStorage = CopyLineageCapture(storage, legacy, corrupt);
        TQContext loading(replayStorage->MakeReader("foo", {}));
        UNIT_ASSERT_VALUES_EQUAL(RunProgram(true, "", loading, replay), expected);
    });
}

Y_UNIT_TEST_SUITE(QPlayerLineageFlags) {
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
