#include <contrib/ydb/library/yql/providers/dq/provider/yql_dq_statistics_json.h>

#include <library/cpp/testing/unittest/registar.h>

#include <yt/yql/providers/yt/gateway/file/yql_yt_file.h>
#include <yt/yql/providers/yt/gateway/file/yql_yt_file_comp_nodes.h>
#include <yt/yql/providers/yt/gateway/file/yql_yt_file_services.h>
#include <yt/yql/providers/yt/lib/ut_common/yql_ut_common.h>
#include <yt/yql/providers/yt/provider/yql_yt_provider.h>

#include <contrib/ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io_factory.h>
#include <contrib/ydb/library/yql/dq/comp_nodes/yql_common_dq_factory.h>
#include <contrib/ydb/library/yql/dq/transform/yql_common_dq_transform.h>

#include <yql/essentials/providers/common/comp_nodes/yql_factory.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>

#include <contrib/ydb/library/yql/providers/dq/common/yql_dq_common.h>
#include <contrib/ydb/library/yql/providers/dq/common/yql_dq_settings.h>
#include <contrib/ydb/library/yql/providers/dq/counters/counters.h>
#include <yt/yql/providers/dq/local_gateway/yql_dq_gateway_local.h>
#include <contrib/ydb/library/yql/providers/dq/provider/exec/yql_dq_exectransformer.h>
#include <contrib/ydb/library/yql/providers/dq/provider/yql_dq_gateway.h>
#include <contrib/ydb/library/yql/providers/dq/provider/yql_dq_provider.h>

#include <yql/essentials/core/cbo/simple/cbo_simple.h>
#include <yql/essentials/core/facade/yql_facade.h>
#include <yql/essentials/core/file_storage/impl/file_storage.h>
#include <yql/essentials/core/file_storage/proto/file_storage.pb.h>
#include <yql/essentials/core/services/mounts/yql_mounts.h>
#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/utils/log/log.h>

#include <library/cpp/testing/common/env.h>
#include <util/stream/tee.h>
#include <util/string/cast.h>

#include <atomic>

using namespace NYql;

namespace {

class TFallbackDqGateway final: public IDqGateway {
public:
    size_t GetExecutePlanCalls() const {
        return ExecutePlanCalls_.load();
    }

    NThreading::TFuture<void> OpenSession(const TString&, const TString&) final {
        return NThreading::MakeFuture();
    }

    NThreading::TFuture<TResult> ExecutePlan(
        const TString&,
        NDqs::TPlan&&,
        const TVector<TString>&,
        const THashMap<TString, TString>&,
        const THashMap<TString, TString>&,
        const TDqSettings::TPtr&,
        const TDqProgressWriter&,
        const THashMap<TString, TString>&,
        bool,
        ui64) final
    {
        ++ExecutePlanCalls_;

        TResult result;
        result.SetSuccess();
        result.Fallback = true;
        result.Timeout = true;
        result.AddIssue(TIssue("Fatal Error").SetCode(TIssuesIds::DQ_GATEWAY_ERROR, TSeverityIds::S_ERROR));
        result.AddIssue(TIssue("Execution timeout").SetCode(TIssuesIds::DQ_GATEWAY_ERROR, TSeverityIds::S_ERROR));
        return NThreading::MakeFuture(std::move(result));
    }

private:
    std::atomic_size_t ExecutePlanCalls_ = 0;
};

const TString EvaluateForCode = R"(
USE plato;

$values = (
    SELECT AGGREGATE_LIST(key)
    FROM AS_TABLE([<|key:"value"|>])
);

DEFINE ACTION $emit($value) AS
    SELECT $value;
END DEFINE;

EVALUATE FOR $value IN $values DO $emit($value);
)";

// Runs a YQL/SQL program through the DQ engine with optional YT file data sources.
// maxTasksPerOperation sets the DQ limit on tasks per query.
bool RunDqProgram(
    const TString& code,
    ui32 maxTasksPerOperation,
    const THashMap<TString, TString>& tableFiles,
    TString* errorsMessage = nullptr,
    IDqGateway::TPtr dqGateway = {},
    bool loadMathUdf = false,
    bool enablePrecompute = false,
    bool forceDq = true)
{
    NLog::YqlLoggerScope logger("cerr", false);

    IOutputStream* errorsOutput = &Cerr;
    TMaybe<TStringOutput> errorsMessageOutput;
    TMaybe<TTeeOutput> tee;
    if (errorsMessage) {
        errorsMessageOutput.ConstructInPlace(*errorsMessage);
        tee.ConstructInPlace(&*errorsMessageOutput, &Cerr);
        errorsOutput = &*tee;
    }

    TGatewaysConfig gatewaysConfig;
    {
        auto& dqCfg = *gatewaysConfig.MutableDq();
        auto addSetting = [&](const TString& name, const TString& value) {
            auto* s = dqCfg.AddDefaultSettings();
            s->SetName(name);
            s->SetValue(value);
        };
        addSetting("EnableComputeActor", "1");
        addSetting("MaxTasksPerOperation", ToString(maxTasksPerOperation));
        if (enablePrecompute) {
            addSetting("AnalyzeQuery", "true");
            addSetting("_EnablePrecompute", "1");
        }
    }

    auto functionRegistry = NKikimr::NMiniKQL::CreateFunctionRegistry(
        NKikimr::NMiniKQL::CreateBuiltinRegistry())->Clone();
    auto functionRegistryWithUdfs = functionRegistry->Clone();
    if (loadMathUdf) {
        // Keep Math out of the DQ registry so EvaluateExpr must use the gateway.
#if defined(_darwin_)
        const auto udfPath = BinaryPath("yql/essentials/udfs/common/math/libmath_udf.dylib");
#else
        const auto udfPath = BinaryPath("yql/essentials/udfs/common/math/libmath_udf.so");
#endif
        functionRegistryWithUdfs->LoadUdfs(udfPath, {});
        UNIT_ASSERT(!functionRegistry->IsLoadedUdfModule("Math"));
        UNIT_ASSERT(functionRegistryWithUdfs->IsLoadedUdfModule("Math"));
    }

    TVector<TDataProviderInitializer> dataProvidersInit;

    auto yqlNativeServices = NFile::TYtFileServices::Make(functionRegistryWithUdfs.Get(), tableFiles);
    auto ytGateway = CreateYtFileGateway(yqlNativeServices);
    dataProvidersInit.push_back(
        GetYtNativeDataProviderInitializer(ytGateway, MakeSimpleCBOOptimizerFactory(), {}));

    auto dqCompFactory = NKikimr::NMiniKQL::GetCompositeWithBuiltinFactory({
        NYql::GetCommonDqFactory(),
        NKikimr::NMiniKQL::GetYqlFactory(),
        NFile::GetYtFileFactory(yqlNativeServices)
    });
    auto dqTaskTransformFactory = NYql::CreateCompositeTaskTransformFactory({
        NYql::CreateCommonDqTaskTransformFactory()
    });
    if (!dqGateway) {
        dqGateway = CreateLocalDqGateway(
            functionRegistry.Get(), dqCompFactory, dqTaskTransformFactory,
            {}, false, MakeIntrusive<NYql::NDq::TDqAsyncIoFactory>());
    }

    auto storage = NYql::CreateAsyncFileStorage({});
    dataProvidersInit.push_back(
        NYql::GetDqDataProviderInitializer(
            &CreateDqExecTransformer, dqGateway, dqCompFactory, {}, storage));

    TExprContext moduleCtx;
    IModuleResolver::TPtr moduleResolver;
    YQL_ENSURE(GetYqlDefaultModuleResolver(moduleCtx, moduleResolver));

    TProgramFactory factory(true, functionRegistry.Get(), 0ULL, dataProvidersInit, "ut");
    factory.SetGatewaysConfig(&gatewaysConfig);
    factory.SetModules(moduleResolver);
    if (loadMathUdf) {
        factory.SetUdfResolver(NCommon::CreateSimpleUdfResolver(
            functionRegistryWithUdfs.Get(), storage, /*useFakeMD5=*/true));
    }

    auto program = factory.Create("program", code);

    NSQLTranslation::TTranslationSettings sqlSettings;
    sqlSettings.SyntaxVersion = 1;
    sqlSettings.V0Behavior = NSQLTranslation::EV0Behavior::Disable;
    sqlSettings.Flags.insert("DqEngineEnable");
    if (forceDq) {
        sqlSettings.Flags.insert("DqEngineForce");
    }
    sqlSettings.ClusterMapping["plato"] = TString(YtProviderName);

    if (!program->ParseSql(sqlSettings)) {
        program->PrintErrorsTo(*errorsOutput);
        return false;
    }

    if (!program->Compile("user")) {
        program->PrintErrorsTo(*errorsOutput);
        return false;
    }

    auto status = program->Run("user", nullptr, nullptr, nullptr);
    if (status == TProgram::TStatus::Error) {
        program->PrintErrorsTo(*errorsOutput);
        return false;
    }

    if (errorsMessage) {
        program->PrintErrorsTo(*errorsOutput);
    }
    return true;
}
}

Y_UNIT_TEST_SUITE(DqProjectSettings) {
Y_UNIT_TEST(PrecedenceAndRestore) {
    NYql::TGatewaysConfig config;
    auto* flag = config.MutableDq()->AddDefaultSettings();
    flag->SetName("MaxTasksPerStage");
    flag->SetValue("10");
    NYql::TProjectSettings settings;
    settings.AddPragma("dq.MaxTasksPerStage", "0");
    settings.AddPragma("dq.EnableInsert", TVector<TString>{});
    settings.AddPragma("yt.Unknown", "ignored");
    NYql::TDqConfiguration configuration(/*strictConfigValidation=*/true);
    configuration.Init(config.GetDq(), [](const auto&) { return true; }, settings);
    UNIT_ASSERT_VALUES_EQUAL(configuration.MaxTasksPerStage.Get().GetRef(), 0);
    UNIT_ASSERT(configuration.EnableInsert.Get().GetRef());
    configuration.Dispatch(NYql::NCommon::ALL_CLUSTERS, "MaxTasksPerStage", TString("20"),
        NYql::NCommon::ISettingDispatcher::EStage::STATIC, NYql::NCommon::GetDefaultErrorCallback());
    UNIT_ASSERT_VALUES_EQUAL(configuration.MaxTasksPerStage.Get().GetRef(), 20);
    configuration.Restore();
    UNIT_ASSERT_VALUES_EQUAL(configuration.MaxTasksPerStage.Get().GetRef(), 0);
}

Y_UNIT_TEST(ValidationRespectsStrictMode) {
    for (bool strict : {false, true}) {
        for (const auto& name : {"dq.Unknown", "dq._AnalyzeQueryPercentage", "dq.MaxTasksPerStage"}) {
            NYql::TDqConfiguration configuration(strict);
            NYql::TProjectSettings settings;
            settings.AddPragma(name, "invalid");
            if (strict && TStringBuf(name) != "dq.Unknown") {
                UNIT_ASSERT_EXCEPTION(configuration.Init(NYql::TGatewaysConfig().GetDq(),
                    [](const auto&) { return true; }, settings), NYql::TErrorException);
            } else {
                configuration.Init(NYql::TGatewaysConfig().GetDq(), [](const auto&) { return true; }, settings);
                if (TStringBuf(name) == "dq.Unknown") {
                    UNIT_ASSERT(!configuration.AcceptsProjectSetting(settings.Pragmas.front()));
                }
            }
        }
    }
}
}

Y_UNIT_TEST_SUITE(TestCommon) {

Y_UNIT_TEST(ParseCounterName) {
    TString prefix = "Prefix";
    std::map<TString, TString> labels = {
        {"Label1", "Value1"},
        {"Lavel2", "Value2"}
    };
    TString name = "CounterName";

    TString counterName = TCounters::GetCounterName(prefix, labels, name);

    TString prefix2, name2;
    std::map<TString, TString> labels2;

    NCommon::ParseCounterName(
        &prefix2, &labels2, &name2, counterName
    );

    UNIT_ASSERT_EQUAL(prefix, prefix2);
    UNIT_ASSERT_EQUAL(name, name2);
    UNIT_ASSERT_EQUAL(labels, labels2);
}

Y_UNIT_TEST(CollectTaskRunnerStatisticsByStage) {
    TOperationStatistics taskRunner;

    taskRunner.Entries.push_back(
        TOperationStatistics::TEntry(
            TCounters::GetCounterName(
                "Prefix",
                {
                    {"Input", "2"},
                    {"Stage", "10"},
                    {"Task", "1"},
                },
                "Counter1"),
            1, 2, 3, 4, 5
        )
    );

    taskRunner.Entries.push_back(
        TOperationStatistics::TEntry(
            TCounters::GetCounterName(
                "Prefix",
                {
                    {"Output", "3"},
                    {"Stage", "10"},
                    {"Task", "1"},
                },
                "Counter2"),
            1, 2, 3, 4, 5
        )
    );

    taskRunner.Entries.push_back(
        TOperationStatistics::TEntry(
            TCounters::GetCounterName(
                "Prefix",
                {
                    {"Stage", "10"},
                    {"Task", "1"},
                },
                "Counter3"),
            1, 2, 3, 4, 5
        )
    );

    TStringStream result;
    {
        NYson::TYsonWriter writer(&result, NYT::NYson::EYsonFormat::Pretty);
        CollectTaskRunnerStatisticsByStage(writer, taskRunner, true);
    }
    TString expected = R"__({
    "Stage=10" = {
        "Input" = {
            "total" = {
                "Counter1" = {
                    "sum" = 1;
                    "count" = 5;
                    "avg" = 0;
                    "max" = 2;
                    "min" = 3
                }
            }
        };
        "Output" = {
            "total" = {
                "Counter2" = {
                    "sum" = 1;
                    "count" = 5;
                    "avg" = 0;
                    "max" = 2;
                    "min" = 3
                }
            }
        };
        "Source" = {
            "total" = {}
        };
        "Sink" = {
            "total" = {}
        };
        "Task" = {
            "total" = {
                "Counter3" = {
                    "sum" = 1;
                    "count" = 5;
                    "avg" = 0;
                    "max" = 2;
                    "min" = 3
                }
            }
        }
    }
})__";
    UNIT_ASSERT_STRINGS_EQUAL(expected, result.Str());
}

Y_UNIT_TEST(CollectTaskRunnerStatisticsByTask) {
    TOperationStatistics taskRunner;

    taskRunner.Entries.push_back(
        TOperationStatistics::TEntry(
            TCounters::GetCounterName(
                "Prefix",
                {
                    {"InputChannel", "2"},
                    {"Stage", "10"},
                    {"Task", "1"},
                },
                "Counter1"),
            1, 2, 3, 4, 5
        )
    );

    taskRunner.Entries.push_back(
        TOperationStatistics::TEntry(
            TCounters::GetCounterName(
                "Prefix",
                {
                    {"OutputChannel", "3"},
                    {"Stage", "10"},
                    {"Task", "1"},
                },
                "Counter2"),
            1, 2, 3, 4, 5
        )
    );

    taskRunner.Entries.push_back(
        TOperationStatistics::TEntry(
            TCounters::GetCounterName(
                "Prefix",
                {
                    {"Stage", "10"},
                    {"Task", "1"},
                },
                "Counter3"),
            1, 2, 3, 4, 5
        )
    );

    TStringStream result;
    {
        NYson::TYsonWriter writer(&result, NYT::NYson::EYsonFormat::Pretty);
        CollectTaskRunnerStatisticsByTask(writer, taskRunner);
    }
    TString expected = R"__({
    "Stage=10" = {
        "Task=1" = {
            "Input=2" = {
                "Counter1" = {
                    "sum" = 1;
                    "count" = 5;
                    "avg" = 4;
                    "max" = 2;
                    "min" = 3
                }
            };
            "Output=3" = {
                "Counter2" = {
                    "sum" = 1;
                    "count" = 5;
                    "avg" = 4;
                    "max" = 2;
                    "min" = 3
                }
            };
            "Generic" = {
                "Counter3" = {
                    "sum" = 1;
                    "count" = 5;
                    "avg" = 4;
                    "max" = 2;
                    "min" = 3
                }
            }
        }
    }
})__";
    UNIT_ASSERT_STRINGS_EQUAL(expected, result.Str());
}

}

Y_UNIT_TEST_SUITE(YqlDqExecTests) {

Y_UNIT_TEST(CboStatisticsSurviveReadProjectionAndStageConstruction) {
    const TString code = R"(
USE plato;
PRAGMA CostBasedOptimizer = 'native';
PRAGMA dq.EnableDqReplicate = 'true';

SELECT a.value, b.value, c.value
FROM Input AS a
JOIN Input AS b ON a.key = b.key
JOIN Input AS c ON b.subkey = c.subkey;
    )";

    TTestTablesMapping testTables;
    TString issues;
    UNIT_ASSERT_C(RunDqProgram(code, 100, testTables, &issues), issues);
    UNIT_ASSERT_C(!issues.Contains("couldn't load statistics"), issues);
}

Y_UNIT_TEST(CboStatisticsSurviveAggregateAndUnionStages) {
    const TString code = R"(
USE plato;
PRAGMA CostBasedOptimizer = 'native';
PRAGMA dq.EnableDqReplicate = 'true';

$totals = (
    SELECT key, SUM(LENGTH(value)) AS total FROM Input GROUP BY key
    UNION ALL
    SELECT subkey AS key, SUM(LENGTH(value)) AS total FROM Input GROUP BY subkey
);

SELECT a.key, a.total, b.total, c.value
FROM $totals AS a
JOIN $totals AS b ON a.key = b.key
JOIN Input AS c ON b.key = c.key
WHERE a.total > 0;
    )";

    TTestTablesMapping testTables;
    TString issues;
    UNIT_ASSERT_C(RunDqProgram(code, 100, testTables, &issues), issues);
    UNIT_ASSERT_C(!issues.Contains("couldn't load statistics"), issues);
}

// Reading from a YT table creates DQ source stages. The number of stages
// serves as a lower bound for the number of tasks (at least one task per
// stage). When stagesCount exceeds maxTasksPerOperation and no fallback is
// allowed (DqEngineForce), the exec transformer must report a user-friendly
// stages error message rather than crashing with YQL_ENSURE.
Y_UNIT_TEST(TooManyStagesErrorMessage) {
    const TString code = R"(
USE plato;
SELECT key FROM Input;
    )";

    TTestTablesMapping testTables;
    THashMap<TString, TString> tableFiles = {
        {"yt.plato.Input",  testTables.TmpInput.Name()},
        {"yt.plato.Output", testTables.TmpOutput.Name()},
    };

    TString errorMessage;
    bool ok = RunDqProgram(code, /*maxTasksPerOperation=*/0, tableFiles, &errorMessage);
    UNIT_ASSERT_C(!ok, "Expected failure: too many stages");
    UNIT_ASSERT_STRING_CONTAINS(errorMessage, "stages exceeds the limit");
}

Y_UNIT_TEST(EvaluateForReportsDqExecutionIssuesWhenFallbackIsForbidden) {
    THashMap<TString, TString> tableFiles;
    auto dqGateway = MakeIntrusive<TFallbackDqGateway>();

    TString errorMessage;
    bool ok = RunDqProgram(
        EvaluateForCode,
        /*maxTasksPerOperation=*/100,
        tableFiles,
        &errorMessage,
        dqGateway);

    UNIT_ASSERT_C(!ok, "Expected forced DQ evaluation failure");
    UNIT_ASSERT_C(dqGateway->GetExecutePlanCalls() > 0, "Expected the query to reach DQ gateway execution");
    UNIT_ASSERT_STRING_CONTAINS(errorMessage, "Gateway Error");
    UNIT_ASSERT_STRING_CONTAINS(errorMessage, "Fatal Error");
    UNIT_ASSERT_STRING_CONTAINS(errorMessage, "Execution timeout");
}

Y_UNIT_TEST(StaticNetworkProjectPreventsEvaluateExprDqOffload) {
    const TString codeWithoutStaticNetworkProject = R"(
USE plato;

SELECT EvaluateExpr(Math::Sqrt(169.0));
    )";

    const TString codeWithStaticNetworkProject = TStringBuilder()
        << "PRAGMA yt.StaticNetworkProject = 'soc_lookups';\n"
        << codeWithoutStaticNetworkProject;

    auto run = [](const TString& code, const IDqGateway::TPtr& dqGateway, TString* errorMessage) {
        return RunDqProgram(
            code,
            /*maxTasksPerOperation=*/100,
            /*tableFiles=*/{},
            errorMessage,
            dqGateway,
            /*loadMathUdf=*/true,
            /*enablePrecompute=*/true,
            /*forceDq=*/false);
    };

    auto controlGateway = MakeIntrusive<TFallbackDqGateway>();
    TString controlErrorMessage;
    run(codeWithoutStaticNetworkProject, controlGateway, &controlErrorMessage);
    UNIT_ASSERT_VALUES_EQUAL_C(
        controlGateway->GetExecutePlanCalls(),
        1,
        "The control query must call DQ gateway exactly once: "
            << controlErrorMessage);

    auto staticNetworkGateway = MakeIntrusive<TFallbackDqGateway>();
    TString staticNetworkErrorMessage;
    const bool ok = run(codeWithStaticNetworkProject, staticNetworkGateway, &staticNetworkErrorMessage);
    UNIT_ASSERT_C(ok, staticNetworkErrorMessage);
    UNIT_ASSERT_VALUES_EQUAL_C(
        staticNetworkGateway->GetExecutePlanCalls(),
        0,
        "EvaluateExpr with yt.StaticNetworkProject must fall back before DQ execution");
}
}
