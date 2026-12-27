#include <yt/yql/tools/dq/job_config/job_config.h>

#include <library/cpp/testing/common/scope.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/file.h>
#include <util/system/tempfile.h>

using namespace NYql::NDq::NJobConfig;

Y_UNIT_TEST_SUITE(TJobConfigTest) {
    Y_UNIT_TEST(ConfigReadsFromFile) {
        const TTempFile file(BackendConfigFile);
        const TString config = "ClusterName: \"from-file\"\n";
        TFileOutput(file.Name()).Write(config);
        UNIT_ASSERT_VALUES_EQUAL(ReadProtoConfigText(file.Name()), config);
    }

    Y_UNIT_TEST(MissingConfigReturnsEmptyText) {
        UNIT_ASSERT(ReadProtoConfigText("missing_backend_config.cfg").empty());
    }

    Y_UNIT_TEST(LegacyVaultStillOverridesFile) {
        const TTempFile file("backend_config.cfg");
        TFileOutput(file.Name()).Write("ClusterName: \"from-file\"");
        {
            const NTesting::TScopedEnvironment vault("YT_SECURE_VAULT_YT_BACKEND", "ClusterName: \"from-vault\"");
            UNIT_ASSERT_VALUES_EQUAL(ReadProtoConfigText("YT_BACKEND", file.Name()), "ClusterName: \"from-vault\"");
        }
        const NTesting::TScopedEnvironment vault("YT_SECURE_VAULT_YT_BACKEND", "");
        UNIT_ASSERT_VALUES_EQUAL(ReadProtoConfigText("YT_BACKEND", file.Name()), "ClusterName: \"from-file\"");
    }

    Y_UNIT_TEST(WorkerTokenIsInjectedIntoBothConfigs) {
        const NTesting::TScopedEnvironment vault("YT_SECURE_VAULT_YT_TOKEN", "worker-test-token");
        NYql::NProto::TDqConfig::TYtCoordinator coordinator;
        NYql::NProto::TDqConfig::TYtBackend backend;
        ApplyTokenFromVault(coordinator, backend);
        UNIT_ASSERT_VALUES_EQUAL(coordinator.GetToken(), "worker-test-token");
        UNIT_ASSERT_VALUES_EQUAL(backend.GetToken(), "worker-test-token");
        UNIT_ASSERT(!coordinator.HasTokenFile());
        UNIT_ASSERT(!backend.HasTokenFile());
    }
} // Y_UNIT_TEST_SUITE(TJobConfigTest)
