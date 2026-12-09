#include <yt/yt/flow/library/cpp/misc/testing/env_guard.h>

#include <yt/yt/flow/library/cpp/runner/config.h>

#include <yt/yt/library/tvm/service/tvm_manager.h>
#include <yt/yt/library/tvm/service/tvm_service.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow {
namespace {

using namespace NAuth;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowTvmConfigTest, LegacyLocalConfigRemainsCompatible)
{
    if (IsDummyTvmServiceImplementation()) {
        GTEST_SKIP();
    }

    auto* manager = TTvmManager::Get();
    auto originalService = manager->TryGetTvmService();
    auto originalConfig = originalService
        ? DynamicPointerCast<TTvmManagerConfig>(originalService->GetConfig())
        : nullptr;
    auto restoreGuard = Finally([&] {
        manager->Configure(originalConfig);
    });

    NTesting::TEnvGuard tvmIdGuard("TVM_ID", "123");
    auto localConfig = ConvertTo<TFlowNodeConfigPtr>(TYsonStringBuf(R"({
        cluster_url = test;
        path = "//pipeline";
        tvm = {
            client_self_id_env = TVM_ID;
            client_self_secret_env = TVM_SECRET;
            enable_mock = %true;
            require_mock_secret = %false;
        };
    })"));
    auto sharedConfig = ConvertTo<TFlowNodeConfigPtr>(TYsonStringBuf(R"({
        cluster_url = test;
        path = "//pipeline";
        tvm_manager = {
            client_self_id_env = TVM_ID;
            client_self_secret_env = TVM_SECRET;
            enable_mock = %true;
            require_mock_secret = %false;
        };
    })"));

    auto localService = CreateDynamicTvmService(localConfig->Tvm);
    manager->Configure(localConfig->TryGetSingletonConfig<TTvmManagerConfig>());
    EXPECT_FALSE(manager->TryGetTvmService());
    EXPECT_FALSE(manager->TryGetDynamicTvmService());

    manager->Configure(sharedConfig->GetSingletonConfig<TTvmManagerConfig>());
    auto sharedService = manager->TryGetDynamicTvmService();
    EXPECT_EQ(sharedService, manager->TryGetTvmService());
    EXPECT_FALSE(TryCreateTvmService(nullptr));
    EXPECT_FALSE(TryCreateDynamicTvmService(nullptr));
    EXPECT_THROW(CreateTvmService(nullptr), TErrorException);
    EXPECT_THROW(CreateDynamicTvmService(nullptr), TErrorException);
    ASSERT_TRUE(localService);
    ASSERT_TRUE(sharedService);

    for (const auto* alias : {"yt", "tracing"}) {
        SCOPED_TRACE(alias);
        auto localTicket = localService->GetServiceTicket(alias);
        EXPECT_FALSE(localTicket.empty());
        EXPECT_EQ(localTicket, sharedService->GetServiceTicket(alias));
    }

    EXPECT_EQ(TTvmId(456), localService->ParseServiceTicket("TestTicket-456-123").TvmId);
    EXPECT_EQ(TTvmId(456), sharedService->ParseServiceTicket("TestTicket-456-123").TvmId);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
