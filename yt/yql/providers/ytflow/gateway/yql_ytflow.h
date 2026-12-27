#pragma once

#include "yql_ytflow_worker_runner.h"
#include "yql_ytflow_yt_clients_cache.h"

#include <yql/essentials/core/file_storage/file_storage.h>
#include <yql/essentials/minikql/mkql_function_registry.h>

#include <yt/yql/providers/ytflow/provider/yql_ytflow_gateway.h>

#include <memory>


namespace NYql {

class TYtflowGatewayConfig;
using TYtflowGatewayConfigPtr = std::shared_ptr<TYtflowGatewayConfig>;

class TYtflowStaticGatewayConfig;
using TYtflowStaticGatewayConfigPtr = std::shared_ptr<TYtflowStaticGatewayConfig>;

struct TYtflowServices
{
    const NKikimr::NMiniKQL::IFunctionRegistry* FunctionRegistry = nullptr;
    const TTypeAnnotationContext* Types = nullptr;

    TFileStoragePtr FileStorage;
    TYtflowGatewayConfigPtr Config;
    TYtflowStaticGatewayConfigPtr StaticConfig;

    NYtflow::IYtClientsCachePtr YtClientsCache;
    NYtflow::IYtflowWorkerRunnerPtr WorkerRunner;
};

IYtflowGateway::TPtr CreateYtflowGateway(const TYtflowServices& services);

} // namespace NYql
