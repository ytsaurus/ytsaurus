#include <yt/yt/python/driver/lib/descriptor.h>
#include <yt/yt/python/driver/lib/response.h>
#include <yt/yt/python/driver/lib/error.h>
#include <yt/yt/python/driver/lib/helpers.h>
#include <yt/yt/python/driver/lib/driver.h>

#include <yt/yt/python/common/helpers.h>
#include <yt/yt/python/common/buffered_stream.h>

#include <yt/yt/ytlib/api/connection.h>
#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/helpers.h>

#include <yt/yt/ytlib/chunk_client/dispatcher.h>

#include <yt/yt/ytlib/driver/config.h>

#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/queue_client/registration_manager.h>

#include <yt/yt/library/tvm/service/tvm_manager.h>
#include <yt/yt/library/tvm/service/tvm_service.h>

#include <yt/yt/client/api/rpc_proxy/connection.h>
#include <yt/yt/client/api/rpc_proxy/config.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/driver/config.h>

#include <yt/yt/client/signature/generator.h>
#include <yt/yt/client/signature/validator.h>

namespace NYT::NPython {

////////////////////////////////////////////////////////////////////////////////

using namespace NFormats;
using namespace NDriver;
using namespace NYson;
using namespace NYTree;
using namespace NConcurrency;
using namespace NTabletClient;
using namespace NJobTrackerClient;
using namespace NApi;
using namespace NSignature;

using NApi::NNative::EClusterConnectionDynamicConfigPolicy;

////////////////////////////////////////////////////////////////////////////////

class TDriver
    : public Py::PythonClass<TDriver>
    , public TDriverBase
{
public:
    TDriver(Py::PythonClassInstance *self, Py::Tuple& args, Py::Dict& kwargs)
        : Py::PythonClass<TDriver>::PythonClass(self, args, kwargs)
    {
        ValidateNoForkOccurred();

        auto configDict = ExtractArgument(args, kwargs, "config");

        EConnectionType connectionType = EConnectionType::Native;
        if (HasArgument(args, kwargs, "connection_type")) {
            connectionType = ParseConnectionType(ExtractArgument(args, kwargs, "connection_type"));
        }

        bool retryRequestQueueSizeLimitExceeded = false;
        if (HasArgument(args, kwargs, "retry_request_queue_size_limit_exceeded")) {
            retryRequestQueueSizeLimitExceeded = ConvertToBoolean(
                ExtractArgument(args, kwargs, "retry_request_queue_size_limit_exceeded"));
        }

        ValidateArgumentsEmpty(args, kwargs);

        INodePtr configNode;
        IDriverPtr driver;

        try {

            configNode = ConvertToNode(configDict);
            auto driverConfig = ConvertTo<TNativeDriverConfigPtr>(configNode);

            IConnectionPtr connection;

            switch (connectionType) {
                case EConnectionType::Rpc: {
                    auto connectionConfig = ConvertTo<NRpcProxy::TConnectionConfigPtr>(configNode);
                    connection = NRpcProxy::CreateConnection(connectionConfig);
                    break;
                }
                case EConnectionType::Native: {
                    auto tvmService = driverConfig->TvmService
                        ? NAuth::CreateDynamicTvmService(driverConfig->TvmService)
                        : NAuth::TTvmManager::Get()->TryGetDynamicTvmService();
                    NNative::TConnectionOptions options;
                    options.TvmService = std::move(tvmService);
                    options.CreateQueueConsumerRegistrationManager = driverConfig->StartQueueConsumerRegistrationManager;
                    options.RetryRequestQueueSizeLimitExceeded = retryRequestQueueSizeLimitExceeded;
                    connection = CreateConnection(
                        configNode,
                        std::move(options));
                    Connection_ = connection;

                    if (auto nativeConnection = DynamicPointerCast<NNative::IConnection>(connection)) {
                        auto configNodeMap = configNode->AsMap();
                        auto configPolicy = EClusterConnectionDynamicConfigPolicy::FromStaticConfig;
                        if (auto configPolicyNode = configNodeMap->FindChild("cluster_connection_dynamic_config_policy")) {
                            configPolicy = ConvertTo<EClusterConnectionDynamicConfigPolicy>(configPolicyNode);
                        }

                        NApi::NNative::SetupClusterConnectionDynamicConfigUpdate(
                            nativeConnection,
                            configPolicy,
                            configNode,
                            Logger);

                        nativeConnection->GetClusterDirectorySynchronizer()->Start();
                        if (driverConfig->StartQueueConsumerRegistrationManager) {
                            nativeConnection->GetQueueConsumerRegistrationManagerOrThrow()->StartSync();
                        }
                    }

                    NChunkClient::TDispatcher::Get()->Configure(driverConfig->ChunkClientDispatcher);
                    break;
                }
            }

            // NB(pavook): no actual signature validation is needed for the native driver,
            // as it already is inside of the security perimeter.
            driver = CreateDriver(
                std::move(connection),
                std::move(driverConfig),
                CreateDummySignatureValidator());
        } catch (const std::exception& ex) {
            throw Py::RuntimeError(TString("Error creating driver\n") + ex.what());
        }

        TDriverBase::Initialize(driver, configNode);
    }

    static void InitType()
    {
        behaviors().name("driver_lib.Driver");
        behaviors().doc("Represents a YT driver");
        behaviors().supportGetattro();
        behaviors().supportSetattro();

        PYCXX_ADD_DRIVER_METHODS

        PYCXX_ADD_KEYWORDS_METHOD(kill_process, KillProcess, "Forces a remote YT process (node, scheduler or master) to exit immediately");
        PYCXX_ADD_KEYWORDS_METHOD(write_core_dump, WriteCoreDump, "Writes a core dump of a remote YT process (node, scheduler or master)");
        PYCXX_ADD_KEYWORDS_METHOD(write_log_barrier, WriteLogBarrier, "Writes a special line called barrier with a unique ID into structured logs.");
        PYCXX_ADD_KEYWORDS_METHOD(write_operation_controller_core_dump, WriteOperationControllerCoreDump, "Write a core dump of a controller agent holding the operation controller for a given operation id");
        PYCXX_ADD_KEYWORDS_METHOD(build_snapshot, BuildSnapshot, "Forces to build a snapshot");
        PYCXX_ADD_KEYWORDS_METHOD(build_master_snapshots, BuildMasterSnapshots, "Forces to build snapshots for all master cells");
        PYCXX_ADD_KEYWORDS_METHOD(get_master_consistent_state, GetMasterConsistentState, "Records a consistent global state");
        PYCXX_ADD_KEYWORDS_METHOD(exit_read_only, ExitReadOnly, "Exits read-only mode at given cell");
        PYCXX_ADD_KEYWORDS_METHOD(master_exit_read_only, MasterExitReadOnly, "Exits read-only mode at all master cells");
        PYCXX_ADD_KEYWORDS_METHOD(make_masters_repliable, ResetDynamicallyPropagatedMasterCells, "Makes dynamically propagated masters statically known");
        PYCXX_ADD_KEYWORDS_METHOD(discombobulate_nonvoting_peers, DiscombobulateNonvotingPeers, "Do not restart nonvoting peers in leader`s absence");
        PYCXX_ADD_KEYWORDS_METHOD(gc_collect, GCCollect, "Runs garbage collection");
        PYCXX_ADD_KEYWORDS_METHOD(clear_metadata_caches, ClearMetadataCaches, "Clears metadata caches");
        PYCXX_ADD_KEYWORDS_METHOD(collect_coverage, CollectCoverage, "Collects coverage at host");
        PYCXX_ADD_KEYWORDS_METHOD(freeze_hydra_peer, FreezeHydraPeer, "Freeze follower on leader crash");
        PYCXX_ADD_KEYWORDS_METHOD(truncate_changelog, TruncateChangelog, "Drop uncommited mutation records");
        PYCXX_ADD_KEYWORDS_METHOD(schedule_restart, ScheduleRestart, "Schedule restart of a peer");
        PYCXX_ADD_KEYWORDS_METHOD(get_user_banned, GetUserBanned, "Returns whether a user is banned");
        PYCXX_ADD_KEYWORDS_METHOD(set_user_banned, SetUserBanned, "Bans or unbans a user");
        PYCXX_ADD_KEYWORDS_METHOD(list_banned_users, ListBannedUsers, "Lists all banned users");

        behaviors().readyType();
    }

    Py::Object GCCollect(Py::Tuple& /*args*/, Py::Dict& /*kwargs*/)
    {
        try {
            auto client = CreateClient();
            WaitFor(client->GCCollect())
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to perform garbage collect");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, GCCollect)

    Py::Object KillProcess(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TKillProcessOptions();

        if (!HasArgument(args, kwargs, "address")) {
            throw CreateYtError("Missing argument 'address'");
        }
        auto address = ConvertStringObjectToString(ExtractArgument(args, kwargs, "address"));

        if (HasArgument(args, kwargs, "exit_code")) {
            options.ExitCode = static_cast<int>(Py::Int(ExtractArgument(args, kwargs, "exit_code")));
        }

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->KillProcess(address, options))
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to kill process");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, KillProcess)

    Py::Object WriteCoreDump(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TWriteCoreDumpOptions();

        if (!HasArgument(args, kwargs, "address")) {
            throw CreateYtError("Missing argument 'address'");
        }
        auto address = ConvertStringObjectToString(ExtractArgument(args, kwargs, "address"));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            auto path = WaitFor(client->WriteCoreDump(address, options))
                .ValueOrThrow();
            return Py::String(path);
        } CATCH_AND_CREATE_YT_ERROR("Failed to write core dump");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, WriteCoreDump)

    Py::Object WriteLogBarrier(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TWriteLogBarrierOptions();

        if (!HasArgument(args, kwargs, "address")) {
            throw CreateYtError("Missing argument 'address'");
        }
        auto address = ConvertStringObjectToString(ExtractArgument(args, kwargs, "address"));

        if (!HasArgument(args, kwargs, "category")) {
            throw CreateYtError("Missing argument 'category'");
        }
        options.Category = Py::ConvertStringObjectToString(ExtractArgument(args, kwargs, "category"));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            auto barrierId = WaitFor(client->WriteLogBarrier(address, options))
                .ValueOrThrow();
            return Py::String(ToString(barrierId));
        } CATCH_AND_CREATE_YT_ERROR("Failed to write log barrier");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, WriteLogBarrier)

    Py::Object WriteOperationControllerCoreDump(Py::Tuple& args, Py::Dict& kwargs)
    {
        if (!HasArgument(args, kwargs, "operation_id")) {
            throw CreateYtError("Missing argument 'operation_id'");
        }
        auto operationId = TOperationId(TGuid::FromString(ConvertStringObjectToString(ExtractArgument(args, kwargs, "operation_id"))));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            auto path = WaitFor(client->WriteOperationControllerCoreDump(operationId))
                .ValueOrThrow();
            return Py::String(path);
        } CATCH_AND_CREATE_YT_ERROR("Failed to write operation controller core dump");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, WriteOperationControllerCoreDump)

    Py::Object BuildSnapshot(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TBuildSnapshotOptions();

        if (HasArgument(args, kwargs, "set_read_only")) {
            options.SetReadOnly = static_cast<bool>(Py::Boolean(ExtractArgument(args, kwargs, "set_read_only")));
        }
        if (HasArgument(args, kwargs, "wait_for_snapshot_completion")) {
            options.WaitForSnapshotCompletion = static_cast<bool>(Py::Boolean(ExtractArgument(args, kwargs, "wait_for_snapshot_completion")));
        }
        if (HasArgument(args, kwargs, "enable_automaton_read_only_barrier")) {
            options.EnableAutomatonReadOnlyBarrier = static_cast<bool>(Py::Boolean(ExtractArgument(args, kwargs, "enable_automaton_read_only_barrier")));
        }
        if (!HasArgument(args, kwargs, "cell_id")) {
            throw CreateYtError("Missing argument 'cell_id'");
        }

        auto cellId = ExtractArgument(args, kwargs, "cell_id");

        ValidateArgumentsEmpty(args, kwargs);

        try {
            if (!cellId.isNone()) {
                options.CellId = NHydra::TCellId::FromString(ConvertStringObjectToString(cellId));
            }

            auto client = CreateClient();
            int snapshotId = WaitFor(client->BuildSnapshot(options))
                .ValueOrThrow();
            return Py::Long(snapshotId);
        } CATCH_AND_CREATE_YT_ERROR("Failed to build snapshot");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, BuildSnapshot)

    Py::Object BuildMasterSnapshots(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TBuildMasterSnapshotsOptions();

        if (HasArgument(args, kwargs, "set_read_only")) {
            options.SetReadOnly = static_cast<bool>(Py::Boolean(ExtractArgument(args, kwargs, "set_read_only")));
        }
        if (HasArgument(args, kwargs, "retry")) {
            options.Retry = static_cast<bool>(Py::Boolean(ExtractArgument(args, kwargs, "retry")));
        }
        if (HasArgument(args, kwargs, "wait_for_snapshot_completion")) {
            options.WaitForSnapshotCompletion = static_cast<bool>(Py::Boolean(ExtractArgument(args, kwargs, "wait_for_snapshot_completion")));
        }
        if (HasArgument(args, kwargs, "enable_automaton_read_only_barrier")) {
            options.EnableAutomatonReadOnlyBarrier = static_cast<bool>(Py::Boolean(ExtractArgument(args, kwargs, "enable_automaton_read_only_barrier")));
        }

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            auto cellIdToSnapshotId = WaitFor(client->BuildMasterSnapshots(options))
                .ValueOrThrow();

            Py::Dict dict;
            for (auto [cellId, snapshotId] : cellIdToSnapshotId) {
                dict.setItem(ToString(cellId), Py::Long(snapshotId));
            }
            return dict;
        } CATCH_AND_CREATE_YT_ERROR("Failed to build master snapshots");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, BuildMasterSnapshots)

    Py::Object GetMasterConsistentState(Py::Tuple& args, Py::Dict& kwargs)
    {
        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->GetMasterConsistentState())
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to get master consistent state");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, GetMasterConsistentState)

    Py::Object ExitReadOnly(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TExitReadOnlyOptions();

        if (!HasArgument(args, kwargs, "cell_id")) {
            throw CreateYtError("Missing argument 'cell_id'");
        }

        auto cellId = NHydra::TCellId::FromString(ConvertStringObjectToString(ExtractArgument(args, kwargs, "cell_id")));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->ExitReadOnly(cellId, options))
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to exit read-only mode at given cell");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, ExitReadOnly)

    Py::Object MasterExitReadOnly(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TMasterExitReadOnlyOptions();

        if (HasArgument(args, kwargs, "retry")) {
            options.Retry = static_cast<bool>(Py::Boolean(ExtractArgument(args, kwargs, "retry")));
        }

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->MasterExitReadOnly(options))
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to exit read-only mode at all master cells");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, MasterExitReadOnly)

    Py::Object ResetDynamicallyPropagatedMasterCells(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TResetDynamicallyPropagatedMasterCellsOptions();
        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->ResetDynamicallyPropagatedMasterCells(options))
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to make masters reliable");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, ResetDynamicallyPropagatedMasterCells)


    Py::Object DiscombobulateNonvotingPeers(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TDiscombobulateNonvotingPeersOptions();

        if (!HasArgument(args, kwargs, "cell_id")) {
            throw CreateYtError("Missing argument 'cell_id'");
        }

        auto cellId = NHydra::TCellId::FromString(ConvertStringObjectToString(ExtractArgument(args, kwargs, "cell_id")));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->DiscombobulateNonvotingPeers(cellId, options))
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to discombobulate nonvoting peers at given cell");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, DiscombobulateNonvotingPeers)

    Py::Object ClearMetadataCaches(Py::Tuple& args, Py::Dict& kwargs)
    {
        ValidateArgumentsEmpty(args, kwargs);

        try {
            UnderlyingDriver_->ClearMetadataCaches();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to clear metadata caches");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, ClearMetadataCaches)

    Py::Object CollectCoverage(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TCollectCoverageOptions();

        if (!HasArgument(args, kwargs, "address")) {
            throw CreateYtError("Missing argument 'address'");
        }
        auto address = ConvertStringObjectToString(ExtractArgument(args, kwargs, "address"));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            auto result = WaitFor(client->CollectCoverage(address, options))
                .ValueOrThrow();
            return Py::Bytes(result.CoverageMap);
        } CATCH_AND_CREATE_YT_ERROR("Failed to collect coverage");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, CollectCoverage)

    Py::Object FreezeHydraPeer(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TFreezeHydraPeerOptions();

        auto cellId = NHydra::TCellId::FromString(ConvertStringObjectToString(ExtractArgument(args, kwargs, "cell_id")));
        auto address = ConvertStringObjectToString(ExtractArgument(args, kwargs, "address"));
        options.Term = static_cast<int>(Py::Int(ExtractArgument(args, kwargs, "term")));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->FreezeHydraPeer(cellId, address, options))
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to freeze follower");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, FreezeHydraPeer)

    Py::Object TruncateChangelog(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TTruncateChangelogOptions();

        auto cellId = NHydra::TCellId::FromString(ConvertStringObjectToString(ExtractArgument(args, kwargs, "cell_id")));
        auto address = ConvertStringObjectToString(ExtractArgument(args, kwargs, "address"));
        options.LastSequenceNumber = static_cast<i64>(Py::Int(ExtractArgument(args, kwargs, "last_sequence_number")));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->TruncateChangelog(cellId, address, options))
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to drop uncommitted mutation records");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, TruncateChangelog)

    Py::Object ScheduleRestart(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TScheduleRestartOptions();

        auto cellId = NHydra::TCellId::FromString(ConvertStringObjectToString(ExtractArgument(args, kwargs, "cell_id")));
        auto address = ConvertStringObjectToString(ExtractArgument(args, kwargs, "address"));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->ScheduleRestart(cellId, address, options))
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to schedule restart");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, ScheduleRestart)

    Py::Object GetUserBanned(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TGetUserBannedOptions();

        auto user = ConvertStringObjectToString(ExtractArgument(args, kwargs, "user"));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            auto isBanned = WaitFor(client->GetUserBanned(user, options))
                .ValueOrThrow();
            return Py::Boolean(isBanned);
        } CATCH_AND_CREATE_YT_ERROR("Failed to get user banned status");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, GetUserBanned)

    Py::Object SetUserBanned(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TSetUserBannedOptions();

        auto user = ConvertStringObjectToString(ExtractArgument(args, kwargs, "user"));
        auto banned = static_cast<bool>(Py::Boolean(ExtractArgument(args, kwargs, "banned")));

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            WaitFor(client->SetUserBanned(user, banned, options))
                .ThrowOnError();
            return Py::None();
        } CATCH_AND_CREATE_YT_ERROR("Failed to set user banned status");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, SetUserBanned)

    Py::Object ListBannedUsers(Py::Tuple& args, Py::Dict& kwargs)
    {
        auto options = TListBannedUsersOptions();

        ValidateArgumentsEmpty(args, kwargs);

        try {
            auto client = CreateClient();
            auto bannedUsers = WaitFor(client->ListBannedUsers(options))
                .ValueOrThrow();

            Py::List list;
            for (const auto& userName : bannedUsers) {
                list.append(Py::String(userName));
            }
            return list;
        } CATCH_AND_CREATE_YT_ERROR("Failed to list banned users");
    }
    PYCXX_KEYWORDS_METHOD_DECL(TDriver, ListBannedUsers)

    PYCXX_DECLARE_DRIVER_METHODS(TDriver)

    Py::Type GetDriverType() const override
    {
        return TDriver::type();
    }

private:
    TWeakPtr<IConnection> Connection_;

    IClientPtr CreateClient()
    {
        auto options = TClientOptions::FromUser(NSecurityClient::RootUserName);
        return UnderlyingDriver_->GetConnection()->CreateClient(options);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TDriverModule
    : public Py::ExtensionModule<TDriverModule>
    , public TDriverModuleBase
{
public:
    TDriverModule()
        // This should be the same as .so file name.
        : Py::ExtensionModule<TDriverModule>("driver_lib")
    {
        TDriverModuleBase::Initialize(
            "driver_lib",
            [] {TDriver::InitType();},
            [&] {initialize("Python bindings for YT driver");},
            std::bind(&TDriverModule::moduleDictionary, this),
            &TDriverModule::add_keyword_method);

        moduleDictionary().setItem("Driver", TDriver::type());
    }

    virtual ~TDriverModule() = default;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPython

////////////////////////////////////////////////////////////////////////////////

#if defined( _WIN32 )
#define EXPORT_SYMBOL __declspec( dllexport )
#else
#define EXPORT_SYMBOL
#endif

static PyObject* init_module()
{
    static auto* driverModule = new NYT::NPython::TDriverModule;
    return driverModule->module().ptr();
}

#if PY_MAJOR_VERSION < 3
extern "C" EXPORT_SYMBOL void initdriver_lib()
{
    Y_UNUSED(init_module());
}

extern "C" EXPORT_SYMBOL void initdriver_lib_d()
{
    initdriver_lib();
}
#else
extern "C" EXPORT_SYMBOL PyObject* PyInit_driver_lib()
{
    return init_module();
}

extern "C" EXPORT_SYMBOL PyObject* PyInit_driver_lib_d()
{
    return PyInit_driver_lib();
}
#endif
