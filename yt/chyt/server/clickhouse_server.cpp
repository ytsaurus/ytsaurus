#include "clickhouse_server.h"

#include "clickhouse_config.h"
#include "clickhouse_singletons.h"
#include "config_repository.h"
#include "cypress_object_repository.h"
#include "config.h"
#include "helpers.h"
#include "host.h"
#include "http_handler.h"
#include "logger.h"
#include "poco_config.h"
#include "tcp_handler.h"
#include "user_defined_sql_objects_storage.h"
#include "yt_database.h"
#include "yt_directory_database.h"

#include <yt/yt/ytlib/auth/native_authentication_manager.h>

#include <yt/yt/library/tvm/service/config.h>

#include <yt/yt/core/http/helpers.h>

#include <yt/yt/core/misc/fs.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/coroutine.h>

#include <yt/yt/library/profiling/producer.h>

#include <Server/HTTP/HTTPServer.h>

#include <Server/IServer.h>
#include <Server/TCPServer.h>

#include <Access/AccessControl.h>
#include <Access/Credentials.h>
#include <Access/MemoryAccessStorage.h>

#include <Common/ClickHouseRevision.h>
#include <Common/ErrorCodes.h>
#include <Common/MemoryTracker.h>
#include <Common/SensitiveDataMasker.h>

#include <Databases/DatabaseMemory.h>

#include <IO/SharedThreadPools.h>

#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/ServerAsynchronousMetrics.h>

#include <Loggers/OwnSplitChannel.h>

#include <Storages/System/attachSystemTables.h>
#include <Storages/System/attachSystemTablesImpl.h>
#include <Storages/System/StorageSystemAsynchronousMetrics.h>
#include <Storages/System/StorageSystemDictionaries.h>
#include <Storages/System/StorageSystemMetrics.h>
#include <Storages/System/StorageSystemProcesses.h>

#include <Storages/StorageMemory.h>

#include <DBPoco/Util/LayeredConfiguration.h>
#include <DBPoco/Util/ServerApplication.h>

#include <DBPoco/DirectoryIterator.h>
#include <DBPoco/String.h>
#include <DBPoco/ThreadPool.h>

#include <library/cpp/yt/string/string.h>

#include <util/system/env.h>

namespace DB::Setting {

////////////////////////////////////////////////////////////////////////////////

extern const SettingsSeconds receive_timeout;
extern const SettingsSeconds send_timeout;

////////////////////////////////////////////////////////////////////////////////

} // namespace DB::Setting

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

using namespace NConcurrency;

constinit const auto Logger = ClickHouseYtLogger;

////////////////////////////////////////////////////////////////////////////////

class TAccessStorage
    : public DB::MemoryAccessStorage
{
public:
    TAccessStorage(THost* host, DB::AccessChangesNotifier& changesNotifier)
        : DB::MemoryAccessStorage("access", changesNotifier, /*allow_backup*/ false)
        , Host_(host)
    { }

private:
    THost* const Host_;

    std::optional<DB::AuthResult> authenticateImpl(
        const DB::Credentials& credentials,
        const DBPoco::Net::IPAddress& address,
        const DB::ExternalAuthenticators& externalAuthenticators,
        const DB::ClientInfo& clientInfo,
        bool throwIfUserNotExists,
        bool allowNoPassword,
        bool allowPlaintextPassword) const override
    {
        // This is the session's interface, assigned by TCPHandler, not the
        // ClientInfo supplied in a query packet. Throw instead of falling back
        // to another access storage (including users from the configuration).
        if (clientInfo.interface == DB::ClientInfo::Interface::TCP) {
            THROW_ERROR_EXCEPTION("Direct native TCP authentication is disabled; use authenticated CHYT entry points");
        }

        if (clientInfo.interface == DB::ClientInfo::Interface::TCP_INTERSERVER) {
            // TCPHandler supplies these credentials only after checking the
            // cluster secret. Prepare users before ClickHouse authorization.
            if (!dynamic_cast<const DB::AlwaysAllowCredentials*>(&credentials)) {
                THROW_ERROR_EXCEPTION("Native interserver authentication is required");
            }
            Host_->PrepareClickHouseUser(credentials.getUserName());
        }

        if (clientInfo.interface == DB::ClientInfo::Interface::HTTP) {
            if (Host_->GetConfig()->EnableHttpTvmAuthentication) {
                ValidateServiceTicket(clientInfo);
            }

            YT_TLOG_DEBUG("Preparing ClickHouse user")
                .With("UserName", credentials.getUserName());
            Host_->PrepareClickHouseUser(credentials.getUserName());
            YT_TLOG_DEBUG("User prepared");
        }

        return DB::MemoryAccessStorage::authenticateImpl(
            credentials,
            address,
            externalAuthenticators,
            clientInfo,
            throwIfUserNotExists,
            allowNoPassword,
            allowPlaintextPassword);
    }

    void ValidateServiceTicket(const DB::ClientInfo& clientInfo) const
    {
        std::string serviceTicket;
        for (const auto& [name, value] : clientInfo.http_headers) {
            if (DBPoco::icompare(name, NHttp::NHeaders::ServiceTicketHeaderName) == 0) {
                serviceTicket = value;
                break;
            }
        }
        if (serviceTicket.empty()) {
            THROW_ERROR_EXCEPTION("TVM service ticket is missing");
        }

        auto tvmService = NAuth::TNativeAuthenticationManager::Get()->TryGetTvmService();
        if (!tvmService || !tvmService->GetConfig()->ClientEnableServiceTicketChecking) {
            THROW_ERROR_EXCEPTION("HTTP TVM authentication is unavailable");
        }

        auto parsedTicket = tvmService->ParseServiceTicket(serviceTicket);

        if (!Host_->GetConfig()->HttpAllowedServiceTvmIds.contains(parsedTicket.TvmId)) {
            THROW_ERROR_EXCEPTION("Source TVM ID %v is not trusted", parsedTicket.TvmId);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TErrorCodeSensorProducer
    : public NProfiling::ISensorProducer
{
public:
    explicit TErrorCodeSensorProducer(THostPtr host)
        : Host_(std::move(host))
    { }

    void CollectSensors(NProfiling::ISensorWriter* writer) override
    {
        auto config = Host_->GetEffectiveConfig();
        for (int code : config->ExportedErrorCodes) {
            auto name = DB::ErrorCodes::getName(code);
            auto errors = DB::ErrorCodes::values[code].get();
            writer->AddCounter("/" + AsciiStringToLower(name), errors.local.count);
        }
    }

private:
    const THostPtr Host_;
};

////////////////////////////////////////////////////////////////////////////////

class TClickHouseServer
    : public DB::IServer
    , public IClickHouseServer
    , public NProfiling::ISensorProducer
{
public:
    TClickHouseServer(
        THost* host,
        TClickHouseConfigPtr config)
        : Host_(host)
        , Config_(config)
        , ErrorCodeSensorProducer_(New<TErrorCodeSensorProducer>(MakeStrong(host)))
        , SharedContext_(DB::Context::createShared())
        , ServerContext_(DB::Context::createGlobal(SharedContext_.get()))
        , LayeredConfig_(ConvertToLayeredConfig(ConvertToNode(Config_)))
        , PocoApplication_(std::make_unique<DBPoco::Util::ServerApplication>())
    {
        // NOTE(dakovalkov): We do not use Poco's Application class directly, but it is used via
        // Application::instance() in Poco's SSLManager to obtain a config for initialization.
        // Although it's possible to initialize SSLManager manually without the Application instance,
        // it would require copy-pasting a lot of code from SSLManager::initDefaultContext.
        // So we just create "fake" Application, add the config to it and forget about it.
        PocoApplication_->config().add(LayeredConfig_);

        SetupLogger();

        // NB: under debug build this method does not fit in regular fiber stack
        // due to force inlining stack bloat: https://max42.at.yandex-team.ru/103.
        TCoroutine<void()> coroutine(BIND([&] (TCoroutine<void()>& /*self*/) {
            SetupContext();
        }), EExecutionStackKind::Large);
        coroutine.Run();
        YT_VERIFY(coroutine.IsCompleted());

        WarmupDictionaries();
    }

    // IClickHouseServer overrides:

    void Start() override
    {
        SetupServers();

        ClickHouseNativeProfiler().AddProducer("", MakeStrong(this));
        ClickHouseNativeProfiler()
            .WithProducerRemoveSupport()
            .AddProducer("/errors", ErrorCodeSensorProducer_);

        for (const auto& server : Servers_) {
            server->start();
        }
    }

    void Stop() override
    {
        Cancelled_ = true;

        for (auto& server : Servers_) {
            if (auto httpPtr = dynamic_cast<DB::HTTPServer*>(server.get())) {
                // Special method of HTTP Server, will break all active connections.
                httpPtr->stopAll(true);
            } else {
                server->stop();
            }
        }
    }

    DB::ContextMutablePtr GetContext() override
    {
        return ServerContext_;
    }

    // DB::Server overrides:

    DBPoco::Logger& logger() const override
    {
        return DBPoco::Logger::root();
    }

    DBPoco::Util::LayeredConfiguration& config() const override
    {
        return *const_cast<DBPoco::Util::LayeredConfiguration*>(LayeredConfig_.get());
    }

    DB::ContextMutablePtr context() const override
    {
        return ServerContext_;
    }

    bool isCancelled() const override
    {
        return Cancelled_;
    }

private:
    THost* Host_;
    const TClickHouseConfigPtr Config_;
    const NProfiling::ISensorProducerPtr ErrorCodeSensorProducer_;

    DB::SharedContextHolder SharedContext_;
    DB::ContextMutablePtr ServerContext_;

    // Poco representation of Config_.
    DBPoco::AutoPtr<DBPoco::Util::LayeredConfiguration> LayeredConfig_;

    // Fake DBPoco::Util::Application instance for proper SSLManager initialization.
    std::unique_ptr<DBPoco::Util::ServerApplication> PocoApplication_;

    DBPoco::AutoPtr<DBPoco::Channel> LogChannel_;

    std::unique_ptr<DB::ServerAsynchronousMetrics> AsynchronousMetrics_;

    std::unique_ptr<DBPoco::ThreadPool> ServerPool_;
    std::vector<std::unique_ptr<DB::TCPServer>> Servers_;

    std::atomic<bool> Cancelled_ = false;

    std::shared_ptr<DB::IDatabase> SystemDatabase_;

    scope_guard DictionaryGuard_;
    scope_guard CypressDictionaryGuard_;

    void SetupLogger()
    {
        LogChannel_ = CreateLogChannel(ClickHouseNativeLogger());
        // Pass logs to Client via TCP interface. Useful for debugging with `SET send_logs_level='trace'`.
        DBPoco::AutoPtr<DB::OwnSplitChannel> splitChannel = new DB::OwnSplitChannel();
        splitChannel->addChannel(LogChannel_, "chyt_logs");

        auto& rootLogger = DBPoco::Logger::root();
        rootLogger.close();
        rootLogger.setChannel(splitChannel);
        rootLogger.setLevel(Config_->LogLevel);
    }

    void SetupContext()
    {
        YT_TLOG_INFO("Setting up context");

        GlobalThreadPool::initialize(
            Config_->MaxThreadPoolSize,
            Config_->MaxThreadPoolFreeSize,
            Config_->ThreadPoolQueueSize);

        DB::getIOThreadPool().initialize(
            Config_->MaxIOThreadPoolSize,
            Config_->MaxIOThreadPoolFreeSize,
            Config_->IOThreadPoolQueueSize);

        ServerContext_->makeGlobalContext();
        ServerContext_->setApplicationType(DB::Context::ApplicationType::SERVER);
        ServerContext_->setConfig(LayeredConfig_);
        ServerContext_->setFormatSchemaPath(LayeredConfig_->getString("format_schema_path", "./extra_files"));

        YT_TLOG_DEBUG("Setting up access manager");

        DB::AccessControl& accessControl = ServerContext_->getAccessControl();

        auto accessStorage = std::make_unique<TAccessStorage>(
            Host_,
            accessControl.getChangesNotifier());

        // TAccessStorage must be first so other storages cannot bypass its access checks.
        accessControl.addStorage(std::move(accessStorage));

        ServerContext_->setUsersConfig(ConvertToPocoConfig(ConvertToNode(Config_->Users)));

        // Discovery supplies the actual peers. This empty cluster is used only
        // by TCPHandler to resolve the secret for incoming interserver queries.
        const std::string emptyPassword;
        DB::ClusterConnectionParameters clusterParameters{
            .username = InternalRemoteUserName,
            .password = emptyPassword,
            .clickhouse_port = 0,
            .treat_local_as_remote = true,
            .treat_local_port_as_remote = false,
            .cluster_name = InternalClusterName,
            .cluster_secret = Host_->GetClusterSecret(),
        };
        ServerContext_->setClustersConfig(LayeredConfig_);
        ServerContext_->setCluster(InternalClusterName, std::make_shared<DB::Cluster>(
            ServerContext_->getSettingsRef(),
            std::vector<std::vector<std::string>>{},
            clusterParameters));

        Host_->SetContext(ServerContext_);
        // NB: There is a weird dependency between THost and TClickHouseServer initializations.
        // TClickHouseServer requires THost, but some THost's singletones require server context.
        // E.g. TQueryRegistry requires the server context, but registering SystemLogTableExporter requires
        // TQueryRegistry, so we need to initialize it right after setting up the context.
        Host_->InitQueryRegistry();

        RegisterClickHouseSingletons();

        CurrentMetrics::set(CurrentMetrics::Revision, ClickHouseRevision::getVersionRevision());
        CurrentMetrics::set(CurrentMetrics::VersionInteger, ClickHouseRevision::getVersionInteger());

        // Initialize DateLUT early, to not interfere with running time of first query.
        YT_TLOG_DEBUG("Initializing DateLUT");
        DateLUT::setDefaultTimezone(Config_->Timezone.value());
        DateLUT::instance();
        YT_TLOG_DEBUG("DateLUT initialized")
            .With("TimeZone", DateLUT::instance().getTimeZone());

        // Limit on total number of concurrently executed queries.
        ServerContext_->getProcessList().setMaxSize(Config_->MaxConcurrentQueries);

        ServerContext_->setDefaultProfiles(*LayeredConfig_);

        YT_TLOG_DEBUG("Profiles, processes & uncompressed cache set up");

        NFS::MakeDirRecursive(Config_->DataPath);
        ServerContext_->setPath(Config_->DataPath);

        // This function ss used only for thread_count metric per ProtocolServer.
        auto dummy_protocol_server_metric_func = [] () {
            return std::vector<DB::ProtocolServerMetrics>{};
        };

        // This object will periodically calculate asynchronous metrics.
        AsynchronousMetrics_ = std::make_unique<DB::ServerAsynchronousMetrics>(
            ServerContext_,
            /*update_period_seconds*/ 60,
            /*update_heavy_metrics_*/ true,
            /*heavy_metrics_update_period_seconds*/ 120,
            dummy_protocol_server_metric_func,
            // TODO(buyval01): investigate new opportunities
            /*update_jemalloc_epoch_*/ false,
            /*update_rss_*/ false);

        YT_TLOG_DEBUG("Asynchronous metrics set up");

        // Database for system tables.

        YT_TLOG_DEBUG("Setting up databases");

        SystemDatabase_ = std::make_shared<DB::DatabaseMemory>(DB::DatabaseCatalog::SYSTEM_DATABASE, ServerContext_);

        DB::DatabaseCatalog::instance().attachDatabase(DB::DatabaseCatalog::SYSTEM_DATABASE, SystemDatabase_);

        DB::attachSystemTablesServer(ServerContext_, *SystemDatabase_, /*has_zookeeper*/ false);
        DB::attachSystemTablesAsync(ServerContext_, *SystemDatabase_, *AsynchronousMetrics_);

        Host_->PopulateSystemDatabase(SystemDatabase_.get());

        DB::DatabaseCatalog::instance().attachDatabase("YT", CreateYTDatabase(Host_));

        for (const auto& [databaseName, root] : Host_->GetConfig()->DatabaseDirectories) {
            DB::DatabaseCatalog::instance().attachDatabase(databaseName, CreateDirectoryDatabase(databaseName, Host_, root));
        }

        ServerContext_->setCurrentDatabase(Config_->DefaultDatabase);

        auto DatabaseForTemporaryAndExternalTables = std::make_shared<DB::DatabaseMemory>(DB::DatabaseCatalog::TEMPORARY_DATABASE, ServerContext_);
        DB::DatabaseCatalog::instance().attachDatabase(DB::DatabaseCatalog::TEMPORARY_DATABASE, DatabaseForTemporaryAndExternalTables);

        YT_TLOG_DEBUG("Initializing system logs");

        PrepareQueryLog();
        ServerContext_->initializeSystemLogs();

        YT_TLOG_DEBUG("System logs initialized");

        if (Config_->MaxServerMemoryUsage) {
            total_memory_tracker.setOrRaiseHardLimit(*Config_->MaxServerMemoryUsage);
            total_memory_tracker.setDescription("(total)");
            total_memory_tracker.setMetric(CurrentMetrics::MemoryTracking);
        }

        RegisterNewUser(accessControl, InternalRemoteUserName, Host_->GetUserDefinedDatabaseNames());

        YT_TLOG_DEBUG("Adding external dictionaries from config");

        auto& dictionariesLoader = ServerContext_->getExternalDictionariesLoader();
        DictionaryGuard_ = dictionariesLoader.addConfigRepository(CreateDictionaryConfigRepository(Config_->Dictionaries, Config_->DefaultDatabase));
        if (Host_->GetConfig()->CypressObjectRepository) {
            YT_TLOG_DEBUG("Adding repository for loading dictionaries from Cypress");

            CypressDictionaryGuard_ = dictionariesLoader.addConfigRepository(
                CreateExternalLoaderFromCypressObjectRepository(Host_->GetCypressObjectRepository()));
        }
        YT_TLOG_DEBUG("Setting chyt custom setting prefix");

        accessControl.setCustomSettingsPrefixes(std::vector<std::string>{"chyt_", "chyt."});

        YT_TLOG_DEBUG("Disabling the use of the Amazon EC2 instance metadata service");

        // NB: ClickHouse uses patched version of aws-sdk-core library with custom EC2 metadata client.
        // See https://github.com/ClickHouse/aws-sdk-cpp/blob/6e9460f1b0a9af2aa7fd712fdefcc22e2aca6f66/src/aws-cpp-sdk-core/source/internal/AWSHttpResourceClient.cpp#L400.
        // Building CH with ordinary version of the aws library leads to nullptr dereference during EC2 metadata client usage (to get region, for example).
        // We disable the use of the aws ec2 metadata service with this env variable to avoid patching aws library.
        SetEnv("AWS_EC2_METADATA_DISABLED", "true");

        if (Config_->QueryMaskingRules) {
            YT_TLOG_DEBUG("Setting up query masking rules");
            DB::SensitiveDataMasker::setInstance(std::make_unique<DB::SensitiveDataMasker>(*LayeredConfig_, "query_masking_rules"));
        }

        auto ytConfig = Host_->GetConfig();
        if (ytConfig->UserDefinedSqlObjectsStorage->Enabled) {
            YT_TLOG_DEBUG("Setting up user defined SQL objects storage");
            ServerContext_->setUserDefinedSQLObjectsStorage(CreateUserDefinedSqlObjectsYTStorage(
                ServerContext_,
                ytConfig->UserDefinedSqlObjectsStorage,
                Host_));
            ServerContext_->getUserDefinedSQLObjectsStorage().loadObjects();
        }

        YT_TLOG_DEBUG("Setting temporary storage");

        ServerContext_->setTemporaryStoragePath("tmp", Config_->MaxTemporaryDataOnDiskSize);

        YT_TLOG_DEBUG("Setting up query cache");

        ServerContext_->setQueryResultCache(
            Config_->QueryCache->MaxSizeInBytes,
            Config_->QueryCache->MaxEntries,
            Config_->QueryCache->MaxEntrySizeInBytes,
            Config_->QueryCache->MaxEntrySizeInRows);

        YT_TLOG_INFO("Finished setting up context");
    }

    void WarmupDictionaries()
    {
        YT_TLOG_INFO("Warming up dictionaries");
        ServerContext_->getEmbeddedDictionaries();
        YT_TLOG_INFO("Finished warming up");
    }

     void PrepareQueryLog()
    {
        // In ClickHouse system.query_log is created after the first query has been flushed to the table.
        // It leads to an error if the first query is 'select * from system.query_log'.
        // To eliminate this, we explicitly create system.query_log during startup.

        YT_TLOG_DEBUG("Preparing query log table")
            .With("Engine", Config_->QueryLog->Engine);

        // NB: settings.query_settings contains bool/size_t fields with no default initialization.
        // {} here is to force a value (i.e. zero) initialization instead of a default initialization.
        DB::SystemLogSettings settings{};
        settings.engine = Config_->QueryLog->Engine;

        settings.queue_settings.database = "system";
        settings.queue_settings.table = "query_log";

        // NB: This is not a real QueryLog, it is needed only to create a table with proper query log structure.
        auto queryLog = std::make_shared<DB::QueryLog>(ServerContext_, settings);
        queryLog->prepareTable();

        YT_TLOG_DEBUG("Query log table prepared");
    }

    void SetupServers()
    {
#ifdef _linux_
        YT_TLOG_INFO("Setting up servers");

        const auto& settings = ServerContext_->getSettingsRef();

        ServerPool_ = std::make_unique<DBPoco::ThreadPool>(3, Config_->MaxConnections);

        auto setupSocket = [&] (UInt16 port) {
            DBPoco::Net::SocketAddress socketAddress;
            socketAddress = DBPoco::Net::SocketAddress(DBPoco::Net::SocketAddress::Family::IPv6, port);
            DBPoco::Net::ServerSocket socket(socketAddress);
            socket.setReceiveTimeout(settings[DB::Setting::receive_timeout]);
            socket.setSendTimeout(settings[DB::Setting::send_timeout]);

            return socket;
        };


        {
            YT_TLOG_INFO("Setting up HTTP server");
            auto socket = setupSocket(Config_->HttpPort);

            DBPoco::Timespan keepAliveTimeout(Config_->KeepAliveTimeout, 0);

            DBPoco::Net::HTTPServerParams::Ptr httpParams = new DBPoco::Net::HTTPServerParams();
            httpParams->setTimeout(settings[DB::Setting::receive_timeout]);
            httpParams->setKeepAliveTimeout(keepAliveTimeout);

            Servers_.emplace_back(std::make_unique<DB::HTTPServer>(
                std::make_shared<DB::HTTPContext>(context()),
                CreateHttpHandlerFactory(Host_, *this),
                *ServerPool_,
                socket,
                httpParams));
        }

        {
            YT_TLOG_INFO("Setting up TCP server");
            auto socket = setupSocket(Config_->TcpPort);

            Servers_.emplace_back(std::make_unique<DB::TCPServer>(
                CreateTcpHandlerFactory(Host_, *this),
                *ServerPool_,
                socket));
        }

        YT_TLOG_INFO("Servers set up");
#endif
    }

    void CollectSensors(NProfiling::ISensorWriter* writer) override
    {
        for (int index = 0; index < static_cast<int>(CurrentMetrics::end()); ++index) {
            auto metric = CurrentMetrics::Metric(index);
            const auto* name = CurrentMetrics::getName(metric);
            auto value = CurrentMetrics::values[metric].load(std::memory_order::relaxed);

            writer->AddGauge("/current_metrics/" + CamelCaseToUnderscoreCase(TString(name)), value);
        }

        for (const auto& [name, metric] : AsynchronousMetrics_->getValues()) {
            writer->AddGauge("/asynchronous_metrics/" + CamelCaseToUnderscoreCase(TString(name)), metric.value);
        }

        for (int index = 0; index < static_cast<int>(ProfileEvents::end()); ++index) {
            auto event = ProfileEvents::Event(index);
            const auto* name = ProfileEvents::getName(event);
            auto value = ProfileEvents::global_counters[event].load(std::memory_order::relaxed);

            writer->AddCounter("/global_profile_events/" + CamelCaseToUnderscoreCase(TString(name)), value);
        }

        if (Config_->MaxServerMemoryUsage) {
            writer->AddGauge("/memory_limit", *Config_->MaxServerMemoryUsage);
        }

        for (
            auto tableIterator = SystemDatabase_->getTablesIterator(ServerContext_);
            tableIterator->isValid();
            tableIterator->next())
        {
            auto totalBytes = tableIterator->table()->totalBytes(ServerContext_->getSettingsRef());
            if (!totalBytes) {
                continue;
            }

            NProfiling::TWithTagGuard withTagGuard(writer, "table", TString(tableIterator->name()));
            writer->AddGauge("/system_tables/memory", *totalBytes);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

IClickHouseServerPtr CreateClickHouseServer(
    THost* host,
    TClickHouseConfigPtr config)
{
    return New<TClickHouseServer>(std::move(host), std::move(config));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NClickHouseServer
