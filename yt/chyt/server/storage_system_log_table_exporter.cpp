#include "storage_system_log_table_exporter.h"

#include "config.h"
#include "conversion.h"
#include "host.h"
#include "query_finish_info.h"
#include "query_registry.h"
#include "version.h"

#include <yt/yt/server/lib/misc/archive_reporter.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/misc/error.h>
#include <yt/yt/core/misc/statistics.h>

#include <yt/yt/library/profiling/sensor.h>

#include <Processors/Sinks/SinkToStorage.h>

#include <Processors/Sources/SourceFromChunks.h>

#include <Storages/IStorage.h>
#include <Storages/StorageFactory.h>

#include <util/system/hostname.h>

#include <deque>

namespace NYT::NClickHouseServer {

using namespace NApi;
using namespace NConcurrency;
using namespace NLogging;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;
using namespace NServer;

////////////////////////////////////////////////////////////////////////////////

static YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, SystemLogTableExporterLogger, "SystemLogTableExporter");
static YT_DEFINE_LEAKY_GLOBAL(const NProfiling::TProfiler, SystemLogTableExporterProfiler, "/system_log_table_exporter");

////////////////////////////////////////////////////////////////////////////////

class TCircularChunkBuffer
    : public TRefCounted
{
public:
    TCircularChunkBuffer(i64 maxBytesToKeep, i64 maxRowsToKeep)
        : MaxBytesToKeep_(maxBytesToKeep)
        , MaxRowsToKeep_(maxRowsToKeep)
    { }

    DB::Chunks GetChunks() const
    {
        auto lockGuard = ReaderGuard(SpinLock_);

        DB::Chunks result;
        result.reserve(Chunks_.size());

        for (const auto& chunk : Chunks_) {
            result.push_back(chunk.clone());
        }
        return result;
    }

    void AddChunks(DB::Chunks newChunks)
    {
        auto lockGuard = WriterGuard(SpinLock_);

        for (auto& chunk : newChunks) {
            TotalBytes_ += chunk.bytes();
            TotalRows_ += chunk.getNumRows();
            Chunks_.push_back(std::move(chunk));
        }

        while (!Chunks_.empty() && (TotalBytes_ > MaxBytesToKeep_ || TotalRows_ > MaxRowsToKeep_)) {
            TotalBytes_ -= Chunks_.front().bytes();
            TotalRows_ -= Chunks_.front().getNumRows();
            Chunks_.pop_front();
        }
    }

private:
    const i64 MaxBytesToKeep_;
    const i64 MaxRowsToKeep_;

    i64 TotalBytes_ = 0;
    i64 TotalRows_ = 0;

    mutable YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, SpinLock_);
    std::deque<DB::Chunk> Chunks_;
};

DECLARE_REFCOUNTED_CLASS(TCircularChunkBuffer)
DEFINE_REFCOUNTED_TYPE(TCircularChunkBuffer)

////////////////////////////////////////////////////////////////////////////////

class TCompletedRowlet
    : public IArchiveRowlet
{
public:
    explicit TCompletedRowlet(TUnversionedOwningRow row)
        : Row_(std::move(row))
    { }

    size_t EstimateSize() const override
    {
        return Row_.GetSpaceUsed();
    }

    TUnversionedOwningRow ToRow(int /*archiveVersion*/) const override
    {
        return Row_;
    }

private:
    const TUnversionedOwningRow Row_;
};

////////////////////////////////////////////////////////////////////////////////

//! An interface to enrich rows with extra columns before exporting to a cypress table.
struct ITableExtender
    : public TRefCounted
{
    //! Returns column schemas for columns that may be added by the extender.
    virtual const std::vector<TColumnSchema>& GetColumns() const = 0;

    //! Modifies provided rows by adding column values.
    //! The caller must ensure that every TMutableUnversionedRow has enough capacity
    //! to store additional len(GetColumns()) values.
    //! String-like values should be captured by the provided rowBuffer.
    virtual void ExtendRows(
        TMutableRange<TMutableUnversionedRow> rows,
        TRowBufferPtr rowBuffer,
        const TNameTablePtr& nameTable) = 0;
};

DECLARE_REFCOUNTED_STRUCT(ITableExtender)
DEFINE_REFCOUNTED_TYPE(ITableExtender)

////////////////////////////////////////////////////////////////////////////////

class TGeneralTableExtender
    : public ITableExtender
{
public:
    TGeneralTableExtender(int instanceCookie, TGuid instanceId)
        : InstanceCookie_(instanceCookie)
        , InstanceId_(instanceId)
    { }

    const std::vector<TColumnSchema>& GetColumns() const override
    {
        static const std::vector<TColumnSchema> columns {
            TColumnSchema("chyt_instance_cookie", ESimpleLogicalValueType::Int64),
            TColumnSchema("chyt_instance_fqdn", ESimpleLogicalValueType::String),
            TColumnSchema("chyt_instance_id", ESimpleLogicalValueType::String),
            TColumnSchema("chyt_version", ESimpleLogicalValueType::String),
        };

        return columns;
    }

    void ExtendRows(
        TMutableRange<TMutableUnversionedRow> rows,
        TRowBufferPtr rowBuffer,
        const TNameTablePtr& nameTable) override
    {
        int cookieColumnId = nameTable->GetIdOrThrow("chyt_instance_cookie");
        int fqdnColumnId = nameTable->GetIdOrThrow("chyt_instance_fqdn");
        int instanceIdColumnId = nameTable->GetIdOrThrow("chyt_instance_id");
        int chytVersionColumnId = nameTable->GetIdOrThrow("chyt_version");

        auto cookieValue = MakeUnversionedInt64Value(InstanceCookie_, cookieColumnId);
        auto fqdnValue = rowBuffer->CaptureValue(
            MakeUnversionedStringValue(FQDNHostName(), fqdnColumnId));
        auto instanceIdValue = rowBuffer->CaptureValue(
            MakeUnversionedStringValue(ToString(InstanceId_), instanceIdColumnId));
        auto chytVersionValue = rowBuffer->CaptureValue(
            MakeUnversionedStringValue(GetChytVersion(), chytVersionColumnId));

        for (auto& row : rows) {
            row.PushBack(cookieValue);
            row.PushBack(fqdnValue);
            row.PushBack(instanceIdValue);
            row.PushBack(chytVersionValue);
        }
    }

private:
    int InstanceCookie_;
    TGuid InstanceId_;
};

////////////////////////////////////////////////////////////////////////////////

class TQueryLogTableExtender
    : public TGeneralTableExtender
{
public:
    TQueryLogTableExtender(int instanceCookie, TGuid instanceId, TQueryRegistryPtr queryRegistry)
        : TGeneralTableExtender(instanceCookie, instanceId)
        , QueryRegistry_(std::move(queryRegistry))
    {
        static const std::vector<TColumnSchema> queryLogExtraColumns {
            TColumnSchema("chyt_query_statistics", ESimpleLogicalValueType::Any),
            TColumnSchema("chyt_query_runtime_variables", ESimpleLogicalValueType::Any),
            TColumnSchema("chyt_secondary_query_ids",
                OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)))),
            TColumnSchema("http_headers",
                OptionalLogicalType(
                    DictLogicalType(
                        SimpleLogicalType(ESimpleLogicalValueType::String),
                        SimpleLogicalType(ESimpleLogicalValueType::String)))),
        };

        Columns_ = TGeneralTableExtender::GetColumns();
        Columns_.insert(Columns_.end(), queryLogExtraColumns.begin(), queryLogExtraColumns.end());
    }

    const std::vector<TColumnSchema>& GetColumns() const override
    {
        return Columns_;
    }

    void ExtendRows(
        TMutableRange<TMutableUnversionedRow> rows,
        TRowBufferPtr rowBuffer,
        const TNameTablePtr& nameTable) override
    {
        TGeneralTableExtender::ExtendRows(rows, rowBuffer, nameTable);

        auto rowInfos = ExtractRowInfos(rows, nameTable);

        std::vector<TQueryId> queryIds;
        queryIds.reserve(rows.size());

        static constexpr auto typeQueryFinish = "QueryFinish";
        static constexpr auto typeQueryException = "ExceptionWhileProcessing";

        for (const auto& rowInfo : rowInfos) {
            if (rowInfo.Type == typeQueryFinish || rowInfo.Type == typeQueryException) {
                queryIds.push_back(TQueryId::FromString(rowInfo.QueryId));
            }
        }

        auto queryInfos = WaitFor(QueryRegistry_->ExtractQueryFinishInfos(queryIds))
            .ValueOrThrow();

        size_t queryIndex = 0;

        int statisticsColumnId = nameTable->GetIdOrThrow("chyt_query_statistics");
        int runtimeVariablesColumnId = nameTable->GetIdOrThrow("chyt_query_runtime_variables");
        int secondaryQueryIdsColumnId = nameTable->GetIdOrThrow("chyt_secondary_query_ids");
        int httpHeadersColumnId = nameTable->GetIdOrThrow("http_headers");

        for (size_t rowIndex = 0; rowIndex < rows.size(); ++rowIndex) {
            if (rowInfos[rowIndex].Type == typeQueryFinish || rowInfos[rowIndex].Type == typeQueryException) {
                if (queryInfos[queryIndex].has_value()) {
                    auto ysonStatistics = ConvertToYsonString(
                        queryInfos[queryIndex]->Statistics);
                    auto ysonRuntimeVariables = ConvertToYsonString(
                        queryInfos[queryIndex]->RuntimeVariables);
                    auto ysonSecondaryQueryIds = ConvertToYsonString(
                        queryInfos[queryIndex]->SecondaryQueryIds);
                    auto httpHeaders = ConvertToYsonString(
                        queryInfos[queryIndex]->HttpHeaders);

                    rows[rowIndex].PushBack(rowBuffer->CaptureValue(
                        MakeUnversionedAnyValue(
                            ysonStatistics.AsStringBuf(),
                            statisticsColumnId)));
                    rows[rowIndex].PushBack(rowBuffer->CaptureValue(
                        MakeUnversionedAnyValue(
                            ysonRuntimeVariables.AsStringBuf(),
                            runtimeVariablesColumnId)));
                    rows[rowIndex].PushBack(rowBuffer->CaptureValue(
                        MakeUnversionedCompositeValue(
                            ysonSecondaryQueryIds.AsStringBuf(),
                            secondaryQueryIdsColumnId)));
                    rows[rowIndex].PushBack(rowBuffer->CaptureValue(
                        MakeUnversionedCompositeValue(
                            httpHeaders.AsStringBuf(),
                             httpHeadersColumnId)));
                }
                ++queryIndex;
            }
        }
    }

private:
    std::vector<TColumnSchema> Columns_;

    TQueryRegistryPtr QueryRegistry_;

    struct TRowInfo
    {
        TStringBuf Type;
        TStringBuf QueryId;
    };

    std::vector<TRowInfo> ExtractRowInfos(TRange<TMutableUnversionedRow> rows, const TNameTablePtr& nameTable)
    {
        std::vector<TRowInfo> result;
        result.reserve(rows.size());

        int typeColumnId = nameTable->GetIdOrThrow("type");
        int queryIdColumnId = nameTable->GetIdOrThrow("query_id");

        for (const auto& row : rows) {
            auto& rowInfo = result.emplace_back();

            for (const auto& value : row) {
                if (value.Id == typeColumnId) {
                    YT_VERIFY(value.Type == EValueType::String);
                    rowInfo.Type = TStringBuf(value.Data.String, value.Length);
                } else if (value.Id == queryIdColumnId) {
                    YT_VERIFY(value.Type == EValueType::String);
                    rowInfo.QueryId = TStringBuf(value.Data.String, value.Length);
                }
            }
        }
        return result;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TSystemLogExporter
    : public TRefCounted
{
public:
    TSystemLogExporter(
        const THost* host,
        DB::StorageID storageId,
        TYPath cypressTableDirectory,
        NNative::IClientPtr client,
        IInvokerPtr invoker,
        TSystemLogTableExporterConfigPtr config,
        TConversionSettingsPtr conversionSettings,
        TTableSchema schema,
        ITableExtenderPtr tableExtender,
        TLogger logger)
        : Host_(host)
        , StorageId_(std::move(storageId))
        , CypressTableDirectory_(std::move(cypressTableDirectory))
        , Client_(std::move(client))
        , Invoker_(std::move(invoker))
        , Config_(std::move(config))
        , ConversionSettings_(std::move(conversionSettings))
        , InputSchema_(std::move(schema))
        , NameTable_(TNameTable::FromSchema(InputSchema_))
        , ColumnIndexToId_(GetColumnIndexToId(NameTable_, InputSchema_.GetColumnNames()))
        , OutputSchema_(BuildOutputSchema(InputSchema_, tableExtender, NameTable_))
        , TableExtender_(std::move(tableExtender))
        , Profiler_(SystemLogTableExporterProfiler().WithTag("table_name", StorageId_.table_name))
        , MountRetryCount_(Profiler_.Counter("/mount_retry_count"))
        , Logger(std::move(logger))
    { }

    void Start()
    {
        TablePreparationFuture_ = BIND(&TSystemLogExporter::PrepareTable, MakeStrong(this))
            .AsyncVia(Invoker_)
            .Run();
    }

    void Stop()
    {
        TablePreparationFuture_.Cancel(TError("System log table exporter stopped"));
    }

    void ConvertAndEnqueue(const DB::Block& header, const DB::Chunks& chunks)
    {
        EnsureInitialized();
        YT_VERIFY(ArchiveReporter_);

        auto extraRowBuffer = New<TRowBuffer>();

        for (const auto& chunk : chunks) {
            try {
                auto block = header.cloneWithColumns(chunk.getColumns());
                auto rowRange = ToMutableRowRange(
                    {block},
                    block.getDataTypes(),
                    ColumnIndexToId_,
                    ConversionSettings_,
                    TableExtender_->GetColumns().size());

                TableExtender_->ExtendRows(rowRange, extraRowBuffer, NameTable_);

                for (const auto& row : rowRange) {
                    ArchiveReporter_->Enqueue(std::make_unique<TCompletedRowlet>(TUnversionedOwningRow(row)));
                }
                extraRowBuffer->Clear();
            } catch (const std::exception& ex) {
                YT_TLOG_ERROR("Failed to convert chunk to unversioned rows; chunk skipped")
                    .With("RowCount", chunk.getNumRows())
                    .With(ex);
            }
        }
    }

private:
    const THost* const Host_;
    const DB::StorageID StorageId_;
    const TYPath CypressTableDirectory_;
    const NNative::IClientPtr Client_;
    const IInvokerPtr Invoker_;
    const TSystemLogTableExporterConfigPtr Config_;
    const TConversionSettingsPtr ConversionSettings_;

    const TTableSchema InputSchema_;
    const TNameTablePtr NameTable_;
    const std::vector<int> ColumnIndexToId_;

    const TTableSchema OutputSchema_;

    const ITableExtenderPtr TableExtender_;

    const NProfiling::TProfiler Profiler_;
    const NProfiling::TCounter MountRetryCount_;

    const TLogger Logger;

    TFuture<void> TablePreparationFuture_;
    IArchiveReporterPtr ArchiveReporter_;

    static TTableSchema BuildOutputSchema(
        const TTableSchema& inputSchema,
        const ITableExtenderPtr& tableExtender,
        const TNameTablePtr& nameTable)
    {
        const std::vector<TColumnSchema> QueueSystemColumns = {
            TColumnSchema("$timestamp", ESimpleLogicalValueType::Uint64),
            TColumnSchema("$cumulative_data_weight", ESimpleLogicalValueType::Int64),
        };

        const auto& extraColumns = tableExtender->GetColumns();

        for (const auto& column : extraColumns) {
            nameTable->RegisterNameOrThrow(column.Name());
        }

        auto columns = inputSchema.Columns();
        columns.reserve(columns.size() + extraColumns.size() + QueueSystemColumns.size());
        columns.insert(columns.end(), extraColumns.begin(), extraColumns.end());
        columns.insert(columns.end(), QueueSystemColumns.begin(), QueueSystemColumns.end());

        return TTableSchema(std::move(columns), inputSchema.IsStrict(), inputSchema.IsUniqueKeys());
    }

    void PrepareTable()
    {
        try {
            EnsureTableReady();
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to prepare Cypress table during startup")
                .With(ex);
        }
    }

    void EnsureInitialized()
    {
        // NB: System log flushing is performed in a single thread, so synchronization is not required.
        if (ArchiveReporter_) {
            return;
        }

        WaitFor(TablePreparationFuture_)
            .ThrowOnError();

        auto tablePath = EnsureTableReady();

        auto handlerConfig = New<TArchiveHandlerConfig>();
        handlerConfig->MaxInProgressDataSize = Config_->MaxInProgressDataSize;
        handlerConfig->Path = tablePath;

        ArchiveReporter_ = CreateArchiveReporter(
            New<TArchiveVersionHolder>(),
            Config_,
            std::move(handlerConfig),
            NameTable_,
            StorageId_.getFullTableName(),
            Client_,
            Invoker_,
            Profiler_);
    }

    TYPath EnsureTableReady()
    {
        while (true) {
            auto [currentVersion, schema, tabletCount, mounted] = GetLatestTableInfo();

            if (currentVersion != -1 && schema == OutputSchema_ && tabletCount == Config_->CreateTableTabletCount && mounted) {
                return GetVersionedTablePath(currentVersion);
            }

            if (Host_->IsLeader()) {
                if (currentVersion == -1 || schema != OutputSchema_ || tabletCount != Config_->CreateTableTabletCount) {
                    ++currentVersion;
                    CreateVersionedTable(currentVersion);
                    mounted = MountVersionedTable(currentVersion);
                } else if (!mounted) {
                    mounted = MountVersionedTable(currentVersion);
                }

                if (mounted) {
                    return GetVersionedTablePath(currentVersion);
                }
            } else {
                YT_TLOG_DEBUG("Instance is not a leader; waiting for the leader to create and mount the table")
                    .With("LastSeenVersion", currentVersion)
                    .With("Mounted", mounted);
            }

            NConcurrency::TDelayedExecutor::WaitForDuration(Config_->StartupRetryBackoff);
        }
    }

    TYPath GetLatestTablePath() const
    {
        return Format("%v/latest", CypressTableDirectory_);
    }

    TYPath GetVersionedTablePath(int version) const
    {
        return Format("%v/%v", CypressTableDirectory_, version);
    }

    struct TVersionedTableInfo
    {
        int Version = -1;
        TTableSchema Schema;
        int TabletCount;
        bool Mounted = false;
    };

    TVersionedTableInfo GetLatestTableInfo()
    {
        YT_TLOG_DEBUG("Getting latest Cypress table info");

        TGetNodeOptions options;
        options.Attributes = {"key", "schema",  "tablet_count", "tablet_state"};

        auto resultOrError = WaitFor(Client_->GetNode(GetLatestTablePath() + "/@", options));

        if (resultOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
            YT_TLOG_DEBUG("Cypress table does not exist")
                .With(resultOrError);
            return {};
        }

        auto result = ConvertToNode(resultOrError.ValueOrThrow())->AsMap();

        int version = FromString<int>(result->GetChildValueOrThrow<TString>("key"));
        auto schema = result->GetChildValueOrThrow<TTableSchema>("schema");
        int tabletCount = result->GetChildValueOrThrow<int>("tablet_count");
        bool mounted = (result->GetChildValueOrThrow<ETabletState>("tablet_state") == ETabletState::Mounted);

        YT_TLOG_DEBUG("Got latest Cypress table info")
            .With("Version", version)
            .With("TabletCount", tabletCount)
            .With("Mounted", mounted);

        return {version, std::move(schema), tabletCount, mounted};
    }

    void CreateVersionedTable(int version)
    {
        // NB: All CreateNode calls are made with either IgnoreExisting or Force options,
        // so these calls are idempotent and can be performed on several instances simultaneously
        // without any synchronization.
        TCreateNodeOptions options;
        options.IgnoreExisting = true;

        YT_TLOG_DEBUG("Creating Cypress table directory");

        WaitFor(Client_->CreateNode(CypressTableDirectory_, EObjectType::MapNode, options))
            .ThrowOnError();

        auto attributes = ConvertToAttributes(Config_->CreateTableAttributes);
        attributes->Set("atomicity", NTransactionClient::EAtomicity::None);
        attributes->Set("dynamic", true);
        attributes->Set("schema", OutputSchema_);
        attributes->Set("tablet_count", Config_->CreateTableTabletCount);

        options = {};
        options.Attributes = attributes;
        options.IgnoreExisting = true;

        YT_TLOG_DEBUG("Creating versioned Cypress table")
            .With("Version", version);

        WaitFor(Client_->CreateNode(GetVersionedTablePath(version), EObjectType::Table, options))
            .ThrowOnError();

        attributes = CreateEphemeralAttributes();
        attributes->Set("target_path", GetVersionedTablePath(version));

        options = {};
        options.Attributes = attributes;
        options.Force = true;

        YT_TLOG_DEBUG("Updating latest link node")
            .With("Version", version);

        WaitFor(Client_->CreateNode(GetLatestTablePath(), EObjectType::Link, options))
            .ThrowOnError();

        YT_TLOG_DEBUG("Cypress table created and set up")
            .With("Version", version);
    }

    bool MountVersionedTable(int version)
    {
        YT_TLOG_DEBUG("Mounting table")
            .With("Version", version);

        auto error = WaitFor(Client_->MountTable(GetVersionedTablePath(version)));

        auto innerError = error.FindMatching(NTabletClient::EErrorCode::InvalidTabletState);
        bool isConcurrentMountUnmount = innerError &&
            (innerError->Attributes().Contains("current_mount_transaction_id") ||
                innerError->Attributes().Find<ETabletState>("tablet_state") == ETabletState::Unmounting);

        // COMPAT(buyval01): Masters predating typed mount-state errors.
        if (isConcurrentMountUnmount || error.FindMatching([] (const TError& nestedError) {
            const auto& message = nestedError.GetMessage();
            return nestedError.GetCode() == NYT::EErrorCode::Generic &&
                message.starts_with("Cannot mount tablet ") &&
                message.ends_with(" in \"unmounting\" state");
        }))
        {
            MountRetryCount_.Increment();
            YT_TLOG_DEBUG("Mounting failed during concurrent mount-unmount")
                .With("Version", version);
            return false;
        }
        error.ThrowOnError();

        YT_TLOG_DEBUG("Table mounted")
            .With("Version", version);
        return true;
    }
};

DECLARE_REFCOUNTED_CLASS(TSystemLogExporter)
DEFINE_REFCOUNTED_TYPE(TSystemLogExporter)

////////////////////////////////////////////////////////////////////////////////

class TSystemLogTableExporterSink
    : public DB::SinkToStorage
{
public:
    TSystemLogTableExporterSink(
        const DB::Block& header,
        TCircularChunkBufferPtr storageBuffer,
        TSystemLogExporterPtr logExporter,
        TLogger logger)
        : DB::SinkToStorage(header)
        , StorageBuffer_(std::move(storageBuffer))
        , LogExporter_(std::move(logExporter))
        , Logger(std::move(logger))
    { }

    String getName() const override
    {
        return "SystemLogTableExporterSink";
    }

    void consume(DB::Chunk& chunk) override
    {
        NewChunks_.push_back(std::move(chunk));
    }

    void onFinish() override
    {
        if (LogExporter_) {
            LogExporter_->ConvertAndEnqueue(getHeader(), NewChunks_);
        }

        StorageBuffer_->AddChunks(std::move(NewChunks_));
    }

private:
    TCircularChunkBufferPtr StorageBuffer_;
    TSystemLogExporterPtr LogExporter_;

    const TLogger Logger;

    DB::Chunks NewChunks_;
};

////////////////////////////////////////////////////////////////////////////////

class TStorageSystemLogTableExporter
    : public DB::IStorage
{
public:
    TStorageSystemLogTableExporter(
        DB::StorageID storageId,
        DB::ColumnsDescription columnsDescription,
        TSystemLogTableExporterConfigPtr config,
        TSystemLogExporterPtr logExporter,
        TLogger logger)
        : DB::IStorage(std::move(storageId))
        , Config_(std::move(config))
        , Logger(std::move(logger))
        , LogExporter_(std::move(logExporter))
        , Data_(New<TCircularChunkBuffer>(Config_->MaxBytesToKeep, Config_->MaxRowsToKeep))
    {
        DB::StorageInMemoryMetadata storageMetadata;
        storageMetadata.setColumns(columnsDescription);
        setInMemoryMetadata(storageMetadata);
    }

    static constexpr auto Name = "SystemLogTableExporter";

    String getName() const override
    {
        return Name;
    }

    void startup() override
    {
        if (LogExporter_) {
            LogExporter_->Start();
        }
    }

    void shutdown(bool /*isDrop*/) override
    {
        if (LogExporter_) {
            LogExporter_->Stop();
        }
    }

    DB::Pipe read(
        const DB::Names& columnNames,
        const DB::StorageSnapshotPtr& storageSnapshot,
        DB::SelectQueryInfo& /*queryInfo*/,
        DB::ContextPtr /*context*/,
        DB::QueryProcessingStage::Enum /*processedStage*/,
        size_t /*maxBlockSize*/,
        size_t /*numStreams*/) override
    {
        storageSnapshot->check(columnNames);

        return DB::Pipe(std::make_shared<DB::SourceFromChunks>(storageSnapshot->metadata->getSampleBlock(), Data_->GetChunks()));
    }

    DB::SinkToStoragePtr write(
        const DB::ASTPtr& /*query*/,
        const DB::StorageMetadataPtr& metadataSnapshot,
        DB::ContextPtr /*context*/,
        bool /*asyncInsert*/) override
    {
        return std::make_shared<TSystemLogTableExporterSink>(
            metadataSnapshot->getSampleBlock(),
            Data_,
            LogExporter_,
            Logger);
    }

private:
    const TSystemLogTableExporterConfigPtr Config_;
    const TLogger Logger;

    TSystemLogExporterPtr LogExporter_;

    TCircularChunkBufferPtr Data_;
};

////////////////////////////////////////////////////////////////////////////////

ITableExtenderPtr CreateTableExtender(TStringBuf tableName, const THost* host)
{
    if (tableName == "query_log") {
        return New<TQueryLogTableExtender>(host->GetInstanceCookie(), host->GetConfig()->InstanceId, host->GetQueryRegistry());
    } else {
        return New<TGeneralTableExtender>(host->GetInstanceCookie(), host->GetConfig()->InstanceId);
    }
}

////////////////////////////////////////////////////////////////////////////////

void RegisterStorageSystemLogTableExporter(
    const THost* host,
    const NNative::IClientPtr& client,
    const IInvokerPtr& invoker)
{
    auto& factory = DB::StorageFactory::instance();

    factory.registerStorage(TStorageSystemLogTableExporter::Name, [=](const DB::StorageFactory::Arguments& args) {
        if (args.table_id.database_name != "system") {
            THROW_ERROR_EXCEPTION("%v table may be created only in system database, got %Qv",
                TStorageSystemLogTableExporter::Name,
                args.table_id.database_name);
        }

        auto exportersConfig = host->GetConfig()->SystemLogTableExporters;
        auto config = GetOrDefault(exportersConfig->Tables, args.table_id.table_name, exportersConfig->Default);

        auto logger = SystemLogTableExporterLogger().WithTag("TableName", args.table_id.getFullTableName());

        TSystemLogExporterPtr logExporter;
        if (config->Enabled) {
            auto conversionSettings = TConversionSettings::Create(TCompositeSettings::Create(/*convertUnsupportedTypesToString*/ true));
            auto inputSchema = ToTableSchema(args.columns, /*keyColumns*/ {}, conversionSettings);

            auto tableExtender = CreateTableExtender(args.table_id.table_name, host);

            logExporter = New<TSystemLogExporter>(
                host,
                args.table_id,
                Format("%v/%v", exportersConfig->CypressRootDirectory, ToYPathLiteral(args.table_id.table_name)),
                client,
                invoker,
                config,
                std::move(conversionSettings),
                std::move(inputSchema),
                std::move(tableExtender),
                logger);
        }

        return std::make_shared<TStorageSystemLogTableExporter>(
            args.table_id,
            args.columns,
            config,
            std::move(logExporter),
            std::move(logger));
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
