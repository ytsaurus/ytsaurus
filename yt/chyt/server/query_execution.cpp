#include "query_execution.h"

#include "config.h"
#include "conversion.h"
#include "helpers.h"
#include "host.h"
#include "query_context.h"

#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/wire_protocol.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/misc/finally.h>

#include <Common/CurrentThread.h>
#include <Common/SettingsChanges.h>
#include <Common/ThreadPool.h>

#include <Interpreters/Context.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/Session.h>

#include <Parsers/ASTSetQuery.h>
#include <Parsers/parseQuery.h>

#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>

#include <atomic>
#include <mutex>

namespace DB::Setting {

////////////////////////////////////////////////////////////////////////////////

extern const SettingsUInt64 max_query_size;
extern const SettingsUInt64 max_parser_depth;
extern const SettingsUInt64 max_parser_backtracks;
extern const SettingsBool allow_settings_after_format_in_insert;
extern const SettingsBool implicit_select;

////////////////////////////////////////////////////////////////////////////////

} // namespace DB::Setting

namespace NYT::NClickHouseServer {

using namespace NConcurrency;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

class TQueryExecution
    : public IQueryExecution
{
public:
    TQueryExecution(THost* host, TQueryExecutionOptions options)
        : Host_(host)
        , Options_(std::move(options))
    { }

    TErrorOr<std::vector<TQueryRowset>> Execute() override
    {
        if (Started_.exchange(true)) {
            return TError("Query execution has already started");
        }
        if (Options_.RowCountLimit.value_or(0) < 0) {
            return TError("Row count limit must be non-negative");
        }

        auto completedPromise = NewPromise<void>();
        auto completedFuture = completedPromise.ToFuture();

        ThreadFromGlobalPool masterThread([this, promise = std::move(completedPromise)] () mutable {
            try {
                Run();
                promise.Set();
            } catch (const std::exception& ex) {
                promise.Set(TError(ex));
            }
        });

        auto finalizer = Finally([&masterThread] () {
            masterThread.join();
        });

        TError error = WaitFor(completedFuture);

        if (!error.IsOK()) {
            return error;
        }

        return std::move(Result_);
    }

    void Cancel() override
    {
        auto guard = std::lock_guard(QueryContextMutex_);
        if (QueryContext_) {
            QueryContext_->killCurrentQuery();
        }
    }

private:
    THost* const Host_;
    const TQueryExecutionOptions Options_;

    std::atomic<bool> Started_ = false;

    std::mutex QueryContextMutex_;
    DB::Context* QueryContext_ = nullptr;

    TConversionSettingsPtr ConversionSettings_;
    std::vector<TQueryRowset> Result_;

    void Run()
    {
        auto queryContext = PrepareContext();

        auto queries = SplitClickHouseQueries(Options_.Query, queryContext);
        std::vector<TQueryId> additionalQueryIds;
        additionalQueryIds.reserve(queries.size());
        while (additionalQueryIds.size() < queries.size()) {
            additionalQueryIds.push_back(TQueryId::Create());
        }
        auto traceContext = NTracing::TTraceContext::NewRoot("ChytRpcQueryHandler");
        if (queries.size() > 1) {
            // Need fake context to get additional_query_ids from queryRegistry while polling progress.
            SetupHostContext(
                Host_,
                queryContext,
                Options_.QueryId,
                traceContext,
                /*dataLensRequestId*/ std::nullopt,
                /*yqlOperationId*/ std::nullopt,
                /*secondaryQueryHeader*/ nullptr,
                /*httpHeaders*/ {},
                additionalQueryIds);
        } else {
            additionalQueryIds[0] = Options_.QueryId;
        }
        // Move fake context if has one to keep it alive while processing queries.
        auto initialHostContext = std::move(queryContext->getHostContext());

        DB::BlockIO blockIO;
        DB::CurrentThread::QueryScope queryScope(queryContext);
        {
            auto guard = std::lock_guard(QueryContextMutex_);
            QueryContext_ = queryContext.get();
        }
        auto clearQueryContext = Finally([this] {
            auto guard = std::lock_guard(QueryContextMutex_);
            QueryContext_ = nullptr;
        });

        for (ssize_t i = 0; i < std::ssize(queries); ++i) {
            SetupHostContext(Host_, queryContext, additionalQueryIds[i], traceContext);
            queryContext->setCurrentQueryId(ToString(additionalQueryIds[i]));
            queryContext->setInitialQueryId(ToString(Options_.QueryId));
            PrepareSettings(queryContext);
            blockIO = DB::executeQuery(queries[i], queryContext).second;
            ProcessPipeline(&blockIO);
        }

        GetQueryContext(queryContext)->Finish();
    }

    DB::ContextMutablePtr PrepareContext()
    {
        Host_->PrepareClickHouseUser(Options_.User);

        // Query context is inherited from session context like it was made in ClickHouse gRPC server.
        DB::Session session(Host_->GetContext(), DB::ClientInfo::Interface::GRPC);
        session.authenticate(Options_.User, /*password*/ "", DBPoco::Net::SocketAddress());
        session.makeSessionContext();
        auto queryContext = session.makeQueryContext();
        queryContext->makeSessionContext();

        queryContext->setInitialUserName(Options_.User);
        queryContext->setQueryKind(DB::ClientInfo::QueryKind::INITIAL_QUERY);
        queryContext->setCurrentQueryId(ToString(Options_.QueryId));

        if (Options_.ParentTransactionId) {
            queryContext->setQueryParameter(ParamTransactionId, ToString(*Options_.ParentTransactionId));
        }

        DB::SettingsChanges settingsChanges;
        for (const auto& [key, value] : Options_.Settings) {
            constexpr std::string_view ParameterPrefix(DB::QUERY_PARAMETER_NAME_PREFIX);
            if (key.starts_with(ParameterPrefix)) {
                auto name = std::string(std::string_view(key).substr(ParameterPrefix.size()));
                if (!name.empty() && !queryContext->getQueryParameters().contains(name)) {
                    queryContext->setQueryParameter(name, value);
                }
                continue;
            }
            std::string_view view(value);
            settingsChanges.emplace_back(key, DB::Field(view));
        }
        queryContext->checkSettingsConstraints(settingsChanges, DB::SettingSource::QUERY);
        queryContext->applySettingsChanges(settingsChanges);

        return queryContext;
    }

    void PrepareSettings(const DB::ContextMutablePtr& queryContext)
    {
        auto querySettings = GetQueryContext(queryContext)->GetContextSettings(queryContext);
        ConversionSettings_ = querySettings->Conversion;
        ConversionSettings_->Composite->ConvertUnsupportedTypesToString = true;
        ConversionSettings_->Composite->AnnotateResultSchemaWithNativeTypes =
            Options_.AnnotateResultSchemaWithNativeTypes;
    }

    void ProcessPipeline(DB::BlockIO* blockIO)
    {
        if (!blockIO->pipeline.initialized()) {
            blockIO->onFinish();
            return;
        }

        if (blockIO->pipeline.completed()) {
            DB::CompletedPipelineExecutor executor(blockIO->pipeline);
            executor.execute();
            blockIO->onFinish();
            return;
        }

        DB::PullingAsyncPipelineExecutor executor(blockIO->pipeline);

        const auto& header = executor.getHeader();
        auto schema = GetTableSchema(header);
        auto dataTypes = header.getDataTypes();
        auto columnIndexToId = GetColumnIndexToId(header);

        DB::Block block;
        auto rowBuffer = New<TRowBuffer>();
        std::vector<TUnversionedRow> rowset;
        auto rowCountLimitExceeded = [&] {
            if (!Options_.RowCountLimit) {
                return false;
            }
            return std::ssize(rowset) > *Options_.RowCountLimit;
        };
        while (!rowCountLimitExceeded() && executor.pull(block)) {
            if (!block) {
                continue;
            }
            auto rowRange = ToRowRange({block}, dataTypes, columnIndexToId, ConversionSettings_);
            auto capturedRows = rowBuffer->CaptureRows(rowRange);
            rowset.insert(rowset.end(), capturedRows.begin(), capturedRows.end());
        }

        bool isTruncated = rowCountLimitExceeded();
        if (isTruncated) {
            rowset.resize(*Options_.RowCountLimit);
        }

        Result_.push_back({
            .Rowset = ConvertToWireRowset(schema, rowset),
            .IsTruncated = isTruncated,
        });
        blockIO->onFinish();
    }

    TSharedRef ConvertToWireRowset(const TTableSchema& schema, const std::vector<TUnversionedRow>& rowset)
    {
        auto writer = CreateWireProtocolWriter();
        writer->WriteTableSchema(schema);
        writer->WriteSchemafulRowset(rowset);

        struct TChytRefMergeTag
        { };
        return MergeRefsToRef<TChytRefMergeTag>(writer->Finish());
    }

    std::vector<int> GetColumnIndexToId(const DB::Block& block)
    {
        std::vector<int> columnIndexToId(block.columns());
        for (int id = 0; id < std::ssize(columnIndexToId); ++id) {
            columnIndexToId[id] = id;
        }
        return columnIndexToId;
    }

    TTableSchema GetTableSchema(const DB::Block& block)
    {
        std::vector<TColumnSchema> columnSchemas;
        columnSchemas.reserve(block.columns());
        for (const auto& column : block) {
            columnSchemas.emplace_back(column.name, ToLogicalType(column.type, ConversionSettings_));
        }
        return TTableSchema(columnSchemas);
    }

    static std::vector<std::string> SplitClickHouseQueries(const std::string& input, DB::ContextMutablePtr context)
    {
        std::vector<std::string> queries;

        const auto& settings = context->getSettingsRef();

        auto parseRes = DB::splitMultipartQuery(
            input,
            queries,
            settings[DB::Setting::max_query_size],
            settings[DB::Setting::max_parser_depth],
            settings[DB::Setting::max_parser_backtracks],
            settings[DB::Setting::allow_settings_after_format_in_insert],
            settings[DB::Setting::implicit_select]);
        if (!parseRes.second) {
            THROW_ERROR_EXCEPTION("Cannot parse and execute query part %Qv", parseRes.first);
        }
        if (queries.empty()) {
            THROW_ERROR_EXCEPTION("Query is empty");
        }

        return queries;
    }
};

////////////////////////////////////////////////////////////////////////////////

IQueryExecutionPtr CreateQueryExecution(THost* host, TQueryExecutionOptions options)
{
    return New<TQueryExecution>(host, std::move(options));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
