#include "health_checker.h"

#include "config.h"
#include "helpers.h"
#include "host.h"
#include "private.h"
#include "query_context.h"

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/logging/log.h>

#include <library/cpp/yt/memory/intrusive_ptr.h>

#include <Core/Types.h>

#include <Interpreters/ClientInfo.h>
#include <Interpreters/executeQuery.h>

#include <Processors/Executors/PullingPipelineExecutor.h>

namespace DB::Setting {

////////////////////////////////////////////////////////////////////////////////

extern const SettingsSeconds max_execution_time;

////////////////////////////////////////////////////////////////////////////////

} // namespace DB::Setting

namespace NYT::NClickHouseServer {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ClickHouseYtLogger;

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

void ValidateQueryResult(DB::BlockIO& blockIO)
{
    size_t totalRowCount = 0;

    DB::PullingPipelineExecutor executor(blockIO.pipeline);
    DB::Block block;
    while (executor.pull(block)) {
        totalRowCount += block.rows();
    }

    YT_TLOG_DEBUG("Health checker query result validated")
        .With("TotalRowCount", totalRowCount);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NDetail


void THealthChecker::ExecuteQuery(const TString& query)
{
    auto session = std::make_shared<DB::Session>(getContext(), DB::ClientInfo::Interface::LOCAL);
    auto context = PrepareContextForQuery(session, DatabaseUser_, Config_->Timeout, Host_, "HealthCheckerQuery");
    auto blockIO = DB::executeQuery(query, context, {.internal=true}).second;
    NDetail::ValidateQueryResult(blockIO);
}

THealthChecker::THealthChecker(
    THealthCheckerConfigPtr config,
    TString dataBaseUser,
    DB::ContextMutablePtr databaseContext,
    THost* host)
    : DB::WithMutableContext(databaseContext)
    , Config_(std::move(config))
    , DatabaseUser_(std::move(dataBaseUser))
    , Host_(host)
    , ActionQueue_(New<TActionQueue>("HealthChecker"))
    , PeriodicExecutor_(New<TPeriodicExecutor>(
        ActionQueue_->GetInvoker(),
        BIND(&THealthChecker::ExecuteQueries, MakeWeak(this)),
        Config_->Period))
{
    RegisterNewUser(
        getContext()->getAccessControl(),
        DatabaseUser_,
        Host_->GetUserDefinedDatabaseNames(),
        Host_->HasUserDefinedSqlObjectStorage());

    for (int i = 0; i < std::ssize(Config_->Queries); ++i) {
        QueryIndexToStatus_.push_back(ClickHouseYtProfiler()
            .WithTag("query_index", ToString(i))
            .Gauge("/health_checker/success"));
    }
}

void THealthChecker::Start()
{
    YT_TLOG_DEBUG("Health checker started")
        .With("Period", Config_->Period)
        .With("QueryCount", Config_->Queries.size());
    PeriodicExecutor_->Start();
}

void THealthChecker::ExecuteQueries()
{
    for (size_t queryIndex = 0; queryIndex < Config_->Queries.size(); ++queryIndex) {
        const auto& query = Config_->Queries[queryIndex];
        YT_TLOG_DEBUG("Executing health checker query")
            .With("Index", queryIndex)
            .With("Query", query);

        auto error = WaitFor(BIND(&THealthChecker::ExecuteQuery, MakeWeak(this), query)
            .AsyncVia(ActionQueue_->GetInvoker())
            .Run()
            .WithTimeout(Config_->Timeout));

        if (error.IsOK()) {
            YT_TLOG_DEBUG("Health checker query successfully executed")
                .With("Index", queryIndex)
                .With("Query", query);
        } else {
            YT_TLOG_WARNING("Health checker query failed")
                .With("Index", queryIndex)
                .With("Query", query)
                .With(error);
        }

        QueryIndexToStatus_[queryIndex].Update(error.IsOK() ? 1.0 : 0.0);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
