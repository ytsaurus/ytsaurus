#include "poller.h"

#include "state.h"

#include <yt/yt/flow/library/cpp/client/marker_validation.h>
#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NFlow::NAgent {

using namespace NApi;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

static const NLogging::TLogger Logger("FlowAgentPoller");

namespace {

constexpr auto RequestTimeout = TDuration::Seconds(10);

enum class EPollResultKind
{
    Full,
    Partial,
    Error,
};

struct TPollResult
{
    EPollResultKind Kind;
    //! Describe response for #EPollResultKind::Full, partial summary for #EPollResultKind::Partial.
    TYsonString Summary;
    TError Error;
    bool AccessDenied = false;
};

void WritePipeline(
    const IClientPtr& client,
    const TFlowAgentConfigPtr& config,
    const std::string& pipelineId,
    const TFlowPipelineMetadata& metadata,
    const TPollResult& result,
    TTransactionId leaderTransactionId)
{
    auto nameTable = CreateFlowAgentPipelinesNameTable();
    TUnversionedOwningRowBuilder builder;
    auto addAny = [&] (TStringBuf name, const TYsonString& value) {
        builder.AddValue(MakeUnversionedAnyValue(value.AsStringBuf(), nameTable->RegisterName(name)));
    };
    auto addInt64 = [&] (TStringBuf name, i64 value) {
        builder.AddValue(MakeUnversionedInt64Value(value, nameTable->RegisterName(name)));
    };
    auto addNull = [&] (TStringBuf name) {
        builder.AddValue(MakeUnversionedNullValue(nameTable->RegisterName(name)));
    };

    AddFlowAgentPipelineKey(&builder, config, pipelineId);
    builder.AddValue(MakeUnversionedStringValue(metadata.LivePath, nameTable->RegisterName("live_path")));
    builder.AddValue(MakeUnversionedInt64Value(
        metadata.PipelineFormatVersion,
        nameTable->RegisterName("pipeline_format_version")));
    if (metadata.PipelineName) {
        builder.AddValue(MakeUnversionedStringValue(*metadata.PipelineName, nameTable->RegisterName("pipeline_name")));
    } else {
        addNull("pipeline_name");
    }

    auto now = TInstant::Now().MicroSeconds();
    switch (result.Kind) {
        case EPollResultKind::Full:
            addAny("summary", result.Summary);
            addInt64("last_successful_poll_time", now);
            addNull("partial_summary");
            addNull("partial_poll_time");
            addNull("poll_error");
            addNull("poll_error_time");
            break;
        case EPollResultKind::Partial:
            addAny("partial_summary", result.Summary);
            addInt64("partial_poll_time", now);
            addNull("poll_error");
            addNull("poll_error_time");
            break;
        case EPollResultKind::Error:
            addAny("poll_error", ConvertToYsonString(result.Error.Truncate()));
            addInt64("poll_error_time", now);
            break;
    }
    builder.AddValue(MakeUnversionedBooleanValue(result.AccessDenied, nameTable->RegisterName("access_denied")));
    auto rowBuffer = New<TRowBuffer>();
    auto row = rowBuffer->CaptureRow(builder.FinishRow());

    WriteFlowAgentPipelineRows(
        client,
        config,
        std::move(nameTable),
        MakeSharedRange(std::vector<TUnversionedRow>{row}, std::move(rowBuffer)),
        leaderTransactionId);
}

void WritePollError(
    const IClientPtr& client,
    const TFlowAgentConfigPtr& config,
    const std::string& pipelineId,
    const TError& error,
    std::optional<bool> accessDenied,
    TTransactionId leaderTransactionId)
{
    auto nameTable = CreateFlowAgentPipelinesNameTable();
    TUnversionedOwningRowBuilder builder;
    AddFlowAgentPipelineKey(&builder, config, pipelineId);
    auto pollErrorColumnId = nameTable->RegisterName("poll_error");
    auto pollError = ConvertToYsonString(error.Truncate());
    builder.AddValue(MakeUnversionedAnyValue(pollError.AsStringBuf(), pollErrorColumnId));
    builder.AddValue(MakeUnversionedInt64Value(
        TInstant::Now().MicroSeconds(),
        nameTable->RegisterName("poll_error_time")));
    if (accessDenied) {
        builder.AddValue(MakeUnversionedBooleanValue(*accessDenied, nameTable->RegisterName("access_denied")));
    }
    auto rowBuffer = New<TRowBuffer>();
    auto row = rowBuffer->CaptureRow(builder.FinishRow());

    WriteFlowAgentPipelineRows(
        client,
        config,
        std::move(nameTable),
        MakeSharedRange(std::vector<TUnversionedRow>{row}, std::move(rowBuffer)),
        leaderTransactionId);
}

bool IsPartialDescription(const TYsonString& description)
{
    return ConvertTo<IMapNodePtr>(description)->FindChildValue<bool>("partial").value_or(false);
}

TYsonString BuildNodePartialSummary(
    const TFlowPipelineMetadata& metadata,
    const std::optional<std::string>& controllerAddress,
    const TError& describeError)
{
    // clang-format off
    return BuildYsonStringFluently()
        .BeginMap()
            .Item("live_path").Value(metadata.LivePath)
            .OptionalItem("pipeline_name", metadata.PipelineName)
            .OptionalItem(LeaderControllerAddressAttribute, controllerAddress)
            .Item("describe_error").Value(describeError.Truncate())
        .EndMap();
    // clang-format on
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::optional<TFlowPipelineMetadata> ParseFlowPipelineMetadata(
    const IAttributeDictionary& attributes,
    TObjectId expectedId)
{
    THROW_ERROR_EXCEPTION_UNLESS(
        attributes.Get<TObjectId>("id") == expectedId,
        "Object id mismatch while polling Flow pipeline %v",
        expectedId);

    if (!attributes.FindYson(PipelineFormatVersionAttribute)) {
        return std::nullopt;
    }
    return TFlowPipelineMetadata{
        .LivePath = attributes.Get<TYPath>("path"),
        .PipelineFormatVersion = ValidatePipelineFormatVersion(attributes),
        .PipelineName = attributes.Find<std::string>("pipeline_name"),
    };
}

TYsonString ValidateFlowPipelineStatusDescription(const TYsonString& description)
{
    auto node = ConvertTo<IMapNodePtr>(description);
    auto status = node->FindChild("status");
    THROW_ERROR_EXCEPTION_UNLESS(
        status && status->GetType() == ENodeType::String,
        "Pipeline status description must contain a string-valued status");

    auto messages = node->FindChild("messages");
    THROW_ERROR_EXCEPTION_UNLESS(
        messages && messages->GetType() == ENodeType::List,
        "Pipeline status description must contain a list-valued messages field");

    return ConvertToYsonString(node);
}

////////////////////////////////////////////////////////////////////////////////

TFlowAgentPoller::TFlowAgentPoller(
    IInvokerPtr controlInvoker,
    IInvokerPtr pollInvoker,
    IClientPtr stateClient,
    IClientPtr targetClient,
    TFlowAgentConfigPtr config)
    : PollInvoker_(std::move(pollInvoker))
    , StateClient_(std::move(stateClient))
    , TargetClient_(std::move(targetClient))
    , Config_(std::move(config))
    , Executor_(New<TPeriodicExecutor>(
        std::move(controlInvoker),
        BIND(&TFlowAgentPoller::Poll, MakeWeak(this)),
        TPeriodicExecutorOptions::WithJitter(Config_->PollPeriod)))
{ }

void TFlowAgentPoller::Start(TTransactionId leaderTransactionId)
{
    {
        auto guard = Guard(Lock_);
        if (Started_) {
            return;
        }
        Started_ = true;
        LeaderTransactionId_ = leaderTransactionId;
    }

    Executor_->Start();
    Executor_->ScheduleOutOfBand();
}

TFuture<void> TFlowAgentPoller::Stop()
{
    {
        auto guard = Guard(Lock_);
        Started_ = false;
    }
    return Executor_->Stop();
}

void TFlowAgentPoller::BuildOrchid(IYsonConsumer* consumer) const
{
    auto guard = Guard(Lock_);
    // clang-format off
    BuildYsonFluently(consumer)
        .BeginMap()
            .Item("running_under_leader").Value(Started_)
            .Item("last_pass_at").Value(LastPassAt_)
            .Item("last_error").Value(CurrentError_)
        .EndMap();
    // clang-format on
}

void TFlowAgentPoller::Poll()
{
    TTransactionId leaderTransactionId;
    {
        auto guard = Guard(Lock_);
        if (!Started_) {
            return;
        }
        leaderTransactionId = LeaderTransactionId_;
    }

    try {
        PollOnce(leaderTransactionId);
        {
            auto guard = Guard(Lock_);
            LastPassAt_ = TInstant::Now();
            CurrentError_ = TError();
        }

        YT_TLOG_INFO("Flow pipeline polling pass completed");
    } catch (const std::exception& ex) {
        {
            auto guard = Guard(Lock_);
            CurrentError_ = TError(ex).Truncate();
        }

        YT_TLOG_ERROR("Flow pipeline polling pass failed")
            .With(ex);
    }
}

void TFlowAgentPoller::PollOnce(TTransactionId leaderTransactionId)
{
    std::optional<TError> latestInternalError;
    ScanFlowAgentPipelineIds(StateClient_, Config_, [&] (const std::vector<std::string>& pipelineIds) {
        std::vector<TCallback<TFuture<void>()>> callbacks;
        callbacks.reserve(pipelineIds.size());
        for (const auto& pipelineId : pipelineIds) {
            callbacks.push_back(BIND(
                &TFlowAgentPoller::PollPipeline,
                MakeStrong(this),
                pipelineId,
                leaderTransactionId)
                    .AsyncVia(PollInvoker_));
        }
        auto results = WaitFor(CancelableRunWithBoundedConcurrency(std::move(callbacks), Config_->PollConcurrency))
            .ValueOrThrow();
        for (int index = 0; index < std::ssize(pipelineIds); ++index) {
            const auto& error = results[index];
            if (!error.IsOK()) {
                YT_TLOG_ERROR("Failed to poll Flow pipeline; continuing pass")
                    .With("PipelineId", pipelineIds[index])
                    .With(error);

                latestInternalError = error.Truncate();
            }
        }
    });
    if (latestInternalError) {
        latestInternalError->ThrowOnError();
    }
}

void TFlowAgentPoller::PollPipeline(
    const std::string& pipelineId,
    TTransactionId leaderTransactionId)
{
    TObjectId objectId;
    THROW_ERROR_EXCEPTION_UNLESS(
        TObjectId::FromString(pipelineId, &objectId),
        "Invalid pipeline id in Flow agent table %Qv",
        pipelineId);

    auto objectPath = FromObjectId(objectId);

    TGetNodeOptions getOptions;
    getOptions.ReadFrom = EMasterChannelKind::Leader;
    getOptions.Timeout = RequestTimeout;
    getOptions.Attributes = TAttributeFilter({
        "id",
        "path",
        "pipeline_format_version",
        "pipeline_name",
        std::string(LeaderControllerAddressAttribute),
    });
    auto nodeOrError = WaitFor(TargetClient_->GetNode(objectPath, getOptions));
    if (!nodeOrError.IsOK()) {
        if (nodeOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
            DeleteFlowAgentPipelineRows(StateClient_, Config_, {pipelineId}, leaderTransactionId);

            YT_TLOG_INFO("Deleted definitively missing Flow pipeline from the inventory table")
                .With("PipelineId", pipelineId);
            return;
        }
        auto accessDenied = IsFlowAgentReadDenial(nodeOrError)
            ? std::make_optional(true)
            : std::nullopt;
        WritePollError(
            StateClient_,
            Config_,
            pipelineId,
            nodeOrError,
            accessDenied,
            leaderTransactionId);
        return;
    }

    auto node = ConvertToNode(nodeOrError.Value());
    const auto& attributes = node->Attributes();
    std::optional<TFlowPipelineMetadata> metadata;
    try {
        metadata = ParseFlowPipelineMetadata(attributes, objectId);
    } catch (const TErrorException& ex) {
        if (ex.Error().FindMatching(NFlow::EErrorCode::NotAFlowPipeline)) {
            DeleteFlowAgentPipelineRows(StateClient_, Config_, {pipelineId}, leaderTransactionId);

            YT_TLOG_INFO("Deleted object with malformed Flow pipeline marker from the inventory table")
                .With("PipelineId", pipelineId);
            return;
        }
        if (ex.Error().FindMatching(NFlow::EErrorCode::UnsupportedFlowPipelineFormat)) {
            WritePollError(
                StateClient_,
                Config_,
                pipelineId,
                ex.Error(),
                /*accessDenied*/ false,
                leaderTransactionId);
            return;
        }
        throw;
    }
    if (!metadata) {
        DeleteFlowAgentPipelineRows(StateClient_, Config_, {pipelineId}, leaderTransactionId);

        YT_TLOG_INFO("Deleted object without Flow pipeline marker from the inventory table")
            .With("PipelineId", pipelineId);
        return;
    }

    TFlowExecuteOptions options;
    options.Timeout = RequestTimeout;
    // clang-format off
    auto argument = BuildYsonStringFluently()
        .BeginMap()
            .Item("status_only").Value(true)
        .EndMap();
    // clang-format on
    auto descriptionOrError = WaitFor(TargetClient_->FlowExecute(
        objectPath,
        "describe-pipeline",
        argument,
        options));

    auto result = [&] () -> TPollResult {
        if (!descriptionOrError.IsOK()) {
            if (IsFlowAgentReadDenial(descriptionOrError)) {
                return {
                    .Kind = EPollResultKind::Error,
                    .Error = descriptionOrError,
                    .AccessDenied = true,
                };
            }
            // For example, the controller is stopped or unreachable.
            return {
                .Kind = EPollResultKind::Partial,
                .Summary = BuildNodePartialSummary(
                    *metadata,
                    attributes.Find<std::string>(LeaderControllerAddressAttribute),
                    descriptionOrError),
            };
        }
        try {
            auto description = ValidateFlowPipelineStatusDescription(descriptionOrError.Value().Result);
            return {
                .Kind = IsPartialDescription(description)
                    ? EPollResultKind::Partial
                    : EPollResultKind::Full,
                .Summary = std::move(description),
            };
        } catch (const std::exception& ex) {
            return {
                .Kind = EPollResultKind::Error,
                .Error = TError(ex),
            };
        }
    }();
    WritePipeline(
        StateClient_,
        Config_,
        pipelineId,
        *metadata,
        result,
        leaderTransactionId);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgent
