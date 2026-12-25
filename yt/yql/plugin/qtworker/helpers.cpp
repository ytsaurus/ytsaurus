#include "helpers.h"

#include <yt/yql/plugin/lib/error_helpers.h>

#include <yt/yt/core/yson/pull_parser.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <yql/essentials/utils/log/log.h>

#include <util/stream/mem.h>

namespace NYT::NYqlPlugin {

using namespace NYqlClient;

////////////////////////////////////////////////////////////////////////////////

bool IsTaskTerminal(NYql::NProto::ETaskStatus status)
{
    return status == NYql::NProto::ETaskStatus::COMPLETED
        || status == NYql::NProto::ETaskStatus::ERROR
        || status == NYql::NProto::ETaskStatus::ABORTED;
}

NYql::NProto::TTaskFile::EType FileTypeToProto(EQueryFileContentType type)
{
    switch (type) {
        case EQueryFileContentType::RawInlineData:
            return NYql::NProto::TTaskFile::CONTENT;
        case EQueryFileContentType::Url:
            return NYql::NProto::TTaskFile::URL;
        default:
            THROW_ERROR_EXCEPTION("Unexpected file content")
                .With("type", static_cast<int>(type));
    }
}

NYql::NProto::ETaskAction ExecuteModeToProto(int executeMode)
{
    switch (executeMode) {
        case 0:
            return NYql::NProto::ETaskAction::VALIDATE;
        case 1:
            return NYql::NProto::ETaskAction::OPTIMIZE;
        case 2:
            return NYql::NProto::ETaskAction::RUN;
        default:
            THROW_ERROR_EXCEPTION("Unknown execute mode %Qv", executeMode);
    }
}

std::optional<TString> ExtractDefaultCluster(const NYql::TGatewaysConfig& config)
{
    if (config.HasYt()) {
        for (const auto& mapping : config.GetYt().GetClusterMapping()) {
            if (mapping.GetDefault()) {
                return mapping.GetName();
            }
        }
    }
    return {};
}

namespace {

// TProgram::GetTasksInfo emits a separate {Write=[{Tasks=[...]}]} result.
// Read just the envelope for regular results, whose Data can be large.
bool IsTaskInfo(TStringBuf item)
{
    using namespace NYson;

    TMemoryInput input(item);
    TYsonPullParser parser(&input, EYsonType::Node);
    if (parser.Next().GetType() != EYsonItemType::BeginMap ||
        parser.Next() != TYsonItem::String("Write") ||
        parser.Next().GetType() != EYsonItemType::BeginList ||
        parser.Next().GetType() != EYsonItemType::BeginMap ||
        parser.Next() != TYsonItem::String("Tasks"))
    {
        return false;
    }

    auto tasks = parser.Next();
    if (tasks.GetType() != EYsonItemType::BeginList) {
        return false;
    }
    parser.SkipComplexValue(tasks);
    return parser.Next().GetType() == EYsonItemType::EndMap &&
        parser.Next().GetType() == EYsonItemType::EndList &&
        parser.Next().GetType() == EYsonItemType::EndMap &&
        parser.Next().IsEndOfStream();
}

bool HasTaskInfo(const NYql::NProto::TTaskResult& result)
{
    for (const auto& item : result.GetResults()) {
        try {
            if (IsTaskInfo(item)) {
                return true;
            }
        } catch (const std::exception&) {
            // Notify must signal completion even for malformed YSON.
            // FillResults will report the parse error when the result is read.
        }
    }
    return false;
}

} // namespace

void UpdateTaskResultData(
    NYql::NProto::TTaskResult& to,
    const NYql::NProto::TTaskResult& from,
    THashMap<EProgressPart, ui32>* latestPartRevisions)
{
    if (from.IssuesSize() > 0) {
        *to.MutableIssues() = from.GetIssues();
    }
    if (from.ResultsSize() > 0) {
        *to.MutableResults() = from.GetResults();
    }
    if (from.HasStatus()) {
        to.SetStatus(from.GetStatus());
    }

    if (from.GetRevision() == 0) {
        YQL_LOG(ERROR) << "Skip revisioned parts of an update with zero revision: " << from.ShortDebugString();
        return;
    }

    if (HasTaskInfo(from)) {
        (*latestPartRevisions)[EProgressPart::YqlTaskInfo] = from.GetRevision();
    }
    if (from.HasAst()) {
        (*latestPartRevisions)[EProgressPart::YqlAst] = from.GetRevision();
        to.SetAst(from.GetAst());
    }
    if (from.HasPlan()) {
        (*latestPartRevisions)[EProgressPart::YqlPlan] = from.GetRevision();
        to.SetPlan(from.GetPlan());
    }
    if (from.HasStatistics()) {
        (*latestPartRevisions)[EProgressPart::YqlStatistics] = from.GetRevision();
        to.SetStatistics(from.GetStatistics());
    }
    to.SetRevision(from.GetRevision());
}

namespace {

TString MergeTaskInfo(const std::vector<NYson::TYsonStringBuf>& blocks)
{
    // Task metadata describes the whole query. Preserve task order and duplicates
    // within this Results snapshot, without accumulating tasks across revisions.
    return NYTree::BuildYsonStringFluently()
        .BeginMap()
            .Item("Write").BeginList()
                .Item().BeginMap()
                    .Item("Tasks").DoListFor(blocks, [] (NYTree::TFluentList fluent, NYson::TYsonStringBuf block) {
                        auto tasks = NYTree::GetNodeByYPath(NYTree::ConvertToNode(block), "/Write/0/Tasks")->AsList();
                        for (const auto& task : tasks->GetChildren()) {
                            fluent.Item().Value(task);
                        }
                    })
                .EndMap()
            .EndList()
        .EndMap()
        .ToString();
}

void FillResults(const NYql::NProto::TTaskResult& result, TQueryResult* queryResult, bool includeTaskInfo)
{
    if (result.ResultsSize() == 0) {
        return;
    }

    std::vector<NYson::TYsonStringBuf> taskInfos;
    bool hasRowsets = false;
    auto rowsets = NYTree::BuildYsonStringFluently()
        .DoListFor(result.GetResults(), [&] (NYTree::TFluentList fluent, const TString& item) {
            if (IsTaskInfo(item)) {
                if (includeTaskInfo) {
                    taskInfos.emplace_back(item);
                }
            } else {
                hasRowsets = true;
                fluent.Item().Value(NYson::TYsonStringBuf(item));
            }
        });
    if (hasRowsets) {
        queryResult->YsonResult = rowsets.ToString();
    }
    if (taskInfos.size() == 1) {
        queryResult->TaskInfo = TString(taskInfos.front().AsStringBuf());
    } else if (taskInfos.size() > 1) {
        YQL_LOG(WARN) << "Merging multiple task info results from YQL worker (Count: " << taskInfos.size() << ")";
        queryResult->TaskInfo = MergeTaskInfo(taskInfos);
    }
}

} // namespace

TQueryResult TaskResultToYqlResult(
    const NYql::NProto::TTaskResult& result,
    const THashMap<EProgressPart, ui32>& latestPartRevisions,
    const THashMap<TString, std::pair<ui32, TString>>& latestProgressPartRevisions,
    std::optional<ui32> progressTruncatedRevision,
    std::optional<ui32> mainRevision,
    std::optional<ui32> progressRevision)
{
    auto checkRevision = [&] (EProgressPart part) {
        if (!mainRevision) {
            return true;
        }
        auto it = latestPartRevisions.find(part);
        return it != latestPartRevisions.end() && it->second > *mainRevision;
    };

    std::optional<ui32> latestProgressRevision;
    TString progressAfterRevision = NYTree::BuildYsonStringFluently()
        .BeginMap()
            .DoFor(latestProgressPartRevisions, [&] (NYTree::TFluentMap fluent, const auto& part) {
                const auto& [name, revisionWithValue] = part;
                const auto& [revision, value] = revisionWithValue;
                if (!progressRevision || revision > *progressRevision) {
                    fluent.Item(name).Value(NYson::TYsonStringBuf(value));
                    latestProgressRevision = std::max(latestProgressRevision.value_or(0), revision);
                }
            })
        .EndMap()
        .ToString();

    bool hasProgress = latestProgressRevision.has_value();
    std::optional<bool> progressTruncated;
    if (progressTruncatedRevision && (!progressRevision || *progressTruncatedRevision > *progressRevision)) {
        progressTruncated = true;
        latestProgressRevision = std::max(latestProgressRevision.value_or(0), *progressTruncatedRevision);
    }

    auto queryResult = TQueryResult{
        .Plan = result.HasPlan() && checkRevision(EProgressPart::YqlPlan) ? std::make_optional(result.GetPlan()) : std::nullopt,
        .Statistics = result.HasStatistics() && checkRevision(EProgressPart::YqlStatistics) ? std::make_optional(result.GetStatistics()) : std::nullopt,
        .Progress = hasProgress ? std::make_optional(std::move(progressAfterRevision)) : std::nullopt,
        .ProgressTruncated = progressTruncated,
        .Ast = result.HasAst() && checkRevision(EProgressPart::YqlAst) ? std::make_optional(result.GetAst()) : std::nullopt,
        .MainRevision = result.HasRevision() ? std::make_optional(result.GetRevision()) : std::nullopt,
        .ProgressRevision = latestProgressRevision,
    };

    FillResults(result, &queryResult, checkRevision(EProgressPart::YqlTaskInfo));

    if (result.IssuesSize() > 0) {
        NYql::TIssues issues;
        IssuesFromMessage(result.GetIssues(), issues);
        queryResult.YsonIssues = IssuesToYtErrorYson(issues);
    }

    if (result.GetStatus() == NYql::NProto::ETaskStatus::ERROR) {
        if (result.IssuesSize() > 0) {
            queryResult.YsonError = queryResult.YsonIssues;
        } else {
            queryResult.YsonError = MessageToYtErrorYson("Query finished with ERROR status on worker");
        }
    }

    return queryResult;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlPlugin
