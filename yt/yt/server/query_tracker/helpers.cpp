#include "helpers.h"

#include "config.h"

#include <yt/yt/ytlib/query_tracker_client/helpers.h>
#include <yt/yt/ytlib/query_tracker_client/records/query.record.h>

#include <yt/yt/client/api/security_client.h>

#include <yt/yt/core/ypath/token.h>

#include <library/cpp/streams/zstd/zstd.h>

#include <library/cpp/yt/string/stream.h>

#include <contrib/libs/pfr/include/pfr/tuple_size.hpp>

namespace NYT::NQueryTracker {

using namespace NApi;
using namespace NYson;
using namespace NYTree;
using namespace NConcurrency;
using namespace NQueryTrackerClient;
using namespace NQueryTrackerClient::NRecords;
using namespace NCompression;
using namespace NSecurityClient;

////////////////////////////////////////////////////////////////////////////////

std::string BuildFilterFactors(const std::string& query, const TYsonString& annotations, const TYsonString& accessControlObjects)
{
    return Format("%v %v acos:%v",
        query,
        annotations ? annotations.ToString() : "",
        accessControlObjects ? FormatAcoList(accessControlObjects) : "");
}

////////////////////////////////////////////////////////////////////////////////

TQuery PartialRecordToQuery(const auto& partialRecord)
{
    static_assert(pfr::tuple_size<TQuery>::value == 19);
    static_assert(TActiveQueryDescriptor::FieldCount == 24);
    static_assert(TFinishedQueryDescriptor::FieldCount == 20);

    TQuery query;
    // Note that some of the fields are twice optional.
    // First time due to the fact that they are optional in the record,
    // and second time due to the extra optionality of any field in the partial record.
    // TODO(max42): coalesce the optionality of the fields in the partial record.
    query.Id = partialRecord.Key.QueryId;
    query.Engine = partialRecord.Engine;
    query.Query = partialRecord.Query;
    query.Files = partialRecord.Files.value_or(std::nullopt);
    query.StartTime = partialRecord.StartTime;
    query.FinishTime = partialRecord.FinishTime.value_or(std::nullopt);
    query.Settings = partialRecord.Settings.value_or(TYsonString());
    query.User = partialRecord.User;
    query.AccessControlObjects = partialRecord.AccessControlObjects.value_or(TYsonString(TString("[]")));
    query.State = partialRecord.State;
    query.ResultCount = partialRecord.ResultCount.value_or(std::nullopt);
    query.Progress = partialRecord.Progress ? TYsonString(Decompress(*partialRecord.Progress)) : TYsonString();
    query.Error = partialRecord.Error.value_or(std::nullopt);
    query.Issues = partialRecord.Issues.value_or(std::nullopt);
    query.Annotations = partialRecord.Annotations.value_or(TYsonString());
    query.Secrets = partialRecord.Secrets.value_or(TYsonString(TString("[]")));
    query.IsIndexed = partialRecord.IsIndexed;

    IAttributeDictionaryPtr otherAttributes;
    auto fillIfPresent = [&] (const std::string& key, const auto& value) {
        if (value) {
            if (!otherAttributes) {
                otherAttributes = CreateEphemeralAttributes();
            }
            otherAttributes->Set(key, *value);
        }
    };

    if constexpr (std::is_same_v<std::decay_t<decltype(partialRecord)>, TActiveQueryPartial>) {
        fillIfPresent("abort_request", partialRecord.AbortRequest.value_or(std::nullopt));
        fillIfPresent("incarnation", partialRecord.Incarnation);
        fillIfPresent("lease_transaction_id", partialRecord.LeaseTransactionId);
    }
    fillIfPresent("assigned_tracker", partialRecord.AssignedTracker);
    fillIfPresent("is_tutorial", partialRecord.IsTutorial);

    query.OtherAttributes = std::move(otherAttributes);

    return query;
}

template TQuery PartialRecordToQuery<TActiveQueryPartial>(const TActiveQueryPartial&);
template TQuery PartialRecordToQuery<TFinishedQueryPartial>(const TFinishedQueryPartial&);

////////////////////////////////////////////////////////////////////////////////

std::optional<THashSet<std::string>> TryGetUserSubjects(const std::string& user, const IClientPtr& client)
{
    // Get all subjects for the user.
    TGetNodeOptions options;
    options.ReadFrom = EMasterChannelKind::Cache;
    options.SuccessStalenessBound = TDuration::Minutes(1);
    auto path = Format("//sys/users/%v/@member_of_closure", NYPath::ToYPathLiteral(user));
    auto userSubjectsOrError = WaitFor(client->GetNode(path, options));
    if (!userSubjectsOrError.IsOK()) {
        if (userSubjectsOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
            return std::nullopt;
        }
        THROW_ERROR_EXCEPTION("Error while fetching user membership for the user %Qv", user)
            .With(userSubjectsOrError);
    }
    return ConvertTo<THashSet<std::string>>(userSubjectsOrError.Value());
}

THashSet<std::string> GetUserSubjectsOrThrow(const std::string& user, const IClientPtr& client)
{
    if (auto userSubjects = TryGetUserSubjects(user, client)) {
        return std::move(*userSubjects);
    }

    THROW_ERROR_EXCEPTION(NSecurityClient::EErrorCode::AuthorizationError,
        "User %Qv does not exist on the Query Tracker cluster; "
        "request access to an access control object (ACO) to provision the user before using ACOs",
        user)
        .With("user", user);
}

bool HasQueryTrackerAdminAccess(
    const THashSet<std::string>& userSubjects,
    const std::optional<std::string>& adminsGroup)
{
    return userSubjects.contains(SuperusersGroupName) ||
        adminsGroup && userSubjects.contains(*adminsGroup);
}

void ConvertAcoToOldFormat(TQuery& query)
{
    auto accessControlObjectList = ConvertTo<std::optional<std::vector<std::string>>>(query.AccessControlObjects);

    if (!accessControlObjectList || accessControlObjectList->empty()) {
        return;
    }

    if (accessControlObjectList->size() == 1) {
        query.AccessControlObject = (*accessControlObjectList)[0];
    }
}

ESecurityAction CheckAccessControl(
    const std::string& user,
    const std::optional<TYsonString>& accessControlObjects,
    const IClientPtr& client,
    EPermission permission,
    const std::optional<std::string>& adminsGroup)
{
    auto accessControlObjectList = ConvertTo<std::optional<std::vector<std::string>>>(accessControlObjects);
    auto userSubjects = accessControlObjectList && !accessControlObjectList->empty()
        ? GetUserSubjectsOrThrow(user, client)
        : TryGetUserSubjects(user, client).value_or(THashSet<std::string>{});
    if (HasQueryTrackerAdminAccess(userSubjects, adminsGroup)) {
        return ESecurityAction::Allow;
    }

    if (!accessControlObjectList) {
        return ESecurityAction::Deny;
    }

    TCheckPermissionOptions checkPermissionOptions;
    checkPermissionOptions.ReadFrom = EMasterChannelKind::Cache;
    checkPermissionOptions.SuccessStalenessBound = TDuration::Minutes(1);
    for (const auto& accessControlObject : *accessControlObjectList) {
        auto path = Format(
            "%v/%v/principal",
            QueriesAcoNamespacePath,
            NYPath::ToYPathLiteral(accessControlObject));

        auto securityAction = WaitFor(client->CheckPermission(user, path, permission, checkPermissionOptions))
            .ValueOrThrow()
            .Action;

        if (securityAction == ESecurityAction::Allow) {
            return ESecurityAction::Allow;
        }
    }

    return ESecurityAction::Deny;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

std::string DoCompress(const std::string& data, int quality = 9)
{
    std::string compressed;
    TStdStringOutput output(compressed);
    TZstdCompress compressStream(&output, quality);
    compressStream.Write(data.data(), data.size());
    compressStream.Finish();
    output.Finish();
    return compressed;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

const std::string CompressedEmptyMap = DoCompress("{}");

std::string Compress(const std::string& data, std::optional<ui64> maxCompressedStringSize, int quality)
{
    auto compressedValue = DoCompress(data, quality);
    return maxCompressedStringSize.has_value() && compressedValue.size() > maxCompressedStringSize.value() ? CompressedEmptyMap : compressedValue;
}

std::string Decompress(const std::string& data)
{
    TMemoryInput input(data.begin(), data.size());
    TZstdDecompress decompressStream(&input);
    return decompressStream.ReadAll();
}

////////////////////////////////////////////////////////////////////////////////

TEngineConfigBasePtr GetConfigByEngine(const TQueryTrackerDynamicConfigPtr& config, EQueryEngine engine)
{
    switch (engine) {
        case EQueryEngine::Mock:
            return config->MockEngine;
        case EQueryEngine::Ql:
            return config->QLEngine;
        case EQueryEngine::Yql:
            return config->YqlEngine;
        case EQueryEngine::Chyt:
            return config->ChytEngine;
        case EQueryEngine::Spyt:
            return config->SpytEngine;
        default:
            YT_ABORT();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryTracker
