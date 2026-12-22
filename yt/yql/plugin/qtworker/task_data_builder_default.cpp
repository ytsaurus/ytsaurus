#include "task_data_builder.h"

#include "helpers.h"

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/node.h>

#include <yql/essentials/public/langver/yql_langver.h>

#include <contrib/libs/protobuf/src/google/protobuf/text_format.h>

namespace NYT::NYqlPlugin {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

TString SerializeCredentials(const NYson::TYsonString& credentials)
{
    NYql::NProto::TTaskAuthTokens authTokens;

    auto credentialsNode = ConvertToNode(credentials);
    if (credentialsNode->GetType() != ENodeType::Map) {
        return authTokens.SerializeAsString();
    }

    for (const auto& [alias, value] : credentialsNode->AsMap()->GetChildren()) {
        auto valueMap = value->AsMap();
        auto* token = authTokens.AddTokens();
        token->SetAlias(TString(alias));
        token->SetCategory(valueMap->GetChildValueOrDefault<TString>("category", ""));
        token->SetSubcategory(valueMap->GetChildValueOrDefault<TString>("subcategory", ""));
        token->SetContent(valueMap->GetChildValueOrDefault<TString>("content", ""));
    }

    return authTokens.SerializeAsString();
}

////////////////////////////////////////////////////////////////////////////////

class TDefaultTaskDataBuilder
    : public ITaskDataBuilder
{
public:
    NYql::NProto::TTaskData Build(const TTaskDataBuildContext& context) override
    {
        NYql::NProto::TTaskData data;
        data.SetId(ToString(context.QueryId));
        data.SetSyntax((context.QueryType == NYqlClient::EQueryType::UdfMeta)
            ? NYql::NProto::ESyntax::UDF_META
            : NYql::NProto::ESyntax::SQLv1);
        data.SetProgram(context.QueryText);
        data.SetTaskProducer(NYql::NProto::TTaskData::QT);
        data.SetUsername(context.UserContext.User);
        data.SetStaffAffiliation(context.UserContext.IsExternal() ? NYql::NProto::EXTERNAL : NYql::NProto::YANDEX);
        data.SetUserIsRobot(context.UserContext.IsRobot());
        data.SetUserIsAgent(context.UserContext.IsAgent());
        if (auto owner = context.UserContext.GetAgentOwner()) {
            data.SetAgentOwner(*owner);
        }
        for (const auto& group : context.UserContext.Groups) {
            data.AddGroupAllowed(group);
        }
        data.SetResultFormat(NYql::NProto::EDataFormat::YSON_TEXT);
        data.SetAuthData(SerializeCredentials(context.Credentials));
        data.MutableUserAuthData()->SetQueryIdentityToken(context.QueryIdentityToken);
        data.SetIsSystemRequest(false);
        data.SetFunctionRegistryData(context.FunctionRegistryData);
        data.SetPersistedId(true);

        if (context.GatewaysConfig) {
            TString fullTextProto;
            if (!::google::protobuf::TextFormat::PrintToString(*context.GatewaysConfig, &fullTextProto)) {
                ythrow yexception() << "Failed to serialize gateways config to TextProto";
            }

            data.SetGatewaysConfig(fullTextProto);
        }

        auto settingsMap = ConvertTo<IMapNodePtr>(context.Settings);
        if (context.MaxYqlLangVersion) {
            data.SetMaxLangVer(*context.MaxYqlLangVersion);
        }

        if (auto version = settingsMap->FindChildValue<TString>("yql_version")) {
            NYql::TLangVersion parsedVersion;
            if (!NYql::ParseLangVersion(*version, parsedVersion) || !NYql::IsValidLangVersion(parsedVersion)) {
                ythrow yexception() << "Invalid YQL language version (Version: " << *version << ")";
            }
            data.SetLangVer(*version);
        } else if (context.DefaultYqlLangVersion) {
            data.SetLangVer(*context.DefaultYqlLangVersion);
        }
        if (auto parameters = settingsMap->FindChildValue<TString>("declared_parameters")) {
            data.SetParameters(*parameters);
        }

        if (context.DefaultCluster) {
            data.SetDefaultTranslationCluster(*context.DefaultCluster);
            data.SetUrl(*context.DefaultCluster);
        }
        data.SetRunner("yql-agent");

        for (const auto& file : context.Files) {
            auto* protoFile = data.MutableFiles()->Add();
            protoFile->SetName(TString(file.Name));
            protoFile->SetType(FileTypeToProto(file.Type));
            protoFile->SetContent(TString(file.Content));
        }

        return data;
    }
};

////////////////////////////////////////////////////////////////////////////////

const TBuilderRegistrar DefaultRegistrar(
    TString(DefaultFlavor),
    [] { return std::make_unique<TDefaultTaskDataBuilder>(); });

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlPlugin
