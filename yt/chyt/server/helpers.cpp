#include "helpers.h"

#include "conversion.h"
#include "config.h"
#include "table.h"
#include "storage_distributor.h"

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/row_base.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/ytree/permission.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/logging/log.h>

#include <Common/FieldVisitorToString.h>

#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>

#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ProcessList.h>

#include <Storages/MergeTree/KeyCondition.h>

#include <Access/AccessControl.h>
#include <Access/User.h>

#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>

#include <util/string/escape.h>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

void ToProto(NClickHouseServer::NProto::TPathWithRevision* protoPath, const std::pair<NYPath::TYPath, NHydra::TRevision>& path)
{
    protoPath->set_path(path.first);
    protoPath->set_revision(path.second.Underlying());
}

void FromProto(std::pair<NYPath::TYPath, NHydra::TRevision>* path, const NClickHouseServer::NProto::TPathWithRevision& protoPath)
{
    path->first = FromProto<TString>(protoPath.path());
    path->second = FromProto<NHydra::TRevision>(protoPath.revision());
}

////////////////////////////////////////////////////////////////////////////////

namespace NClickHouseServer {

using namespace NApi;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NLogging;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TGuid ToGuid(DB::UUID uuid)
{
    TGuid result;
    memcpy(&result, &uuid, sizeof(uuid));
    return result;
}

////////////////////////////////////////////////////////////////////////////////

int GetAscendingKeyPrefixLength(const TTableSchema& schema)
{
    int count = 0;
    for (const auto& column : schema.Columns()) {
        if (column.SortOrder() != ESortOrder::Ascending) {
            break;
        }
        ++count;
    }
    return count;
}

void RegisterNewUser(
    DB::AccessControl& accessControl,
    const std::string& userName,
    const std::vector<TString>& userDefinedDatabaseNames,
    bool allowSqlUdfManagement,
    bool allowGlobalDictionaryAccess)
{
    if (accessControl.find(DB::AccessEntityType::USER, userName)) {
        return;
    }

    auto user = std::make_unique<DB::User>();
    user->setName(userName);
    user->access.grant(DB::AccessFlags::allFlagsGrantableOnTableLevel(), /*database*/ "YT");
    for (const auto& databaseName : userDefinedDatabaseNames) {
        user->access.grant(DB::AccessFlags::allFlagsGrantableOnTableLevel(), databaseName);
    }
    user->access.grant(DB::AccessType::SHOW, /*database*/ "system");
    user->access.grant(DB::AccessType::SELECT, /*database*/ "system");
    user->access.grant(DB::AccessType::CREATE_TEMPORARY_TABLE);
    user->access.grant(DB::AccessType::SHOW_DICTIONARIES);

    if (!allowGlobalDictionaryAccess) {
        user->access.revoke(DB::AccessType::dictGet);
    }

    if (allowSqlUdfManagement) {
        user->access.grant(DB::AccessType::CREATE_FUNCTION);
        user->access.grant(DB::AccessType::DROP_FUNCTION);
    }

    user->authentication_methods.emplace_back(DB::AuthenticationType::NO_PASSWORD);

    accessControl.tryInsert(std::move(user));
}

////////////////////////////////////////////////////////////////////////////////

DB::Field GetMinimumTypeValue(const DB::DataTypePtr& dataType)
{
    switch (dataType->getTypeId()) {
        case DB::TypeIndex::Nullable:
            // NOTE(dakovalkov): DB::NEGATIVE_INFINITY is a special null value,
            // which is less that any other value in key condition (NULLS FIRST).
            return DB::Field(DB::NEGATIVE_INFINITY);

        case DB::TypeIndex::Int8:
            return DB::Field(std::numeric_limits<DB::Int8>::min());
        case DB::TypeIndex::Int16:
            return DB::Field(std::numeric_limits<DB::Int16>::min());
        case DB::TypeIndex::Int32:
            return DB::Field(std::numeric_limits<DB::Int32>::min());
        case DB::TypeIndex::Int64:
            return DB::Field(std::numeric_limits<DB::Int64>::min());

        case DB::TypeIndex::UInt8:
            return DB::Field(std::numeric_limits<DB::UInt8>::min());
        case DB::TypeIndex::UInt16:
            return DB::Field(std::numeric_limits<DB::UInt16>::min());
        case DB::TypeIndex::UInt32:
            return DB::Field(std::numeric_limits<DB::UInt32>::min());
        case DB::TypeIndex::UInt64:
            return DB::Field(std::numeric_limits<DB::UInt64>::min());

        case DB::TypeIndex::Float32:
            return DB::Field(-std::numeric_limits<DB::Float32>::infinity());
        case DB::TypeIndex::Float64:
            return DB::Field(-std::numeric_limits<DB::Float64>::infinity());

        case DB::TypeIndex::Date:
            return DB::Field(std::numeric_limits<DB::UInt16>::min());
        case DB::TypeIndex::Date32:
            return DB::Field(std::numeric_limits<DB::Int32>::min());
        case DB::TypeIndex::DateTime:
            return DB::Field(std::numeric_limits<DB::UInt32>::min());
        case DB::TypeIndex::DateTime64:
            return DB::Field(DB::DecimalField<DB::Decimal64>(
                std::numeric_limits<DB::Int64>::min(),
                dynamic_cast<const DB::DataTypeDateTime64*>(dataType.get())->getScale()));

        case DB::TypeIndex::String:
            return DB::Field("");
        case DB::TypeIndex::Array:
        case DB::TypeIndex::Tuple:
            return DB::Field(DB::NEGATIVE_INFINITY);

        case DB::TypeIndex::LowCardinality:
            return GetMinimumTypeValue(DB::removeLowCardinality(dataType));

        default:
            THROW_ERROR_EXCEPTION("Unexpected data type %v", dataType->getName());
    }
}

DB::Field GetMaximumTypeValue(const DB::DataTypePtr& dataType)
{
    switch (dataType->getTypeId()) {
        case DB::TypeIndex::Nullable:
            return GetMaximumTypeValue(DB::removeNullable(dataType));

        case DB::TypeIndex::Int8:
            return DB::Field(std::numeric_limits<DB::Int8>::max());
        case DB::TypeIndex::Int16:
            return DB::Field(std::numeric_limits<DB::Int16>::max());
        case DB::TypeIndex::Int32:
            return DB::Field(std::numeric_limits<DB::Int32>::max());
        case DB::TypeIndex::Int64:
            return DB::Field(std::numeric_limits<DB::Int64>::max());

        case DB::TypeIndex::UInt8:
            return DB::Field(std::numeric_limits<DB::UInt8>::max());
        case DB::TypeIndex::UInt16:
            return DB::Field(std::numeric_limits<DB::UInt16>::max());
        case DB::TypeIndex::UInt32:
            return DB::Field(std::numeric_limits<DB::UInt32>::max());
        case DB::TypeIndex::UInt64:
            return DB::Field(std::numeric_limits<DB::UInt64>::max());

        case DB::TypeIndex::Float32:
            return DB::Field(std::numeric_limits<DB::Float32>::infinity());
        case DB::TypeIndex::Float64:
            return DB::Field(std::numeric_limits<DB::Float64>::infinity());

        case DB::TypeIndex::Date:
            return DB::Field(std::numeric_limits<DB::UInt16>::max());
        case DB::TypeIndex::Date32:
            return DB::Field(std::numeric_limits<DB::Int32>::max());
        case DB::TypeIndex::DateTime:
            return DB::Field(std::numeric_limits<DB::UInt32>::max());
        case DB::TypeIndex::DateTime64:
            return DB::Field(DB::DecimalField<DB::Decimal64>(
                std::numeric_limits<DB::Int64>::max(),
                dynamic_cast<const DB::DataTypeDateTime64*>(dataType.get())->getScale()));

        case DB::TypeIndex::String:
            // The "maximum" string does not exist.
            // Set some big value instead of it.
            // NOTE: CH uses unsigned char comparison, so max char is '\xff', not '\xef'.
            return DB::Field(std::string(SentinelMaxStringLength, '\xff'));
        case DB::TypeIndex::Array:
        case DB::TypeIndex::Tuple:
            return DB::Field(DB::POSITIVE_INFINITY);

        case DB::TypeIndex::LowCardinality:
            return GetMaximumTypeValue(DB::removeLowCardinality(dataType));

        default:
            THROW_ERROR_EXCEPTION("Unexpected data type %v", dataType->getName());
    }
}

std::optional<DB::Field> TryDecrementFieldValue(const DB::Field& field, const DB::DataTypePtr& dataType)
{
    if (field == GetMinimumTypeValue(dataType)) {
        return std::nullopt;
    }
    switch (dataType->getTypeId()) {
        case DB::TypeIndex::Nullable:
            // When the decremented value is unrepresented in removeNullable(dataType),
            // we theoretically can represent it as Null, because Null is smaller than any value.
            // But we do not care since this function declared to help only in 'simple cases'.
            return (field.isNull() ? std::nullopt : TryDecrementFieldValue(field, DB::removeNullable(dataType)));

        case DB::TypeIndex::Int8:
        case DB::TypeIndex::Int16:
        case DB::TypeIndex::Int32:
        case DB::TypeIndex::Int64:
        case DB::TypeIndex::Date32:
            return DB::Field(field.safeGet<Int64>() - 1);

        case DB::TypeIndex::UInt8:
        case DB::TypeIndex::UInt16:
        case DB::TypeIndex::UInt32:
        case DB::TypeIndex::UInt64:
        case DB::TypeIndex::Date:
        case DB::TypeIndex::DateTime:
            return DB::Field(field.safeGet<UInt64>() - 1);

        case DB::TypeIndex::String: {
            std::string value = field.safeGet<std::string>();
            // It should be guaranteed that value is not a minimum possible value.
            YT_VERIFY(!value.empty());
            if (value.back() != '\0') {
                value.back() = static_cast<unsigned char>(value.back()) - 1;
                // Strings "abcc" and "abcd" are not neighbours: there is an infinite number
                // of strings of the form "abcc.+", which are less than "abcd" and greater than "abcc".
                // Actually, there is no "left neighbor" for the string, if the last symbol is not '\0'.
                // We use this dirty hack to approximate the decremented value of the string.
                // See comments for String in GetMaximumTypeValue for more details.
                value.append(SentinelMaxStringLength, '\xff');
            } else {
                value.pop_back();
            }
            return DB::Field(std::move(value));
        }

        case DB::TypeIndex::DateTime64: {
            auto decimalField = field.safeGet<DB::DecimalField<DB::Decimal64>>();
            return DB::Field(DB::DecimalField<DB::Decimal64>(decimalField.getValue() - 1, decimalField.getScale()));
        }

        case DB::TypeIndex::Float32:
        case DB::TypeIndex::Float64:
            // Not implemented yet.
            return std::nullopt;

        case DB::TypeIndex::Array:
        case DB::TypeIndex::Tuple:
            return std::nullopt;

        case DB::TypeIndex::LowCardinality:
            return TryDecrementFieldValue(field, DB::removeLowCardinality(dataType));

        default:
            THROW_ERROR_EXCEPTION("Unexpected data type %v", dataType->getName());
    }
}

std::optional<DB::Field> TryIncrementFieldValue(const DB::Field& field, const DB::DataTypePtr& dataType)
{
    if (field == GetMaximumTypeValue(dataType)) {
        return std::nullopt;
    }
    switch (dataType->getTypeId()) {
        case DB::TypeIndex::Nullable: {
            return (field.isNull() ? std::nullopt : TryIncrementFieldValue(field, DB::removeNullable(dataType)));
        }

        case DB::TypeIndex::Int8:
        case DB::TypeIndex::Int16:
        case DB::TypeIndex::Int32:
        case DB::TypeIndex::Int64:
        case DB::TypeIndex::Date32:
            return DB::Field(field.safeGet<Int64>() + 1);

        case DB::TypeIndex::UInt8:
        case DB::TypeIndex::UInt16:
        case DB::TypeIndex::UInt32:
        case DB::TypeIndex::UInt64:
        case DB::TypeIndex::Date:
        case DB::TypeIndex::DateTime:
            return DB::Field(field.safeGet<UInt64>() + 1);

        case DB::TypeIndex::String: {
            std::string value = field.safeGet<std::string>();
            value.push_back('\0');
            return DB::Field(std::move(value));
        }

        case DB::TypeIndex::DateTime64: {
            auto decimalField = field.safeGet<DB::DecimalField<DB::Decimal64>>();
            return DB::Field(DB::DecimalField<DB::Decimal64>(decimalField.getValue() + 1, decimalField.getScale()));
        }

        case DB::TypeIndex::Float32:
        case DB::TypeIndex::Float64:
            // Not implemented yet.
            return std::nullopt;

        case DB::TypeIndex::Array:
        case DB::TypeIndex::Tuple:
            return std::nullopt;

        case DB::TypeIndex::LowCardinality:
            return TryIncrementFieldValue(field, DB::removeLowCardinality(dataType));

        default:
            THROW_ERROR_EXCEPTION("Unexpected data type %v", dataType->getName());
    }
}

////////////////////////////////////////////////////////////////////////////////

TQuerySettingsPtr ParseCustomSettings(
    const TQuerySettingsPtr baseSettings,
    const DB::SettingsChanges& settingsChanges,
    const TLogger& logger)
{
    const auto& Logger = logger;

    auto node = ConvertToNode(baseSettings);
    for (const auto& change : settingsChanges) {
        if (DB::Settings::hasBuiltin(change.name)) {
            continue;
        }
        YT_VERIFY(change.name.starts_with("chyt"));
        if (!change.name.starts_with("chyt.") && !change.name.starts_with("chyt_")) {
            THROW_ERROR_EXCEPTION(
                "Invalid setting name %Qv; CHYT settings should start with \"chyt.\" prefix",
                change.name);
        }
        auto changeName = change.name.substr(/*strlen("chyt.")*/ 5);
        TYPath ypath = Format("/%v", std::move(changeName));

        for (auto& character : ypath) {
            if (character == '.') {
                character = '/';
            }
        }

        auto field = change.value;
        YT_TLOG_TRACE("Parsing custom setting")
            .With("YPath", ypath)
            .With("FieldValue", field.dump());
        auto modifiedNode = FindNodeByYPath(node, ypath);

        INodePtr patchNode;
        if (modifiedNode && modifiedNode->GetType() != ENodeType::String && field.getType() == DB::Field::Types::Which::String) {
            // All settings provided via http interface have a 'string' type.
            // To overcome this limitation, try to parse it as a YsonString if not a string value is expected.
            const auto& stringVal = field.safeGet<std::string>();
            patchNode = ConvertToNode(TYsonStringBuf(stringVal));
        } else {
            TUnversionedValue unversionedValue;
            unversionedValue.Id = 0;
            ToUnversionedValue(field, &unversionedValue);
            patchNode = ConvertToNode(unversionedValue);
        }

        YT_TLOG_TRACE("Patch node")
            .With("Node", ConvertToYsonString(patchNode, EYsonFormat::Text));
        SetNodeByYPath(node, ypath, patchNode, /*force*/ true);
    }

    YT_TLOG_TRACE("Resulting node")
        .With("Node", ConvertToYsonString(node, EYsonFormat::Text));

    auto result = New<TQuerySettings>();
    result->SetUnrecognizedStrategy(EUnrecognizedStrategy::KeepRecursive);
    result->Load(node);

    YT_TLOG_DEBUG("Custom settings parsed")
        .With("Settings", ConvertToYsonString(result, EYsonFormat::Text))
        .With("Unrecognized", ConvertToYsonString(result->GetRecursiveUnrecognized(), EYsonFormat::Text));

    return result;
}

////////////////////////////////////////////////////////////////////////////////

//! Leaves only some of the "significant" profile counters.
THashMap<TString, size_t> GetBriefProfileCounters(const ProfileEvents::Counters::Snapshot& profileCounters)
{
    static const std::vector<ProfileEvents::Event> SignificantEvents = {
        ProfileEvents::Query,
        ProfileEvents::SelectQuery,
        ProfileEvents::InsertQuery,
        ProfileEvents::InsertedRows,
        ProfileEvents::InsertedBytes,
        ProfileEvents::ContextLock,
        ProfileEvents::RealTimeMicroseconds,
        ProfileEvents::UserTimeMicroseconds,
        ProfileEvents::SystemTimeMicroseconds,
        ProfileEvents::SoftPageFaults,
        ProfileEvents::HardPageFaults,
        ProfileEvents::OSIOWaitMicroseconds,
        ProfileEvents::OSCPUWaitMicroseconds,
        ProfileEvents::OSCPUVirtualTimeMicroseconds,
        ProfileEvents::OSReadChars,
        ProfileEvents::OSWriteChars,
        ProfileEvents::OSReadBytes,
        ProfileEvents::OSWriteBytes,
    };

    THashMap<TString, size_t> result;

    for (const auto& event : SignificantEvents) {
        result[CamelCaseToUnderscoreCase(ProfileEvents::getName(event))] = profileCounters[event];
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

int GetQueryProcessingStageRank(DB::QueryProcessingStage::Enum stage)
{
    switch (stage) {
        case DB::QueryProcessingStage::FetchColumns:
            return 0;
        case DB::QueryProcessingStage::WithMergeableState:
            return 1;
        case DB::QueryProcessingStage::WithMergeableStateAfterAggregation:
        case DB::QueryProcessingStage::WithMergeableStateAfterAggregationAndLimit:
            return 2;
        case DB::QueryProcessingStage::Complete:
            return 3;

        default:
            THROW_ERROR_EXCEPTION("Unexpected query processing stage %Qv",
                toString(stage));
    }
}

int GetDistributedInsertStageRank(EDistributedInsertStage stage)
{
    switch (stage) {
        case EDistributedInsertStage::WithMergeableState:
            return 1;
        case EDistributedInsertStage::AfterAggregation:
            return 2;
        case EDistributedInsertStage::Complete:
            return 3;
        case EDistributedInsertStage::None:
            return 4;
    }
}

////////////////////////////////////////////////////////////////////////////////

DB::ASTPtr WrapTableExpressionWithSubquery(
    DB::ASTPtr tableExpression,
    std::optional<std::vector<TString>> columnNames,
    DB::ASTPtr whereCondition)
{
    YT_VERIFY(tableExpression);
    YT_VERIFY(tableExpression->as<DB::ASTTableExpression>());

    auto selectQuery = std::make_shared<DB::ASTSelectQuery>();

    // Create proper select list.
    auto selectExpressionList = std::make_shared<DB::ASTExpressionList>();
    if (columnNames) {
        for (const auto& columnName : *columnNames) {
            selectExpressionList->children.emplace_back(std::make_shared<DB::ASTIdentifier>(columnName));
        }
    } else {
        selectExpressionList->children.emplace_back(std::make_shared<DB::ASTAsterisk>());
    }
    selectQuery->setExpression(DB::ASTSelectQuery::Expression::SELECT, std::move(selectExpressionList));

    // Wrap tableExpression with appropriate structure to set it in FROM clause.
    auto tableElement = std::make_shared<DB::ASTTablesInSelectQueryElement>();
    tableElement->table_expression = tableExpression;
    tableElement->children.emplace_back(tableExpression);

    auto tables = std::make_shared<DB::ASTTablesInSelectQuery>();
    tables->children.emplace_back(std::move(tableElement));

    // SELECT * FROM <tableExpression>
    selectQuery->setExpression(DB::ASTSelectQuery::Expression::TABLES, std::move(tables));
    // SELECT * FROM <tableExpression> WHERE <condition>
    selectQuery->setExpression(DB::ASTSelectQuery::Expression::WHERE, std::move(whereCondition));

    // Wrap selectQuery with appropriate structure to create a Subquery from it.
    auto selectWithUnionQuery = std::make_shared<DB::ASTSelectWithUnionQuery>();
    selectWithUnionQuery->list_of_selects = std::make_shared<DB::ASTExpressionList>();
    selectWithUnionQuery->list_of_selects->children.emplace_back(std::move(selectQuery));

    // ( SELECT * FROM <tableExpression> WHERE <condition> )
    auto subqueryExpression = std::make_shared<DB::ASTSubquery>();
    subqueryExpression->children.emplace_back(std::move(selectWithUnionQuery));

    // This constructor extracts the alias for all types of table expressions.
    // Database and table name are set up only if table expression is identifier.
    DB::DatabaseAndTableWithAlias tableNameWithAlias(tableExpression->as<DB::ASTTableExpression&>());

    // ( SELECT * FROM <tableExpression> WHERE <condition> ) as <alias>
    if (!tableNameWithAlias.alias.empty()) {
        subqueryExpression->setAlias(tableNameWithAlias.alias);
    } else if (!tableNameWithAlias.table.empty()) {
        subqueryExpression->setAlias(tableNameWithAlias.table);
    }

    // Finally, wrap subquery with table expression.
    auto newTableExpression = std::make_shared<DB::ASTTableExpression>();
    newTableExpression->subquery = subqueryExpression;
    newTableExpression->children.emplace_back(std::move(subqueryExpression));

    return newTableExpression;
}

////////////////////////////////////////////////////////////////////////////////

void HandleBreakpoint(
    const NYPath::TYPath& breakpointFilename,
    const NApi::IClientPtr& client)
{
    auto resultOrError = WaitFor(client->CreateNode(breakpointFilename, EObjectType::MapNode));
    if (!resultOrError.IsOK() && resultOrError.FindMatching(NYTree::EErrorCode::AlreadyExists)) {
        return;
    }
    resultOrError.ThrowOnError();

    for (int attempt = 0; attempt < 100; ++attempt) {
        bool exists = WaitFor(client->NodeExists(Format("%v/release", breakpointFilename)))
            .ValueOrThrow();
        if (exists) {
            break;
        }
        TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(300));
    }
}

////////////////////////////////////////////////////////////////////////////////

String BuildStorageName(const std::vector<TTablePtr>& tables)
{
    TStringBuilder builder;
    TDelimitedStringBuilderWrapper delimitedBuilder(&builder, ";");
    for (const auto& table : tables) {
        delimitedBuilder->AppendString(table->Path.GetPath());
    }
    return builder.Flush();
}

String BuildDistributionLogString(const std::vector<IStorageDistributorPtr>& distributors)
{
    TStringBuilder builder;
    builder.AppendChar('[');
    TDelimitedStringBuilderWrapper delimitedBuilder(&builder, "];[");
    for (const auto& distributor : distributors) {
        delimitedBuilder->AppendString(distributor->GetStorageName());
    }
    builder.AppendChar(']');
    return builder.Flush();
}

////////////////////////////////////////////////////////////////////////////////

NHydra::TRevision GetRefreshRevision(const NApi::NNative::IClientPtr& client, const NYPath::TYPath& path)
{
    auto revisionOrError = WaitFor(client->GetNode(path + "/@revision", {}));
    if (!revisionOrError.IsOK()) {
        THROW_ERROR_EXCEPTION("Could not get refresh revision for %v", path);
    }
    return ConvertTo<NHydra::TRevision>(revisionOrError.Value());
}

////////////////////////////////////////////////////////////////////////////////

bool IsTzTypeReadAsPlainValue(const TLogicalTypePtr& type)
{
    switch (type->GetMetatype()) {
        case ELogicalMetatype::Simple:
            return IsTzType(type->AsSimpleTypeRef().GetElement());
        case ELogicalMetatype::Optional:
            return IsTzTypeReadAsPlainValue(type->AsOptionalTypeRef().GetElement());
        case ELogicalMetatype::Tagged:
            return type->AsTaggedTypeRef().GetTag() != TzAsTupleTag &&
                IsTzTypeReadAsPlainValue(type->AsTaggedTypeRef().GetElement());
        default:
            return false;
    }
}

bool IsOptionalTzTypeReadAsTuple(const TLogicalTypePtr& type)
{
    auto current = type;
    while (current->GetMetatype() == ELogicalMetatype::Tagged) {
        const auto& tagged = current->AsTaggedTypeRef();
        if (tagged.GetTag() == TzAsTupleTag) {
            return HasTzType(current, /*checkForOptional*/ true);
        }
        current = tagged.GetElement();
    }
    return false;
}

std::string MakeTzStringBound(std::string_view tzString, bool upper)
{
    constexpr int TzIdSize = sizeof(ui16);

    std::string result(tzString);
    std::fill(result.end() - TzIdSize, result.end(), upper ? '\xff' : '\0');
    return result;
}

bool HasTzType(const TLogicalTypePtr& logicalType, bool checkForOptional, const TLogicalTypePtr& parent)
{
    switch (logicalType->GetMetatype()) {
        case ELogicalMetatype::Simple:
            return IsTzType(logicalType->AsSimpleTypeRef().GetElement()) &&
                // Need to check in the 'tz_types_as_tuples' case: optional(tz_*) becomes Tuple(Nullable(Type), Nullable(UInt16)).
                (!checkForOptional || (parent && parent->GetMetatype() == ELogicalMetatype::Optional));

        case ELogicalMetatype::Decimal:
        case ELogicalMetatype::AggregateState:
            return false;

        case ELogicalMetatype::Optional:
        case ELogicalMetatype::List:
            return HasTzType(logicalType->GetElement(), checkForOptional, logicalType);
        case ELogicalMetatype::Tagged:
            return HasTzType(logicalType->GetElement(), checkForOptional, parent);

        case ELogicalMetatype::Struct:
        case ELogicalMetatype::VariantStruct:
            return std::any_of(logicalType->GetFields().begin(), logicalType->GetFields().end(), [&] (const auto& field) {
                return HasTzType(field.Type, checkForOptional, logicalType);
            });

        case ELogicalMetatype::Tuple:
        case ELogicalMetatype::VariantTuple:
            return std::any_of(logicalType->GetElements().begin(), logicalType->GetElements().end(), [&] (const auto& element) {
                return HasTzType(element, checkForOptional, logicalType);
            });

        case ELogicalMetatype::Dict:
            return HasTzType(logicalType->AsDictTypeRef().GetKey(), checkForOptional, logicalType) ||
                HasTzType(logicalType->AsDictTypeRef().GetValue(), checkForOptional, logicalType);
    }

    YT_ABORT();
}

bool IsTzOrOptionalTzType(const NTableClient::TLogicalTypePtr& logicalType, bool checkForOptional)
{
    if (checkForOptional) {
        if (logicalType->GetMetatype() == ELogicalMetatype::Optional) {
            return IsTzOrOptionalTzType(logicalType->AsOptionalTypeRef().GetElement(), /*checkForOptional*/ false);
        }
    }
    if (logicalType->GetMetatype() != ELogicalMetatype::Simple) {
        return false;
    }
    return IsTzType(logicalType->AsSimpleTypeRef().GetElement());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NClickHouseServer
} // namespace NYT

namespace DB {

////////////////////////////////////////////////////////////////////////////////

std::string ToString(const NameSet& nameSet)
{
    return NYT::Format("%v", std::vector<TString>(nameSet.begin(), nameSet.end()));
}

void Serialize(const QueryStatusInfo& query, NYT::NYson::IYsonConsumer* consumer)
{
    NYT::NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .Item("query").Value(TString(query.query))
            .Item("elapsed_microseconds").Value(query.elapsed_microseconds)
            .Item("read_rows").Value(query.read_rows)
            .Item("read_bytes").Value(query.read_bytes)
            .Item("total_rows").Value(query.total_rows)
            .Item("written_rows").Value(query.written_rows)
            .Item("written_bytes").Value(query.written_bytes)
            .Item("memory_usage").Value(query.memory_usage)
            .Item("peak_memory_usage").Value(query.peak_memory_usage)
        .EndMap();
}

void Serialize(const ProcessListForUserInfo& processListForUserInfo, NYT::NYson::IYsonConsumer* consumer)
{
    NYT::NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .Item("memory_usage").Value(processListForUserInfo.memory_usage)
            .Item("peak_memory_usage").Value(processListForUserInfo.peak_memory_usage)
            .Item("brief_profile_counters").Value(NYT::NClickHouseServer::GetBriefProfileCounters(*processListForUserInfo.profile_counters))
        .EndMap();
}

std::string ToString(const Field& field)
{
    return EscapeC(TString(field.dump()));
}

std::string ToString(const Block& block)
{
    NYT::TStringBuilder content;
    const auto& columns = block.getColumns();
    content.AppendChar('{');
    for (size_t rowIndex = 0; rowIndex < block.rows(); ++rowIndex) {
        if (rowIndex != 0) {
            content.AppendString(", ");
        }
        content.AppendChar('{');
        for (size_t columnIndex = 0; columnIndex < block.columns(); ++columnIndex) {
            if (columnIndex != 0) {
                content.AppendString(", ");
            }
            const auto& field = (*columns[columnIndex])[rowIndex];
            content.AppendString(applyVisitor(FieldVisitorToString(), field));
        }
        content.AppendChar('}');
    }
    content.AppendChar('}');

    return NYT::Format(
        "{RowCount: %v, ColumnCount: %v, Structure: {%v}, Content: %v}",
        block.rows(),
        block.columns(),
        block.dumpStructure(),
        content.Flush());
}

void FormatValue(NYT::TStringBuilderBase* builder, const Field& field, TStringBuf spec)
{
    FormatValue(builder, ToString(field), spec);
}

void FormatValue(NYT::TStringBuilderBase* builder, const Block& block, TStringBuf spec)
{
    FormatValue(builder, ToString(block), spec);
}

void PrintTo(const Field& field, std::ostream* os)
{
    *os << ToString(field);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace DB
