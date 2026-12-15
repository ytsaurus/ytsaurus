#pragma once

#include "private.h"

#include "format.h"

#include <yt/chyt/server/protos/clickhouse_service.pb.h>

#include <yt/yt/library/tz_types/tz_types.h>

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/ytlib/chunk_client/helpers.h>

#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/public.h>

#include <yt/yt/client/ypath/public.h>

#include <yt/yt/core/logging/public.h>

#include <Core/Block.h>
#include <Core/Field.h>
#include <Core/QueryProcessingStage.h>
#include <Core/Settings.h>

#include <Storages/ColumnsDescription.h>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

template <NYT::NTableClient::ESimpleLogicalValueType LogicalType>
using TTzIntegerType = NYT::NTableClient::TUnderlyingTimestampIntegerType<NYT::NTableClient::TUnderlyingTzType<LogicalType>>;

template <NTableClient::ESimpleLogicalValueType LogicalType>
TTzIntegerType<LogicalType> GetTimestampFromTzString(std::string_view tzString);

////////////////////////////////////////////////////////////////////////////////

void ToProto(NClickHouseServer::NProto::TPathWithRevision* protoPath, const std::pair<NYPath::TYPath, NHydra::TRevision>& path);

void FromProto(std::pair<NYPath::TYPath, NHydra::TRevision>* path, const NClickHouseServer::NProto::TPathWithRevision& protoPath);

////////////////////////////////////////////////////////////////////////////////

namespace NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

TGuid ToGuid(DB::UUID uuid);

int GetAscendingKeyPrefixLength(const NTableClient::TTableSchema& schema);

//! Register a new user in CH AccessControl and grant them all the necessary permissions.
//! This is suitable for internal CHYT users. For real users, it is preferable to use THost::PrepareClickHouseUser.
void RegisterNewUser(
    DB::AccessControl& accessControl,
    const std::string& userName,
    const std::vector<TString>& userDefinedDatabaseNames = {},
    bool allowSqlUdfManagement = false,
    bool allowGlobalDictionaryAccess = true);

////////////////////////////////////////////////////////////////////////////////

// These functions help to convert YT key bounds to CH key bounds.

//! Returns the minimum possible value for given dataType.
//! Throws an error if dataType is unexpected for YT-tables.
DB::Field GetMinimumTypeValue(const DB::DataTypePtr& dataType);

//! Returns the maximum possible value for given dataType.
//! If the maximum value is unrepresentable, returns some big value.
//! Throws an error if dataType is unexpected for YT-tables.
DB::Field GetMaximumTypeValue(const DB::DataTypePtr& dataType);

// It helps to convert an exclusive right bound to inclusive in simple cases (e.g. [x, y) to [x, y - 1]).
//! Returns previous value of the type in sort order.
//! It's guaranteed that there are no values greater than returned one and less than provided one.
//! Returns std::nullopt if the decremented value is unrepresentable or not implemented yet (e.g. field=0 and dataType=UInt64).
//! Throws an error if dataType is unexpected for YT-tables.
std::optional<DB::Field> TryDecrementFieldValue(const DB::Field& field, const DB::DataTypePtr& dataType);
//! Returns next value of the type in sort order.
//! It's guaranteed that there are no values less than returned one and greater than provided one.
//! Returns std::nullopt if the decremented value is unrepresentable or not implemented yet (e.g. field=0 and dataType=UInt64).
//! Throws an error if dataType is unexpected for YT-tables.
std::optional<DB::Field> TryIncrementFieldValue(const DB::Field& field, const DB::DataTypePtr& dataType);

////////////////////////////////////////////////////////////////////////////////

TQuerySettingsPtr ParseCustomSettings(
    TQuerySettingsPtr baseSettings,
    const DB::SettingsChanges& settingsChanges,
    const NLogging::TLogger& logger);

////////////////////////////////////////////////////////////////////////////////

//! Leaves only some of the "significant" profile counters.
THashMap<TString, size_t> GetBriefProfileCounters(const ProfileEvents::Counters::Snapshot& profileCounters);

////////////////////////////////////////////////////////////////////////////////

// Helpers to compare query processing stage.
int GetQueryProcessingStageRank(DB::QueryProcessingStage::Enum stage);
int GetDistributedInsertStageRank(EDistributedInsertStage stage);

////////////////////////////////////////////////////////////////////////////////

//! Create ASTTableExpression, which contains subquery with following structure:
//! ( SELECT <columnNames> FROM <tableExpression> WHERE <whereCondition> )
//! If |columnNames| is std::nullopt, asterisk (*) is used.
//! If |whereCondition| is nullptr, no where condition is appended.
DB::ASTPtr WrapTableExpressionWithSubquery(
    DB::ASTPtr tableExpression,
    std::optional<std::vector<TString>> columnNames = std::nullopt,
    DB::ASTPtr whereCondition = nullptr);

////////////////////////////////////////////////////////////////////////////////

void HandleBreakpoint(
    const NYPath::TYPath& breakpointFilename,
    const NApi::IClientPtr& client);

////////////////////////////////////////////////////////////////////////////////

String BuildStorageName(const std::vector<TTablePtr>& tables);

String BuildDistributionLogString(const std::vector<IStorageDistributorPtr>& distributors);

////////////////////////////////////////////////////////////////////////////////

NHydra::TRevision GetRefreshRevision(const NApi::NNative::IClientPtr& client, const NYPath::TYPath& path);

////////////////////////////////////////////////////////////////////////////////

bool HasTzType(
    const NTableClient::TLogicalTypePtr& logicalType,
    bool checkForOptional = false,
    const NTableClient::TLogicalTypePtr& parentType = {});

bool IsTzOrOptionalTzType(const NTableClient::TLogicalTypePtr& logicalType, bool checkForOptional = false);

//! Returns true if the type is a tz type (possibly optional or tagged) represented in CH
//! as a plain datetime type, i.e. not under TzAsTupleTag.
//! NB: Such a conversion is not injective: YT values with the same time value
//! and different timezones are mapped to the same CH value. YT orders tz values
//! by the time value first and by the timezone id second.
bool IsTzTypeReadAsPlainValue(const NTableClient::TLogicalTypePtr& type);

bool IsOptionalTzTypeReadAsTuple(const NTableClient::TLogicalTypePtr& type);

//! Returns a YT tz value with the same time value as |tzString| and the smallest (or the largest
//! if |upper| is true) possible timezone id. Such values bound all YT tz values with the same time value.
//! NB: The result is meant only to be used in comparisons, the timezone id may be invalid.
std::string MakeTzStringBound(std::string_view tzString, bool upper);

////////////////////////////////////////////////////////////////////////////////

} // namespace NClickHouseServer
} // namespace NYT

namespace DB {

////////////////////////////////////////////////////////////////////////////////

void Serialize(const QueryStatusInfo& queryStatusInfo, NYT::NYson::IYsonConsumer* consumer);
void Serialize(const ProcessListForUserInfo& processListForUserInfo, NYT::NYson::IYsonConsumer* consumer);

std::string ToString(const Field& field);
std::string ToString(const Block& block);

void FormatValue(NYT::TStringBuilderBase* builder, const Field& field, TStringBuf spec);
void FormatValue(NYT::TStringBuilderBase* builder, const Block& block, TStringBuf spec);

void PrintTo(const Field& field, ::std::ostream* os);

////////////////////////////////////////////////////////////////////////////////

} // namespace DB

#define HELPERS_INL_H_
#include "helpers-inl.h"
#undef HELPERS_INL_H_
