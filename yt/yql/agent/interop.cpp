#include "interop.h"
#include "token_manager.h"
#include "type_builder.h"
#include "data_builder.h"

#include <yt/yt/client/api/rpc_proxy/config.h>
#include <yt/yt/client/api/rpc_proxy/connection.h>

#include <yt/yt/client/api/table_reader.h>
#include <yt/yt/client/api/client.h>

#include <yt/yt/client/formats/parser.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/value_consumer.h>
#include <yt/yt/client/table_client/wire_protocol.h>
#include <yt/yt/client/table_client/name_table.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/yson/string.h>
#include <yt/yt/core/yson/protobuf_interop.h>
#include <yt/yt/core/yson/writer.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <library/cpp/iterator/functools.h>

#include <library/cpp/type_info/type_info.h>

#include <library/cpp/yson/node/node_io.h>

#include <library/cpp/yt/memory/ref.h>

#include <yql/essentials/public/result_format/yql_result_format_response.h>

#include <yql/tools/yqlworker/interface/proto/task.pb.h>

#include <util/generic/size_literals.h>

#include <util/stream/str.h>

namespace NYT::NYqlAgent {

using namespace NApi;
using namespace NApi::NRpcProxy;
using namespace NYson;
using namespace NYTree;
using namespace NHiveClient;
using namespace NFuncTools;
using namespace NLogging;
using namespace NConcurrency;
using namespace NYPath;
using namespace NTableClient;
using namespace NChunkClient;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = YqlAgentLogger;

constexpr i64 MaxTotalRowsetsSize = 512_MBs;
constexpr i64 MaxRawResultSize = 16_MBs;
constexpr i64 MaxTotalRawResultsSize = 512_MBs;

////////////////////////////////////////////////////////////////////////////////

std::optional<TYsonString> SanitizeQuerySettingsForLogging(const TYsonString& settings)
{
    try {
        auto settingsMap = ConvertTo<IMapNodePtr>(settings);
        settingsMap->RemoveChild("tokens");

        if (auto taskDataNode = settingsMap->FindChild("yql_task_data")) {
            NYql::NProto::TTaskData taskData;
            if (!taskData.ParseFromString(taskDataNode->GetValue<TString>())) {
                return std::nullopt;
            }

            taskData.ClearAuthData();
            taskData.ClearUserAuthData();
            taskData.ClearGatewaysConfig();
            taskData.ClearGatewaysConfigPatch();

            TStringStream taskDataYson;
            TBufferedYsonWriter writer(&taskDataYson);
            WriteProtobufMessage(&writer, taskData);
            writer.Flush();

            settingsMap->RemoveChild("yql_task_data");
            settingsMap->AddChild("yql_task_data", ConvertToNode(TYsonString(taskDataYson.Str())));
        }

        return ConvertToYsonString(settingsMap);
    } catch (const std::exception&) {
        // Do not include input or parser errors: both may contain credentials.
        return std::nullopt;
    }
}

////////////////////////////////////////////////////////////////////////////////

bool ReorderAndSaveRows(
    TRowBufferPtr rowBuffer,
    TNameTablePtr sourceNameTable,
    TNameTablePtr targetNameTable,
    TRange<TUnversionedRow> rows,
    std::vector<TUnversionedRow>& resultRows,
    std::optional<i64> rowCountLimit)
{
    std::vector<int> sourceIdToTargetId;
    bool truncated = false;

    for (const auto row : rows) {
        if (rowCountLimit && resultRows.size() >= rowCountLimit) {
            truncated = true;
            break;
        }
        if (!row) {
            resultRows.push_back(row);
            continue;
        }

        auto reorderedRow = rowBuffer->AllocateUnversioned(targetNameTable->GetSize());
        for (int index = 0; index < static_cast<int>(reorderedRow.GetCount()); ++index) {
            reorderedRow[index] = MakeUnversionedSentinelValue(EValueType::Null, index);
        }
        for (const auto& value : row) {
            auto targetId = VectorAtOr(sourceIdToTargetId, value.Id, /*defaultValue*/ -1);
            if (targetId == -1) {
                auto name = sourceNameTable->GetName(value.Id);
                auto optionalTargetId = targetNameTable->FindId(name);
                if (!optionalTargetId) {
                    continue;
                }

                targetId = *optionalTargetId;
                AssignVectorAt(sourceIdToTargetId, value.Id, targetId, /*defaultValue*/ -1);
            }
            YT_VERIFY(0 <= targetId && targetId < targetNameTable->GetSize());
            reorderedRow[targetId] = rowBuffer->CaptureValue(value);
            reorderedRow[targetId].Id = targetId;
        }
        resultRows.push_back(reorderedRow);
    }

    return truncated;
};

void TYqlRef::Register(TRegistrar registrar)
{
    // Note that YQL does not follow our lowercase YSON field naming convention.
    registrar.Parameter("Reference", &TThis::Reference);
    registrar.Parameter("Columns", &TThis::Columns)
        .Default();
}

TYqlRowset BuildRowsetByRef(
    const ITokenManagerPtr& tokenManager,
    const std::vector<std::pair<TString, TString>>& clusters,
    const TString& user,
    TExecutionId tokenExecutionId,
    TYqlRefPtr references,
    int resultIndex,
    i64 rowCountLimit)
{
    if (references->Reference.size() != 3 || references->Reference[0] != "yt") {
        THROW_ERROR_EXCEPTION("Malformed YQL reference %v", references->Reference);
    }
    const auto& cluster = references->Reference[1];
    auto table = references->Reference[2];
    if (!table.StartsWith("#") && !table.StartsWith("//")) {
        // Best effort to deYQLize paths.
        table = "//" + table;
    }

    std::optional<TString> clusterAddress;
    for (const auto& [name, address] : clusters) {
        if (name == cluster) {
            clusterAddress = address;
            break;
        }
    }
    if (!clusterAddress) {
        THROW_ERROR_EXCEPTION("Cluster %Qv address is not specified", cluster);
    }

    auto clientOptions = TClientOptions::FromUserAndToken(
        user,
        WaitFor(tokenManager->GetOrIssueToken(tokenExecutionId, cluster))
            .ValueOrThrow());
    auto connectionConfig = NRpcProxy::TConnectionConfig::CreateFromClusterUrl(*clusterAddress);
    auto connection = NRpcProxy::CreateConnection(connectionConfig);
    auto client = connection->CreateClient(clientOptions);

    TTableSchemaPtr targetSchema;
    TNameTablePtr targetNameTable;
    TNameTablePtr sourceNameTable;
    std::vector<TUnversionedRow> resultRows;
    auto rowBuffer = New<TRowBuffer>();

    NApi::TGetNodeOptions options;
    options.Timeout = connectionConfig->RpcTimeout;
    auto isDynamicTable = ConvertTo<bool>(
        WaitFor(client->GetNode(table + "/@dynamic", options))
            .ValueOrThrow());

    if (isDynamicTable) {
        YT_TLOG_DEBUG("Selecting dynamic table rows")
            .With("Table", table);

        auto selectResult = WaitFor(client->SelectRows(Format("* from [%v] limit %v", table, rowCountLimit + 1)))
            .ValueOrThrow();
        targetSchema = selectResult.Rowset->GetSchema()->Filter(references->Columns);
        targetNameTable = TNameTable::FromSchema(*targetSchema);
        sourceNameTable = selectResult.Rowset->GetNameTable();

        YT_TLOG_DEBUG("Reading and reordering rows")
            .With("TargetSchema", targetSchema);

        ReorderAndSaveRows(rowBuffer, sourceNameTable, targetNameTable, selectResult.Rowset->GetRows(), resultRows);
    } else {
        TRichYPath path(table);
        if (references->Columns) {
            path.SetColumns(*references->Columns);
        }
        TReadLimit upperReadLimit;
        upperReadLimit.SetRowIndex(rowCountLimit + 1);
        path.SetRanges({TReadRange({}, upperReadLimit)});

        YT_TLOG_DEBUG("Opening static table reader")
            .With("Path", path);

        // We must read 'Any' values as is, without change their type on 'String' or other to write the 'rowset' field correctly.
        auto reader = WaitFor(client->CreateTableReader(path, NApi::TTableReaderOptions{.EnableAnyUnpacking = false}))
            .ValueOrThrow();

        targetSchema = reader->GetTableSchema()->Filter(references->Columns);
        targetNameTable = TNameTable::FromSchema(*targetSchema);
        sourceNameTable = reader->GetNameTable();

        YT_TLOG_DEBUG("Reading and reordering rows")
            .With("TargetSchema", targetSchema);

        while (auto batch = reader->Read()) {
            if (batch->IsEmpty()) {
                WaitFor(reader->GetReadyEvent())
                    .ThrowOnError();
            }
            ReorderAndSaveRows(rowBuffer, sourceNameTable, targetNameTable, batch->MaterializeRows(), resultRows);
        }
    }

    bool incomplete = false;
    if (std::ssize(resultRows) > rowCountLimit) {
        resultRows.resize(rowCountLimit);
        incomplete = true;
    }
    YT_TLOG_DEBUG("Result read")
        .With("RowCount", resultRows.size())
        .With("Incomplete", incomplete)
        .With("ResultIndex", resultIndex);

    return TYqlRowset {
        .TargetSchema = targetSchema,
        .ResultRows = resultRows,
        .RowBuffer = rowBuffer,
        .Incomplete = incomplete,
        .References = references,
    };
}

TTableSchemaPtr BuildSchema(const TLogicalType& type)
{
    std::vector<TColumnSchema> columns;

    if (type.GetMetatype() != ELogicalMetatype::List || type.AsListTypeRef().GetElement()->GetMetatype() != ELogicalMetatype::Struct) {
        THROW_ERROR_EXCEPTION("Non-table results are not supported in Query Tracker. Expected List<Struct<…>> but found %Qv",
            ToString(type));
    }

    auto rowType = type.AsListTypeRef().GetElement();
    for (const auto& member : rowType->AsStructTypeRef().GetFields()) {
        columns.emplace_back(member.Name, member.Type);
    }
    return New<TTableSchema>(columns);
}

TYqlRowset BuildRowset(
    const TBuildingValueConsumer& consumer,
    int resultIndex,
    bool incomplete,
    THashMap<TString, ui32> columns = {},
    std::optional<i64> rowCountLimit = std::nullopt)
{
    std::vector<TUnversionedRow> resultRows;
    const auto sourceSchema = consumer.GetSchema();
    const auto sourceNameTable = consumer.GetNameTable();
    auto rowBuffer = New<TRowBuffer>();

    const auto reorderSchema = [&] (TTableSchemaPtr schema) {
        if (columns.empty()) {
            return schema;
        }

        auto schemaColumns = schema->Columns();
        std::vector<TColumnSchema> reorderedColumns(columns.size());
        for (auto& column : schemaColumns) {
            reorderedColumns[columns[column.Name()]] = column;
        }

        return New<TTableSchema>(
            std::move(reorderedColumns),
            schema->IsStrict(),
            schema->IsUniqueKeys(),
            schema->GetSchemaModification(),
            schema->DeletedColumns());
    };
    auto targetSchema = reorderSchema(sourceSchema);
    const auto targetNameTable = TNameTable::FromSchema(*targetSchema);

    incomplete |= ReorderAndSaveRows(rowBuffer, sourceNameTable, targetNameTable, consumer.GetRows(), resultRows, rowCountLimit);

    YT_TLOG_DEBUG("Result read")
        .With("RowCount", resultRows.size())
        .With("Incomplete", incomplete)
        .With("ResultIndex", resultIndex);

    return TYqlRowset{
        .TargetSchema = std::move(targetSchema),
        .ResultRows = std::move(resultRows),
        .RowBuffer = std::move(rowBuffer),
        .Incomplete = incomplete,
    };
}

TYqlRowset BuildRowsetFromYson(
    const ITokenManagerPtr& tokenManager,
    const std::vector<std::pair<TString, TString>>& clusters,
    const TString& user,
    TExecutionId tokenExecutionId,
    const NYql::NResult::TWrite& write,
    int resultIndex,
    i64 rowCountLimit)
{
    if (!write.Refs.empty()) {
        if (write.Refs.size() != 1) {
            THROW_ERROR_EXCEPTION("YQL returned non-singular ref, such response is not supported yet");
        }
        auto ref = New<TYqlRef>();
        ref->Reference = write.Refs.front().Reference;
        if (const auto& columns = write.Refs.front().Columns) {
            ref->Columns.emplace(columns->size());
            std::copy(columns->cbegin(), columns->cend(), ref->Columns->begin());
        }
        return BuildRowsetByRef(
            tokenManager,
            clusters,
            user,
            tokenExecutionId,
            std::move(ref),
            resultIndex,
            rowCountLimit);
    }

    if (!write.Type || !write.Data) {
        THROW_ERROR_EXCEPTION("Cannot convert YQL result %v to a YT rowset without Type and Data or a table reference",
            resultIndex);
    }

    TTypeBuilder typeBuilder;
    NYql::NResult::ParseType(*write.Type, typeBuilder);
    auto typeResult = typeBuilder.PullResult();
    const auto schema = BuildSchema(*typeResult);
    TBuildingValueConsumer consumer(schema, YqlAgentLogger(), true);
    TDataBuilder dataBuilder(&consumer, typeResult);
    NYql::NResult::ParseData(*write.Type, *write.Data, dataBuilder);
    return BuildRowset(consumer, resultIndex, write.IsTruncated, {}, rowCountLimit);
}

TWireYqlRowset MakeWireYqlRowset(
    const TYqlRowset& rowset,
    i64& remainingRowsetsSize)
{
    struct TYqlRefMergeTag {};
    auto serialize = [&] (i64 rowCount) {
        auto wireWriter = CreateWireProtocolWriter();
        wireWriter->WriteTableSchema(*rowset.TargetSchema);
        wireWriter->WriteSchemafulRowset(TRange<TUnversionedRow>(rowset.ResultRows).Slice(0, rowCount));
        return MergeRefsToRef<TYqlRefMergeTag>(wireWriter->Finish());
    };

    auto wireRowset = serialize(remainingRowsetsSize == 0 ? 0 : std::ssize(rowset.ResultRows));
    bool incomplete = rowset.Incomplete;
    if (std::ssize(wireRowset) > remainingRowsetsSize) {
        incomplete = true;
        // Keep an empty rowset with its schema readable after the data budget is exhausted.
        wireRowset = serialize(0);
        remainingRowsetsSize = 0;
    } else {
        remainingRowsetsSize -= std::ssize(wireRowset);
    }

    return {
        .WireRowset = std::move(wireRowset),
        .Incomplete = incomplete,
        .References = rowset.References,
    };
}

void TruncateRawResult(TWireYqlRowset* rowset)
{
    auto resultNode = NodeFromYsonString(rowset->RawResult.AsStringBuf());
    for (auto& write : resultNode["Write"].AsList()) {
        if (write.AsMap().erase("Data") != 0) {
            write["Truncated"] = true;
            rowset->RawResultIncomplete = true;
        }
    }
    rowset->RawResult = TYsonString(NodeToYsonString(resultNode, ::NYson::EYsonFormat::Binary));
}

void TruncateRawResults(std::vector<TWireYqlRowset>* rowsets)
{
    i64 totalRawResultsSize = 0;
    for (int index = 0; index < std::ssize(*rowsets); ++index) {
        auto& rowset = (*rowsets)[index];
        if (!rowset.RawResult) {
            continue;
        }
        if (std::ssize(rowset.RawResult.AsStringBuf()) > MaxRawResultSize) {
            TruncateRawResult(&rowset);
        }
        auto rawResultSize = std::ssize(rowset.RawResult.AsStringBuf());
        if (rawResultSize > MaxRawResultSize) {
            THROW_ERROR_EXCEPTION("YQL raw result exceeds size limit after removing data")
                .With("result_index", index)
                .With("size", rawResultSize)
                .With("size_limit", MaxRawResultSize);
        }
        totalRawResultsSize += rawResultSize;
    }

    if (totalRawResultsSize > MaxTotalRawResultsSize) {
        totalRawResultsSize = 0;
        for (auto& rowset : *rowsets) {
            if (!rowset.RawResult) {
                continue;
            }
            TruncateRawResult(&rowset);
            totalRawResultsSize += std::ssize(rowset.RawResult.AsStringBuf());
        }
        if (totalRawResultsSize > MaxTotalRawResultsSize) {
            THROW_ERROR_EXCEPTION("Total YQL raw results size exceeds size limit after removing data")
                .With("size", totalRawResultsSize)
                .With("size_limit", MaxTotalRawResultsSize);
        }
    }
}

std::vector<TWireYqlRowset> BuildRowsets(
    const ITokenManagerPtr& tokenManager,
    const std::vector<std::pair<TString, TString>>& clusters,
    const TString& user,
    TExecutionId tokenExecutionId,
    const TString& yqlYsonResults,
    i64 rowCountLimit,
    bool buildRawResult)
{
    std::vector<TWireYqlRowset> rowsets;
    try {
        const auto& responseNode = NodeFromYsonString(yqlYsonResults);
        const auto& response = NYql::NResult::ParseResponse(responseNode);
        rowsets.reserve(response.size());
        i64 remainingRowsetsSize = MaxTotalRowsetsSize;
        for (int index = 0; index < std::ssize(response); ++index) {
            YT_TLOG_DEBUG("Building rowset for query result")
                .With("ResultIndex", index);
            TWireYqlRowset rowset;
            try {
                rowset = MakeWireYqlRowset(BuildRowsetFromYson(
                    tokenManager,
                    clusters,
                    user,
                    tokenExecutionId,
                    response[index].Writes.at(0),
                    index,
                    rowCountLimit),
                    remainingRowsetsSize);
                YT_TLOG_DEBUG("Rowset built")
                    .With("ResultBytes", std::ssize(rowset.WireRowset));
            } catch (const std::exception& ex) {
                rowset.Error = TError(ex);
                YT_TLOG_DEBUG("Error building rowset result")
                    .With("ResultIndex", index)
                    .With(rowset.Error);
            }
            if (buildRawResult) {
                // Keep YQL types and data even when they cannot be represented as a YT rowset.
                rowset.RawResult = TYsonString(NodeToYsonString(
                    responseNode.AsList()[index],
                    ::NYson::EYsonFormat::Binary));
            }
            rowsets.push_back(std::move(rowset));
        }
    } catch (const std::exception& ex) {
        auto error = TError(ex);
        YT_TLOG_DEBUG("Error building rowset result")
            .With(error);
        rowsets.push_back({.Error = error});
    }

    // Size limit errors must fail the query rather than become individual rowset errors.
    if (buildRawResult) {
        TruncateRawResults(&rowsets);
    }
    return rowsets;
}

////////////////////////////////////////////////////////////////////////////////

TWireYqlRowset BuildRawYsonResultRowset(const TString& yqlYsonResults)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("result", OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Any))),
    });

    auto rowBuffer = New<TRowBuffer>();
    auto row = rowBuffer->AllocateUnversioned(1);
    row[0] = rowBuffer->CaptureValue(MakeUnversionedAnyValue(yqlYsonResults));

    i64 remainingRowsetsSize = MaxTotalRowsetsSize;
    return MakeWireYqlRowset(TYqlRowset{
        .TargetSchema = std::move(schema),
        .ResultRows = {row},
        .RowBuffer = std::move(rowBuffer),
    }, remainingRowsetsSize);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlAgent
