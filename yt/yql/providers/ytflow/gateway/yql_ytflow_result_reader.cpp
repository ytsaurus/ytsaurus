#include "yql_ytflow_result_reader.h"
#include "yql_ytflow_prepare_common.h"
#include "yql_ytflow_utils.h"

#include <library/cpp/yson/writer.h>

#include <yt/yql/providers/ytflow/codec/yql_ytflow_input_codec.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_constants.h>
#include <yt/yql/providers/ytflow/provider/yql_ytflow_utils.h>

#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/minikql/computation/mkql_value_builder.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/providers/common/codec/yql_codec.h>
#include <yql/essentials/providers/common/mkql/yql_type_mkql.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/ytree/convert.h>

#include <util/stream/str.h>
#include <util/string/cast.h>


namespace NYql::NYtflow {

using namespace NKikimr::NMiniKQL;
using namespace NNodes;

TVector<TResultReadDescriptor> BuildResultReadDescriptors(
    const TExprNode::TPtr& node,
    const IYtflowGateway::TRunOptions& options)
{
    auto ResultRowsLimit = options.Config()->_ResultRowsLimit.Get();
    YQL_ENSURE(ResultRowsLimit, "Ytflow._ResultRowsLimit system setting is not set");

    auto ResultReadMaxRowCount = options.Config()->_ResultReadMaxRowCount.Get();
    YQL_ENSURE(ResultReadMaxRowCount, "Ytflow._ResultReadMaxRowCount system setting is not set");

    auto ResultReadMaxDataWeight = options.Config()->_ResultReadMaxDataWeight.Get();
    YQL_ENSURE(ResultReadMaxDataWeight, "Ytflow._ResultReadMaxDataWeight system setting is not set");

    auto rpcTimeout = options.Config()->_RpcTimeout.Get();
    YQL_ENSURE(rpcTimeout, "Ytflow._RpcTimeout system setting is not set");

    auto pollInterval = options.Config()->_ResultReadPollInterval.Get();
    YQL_ENSURE(pollInterval, "Ytflow._ResultReadPollInterval system setting is not set");

    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    TTypeBuilder builder(env);

    TVector<TResultReadDescriptor> descriptors;
    for (const auto& right : TYtflowResultRun(node).ResultSinks()) {
        const auto resultSink = right.Cast<TCoRight>()
            .Input().Cast<TYtflowResultSink>();

        const auto name = resultSink.OutputName().StringValue();
        const auto output = resultSink.Output().Ptr();
        auto settings = TYtflowOutput(output).Settings();
        auto limit = *ResultRowsLimit;
        if (auto take = GetSetting(settings.Ref(), TAKE_SETTING)) {
            limit = Min(limit, FromString<ui64>(take->Child(1)->Content()));
        }

        auto* type = NCommon::BuildType(
            *output,
            *output->GetTypeAnn()->Cast<TListExprType>()->GetItemType(),
            builder);

        TResultReadDescriptor descriptor{
            .OutputName = name,
            .Path = NPrivate::CanonizeYtPath(
                NPrepare::NPrivate::GetResultOutputPath(options, name),
                *options.Config()),
            .ItemType = SerializeNode(type, env),
            .ResultReadMaxRowCount = *ResultReadMaxRowCount,
            .ResultReadMaxDataWeight = *ResultReadMaxDataWeight,
            .ResultRowsLimit = limit,
            .TruncateOnRowLimit = limit == *ResultRowsLimit,
            .RpcTimeout = *rpcTimeout,
            .PollInterval = *pollInterval,
        };

        descriptors.push_back(std::move(descriptor));
    }

    return descriptors;
}

namespace {

class TResultRowConverter
{
public:
    TResultRowConverter(TStringBuf itemType, const NYT::NTableClient::TTableSchemaPtr& schema)
        : Alloc_(__LOCATION__)
        , TypeEnv_(Alloc_)
        , Memory_("ytflow_result")
        , Holders_(Alloc_.Ref(), Memory_)
        , Values_(Holders_)
        , ItemType_(static_cast<TType*>(DeserializeNode(itemType, TypeEnv_)))
        , Codec_(CreateCodec(schema))
        , RowBuilder_(schema->GetColumnCount())
    {
        for (int columnIndex = 0; columnIndex < schema->GetColumnCount(); ++columnIndex) {
            const auto& column = schema->Columns()[columnIndex];
            Positions_.emplace(column.Name(), columnIndex);
            RowBuilder_.AddValue(NYT::NTableClient::MakeUnversionedNullValue(columnIndex));
        }

        Alloc_.Release();
    }

    ~TResultRowConverter()
    {
        // Keep the allocator attached while destroying the codec and its dependencies.
        Alloc_.Acquire();
    }

    ui64 WriteRows(const NYT::NQueueClient::IQueueRowsetPtr& rowset, ui64 rowLimit, NYson::TYsonWriter& writer)
    {
        const auto rows = rowset->GetRows();
        if (rows.Empty()) {
            return 0;
        }

        // Poll callbacks may run on different threads.
        const auto allocGuard = TypeEnv_.BindAllocator();

        const auto& nameTable = rowset->GetNameTable();
        auto rowInSchemaOrder = RowBuilder_.GetRow();
        ui64 written = 0;
        for (auto row : rows) {
            if (written == rowLimit) {
                break;
            }

            ui32 matchedColumnCount = 0;
            for (const auto& value : row) {
                const auto columnName = nameTable->GetName(value.Id);
                const auto columnPositionIterator = Positions_.find(columnName);
                if (columnPositionIterator != Positions_.end()) {
                    rowInSchemaOrder[columnPositionIterator->second] = value;
                    rowInSchemaOrder[columnPositionIterator->second].Id = columnPositionIterator->second;
                    ++matchedColumnCount;
                }
            }
            YQL_ENSURE(matchedColumnCount == rowInSchemaOrder.GetCount(),
                "Unexpected number of columns in result row: expected " << rowInSchemaOrder.GetCount()
                    << ", got " << matchedColumnCount);

            auto value = Codec_->Convert(rowInSchemaOrder);
            writer.OnListItem();
            NCommon::WriteYsonValue(writer, value, ItemType_);
            ++written;
        }

        return written;
    }

private:
    THolder<NCodec::IRowInputCodec> CreateCodec(const NYT::NTableClient::TTableSchemaPtr& schema)
    {
        const auto settings = MakeRuntimeSettings();
        TFunctionTypeInfoBuilder types(
            UnknownLangVersion,
            *settings,
            TypeEnv_,
            NUdf::ITypeInfoHelper::TPtr(new TTypeInfoHelper),
            "ytflow_result",
            nullptr,
            NUdf::TSourcePosition());
        return NCodec::CreateRowInputCodec(ItemType_, schema, Values_, types);
    }

    TScopedAlloc Alloc_;
    TTypeEnvironment TypeEnv_;
    TMemoryUsageHolder Memory_;
    THolderFactory Holders_;
    TDefaultValueBuilder Values_;
    TType* const ItemType_;
    const THolder<NCodec::IRowInputCodec> Codec_;
    THashMap<TString, int> Positions_;
    NYT::NTableClient::TUnversionedRowBuilder RowBuilder_;
};

class TResultReader
    : public NYT::TRefCounted
{
public:
    TResultReader(
        TResultReadDescriptor descriptor,
        NYT::NApi::IClientPtr client,
        NYT::IInvokerPtr invoker,
        NYT::TCancelableContextPtr context)
        : Descriptor_(std::move(descriptor))
        , Client_(std::move(client))
        , Invoker_(std::move(invoker))
        , Context_(std::move(context))
    { }

    NYT::TFuture<IYtflowGateway::TResultOutput> Run()
    {
        return NPrivate::InvokeCancelableAction(
            Context_,
            BIND(&TResultReader::DoRun, NYT::MakeStrong(this)));
    }

private:
    NYT::TFuture<IYtflowGateway::TResultOutput> DoRun()
    {
        Writer_.OnBeginList();

        if (!Descriptor_.ResultRowsLimit) {
            return NYT::MakeFuture(Finish());
        }

        NYT::NApi::TGetNodeOptions options;
        options.Timeout = Descriptor_.RpcTimeout;
        options.Attributes = NYT::NYTree::TAttributeFilter{"schema", "tablet_count"};

        auto metadataFuture = Client_->GetNode(Descriptor_.Path + "/@", options);
        Context_->PropagateTo(metadataFuture);
        PropagateErrorToResult(metadataFuture.Apply(NPrivate::WrapCancelableAction(
            Context_,
            BIND(&TResultReader::RunPolling, NYT::MakeStrong(this))
        ).AsyncVia(Invoker_)));

        return Result_.ToFuture().ToUncancelable();
    }

    void RunPolling(const NYT::NYson::TYsonString& value)
    {
        auto attrs = NYT::NYTree::ConvertTo<NYT::NYTree::IMapNodePtr>(value);
        auto schema = NYT::NYTree::ConvertTo<NYT::NTableClient::TTableSchemaPtr>(attrs->GetChildOrThrow("schema"));

        std::vector<NYT::NTableClient::TColumnSchema> columns;
        for (const auto& column : schema->Columns()) {
            // TODO: Replace the '$' prefix filter with an explicit list of system columns to skip.
            if (!column.Name().starts_with("$")) {
                columns.push_back(column);
            }
        }

        auto count = NYT::NYTree::ConvertTo<int>(attrs->GetChildOrThrow("tablet_count"));
        YQL_ENSURE(count == 1, "Result queue " << Descriptor_.Path << " must have exactly one tablet, got " << count);

        auto resultSchema = NYT::New<NYT::NTableClient::TTableSchema>(std::move(columns));
        RowConverter_ = MakeHolder<TResultRowConverter>(Descriptor_.ItemType, resultSchema);
        NPrivate::InvokeCancelableAction(
            Context_,
            BIND(&TResultReader::DoPoll, NYT::MakeStrong(this)));
    }

    void PropagateErrorToResult(const NYT::TFuture<void>& future)
    {
        future.Subscribe(BIND([
            this,
            this_ = NYT::MakeStrong(this)
        ] (const NYT::TError& error) {
            if (!error.IsOK()) {
                Result_.TrySet(error);
            }
        }));
    }

    IYtflowGateway::TResultOutput Finish()
    {
        Writer_.OnEndList();
        const bool truncated = Descriptor_.TruncateOnRowLimit && RowCount_ == Descriptor_.ResultRowsLimit;
        return {Data_.Str(), truncated};
    }

    void DoPoll()
    {
        NYT::NQueueClient::TQueueRowBatchReadOptions batch;
        batch.MaxRowCount = Min(Descriptor_.ResultReadMaxRowCount, Descriptor_.ResultRowsLimit - RowCount_);
        batch.MaxDataWeight = Descriptor_.ResultReadMaxDataWeight;

        NYT::NApi::TPullQueueOptions options;
        options.Timeout = Descriptor_.RpcTimeout;
        auto read = Client_->PullQueue(
            NYT::NYPath::TRichYPath(Descriptor_.Path),
            Offset_,
            /*partitionIndex*/ 0,
            batch,
            options);

        Context_->PropagateTo(read);
        PropagateErrorToResult(read.Apply(NPrivate::WrapCancelableAction(Context_, BIND([
            this,
            this_ = NYT::MakeStrong(this)
        ] (const NYT::NApi::TPullQueueResult& result) {
            const auto remainingRowCount = Descriptor_.ResultRowsLimit - RowCount_;
            RowCount_ += RowConverter_->WriteRows(result.Rowset, remainingRowCount, Writer_);
            Offset_ = result.Rowset->GetFinishOffset();
            if (RowCount_ == Descriptor_.ResultRowsLimit) {
                Result_.TrySet(Finish());
                return;
            }

            NPrivate::InvokeCancelableAction(
                Context_,
                BIND(&TResultReader::ScheduleNextPoll, this_));
        })).AsyncVia(Invoker_)));
    }

    void ScheduleNextPoll()
    {
        auto delay = NYT::NConcurrency::TDelayedExecutor::MakeDelayed(Descriptor_.PollInterval);
        Context_->PropagateTo(delay);
        PropagateErrorToResult(delay.Apply(NPrivate::WrapCancelableAction(
            Context_,
            BIND(&TResultReader::DoPoll, NYT::MakeStrong(this))
        ).AsyncVia(Invoker_)));
    }

private:
    const TResultReadDescriptor Descriptor_;
    const NYT::NApi::IClientPtr Client_;
    const NYT::IInvokerPtr Invoker_;
    const NYT::TCancelableContextPtr Context_;
    THolder<TResultRowConverter> RowConverter_;
    i64 Offset_ = 0;
    ui64 RowCount_ = 0;
    TStringStream Data_;
    NYson::TYsonWriter Writer_{&Data_, NYson::EYsonFormat::Binary};
    const NYT::TPromise<IYtflowGateway::TResultOutput> Result_ = NYT::NewPromise<IYtflowGateway::TResultOutput>();
};

} // anonymous namespace

NYT::TFuture<IYtflowGateway::TResultRunOperationResult> ReadResultOutputs(
    TVector<TResultReadDescriptor> descriptors,
    NYT::NApi::IClientPtr client,
    NYT::IInvokerPtr invoker,
    NYT::TCancelableContextPtr context)
{
    TVector<NYT::TFuture<void>> pending;
    TVector<std::pair<TString, NYT::TFuture<IYtflowGateway::TResultOutput>>> outputs;
    for (auto& descriptor : descriptors) {
        auto name = descriptor.OutputName;
        auto future = BIND([
            descriptor = std::move(descriptor),
            client,
            invoker,
            context
        ] {
            return NYT::New<TResultReader>(descriptor, client, invoker, context)->Run();
        })
            .AsyncVia(invoker)
            .Run();

        pending.push_back(future.AsVoid());
        outputs.emplace_back(std::move(name), std::move(future));
    }

    return NPrivate::AwaitCompletion(std::move(pending), context).Apply(BIND([outputs = std::move(outputs)] {
        IYtflowGateway::TResultRunOperationResult result;
        for (const auto& [name, future] : outputs) {
            result.Outputs.emplace(name, future.GetOrCrash().ValueOrThrow());
        }
        result.SetSuccess();
        return result;
    }));
}

} // namespace NYql::NYtflow
