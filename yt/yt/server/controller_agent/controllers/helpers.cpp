#include "aggregated_job_statistics.h"
#include "helpers.h"
#include "job_info.h"
#include "table.h"

#include <yt/yt/server/controller_agent/config.h>

#include <yt/yt/server/controller_agent/controllers/task_host.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/chunk_client/data_sink.h>
#include <yt/yt/ytlib/chunk_client/data_source.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/controller_agent/proto/output_result.pb.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/table_client/table_ypath_proxy.h>

#include <yt/yt/client/formats/config.h>

#include <yt/yt/library/query/base/query.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/timestamped_schema_helpers.h>

#include <yt/yt/library/re2/re2.h>

#include <library/cpp/yt/system/env.h>

#include <util/string/builder.h>
#include <util/string/split.h>

namespace NYT::NControllerAgent::NControllers {

using namespace NApi;
using namespace NChunkClient;
using namespace NChunkPools;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;
using namespace NStatisticPath;

using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ControllerLogger;

////////////////////////////////////////////////////////////////////////////////

TBoundaryKeys BuildBoundaryKeysFromOutputResult(
    const NProto::TOutputResult& boundaryKeys,
    const TOutputStreamDescriptorPtr& streamDescriptor,
    const TRowBufferPtr& rowBuffer)
{
    YT_VERIFY(!boundaryKeys.empty());
    YT_VERIFY(boundaryKeys.sorted());
    YT_VERIFY(!streamDescriptor->TableWriterOptions->ValidateUniqueKeys || boundaryKeys.unique_keys());

    auto trimAndCaptureKey = [&] (const TLegacyOwningKey& key) {
        int limit = streamDescriptor->TableUploadOptions.TableSchema->GetKeyColumnCount();
        if (key.GetCount() > limit) {
            // NB: This can happen for a teleported chunk from a table with a wider key in sorted (but not unique_keys) mode.
            YT_VERIFY(!streamDescriptor->TableWriterOptions->ValidateUniqueKeys);
            return TKey::FromRowUnchecked(rowBuffer->CaptureRow(TRange(key.Begin(), limit)), limit);
        } else {
            return TKey::FromRowUnchecked(rowBuffer->CaptureRow(TRange(key.Begin(), key.GetCount())), key.GetCount());
        }
    };

    return TBoundaryKeys {
        trimAndCaptureKey(FromProto<TLegacyOwningKey>(boundaryKeys.min())),
        trimAndCaptureKey(FromProto<TLegacyOwningKey>(boundaryKeys.max())),
    };
}

////////////////////////////////////////////////////////////////////////////////

TDataSourceDirectoryPtr BuildDataSourceDirectoryFromInputTables(const std::vector<TInputTablePtr>& inputTables)
{
    auto dataSourceDirectory = New<TDataSourceDirectory>();
    for (const auto& inputTable : inputTables) {
        auto dataSource = (inputTable->Dynamic && inputTable->Schema->IsSorted())
            ? MakeVersionedDataSource(
                inputTable->GetPath(),
                inputTable->Schema,
                inputTable->Path.GetColumns(),
                inputTable->OmittedInaccessibleColumns,
                inputTable->Path.GetTimestamp().value_or(AsyncLastCommittedTimestamp),
                inputTable->Path.GetRetentionTimestamp().value_or(NullTimestamp),
                inputTable->ColumnRenameDescriptors)
            : MakeUnversionedDataSource(
                inputTable->GetPath(),
                inputTable->Schema,
                inputTable->Path.GetColumns(),
                inputTable->OmittedInaccessibleColumns,
                inputTable->ColumnRenameDescriptors);

        dataSource->SetObjectId(inputTable->ObjectId);
        dataSource->SetAccount(inputTable->Account);
        dataSource->SetForeign(inputTable->IsForeign());
        dataSource->SetClusterName(inputTable->ClusterName);
        dataSource->SetRlsReadSpec(inputTable->RlsReadSpec);
        dataSource->SetInputQuerySpec(inputTable->InputQuerySpec);
        dataSourceDirectory->DataSources().push_back(dataSource);
    }

    return dataSourceDirectory;
}

NChunkClient::TDataSink BuildDataSinkFromOutputTable(const TOutputTablePtr& outputTable)
{
    TDataSink dataSink;
    dataSink.SetPath(outputTable->GetPath());
    dataSink.SetObjectId(outputTable->ObjectId);
    dataSink.SetAccount(outputTable->Account);
    return dataSink;
}

TDataSinkDirectoryPtr BuildDataSinkDirectoryFromOutputTables(const std::vector<TOutputTablePtr>& outputTables)
{
    auto dataSinkDirectory = New<TDataSinkDirectory>();
    dataSinkDirectory->DataSinks().reserve(outputTables.size());
    for (const auto& outputTable : outputTables) {
        dataSinkDirectory->DataSinks().push_back(BuildDataSinkFromOutputTable(outputTable));
    }
    return dataSinkDirectory;
}

NChunkClient::TDataSinkDirectoryPtr BuildDataSinkDirectoryWithAutoMerge(
    const std::vector<TOutputTablePtr>& outputTables,
    const std::vector<bool>& autoMergeEnabled,
    const std::optional<std::string>& intermediateAccountName)
{
    auto dataSinkDirectory = New<TDataSinkDirectory>();
    dataSinkDirectory->DataSinks().reserve(outputTables.size());
    YT_VERIFY(ssize(outputTables) == ssize(autoMergeEnabled));
    for (int index = 0; index < ssize(outputTables); ++index) {
        const auto& outputTable = outputTables[index];
        if (autoMergeEnabled[index]) {
            auto& dataSink = dataSinkDirectory->DataSinks().emplace_back();
            dataSink.SetPath(GetIntermediatePath(index));
            dataSink.SetAccount(intermediateAccountName ? intermediateAccountName : outputTable->Account);
        } else {
            dataSinkDirectory->DataSinks().push_back(BuildDataSinkFromOutputTable(outputTable));
        }
    }
    return dataSinkDirectory;
}

std::vector<TInputStreamDescriptorPtr> BuildInputStreamDescriptorsFromOutputStreamDescriptors(
    const std::vector<TOutputStreamDescriptorPtr>& outputStreamDescriptors)
{
    std::vector<TInputStreamDescriptorPtr> inputStreamDescriptors;
    inputStreamDescriptors.reserve(outputStreamDescriptors.size());

    for (const auto& descriptor : outputStreamDescriptors) {
        inputStreamDescriptors.push_back(TInputStreamDescriptor::FromOutputStreamDescriptor(descriptor));
    }

    return inputStreamDescriptors;
}

////////////////////////////////////////////////////////////////////////////////

void TControllerFeatures::AddSingular(TStringBuf name, double value)
{
    Features_[std::string(name)] += value;
}

void TControllerFeatures::AddSingular(const std::string& name, const INodePtr& node)
{
    switch (node->GetType()) {
        case ENodeType::Map:
            for (const auto& [key, child] : node->AsMap()->GetChildren()) {
                AddSingular(name + "." + key, child);
            }
            break;
        case ENodeType::Int64:
            AddSingular(name, node->AsInt64()->GetValue());
            break;
        case ENodeType::Uint64:
            AddSingular(name, node->AsUint64()->GetValue());
            break;
        case ENodeType::Double:
            AddSingular(name, node->AsDouble()->GetValue());
            break;
        case ENodeType::Boolean:
            AddSingular(name, node->AsBoolean()->GetValue());
            break;
        default:
            YT_TLOG_FATAL("Unexpected type as controller feature")
                .With("Type", node->GetType());
            break;
    }
}

void TControllerFeatures::AddCounted(TStringBuf name, double value)
{
    Features_[std::string(name) + ".sum"] += value;
    Features_[std::string(name) + ".count"] += 1;
}

void TControllerFeatures::CalculateJobStatisticsAverage()
{
    static const std::string SumSuffix = ".sum";
    static const std::string CountSuffix = ".count";
    static const std::string AvgSuffix = ".avg";
    static const std::string JobStatisticsPrefix = "job_statistics.";
    std::vector<std::pair<std::string, double>> newAvgValues;
    for (const auto& [sumFeature, sum] : Features_) {
        if (sumFeature.starts_with(JobStatisticsPrefix) && sumFeature.ends_with(SumSuffix)) {
            auto feature = sumFeature;
            feature.resize(std::ssize(feature) - std::ssize(SumSuffix));
            auto countFeature = feature + CountSuffix;
            auto avgFeature = feature + AvgSuffix;
            auto it = Features_.find(countFeature);
            if (it != Features_.end() && it->second != 0) {
                newAvgValues.emplace_back(avgFeature, sum / it->second);
            }
        }
    }

    for (auto& [avgFeature, avg] : newAvgValues) {
        Features_.insert_or_assign(std::move(avgFeature), avg);
    }
}

void Serialize(const TControllerFeatures& features, IYsonConsumer* consumer)
{
    BuildYsonFluently(consumer).BeginMap()
        .Item("tags").Value(features.Tags_)
        .Item("features").Value(features.Features_)
    .EndMap();
}

NTableClient::TTableReaderOptionsPtr CreateTableReaderOptions(const NScheduler::TJobIOConfigPtr& ioConfig)
{
    auto options = New<NTableClient::TTableReaderOptions>();
    options->EnableRowIndex = ioConfig->ControlAttributes->EnableRowIndex;
    options->EnableTableIndex = ioConfig->ControlAttributes->EnableTableIndex;
    options->EnableRangeIndex = ioConfig->ControlAttributes->EnableRangeIndex;
    options->EnableTabletIndex = ioConfig->ControlAttributes->EnableTabletIndex;
    return options;
}

////////////////////////////////////////////////////////////////////////////////

void UpdateAggregatedJobStatistics(
    TAggregatedJobStatistics& targetStatistics,
    const TJobStatisticsTags& tags,
    const TStatistics& jobStatistics,
    const TStatistics& controllerStatistics,
    int customStatisticsLimit,
    bool* isLimitExceeded)
{
    targetStatistics.AppendStatistics(controllerStatistics, tags);

    if (targetStatistics.CalculateCustomStatisticsCount() > customStatisticsLimit) {
        // Limit is already exceeded, so truncate the statistics.
        auto jobStatisticsCopy = jobStatistics;
        jobStatisticsCopy.RemoveRangeByPrefix("custom"_L);
        targetStatistics.AppendStatistics(jobStatisticsCopy, tags);
    } else {
        targetStatistics.AppendStatistics(jobStatistics, tags);
    }

    // NB. We need the second check of custom statistics count to ensure that the limit was not
    // violated after the update.
    *isLimitExceeded = targetStatistics.CalculateCustomStatisticsCount() > customStatisticsLimit;
}

void SafeUpdateAggregatedJobStatistics(
    ITaskHost* taskHost,
    TAggregatedJobStatistics& targetStatistics,
    const TJobStatisticsTags& tags,
    const TStatistics& jobStatistics,
    const TStatistics& controllerStatistics,
    int customStatisticsLimit,
    bool* isLimitExceeded)
{
    try {
        UpdateAggregatedJobStatistics(
            targetStatistics,
            tags,
            jobStatistics,
            controllerStatistics,
            customStatisticsLimit,
            isLimitExceeded);
    } catch (const std::exception& ex) {
        taskHost->SetOperationAlert(EOperationAlertType::IncompatibleStatistics, ex);
        // TODO(pavook): fail the operation after setting this alert.
    }
}

////////////////////////////////////////////////////////////////////////////////

TDockerImageSpec::TDockerImageSpec(const std::string& dockerImage, const TDockerRegistryConfigPtr& config)
{
    const auto& internalRegistries = config->InternalRegistryAlternativeAddresses;
    TStringBuf imageRef;
    TStringBuf imageTag;

    // Format: [REGISTRY/]IMAGE[:TAG][@DIGEST], where REGISTRY is FQDN[:PORT].
    // Registry FQDN must has at least one "." or PORT.
    if (!StringSplitter(dockerImage).Split('/').Limit(2).TryCollectInto(&Registry, &imageRef) ||
        Registry.find_first_of(".:") == std::string::npos)
    {
        // Use main internal registry address.
        Registry = config->InternalRegistryAddress.value_or("");
        IsInternal = true;
        imageRef = dockerImage;
    } else if (std::ranges::find(internalRegistries, Registry) != internalRegistries.end()) {
        IsInternal = true;
    } else if (config->InternalRegistryRegex && NRe2::TRe2::FullMatch(Registry, *config->InternalRegistryRegex)) {
        IsInternal = true;
    }

    if (!StringSplitter(imageRef).Split('@').Limit(2).TryCollectInto(&imageTag, &Digest)) {
        imageTag = imageRef;
        Digest = "";
    }

    if (!StringSplitter(imageTag).Split(':').Limit(2).TryCollectInto(&Image, &Tag)) {
        Image = imageTag;
        if (Digest == "") {
            Tag = "latest";
        }
    }
}

std::string TDockerImageSpec::GetDockerImage() const
{
    TStringBuilder reference;

    reference.Preallocate(Registry.length() + Image.length() + Tag.length() + Digest.length() + 3);
    if (Registry != "") {
        reference.AppendString(Registry);
        reference.AppendChar('/');
    }
    reference.AppendString(Image);
    if (Tag != "") {
        reference.AppendChar(':');
        reference.AppendString(Tag);
    }
    if (Digest != "") {
        reference.AppendChar('@');
        reference.AppendString(Digest);
    }

    return reference.Flush();
}

////////////////////////////////////////////////////////////////////////////////

TDockerImageHint GetDockerImageHint(
    const NApi::NNative::IClientPtr& client,
    const TDockerImageSpec& dockerImage)
{
    try {
        auto tagsPath = TYPath::Join("//", dockerImage.Image, "/_tags");

        auto proxy = NObjectClient::CreateObjectServiceReadProxy(client, EMasterChannelKind::Follower);
        auto req = TYPathProxy::Get(tagsPath);
        auto rspOrError = WaitFor(proxy.Execute(req));

        if (!rspOrError.IsOK()) {
            THROW_ERROR_EXCEPTION("Failed to read tags from %Qv", tagsPath)
                .With(rspOrError);
        }

        auto rspTags = ConvertToNode(TYsonString(rspOrError.ValueOrThrow()->value()));
        if (!rspTags || rspTags->GetType() != ENodeType::Map) {
            THROW_ERROR_EXCEPTION("Tags document %Qv is not a map", tagsPath);
        }

        auto rspTag = rspTags->AsMap()->FindChild(dockerImage.Tag);
        if (!rspTag) {
            THROW_ERROR_EXCEPTION(
                "No tag %Qv in %Qv, available tags are %v",
                dockerImage.Tag,
                tagsPath,
                rspTags->AsMap()->GetKeys());
        }

        TDockerImageHint result;

        // Entries written by older registry versions carry no attributes.
        const auto& entryAttributes = rspTag->Attributes();
        if (auto env = entryAttributes.FindYson("env")) {
            result.Config.Env = ConvertTo<std::vector<std::string>>(env);
        }

        result.Layers = ConvertTo<std::vector<TRichYPath>>(rspTag);
        std::reverse(result.Layers.begin(), result.Layers.end());
        return result;
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION(
            "Failed to load docker image %v:%v",
            dockerImage.Image,
            dockerImage.Tag)
            .With(ex);
    }
}

////////////////////////////////////////////////////////////////////////////////

void AddSharedJobEnvironmentVariable(NProto::TUserJobSpec* jobSpec, TStringBuf name, TStringBuf value)
{
    jobSpec->add_environment(Format("%v=%v", name, value));
    for (auto& [_, sidecar] : *jobSpec->mutable_sidecars()) {
        (*sidecar.mutable_environment())[name] = value;
    }
}

void RestoreSidecarTemplateEnvironments(
    NProto::TUserJobSpec* jobSpec,
    const NScheduler::TUserJobSpec& config)
{
    for (auto& [_, sidecar] : *jobSpec->mutable_sidecars()) {
        if (!sidecar.environment().empty()) {
            continue;
        }

        const bool shareDiscoveryAddresses = config.ExtraEnvironment.contains(NScheduler::EExtraEnvironment::DiscoveryServerAddresses);
        for (const auto& pair : jobSpec->environment()) {
            auto [name, value] = ParseEnvironNameValuePair(pair);
            bool shared = name == "YT_OPERATION_ID" ||
                (name == "YT_JOB_DOCKER_IMAGE" && config.DockerImage) ||
                (name == "YT_DISCOVERY_ADDRESSES" && shareDiscoveryAddresses);
            if (shared && value) {
                (*sidecar.mutable_environment())[name] = *value;
            }
        }
    }
}

void GenerateDockerAuthFromToken(
    const NYTree::IMapNodePtr& secureVault,
    const std::string& authenticatedUser,
    NControllerAgent::NProto::TUserJobSpec* jobSpec)
{
    if (!secureVault) {
        return;
    }
    auto findEnv = [&] (const TStringBuf& key) -> std::optional<TString> {
        auto child = secureVault->FindChild(std::string(key));
        return child && child->GetType() == ENodeType::String ? std::optional(child->AsString()->GetValue()) : std::nullopt;
    };
    if (!findEnv(DockerAuthEnv)) {
        if (auto token = findEnv("YT_TOKEN")) {
            jobSpec->add_environment(Format("%s_%s={username=%Qs; password=%Qs}", SecureVaultEnvPrefix, DockerAuthEnv, authenticatedUser, *token));
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

bool IsStaticTableWithHunks(TInputTablePtr table)
{
    if (!table->Dynamic) {
        bool hunksPresent = AnyOf(table->Schema->Columns(), [] (const TColumnSchema& column) {
            return column.MaxInlineHunkSize();
        });
        if (hunksPresent) {
            return true;
        }
    }

    return false;
}

////////////////////////////////////////////////////////////////////////////////

bool HasJobUniquenessRequirements(
    const NScheduler::TOperationSpecBasePtr& operationSpec,
    const std::vector<NScheduler::TUserJobSpecPtr>& userJobSpecs)
{
    return operationSpec->FailOnJobRestart ||
        std::any_of(userJobSpecs.begin(), userJobSpecs.end(), [] (const auto& userJobSpec) {
            return userJobSpec->FailOnJobRestart;
        });
}

////////////////////////////////////////////////////////////////////////////////

bool HasNbdDiskRequest(const NScheduler::TUserJobSpecPtr& userJobSpec)
{
    if (!userJobSpec) {
        return false;
    }

    return std::ranges::any_of(
        userJobSpec->Volumes,
        [] (const auto& volume) {
            return volume.second->DiskRequest &&
                volume.second->DiskRequest->GetType() == NExecNode::EVolumeType::Nbd;
        });
}

bool HasNbdDiskRequests(const std::vector<NScheduler::TUserJobSpecPtr>& userJobSpecs)
{
    return std::ranges::any_of(
        userJobSpecs,
        [] (const auto& userJobSpec) {
            return HasNbdDiskRequest(userJobSpec);
        });
}

////////////////////////////////////////////////////////////////////////////////

template <class TTablePtr>
void FetchTableSchemas(
    const NApi::NNative::IClientPtr& client,
    const std::vector<TTablePtr>& tables)
{
    THashMap<TGuid, std::vector<TTablePtr>> schemaIdToTables;
    THashMap<TCellTag, std::vector<TGuid>> cellTagToSchemaIds;
    for (const auto& table : tables) {
        auto schemaId = table->SchemaId;
        schemaIdToTables[schemaId].push_back(table);
    }

    for (const auto& [schemaId, tablesWithIdenticalSchema] : schemaIdToTables) {
        YT_VERIFY(!tablesWithIdenticalSchema.empty());
        auto cellTag = tablesWithIdenticalSchema.front()->ExternalCellTag;
        cellTagToSchemaIds[cellTag].push_back(schemaId);
    }

    std::vector<TFuture<TObjectServiceProxy::TRspExecuteBatchPtr>> asyncResults;
    for (auto& [cellTag, schemaIds] : cellTagToSchemaIds) {
        auto proxy = CreateObjectServiceReadProxy(client, EMasterChannelKind::Follower, cellTag);
        auto batchReq = proxy.ExecuteBatch();

        // NB: Schemas can be accessed by ID without the use of transactions, thus no need to specify one here.
        for (const auto& schemaId : schemaIds) {
            auto table = schemaIdToTables[schemaId][0];
            auto req = TTableYPathProxy::Get(FromObjectId(schemaId));
            AddCellTagToSyncWith(req, table->ObjectId);

            req->Tag() = schemaId;
            batchReq->AddRequest(req);
        }

        asyncResults.push_back(batchReq->Invoke());
    }

    auto checkError = [] (const auto& error) {
        THROW_ERROR_EXCEPTION_IF_FAILED(error, "Error fetching table schemas");
    };

    auto result = WaitFor(AllSucceeded(asyncResults));
    checkError(result);

    for (const auto& batchRsp : result.Value()) {
        checkError(GetCumulativeError(batchRsp));
        for (const auto& rspOrError : batchRsp->GetResponses<TTableYPathProxy::TRspGet>()) {
            const auto& rsp = rspOrError.Value();
            auto schema = ConvertTo<TTableSchemaPtr>(TYsonString(rsp->value()));
            auto schemaId = std::any_cast<TGuid>(rsp->Tag());
            for (const auto& table : schemaIdToTables[schemaId]) {
                table->Schema = table->Path.GetVersionedReadOptions().ReadMode == EVersionedIOMode::LatestTimestamp
                    ? ToLatestTimestampSchema(schema)
                    : schema;
            }
        }
    }
}

template void FetchTableSchemas(
    const NNative::IClientPtr& client,
    const std::vector<TInputTablePtr>& tables);

template void FetchTableSchemas(
    const NNative::IClientPtr& client,
    const std::vector<TOutputTablePtr>& tables);

////////////////////////////////////////////////////////////////////////////////

bool IsBulkInsertAllowedForUser(
    TStringBuf authenticatedUser,
    const IClientPtr& client)
{
    TGetNodeOptions options;
    options.ReadFrom = EMasterChannelKind::Cache;
    options.Attributes = {"enable_bulk_insert"};

    // TODO(dgolear): Switch to std::string.
    TString path = "//sys/users/" + ToYPathLiteral(authenticatedUser);
    auto rspOrError = WaitFor(client->GetNode(path, options));
    THROW_ERROR_EXCEPTION_IF_FAILED(rspOrError, "Failed to check if bulk insert is enabled");
    auto rsp = ConvertTo<INodePtr>(rspOrError.Value());
    return rsp->Attributes().Get<bool>("enable_bulk_insert", false);
}

////////////////////////////////////////////////////////////////////////////////

bool HasCompressionDictionaries(
    const IAttributeDictionaryPtr& tableAttributes)
{
    // TODO(alexelexa, YT-20044): Support compression dictionaries remote copy.
    auto dictionaryCompressionNode =
        tableAttributes->Get<IMapNodePtr>("mount_config")->FindChild("value_dictionary_compression");
    if (dictionaryCompressionNode) {
        auto compressionDictionaryEnabled = dictionaryCompressionNode->AsMap()->FindChild("enable");
        return compressionDictionaryEnabled && compressionDictionaryEnabled->AsBoolean()->GetValue();
    }
    return false;
}

////////////////////////////////////////////////////////////////////////////////

bool IsInterruptionAbortReason(NScheduler::EAbortReason abortReason)
{
    return abortReason == NScheduler::EAbortReason::InterruptionTimeout ||
        abortReason == NScheduler::EAbortReason::InterruptionFailed ||
        abortReason == NScheduler::EAbortReason::InterruptionUnsupported;
}

////////////////////////////////////////////////////////////////////////////////

void AdjustSamplingFromConfig(const TOperationSpecBasePtr& spec, const TControllerAgentConfigPtr& config)
{
    spec->Sampling->MaxTotalSliceCount = spec->Sampling->MaxTotalSliceCount.value_or(config->MaxTotalSliceCount);
}

////////////////////////////////////////////////////////////////////////////////

TTableSchema::TSystemColumnOptions ControlAttributesToColumnOptions(
    const NFormats::TControlAttributesConfig& controlAttributes)
{
    return {
        .EnableTableIndex = controlAttributes.EnableTableIndex,
        .EnableRowIndex = controlAttributes.EnableRowIndex,
        .EnableRangeIndex = controlAttributes.EnableRangeIndex,
    };
}

////////////////////////////////////////////////////////////////////////////////

TYsonString MakeIntermediateTableWriterConfig(
    const TOperationSpecBasePtr& spec,
    bool fastIntermediateMediumEnabled)
{
    auto uploadReplicationFactor = spec->IntermediateDataReplicationFactor;
    auto minUploadReplicationFactor = spec->MinIntermediateDataReplicationFactor;
    auto directUploadNodeCount = spec->IntermediateDirectUploadNodeCount;

    auto tableWriterConfig = spec->FastIntermediateMediumTableWriterConfig;
    if (tableWriterConfig && fastIntermediateMediumEnabled) {
        uploadReplicationFactor = tableWriterConfig->UploadReplicationFactor;
        minUploadReplicationFactor = tableWriterConfig->MinUploadReplicationFactor;
        directUploadNodeCount = tableWriterConfig->DirectUploadNodeCount;
    }

    return BuildYsonStringFluently()
        .BeginMap()
            .Item("upload_replication_factor").Value(uploadReplicationFactor)
            .Item("min_upload_replication_factor").Value(minUploadReplicationFactor)
            .Item("populate_cache").Value(true)
            .Item("sync_on_close").Value(spec->IntermediateDataSyncOnClose)
            .DoIf(uploadReplicationFactor > 1, [&] (TFluentMap fluent) {
                // Set reduced rpc_timeout if replication_factor is greater than one.
                fluent.Item("node_rpc_timeout").Value(TDuration::Seconds(120));
            })
            .OptionalItem("direct_upload_node_count", directUploadNodeCount)
            .Item("enable_large_columnar_statistics").Value(false)
        .EndMap();
}

////////////////////////////////////////////////////////////////////////////////

void ValidateDynamicTableOutputChunkConstraints(NChunkClient::TInputChunkPtr chunk, i64 maxChunkSize, i64 maxBlockSize)
{
    if (IsTableChunkFormatVersioned(chunk->GetChunkFormat())) {
        return;
    }

    if (auto chunkMaxBlockSize = chunk->GetMaxBlockSize(); chunkMaxBlockSize > maxBlockSize) {
        THROW_ERROR_EXCEPTION("Cannot attach output chunk to a dynamic table since it has too large block size")
            .With("chunk_max_block_size", chunkMaxBlockSize)
            .With("max_unversioned_block_size", maxBlockSize);
        }

    if (auto chunkCompressedDataSize = chunk->GetCompressedDataSize(); chunkCompressedDataSize > maxChunkSize) {
        THROW_ERROR_EXCEPTION("Cannot attach output chunk to a dynamic table since it is too large")
            .With("chunk_compressed_data_size", chunkCompressedDataSize)
            .With("max_unversioned_chunk_size", maxChunkSize);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NControllerAgent::NControllers
