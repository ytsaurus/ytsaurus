#pragma once

#include "data_flow_graph.h"
#include "private.h"

#include <yt/yt/ytlib/chunk_client/helpers.h>

#include <yt/yt/ytlib/chunk_pools/chunk_stripe_key.h>

#include <yt/yt/ytlib/table_client/helpers.h>

namespace NYT::NControllerAgent::NControllers {

////////////////////////////////////////////////////////////////////////////////

constexpr auto SampleChunkIdCount = 10;

////////////////////////////////////////////////////////////////////////////////

NChunkPools::TBoundaryKeys BuildBoundaryKeysFromOutputResult(
    const NControllerAgent::NProto::TOutputResult& boundaryKeys,
    const TOutputStreamDescriptorPtr& outputTable,
    const NTableClient::TRowBufferPtr& rowBuffer);

////////////////////////////////////////////////////////////////////////////////

NChunkClient::TDataSourceDirectoryPtr BuildDataSourceDirectoryFromInputTables(const std::vector<TInputTablePtr>& inputTables);
NChunkClient::TDataSinkDirectoryPtr BuildDataSinkDirectoryFromOutputTables(const std::vector<TOutputTablePtr>& outputTables);

NChunkClient::TDataSinkDirectoryPtr BuildDataSinkDirectoryWithAutoMerge(
    const std::vector<TOutputTablePtr>& outputTables,
    const std::vector<bool>& autoMergeEnabled,
    const std::optional<std::string>& intermediateAccountName);

NChunkClient::TDataSink BuildDataSinkFromOutputTable(const TOutputTablePtr& outputTable);

std::vector<TInputStreamDescriptorPtr> BuildInputStreamDescriptorsFromOutputStreamDescriptors(
    const std::vector<TOutputStreamDescriptorPtr>& outputStreamDescriptors);

////////////////////////////////////////////////////////////////////////////////

class TControllerFeatures
{
public:
    void AddTag(const std::string& name, auto value);
    void AddSingular(TStringBuf name, double value);
    void AddSingular(const std::string& name, const NYTree::INodePtr& node);
    void AddCounted(TStringBuf name, double value);
    void CalculateJobStatisticsAverage();

private:
    THashMap<std::string, NYson::TYsonString> Tags_;
    THashMap<std::string, double> Features_;

    friend void Serialize(const TControllerFeatures& features, NYson::IYsonConsumer* consumer);
};

void Serialize(const TControllerFeatures& features, NYson::IYsonConsumer* consumer);

////////////////////////////////////////////////////////////////////////////////

NTableClient::TTableReaderOptionsPtr CreateTableReaderOptions(const NScheduler::TJobIOConfigPtr& ioConfig);

////////////////////////////////////////////////////////////////////////////////

void UpdateAggregatedJobStatistics(
    TAggregatedJobStatistics& targetStatistics,
    const TJobStatisticsTags& tags,
    const TStatistics& jobStatistics,
    const TStatistics& controllerStatistics,
    int customStatisticsLimit,
    bool* isLimitExceeded);

void SafeUpdateAggregatedJobStatistics(
    ITaskHost* taskHost,
    TAggregatedJobStatistics& targetStatistics,
    const TJobStatisticsTags& tags,
    const TStatistics& jobStatistics,
    const TStatistics& controllerStatistics,
    int customStatisticsLimit,
    bool* isLimitExceeded);

////////////////////////////////////////////////////////////////////////////////

struct TDockerImageSpec
{
    std::string Registry;
    std::string Image;
    std::string Tag;
    std::string Digest;

    bool IsInternal = false;

    TDockerImageSpec(const std::string& dockerImage, const TDockerRegistryConfigPtr& config);
    std::string GetDockerImage() const;
};

////////////////////////////////////////////////////////////////////////////////

struct TDockerImageConfig
{
    std::vector<std::string> Env;
};

////////////////////////////////////////////////////////////////////////////////

struct TDockerImageHint
{
    std::vector<NYPath::TRichYPath> Layers;
    TDockerImageConfig Config;
};

////////////////////////////////////////////////////////////////////////////////

// Reads an internal docker image's _tags document and returns the hint
// published by the docker registry: the base layers and, when published
// as node attributes, the image config (ENV).
// Throws on any failure.
TDockerImageHint GetDockerImageHint(
    const NApi::NNative::IClientPtr& client,
    const TDockerImageSpec& dockerImage);

void AddSharedJobEnvironmentVariable(
    NControllerAgent::NProto::TUserJobSpec* jobSpec,
    TStringBuf name,
    TStringBuf value);

void RestoreSidecarTemplateEnvironments(
    NControllerAgent::NProto::TUserJobSpec* jobSpec,
    const NScheduler::TUserJobSpec& config);

void GenerateDockerAuthFromToken(
    const NYTree::IMapNodePtr& secureVault,
    const std::string& authenticatedUser,
    NControllerAgent::NProto::TUserJobSpec* jobSpec);

////////////////////////////////////////////////////////////////////////////////

bool IsStaticTableWithHunks(TInputTablePtr table);

////////////////////////////////////////////////////////////////////////////////

bool HasJobUniquenessRequirements(
    const NScheduler::TOperationSpecBasePtr& operationSpec,
    const std::vector<NScheduler::TUserJobSpecPtr>& userJobSpecs);

////////////////////////////////////////////////////////////////////////////////

bool HasNbdDiskRequest(const NScheduler::TUserJobSpecPtr& userJobSpec);

bool HasNbdDiskRequests(const std::vector<NScheduler::TUserJobSpecPtr>& userJobSpecs);

////////////////////////////////////////////////////////////////////////////////

template <class TTablePtr>
void FetchTableSchemas(
    const NApi::NNative::IClientPtr& client,
    const std::vector<TTablePtr>& tables);

////////////////////////////////////////////////////////////////////////////////

bool IsBulkInsertAllowedForUser(
    TStringBuf authenticatedUser,
    const NApi::IClientPtr& client);

////////////////////////////////////////////////////////////////////////////////

bool HasCompressionDictionaries(
    const NYTree::IAttributeDictionaryPtr& tableAttributes);

////////////////////////////////////////////////////////////////////////////////

bool IsInterruptionAbortReason(NScheduler::EAbortReason abortReason);

////////////////////////////////////////////////////////////////////////////////

void AdjustSamplingFromConfig(const TOperationSpecBasePtr& spec, const TControllerAgentConfigPtr& config);

////////////////////////////////////////////////////////////////////////////////

NTableClient::TTableSchema::TSystemColumnOptions ControlAttributesToColumnOptions(const NFormats::TControlAttributesConfig& controlAttributes);

////////////////////////////////////////////////////////////////////////////////

NYson::TYsonString MakeIntermediateTableWriterConfig(
    const TOperationSpecBasePtr& spec,
    bool fastIntermediateMediumEnabled);

////////////////////////////////////////////////////////////////////////////////

void ValidateDynamicTableOutputChunkConstraints(NChunkClient::TInputChunkPtr chunk, i64 maxChunkSize, i64 maxBlockSize);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NControllerAgent::NControllers

#define HELPERS_INL_H
#include "helpers-inl.h"
#undef HELPERS_INL_H
