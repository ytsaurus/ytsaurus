#include "partition_tables.h"

#include "client.h"
#include "config.h"
#include "connection.h"

#include <yt/yt/ytlib/chunk_client/combine_data_slices.h>
#include <yt/yt/ytlib/chunk_client/data_slice.h>
#include <yt/yt/ytlib/chunk_client/data_slice_descriptor.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>
#include <yt/yt/ytlib/chunk_client/input_chunk_slice.h>

#include <yt/yt/ytlib/chunk_pools/chunk_pool.h>
#include <yt/yt/ytlib/chunk_pools/chunk_pool_factory.h>
#include <yt/yt/ytlib/chunk_pools/chunk_stripe.h>

#include <yt/yt/ytlib/node_tracker_client/node_directory_builder.h>

#include <yt/yt/ytlib/table_client/proto/table_partition_cookie.pb.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/chunk_slice_fetcher.h>
#include <yt/yt/ytlib/table_client/columnar_statistics_fetcher.h>
#include <yt/yt/ytlib/table_client/helpers.h>
#include <yt/yt/ytlib/table_client/table_row_range_index.h>

#include <yt/yt/client/chunk_client/config.h>
#include <yt/yt/client/chunk_client/helpers.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/client/object_client/public.h>

#include <yt/yt/client/signature/generator.h>

#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/ytree/permission.h>

#include <library/cpp/iterator/enumerate.h>
#include <library/cpp/iterator/zip.h>

#include <util/generic/hash.h>

#include <algorithm>
#include <ranges>

namespace NYT::NApi::NNative {

using namespace NChunkClient;
using namespace NChunkPools;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NYPath;

using NChunkClient::NProto::TChunkSpec;

//! Filter connection node directory leaving node descriptors only for this partition chunks.
//! Used to minimize size of NodeDirectory that will be serialized in cookie.
static void FillPartitionNodeDirectory(
    const NNodeTrackerClient::TNodeDirectoryPtr& connectionNodeDirectory,
    const std::vector<std::vector<TDataSliceDescriptor>>& slicesByTable,
    NNodeTrackerClient::NProto::TNodeDirectory* protoPartitionDirectory)
{
    NNodeTrackerClient::TNodeDirectoryBuilder nodeDirectoryBuilder(connectionNodeDirectory, protoPartitionDirectory);
    for (const auto& slices : slicesByTable) {
        for (const auto& slice : slices) {
            for (const auto& chunkSpec : slice.ChunkSpecs) {
                auto replicas = NChunkClient::GetReplicasFromChunkSpec(chunkSpec);
                nodeDirectoryBuilder.Add(replicas);
            }
        }
    }
}

static NTableClient::NProto::TTablePartitionCookie GetTablePartitionCookie(
    const TDataSourceDirectoryPtr& dataSourceDirectory,
    const NNodeTrackerClient::TNodeDirectoryPtr& connectionNodeDirectory,
    const std::vector<std::vector<TDataSliceDescriptor>>& slicesByTable)
{
    NTableClient::NProto::TTablePartitionCookie protoCookie;
    ToProto(protoCookie.mutable_data_source_directory(), dataSourceDirectory);

    for (const auto& slices : slicesByTable) {
        auto* tableInputSpec = protoCookie.add_table_input_specs();
        ToProto(
            tableInputSpec->mutable_chunk_specs(),
            tableInputSpec->mutable_chunk_spec_count_per_data_slice(),
            tableInputSpec->mutable_virtual_row_index_per_data_slice(),
            slices);
    }

    if (connectionNodeDirectory) {
        FillPartitionNodeDirectory(connectionNodeDirectory, slicesByTable, protoCookie.mutable_node_directory());
    }

    return protoCookie;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

std::optional<TReadRange> GetCoveringRowRange(const TRichYPath& path, const std::vector<TReadRange>& ranges)
{
    std::vector<const TReadRange*> nonemptyRanges;
    nonemptyRanges.reserve(ranges.size());
    for (const auto& [rangeIndex, range] : SEnumerate(ranges)) {
        for (const auto* limit : {&range.LowerLimit(), &range.UpperLimit()}) {
            if (!limit->IsTrivial() &&
                (limit->GetSelectorCount() != 1 || limit->GetRowIndex().value_or(-1) < 0))
            {
                THROW_ERROR_EXCEPTION("Expected a nonnegative row index in table read limit")
                    .With("path", path.GetPath())
                    .With("range_index", rangeIndex);
            }
        }

        i64 lower = range.LowerLimit().GetRowIndex().value_or(0);
        auto upper = range.UpperLimit().GetRowIndex();
        if (!upper || lower < *upper) {
            nonemptyRanges.push_back(&range);
        }
    }

    if (nonemptyRanges.empty()) {
        return std::nullopt;
    }
    std::ranges::sort(nonemptyRanges, {}, [] (const TReadRange* range) {
        return range->LowerLimit().GetRowIndex().value_or(0);
    });

    auto coveringRange = *nonemptyRanges.front();
    for (const auto* range : nonemptyRanges | std::views::drop(1)) {
        auto coveringUpper = coveringRange.UpperLimit().GetRowIndex();
        if (!coveringUpper) {
            break;
        }

        i64 lower = range->LowerLimit().GetRowIndex().value_or(0);
        // TODO(achains): Support fetching disjoint row ranges without fetching the chunks between them.
        if (lower > *coveringUpper) {
            THROW_ERROR_EXCEPTION("Row ranges for a single input path must form a contiguous interval")
                .With("path", path.GetPath())
                .With("gap_lower_row_index", *coveringUpper)
                .With("gap_upper_row_index", lower);
        }

        auto upper = range->UpperLimit().GetRowIndex();
        if (!upper || *upper > *coveringUpper) {
            coveringRange.UpperLimit() = range->UpperLimit();
        }
    }
    return coveringRange;
}

class TProjectedTableSlices
{
public:
    TProjectedTableSlices(const std::vector<TChunkSpec>& specs, const TDataSourcePtr& source);

    ssize_t GetChunkSpecCount(const TReadRange& range) const;

    void FetchColumnarStatistics(
        const IClientPtr& client,
        const std::vector<TReadRange>& ranges,
        const TFetcherConfigPtr& fetcherConfig,
        const NLogging::TLogger& logger);

    std::vector<TDataSliceDescriptor> MakeDescriptors(
        const TReadRange& range,
        TChunkStripeStatistics* statistics);

private:
    const std::vector<TChunkSpec>& Specs_;
    const TTableRowRangeIndex Index_;
    const TDataSourcePtr Source_;
    const TComparator Comparator_;
    const TRowBufferPtr RowBuffer_ = New<TRowBuffer>();
    THashMap<ssize_t, TInputChunkSlicePtr> Slices_;

    std::vector<TTableChunkRowRange> GetChunkRanges(const TReadRange& range) const;
    const TInputChunkSlicePtr& GetBaseSlice(ssize_t specIndex);
};

TProjectedTableSlices::TProjectedTableSlices(const std::vector<TChunkSpec>& specs, const TDataSourcePtr& source)
    : Specs_(specs)
    , Index_(specs)
    , Source_(source)
    , Comparator_(source->Schema()->ToComparator())
{ }

ssize_t TProjectedTableSlices::GetChunkSpecCount(const TReadRange& range) const
{
    return Index_.GetChunkCount(
        range.LowerLimit().GetRowIndex().value_or(0),
        range.UpperLimit().GetRowIndex());
}

std::vector<TTableChunkRowRange> TProjectedTableSlices::GetChunkRanges(const TReadRange& range) const
{
    return Index_.Slice(
        range.LowerLimit().GetRowIndex().value_or(0),
        range.UpperLimit().GetRowIndex());
}

const TInputChunkSlicePtr& TProjectedTableSlices::GetBaseSlice(ssize_t specIndex)
{
    auto& slice = Slices_[specIndex];
    if (!slice) {
        auto chunk = New<TInputChunk>(Specs_[specIndex], Comparator_.GetLength());
        slice = CreateInputChunkSlice(chunk, RowBuffer_, Comparator_);
    }
    return slice;
}

void TProjectedTableSlices::FetchColumnarStatistics(
    const IClientPtr& client,
    const std::vector<TReadRange>& ranges,
    const TFetcherConfigPtr& fetcherConfig,
    const NLogging::TLogger& logger)
{
    const auto& columns = Source_->Columns();
    if (!columns) {
        return;
    }

    auto stableNames = MapNamesToStableNames(*Source_->Schema(), *columns, NonexistentColumnName);
    auto fetcher = New<TColumnarStatisticsFetcher>(
        GetCurrentInvoker(),
        client,
        TColumnarStatisticsFetcher::TOptions{
            .Config = fetcherConfig ? fetcherConfig : New<TFetcherConfig>(),
            .NodeDirectory = client->GetNativeConnection()->GetNodeDirectory(),
            .EnableEarlyFinish = true,
            .Logger = logger,
        });
    for (const auto& range : ranges) {
        for (const auto& fragment : GetChunkRanges(range)) {
            fetcher->AddChunk(GetBaseSlice(fragment.ChunkSpecIndex)->GetInputChunk(), stableNames);
        }
    }
    if (fetcher->GetChunkCount() > 0) {
        WaitFor(fetcher->Fetch())
            .ThrowOnError();
        fetcher->ApplyColumnSelectivityFactors();
    }
}

std::vector<TDataSliceDescriptor> TProjectedTableSlices::MakeDescriptors(
    const TReadRange& range,
    TChunkStripeStatistics* statistics)
{
    auto fragments = GetChunkRanges(range);
    std::vector<TDataSliceDescriptor> descriptors;
    descriptors.reserve(fragments.size());
    for (const auto& fragment : fragments) {
        auto slice = fragment.CreateChunkSlice(*GetBaseSlice(fragment.ChunkSpecIndex));
        auto& descriptor = descriptors.emplace_back();
        auto& spec = descriptor.ChunkSpecs.emplace_back();
        ToProto(&spec, slice, Comparator_, EDataSourceType::UnversionedTable);
        spec.set_table_index(0);
        spec.set_range_index(0);
        *statistics += TChunkStripeStatistics{
            .ChunkCount = 1,
            .DataWeight = slice->GetDataWeight(),
            .RowCount = slice->GetRowCount(),
            .ValueCount = slice->GetValueCount(),
            .MaxBlockSize = slice->GetMaxBlockSize(),
            .CompressedDataSize = slice->GetCompressedDataSize(),
        };
    }
    return descriptors;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TMultiTablePartitioner::TMultiTablePartitioner(
    IClientPtr client,
    std::vector<TRichYPath> paths,
    TPartitionTablesOptions options,
    bool usePrecomputedInputSizeInPartitionTables,
    std::string user,
    NLogging::TLogger logger)
    : Client_(std::move(client))
    , Paths_(std::move(paths))
    , Options_(std::move(options))
    , UsePrecomputedInputSizeInPartitionTables_(usePrecomputedInputSizeInPartitionTables)
    , User_(std::move(user))
    , Logger(std::move(logger))
{
    if (Options_.MaxPartitionCount && *Options_.MaxPartitionCount <= 0) {
        THROW_ERROR_EXCEPTION("Maximum partition count must be positive, got %v",
            *Options_.MaxPartitionCount);
    }

    if (!Options_.DataWeightPerPartition && !Options_.CompressedDataSizePerPartition) {
        if (!Options_.EnableCookies) {
            THROW_ERROR_EXCEPTION("Must specify either DataWeightPerPartition or CompressedDataSizePerPartition");
        }
    } else if (Options_.PartitionMode == ETablePartitionMode::Sorted) {
        THROW_ERROR_EXCEPTION("Sorted partitioning is not supported yet");
    }
}

TMultiTablePartitions TMultiTablePartitioner::PartitionTables()
{
    YT_TLOG_INFO("Partitioning tables")
        .With("DataWeightPerPartition", Options_.DataWeightPerPartition)
        .With("CompressedDataSizePerPartition", Options_.CompressedDataSizePerPartition)
        .With("MaxPartitionCount", Options_.MaxPartitionCount)
        .With("AdjustDataWeightPerPartition", Options_.AdjustDataWeightPerPartition);

    if (!Options_.DataWeightPerPartition && !Options_.CompressedDataSizePerPartition) {
        return PartitionByRowRanges();
    }

    // COMPAT(godgiven): When removing the rollout flag, drop the legacy path
    // and keep collecting input before initializing the pool.
    if (!UsePrecomputedInputSizeInPartitionTables_) {
        InitializeChunkPool();
    }

    CollectInput();

    if (UsePrecomputedInputSizeInPartitionTables_) {
        // The unordered pool caches its target in the constructor.
        InitializeChunkPool();
        for (auto& dataSlice : InputDataSlices_) {
            ChunkPool_->Add(New<TChunkStripe>(std::move(dataSlice)));
        }
        InputDataSlices_.clear();
    }

    YT_TLOG_INFO("Finishing chunk pool");
    ChunkPool_->Finish();

    BuildPartitions();

    return Partitions_;
}

void TMultiTablePartitioner::InitializeChunkPool()
{
    ChunkPool_ = CreateChunkPool(
        Options_.PartitionMode,
        Options_.DataWeightPerPartition,
        Options_.CompressedDataSizePerPartition,
        Options_.AdjustDataWeightPerPartition ? Options_.MaxPartitionCount : std::nullopt,
        InputDataWeight_,
        InputCompressedDataSize_,
        Logger);
}

void TMultiTablePartitioner::CollectInput()
{
    YT_TLOG_INFO("Collecting input")
        .With("TableCount", Paths_.size());

    int totalChunkCount = 0;

    std::vector<TInputTable> inputTables;

    auto columnarStatisticsFetcher = New<TColumnarStatisticsFetcher>(
        CreateSerializedInvoker(GetCurrentInvoker()),
        Client_,
        TColumnarStatisticsFetcher::TOptions{
            .Config = Options_.FetcherConfig,
            .NodeDirectory = Client_->GetNativeConnection()->GetNodeDirectory(),
            .EnableEarlyFinish = true,
            .Logger = Logger,
        });

    NNodeTrackerClient::TNodeDirectoryPtr inputTableNodeDirectory = nullptr;
    if (Options_.EnableCookies && Options_.FetchCookieNodeDescriptors) {
        // Populate connection node directory with partition node descriptors.
        inputTableNodeDirectory = Client_->GetNativeConnection()->GetNodeDirectory();
    }

    for (const auto& [tableIndex, path] : SEnumerate(Paths_)) {
        auto transactionId = path.GetTransactionId();

        // TODO(galtsev): make these requests asynchronously; see https://a.yandex-team.ru/review/2564596/details#comment-3570976
        auto inputTableInfo = CollectInputTableInfo(
            path,
            Client_,
            inputTableNodeDirectory,
            Options_.FetchChunkSpecConfig,
            transactionId
                ? *transactionId
                : Options_.TransactionId,
            {
                TProtoExtensionTag<NTableClient::NProto::TBoundaryKeysExt>::Value,
                TProtoExtensionTag<NTableClient::NProto::THeavyColumnStatisticsExt>::Value,
            },
            TGetUserObjectBasicAttributesOptions{
                .OmitInaccessibleRows = Options_.OmitInaccessibleRows,
            },
            Logger);

        YT_TLOG_DEBUG("Input chunks fetched")
            .With("TableIndex", tableIndex)
            .With("Path", path)
            .With("Schema", inputTableInfo.Schema)
            .With("ChunkCount", inputTableInfo.Chunks.size());

        auto& dataSources = DataSourceDirectory_->DataSources();
        YT_VERIFY(tableIndex == std::ssize(dataSources));
        dataSources.push_back(MakeDataSource(
            path,
            inputTableInfo.Schema,
            inputTableInfo.Dynamic,
            std::move(inputTableInfo.RlsReadSpec)));

        if (path.GetColumns()) {
            auto stableColumnNames = MapNamesToStableNames(*inputTableInfo.Schema, *path.GetColumns(), NonexistentColumnName);
            for (const auto& inputChunk : inputTableInfo.Chunks) {
                columnarStatisticsFetcher->AddChunk(inputChunk, stableColumnNames);
            }
        }

        if (inputTableInfo.Dynamic && !inputTableInfo.Schema->IsSorted()) {
            FixLimitsInOrderedDynamicStore(tableIndex, inputTableInfo.Chunks);
        }

        totalChunkCount += inputTableInfo.Chunks.size();
        inputTables.emplace_back(TInputTable{std::move(inputTableInfo.Chunks), static_cast<int>(tableIndex)});
    }

    if (columnarStatisticsFetcher->GetChunkCount() > 0) {
        YT_TLOG_INFO("Fetching chunk columnar statistics for tables with column selectors")
            .With("ChunkCount", columnarStatisticsFetcher->GetChunkCount());
        WaitFor(columnarStatisticsFetcher->Fetch())
            .ThrowOnError();
        YT_TLOG_INFO("Columnar statistics fetched");
        columnarStatisticsFetcher->ApplyColumnSelectivityFactors();
    }

    YT_VERIFY(IsDataSourcesReady());

    for (const auto& inputTable : inputTables) {
        YT_TLOG_DEBUG("Fetching chunks")
            .With("Path", Paths_[inputTable.TableIndex]);

        const auto& dataSource = DataSourceDirectory_->DataSources()[inputTable.TableIndex];

        if (dataSource->GetType() == EDataSourceType::VersionedTable) {
            PrepareVersionedSliceFetcher(inputTable);
        } else {
            AddUnversionedDataSlices(inputTable);
        }
    }

    FetchVersionedDataSlices();

    YT_TLOG_INFO("Input collected")
        .With("TotalChunkCount", totalChunkCount);
}

void TMultiTablePartitioner::BuildPartitions()
{
    YT_TLOG_INFO("Building partitions");

    YT_VERIFY(ChunkPool_);
    YT_VERIFY(IsDataSourcesReady());

    std::vector<TOutputCookie> cookies;
    if (Options_.PartitionMode == ETablePartitionMode::Ordered) {
        auto orderedOutput = DynamicPointerCast<IChunkPoolOutputWithOrderedCookies>(ChunkPool_);
        YT_VERIFY(orderedOutput);
        cookies = orderedOutput->GetOutputCookiesInOrder();
    } else {
        for (auto cookie = ChunkPool_->Extract(); cookie != IChunkPoolOutput::NullCookie; cookie = ChunkPool_->Extract()) {
            cookies.push_back(cookie);
        }
    }

    for (const auto& cookie : cookies) {
        if (Options_.MaxPartitionCount && std::ssize(Partitions_.Partitions) >= *Options_.MaxPartitionCount) {
            // Note: YQL tests check this error message, but they are not run automatically on commits.
            // If you change the message, please change the tests after deployment.
            // See eg. https://a.yandex-team.ru/arcadia/commit/9c13476686afd16f47ad22838809d17ebd6b9594
            THROW_ERROR_EXCEPTION("Maximum partition count exceeded")
                .With("limit", *Options_.MaxPartitionCount);
        }

        auto chunkStripeList = ChunkPool_->GetStripeList(cookie);
        auto slicesByTable = ConvertChunkStripeListIntoDataSliceDescriptors(chunkStripeList);

        Partitions_.Partitions.push_back(TMultiTablePartition{
            .TableRanges = CombineDataSlices(DataSourceDirectory_, slicesByTable, Paths_),
            .AggregateStatistics = chunkStripeList->GetAggregateStatistics()});
        if (Options_.EnableCookies) {
            Partitions_.Partitions.back().Cookie = MakePartitionCookie(DataSourceDirectory_, slicesByTable);
        }
    }

    YT_TLOG_INFO("Partitions built")
        .With("PartitionCount", Partitions_.Partitions.size());
}

TMultiTablePartitions TMultiTablePartitioner::PartitionByRowRanges()
{
    if (Options_.PartitionMode != ETablePartitionMode::Ordered &&
        Options_.PartitionMode != ETablePartitionMode::Unordered)
    {
        THROW_ERROR_EXCEPTION("Partitioning by row ranges requires ordered or unordered mode")
            .With("partition_mode", Options_.PartitionMode);
    }
    if (Options_.EnableKeyGuarantee) {
        THROW_ERROR_EXCEPTION("Partitioning by row ranges does not support key guarantee");
    }

    const auto connection = Client_->GetNativeConnection();
    const auto config = connection->GetConfig();
    int maxPartitionCount = config->MaxTableRowRangePartitionCount;
    if (Options_.MaxPartitionCount) {
        maxPartitionCount = std::min(maxPartitionCount, *Options_.MaxPartitionCount);
    }

    auto emptyPaths = Paths_;
    for (auto& path : emptyPaths) {
        path.SetRanges({});
    }

    TMultiTablePartitions result;
    i64 remainingChunkSpecs = config->MaxChunkSpecsPerTableRowRangePartitionRequest;
    for (const auto& [pathIndex, path] : SEnumerate(Paths_)) {
        auto pathLogger = Logger.WithTag("Path", path.GetPath());
        TUserObject userObject(path, path.GetTransactionId());
        GetUserObjectBasicAttributes(
            Client_,
            {&userObject},
            Options_.TransactionId,
            pathLogger,
            NYTree::EPermission::Read,
            TGetUserObjectBasicAttributesOptions{.OmitInaccessibleRows = Options_.OmitInaccessibleRows});

        auto attributes = FetchInputTableAttributes(Client_, userObject, Logger);
        if (attributes.Dynamic) {
            THROW_ERROR_EXCEPTION("Partitioning by row ranges requires a static table")
                .With("path", path.GetPath());
        }

        const auto& schema = attributes.Schema;
        auto ranges = path.GetNewRanges(schema->ToComparator(), schema->GetKeyColumnTypes());
        if (ranges.empty()) {
            continue;
        }
        i64 partitionCount = std::ssize(result.Partitions) + std::ssize(ranges);
        if (partitionCount > maxPartitionCount) {
            THROW_ERROR_EXCEPTION("Maximum partition count exceeded")
                .With("limit", maxPartitionCount)
                .With("partition_count", partitionCount);
        }

        auto coveringRange = GetCoveringRowRange(path, ranges);
        std::vector<TChunkSpec> specs;
        if (coveringRange && attributes.ChunkCount > 0) {
            specs = FetchInputTableChunkSpecs(
                Client_,
                connection->GetNodeDirectory(),
                userObject,
                attributes,
                {*coveringRange},
                Options_.FetchChunkSpecConfig,
                {
                    TProtoExtensionTag<NTableClient::NProto::TBoundaryKeysExt>::Value,
                    TProtoExtensionTag<NTableClient::NProto::THeavyColumnStatisticsExt>::Value,
                },
                Logger);
        }

        auto source = MakeDataSource(
            path,
            schema,
            /*dynamic*/ false,
            TRlsReadSpec::BuildFromRowLevelAclAndTableSchema(schema, userObject.RowLevelAcl, User_, pathLogger));
        auto directory = New<TDataSourceDirectory>();
        directory->DataSources().push_back(source);
        TProjectedTableSlices slices(specs, source);
        for (const auto& [rangeIndex, range] : SEnumerate(ranges)) {
            ssize_t chunkSpecCount = slices.GetChunkSpecCount(range);
            if (chunkSpecCount > remainingChunkSpecs) {
                THROW_ERROR_EXCEPTION("Total number of chunk specs in table partition cookies exceeds the limit")
                    .With("limit", config->MaxChunkSpecsPerTableRowRangePartitionRequest)
                    .With("remaining_chunk_spec_count", remainingChunkSpecs)
                    .With("range_chunk_spec_count", chunkSpecCount)
                    .With("path", path.GetPath())
                    .With("path_index", pathIndex)
                    .With("range_index", rangeIndex);
            }
            remainingChunkSpecs -= chunkSpecCount;
        }

        slices.FetchColumnarStatistics(Client_, ranges, Options_.FetcherConfig, pathLogger);
        for (const auto& range : ranges) {
            auto& partition = result.Partitions.emplace_back();
            std::vector<std::vector<TDataSliceDescriptor>> slicesByTable;
            slicesByTable.push_back(slices.MakeDescriptors(range, &partition.AggregateStatistics));
            partition.Cookie = MakePartitionCookie(directory, slicesByTable);
            partition.TableRanges = emptyPaths;
            partition.TableRanges[pathIndex].SetRanges({range});
        }
    }
    return result;
}

TTablePartitionCookiePtr TMultiTablePartitioner::MakePartitionCookie(
    const TDataSourceDirectoryPtr& dataSourceDirectory,
    const std::vector<std::vector<TDataSliceDescriptor>>& slicesByTable) const
{
    const auto& connection = Client_->GetNativeConnection();
    auto nodeDirectory = Options_.FetchCookieNodeDescriptors ? connection->GetNodeDirectory() : nullptr;
    auto cookie = GetTablePartitionCookie(dataSourceDirectory, nodeDirectory, slicesByTable);
    cookie.set_user(User_);
    cookie.set_partition_mode(static_cast<int>(Options_.PartitionMode));
    auto serializedCookie = SerializeProtoToString(cookie);
    auto signature = connection->GetSignatureGenerator()->Sign(std::move(serializedCookie));
    return TTablePartitionCookiePtr(std::move(signature));
}

bool TMultiTablePartitioner::IsDataSourcesReady()
{
    YT_VERIFY(DataSourceDirectory_->DataSources().size() <= Paths_.size());

    return DataSourceDirectory_->DataSources().size() == Paths_.size();
}

TDataSourcePtr TMultiTablePartitioner::MakeDataSource(
    const TRichYPath& path,
    const TTableSchemaPtr& schema,
    bool dynamic,
    std::optional<TRlsReadSpec> rlsReadSpec)
{
    TDataSourcePtr dataSource;
    if (dynamic && schema->IsSorted()) {
        dataSource = MakeVersionedDataSource(
            path.GetPath(),
            schema,
            path.GetColumns(),
            /*omittedInaccessibleColumns*/ {},
            path.GetTimestamp().value_or(NTransactionClient::AsyncLastCommittedTimestamp));
    } else {
        dataSource = MakeUnversionedDataSource(
            path.GetPath(),
            schema,
            path.GetColumns(),
            /*omittedInaccessibleColumns*/ {});
    }
    dataSource->SetRlsReadSpec(std::move(rlsReadSpec));
    return dataSource;
}

std::vector<std::vector<TDataSliceDescriptor>> TMultiTablePartitioner::ConvertChunkStripeListIntoDataSliceDescriptors(
    const TChunkStripeListPtr& chunkStripeList)
{
    YT_VERIFY(IsDataSourcesReady());

    std::vector<std::vector<TDataSliceDescriptor>> slicesByTable(DataSourceDirectory_->DataSources().size());

    for (auto chunkStripe : chunkStripeList->Stripes()) {
        for (auto dataSlice : chunkStripe->DataSlices()) {
            auto tableIndex = dataSlice->GetInputStreamIndex();
            const auto& comparator = GetComparator(tableIndex);
            YT_VERIFY(tableIndex < std::ssize(slicesByTable));
            auto& dataSliceDescriptor = slicesByTable[tableIndex].emplace_back();
            for (auto chunkSlice : dataSlice->ChunkSlices) {
                auto& chunkSpec = dataSliceDescriptor.ChunkSpecs.emplace_back();

                ToProto(&chunkSpec, chunkSlice, comparator, dataSlice->Type);
            }
        }
    }

    return slicesByTable;
}

void TMultiTablePartitioner::AddDataSlice(int tableIndex, TDataSlicePtr dataSlice)
{
    dataSlice->SetInputStreamIndex(tableIndex);
    if (!UsePrecomputedInputSizeInPartitionTables_) {
        ChunkPool_->Add(New<TChunkStripe>(std::move(dataSlice)));
        return;
    }

    InputDataWeight_ += dataSlice->GetDataWeight();
    InputCompressedDataSize_ += dataSlice->GetCompressedDataSize();
    InputDataSlices_.push_back(std::move(dataSlice));
}

struct TMultiTablePartitionerTag
{ };

void TMultiTablePartitioner::PrepareVersionedSliceFetcher(const TInputTable& inputTable)
{
    const auto& [inputChunks, tableIndex] = inputTable;
    const auto& comparator = GetComparator(tableIndex);
    if (Options_.CompressedDataSizePerPartition) {
        THROW_ERROR_EXCEPTION("Partitioning versioned table by compressed data size is unimplemented")
            .With("table_index", tableIndex);
    }
    YT_VERIFY(Options_.DataWeightPerPartition);

    YT_TLOG_DEBUG("Fetching versioned data slices")
        .With("TableIndex", tableIndex)
        .With("ChunkCount", inputChunks.size());

    TRowBufferPtr rowBuffer = New<TRowBuffer>(TMultiTablePartitionerTag());
    auto fetcher = CreateChunkSliceFetcher(
        Options_.ChunkSliceFetcherConfig,
        Client_->GetNativeConnection()->GetNodeDirectory(),
        GetCurrentInvoker(),
        /*chunkScraper*/ nullptr,
        Client_,
        rowBuffer,
        Logger);

    for (const auto& inputChunk : inputChunks) {
        auto inputChunkSlice = CreateInputChunkSlice(inputChunk, rowBuffer, comparator);
        InferLimitsFromBoundaryKeys(inputChunkSlice, rowBuffer, /*keyColumnCount*/ std::nullopt, comparator);
        auto dataSlice = CreateUnversionedInputDataSlice(inputChunkSlice);
        dataSlice->SetInputStreamIndex(tableIndex);
        YT_TLOG_TRACE("Add data slice for slicing")
            .With("TableIndex", tableIndex)
            .With("DataSlice", dataSlice);
        fetcher->AddDataSliceForSlicing(dataSlice, comparator, *Options_.DataWeightPerPartition, /*sliceByKeys*/ true, /*minManiacDataWeight*/ std::nullopt);
    }

    FetchState_.TableFetchers.push_back(std::move(fetcher));
    FetchState_.TableIndices.push_back(tableIndex);
}

void TMultiTablePartitioner::FetchVersionedDataSlices()
{
    YT_VERIFY(IsDataSourcesReady());

    if (FetchState_.TableFetchers.empty()) {
        return;
    }

    std::vector<TFuture<void>> asyncResults;
    asyncResults.reserve(FetchState_.TableFetchers.size());
    for (const auto& fetcher : FetchState_.TableFetchers) {
        asyncResults.push_back(fetcher->Fetch());
    }

    WaitFor(AllSucceeded(asyncResults))
        .ThrowOnError();

    for (const auto& [fetcher, tableIndex] : Zip(FetchState_.TableFetchers, FetchState_.TableIndices)) {
        const auto& comparator = GetComparator(tableIndex);
        auto chunkSliceList = fetcher->GetChunkSlices();
        for (const auto& dataSlice : CombineVersionedChunkSlices(chunkSliceList, comparator)) {
            AddDataSlice(tableIndex, dataSlice);
        }
    }
}

void TMultiTablePartitioner::AddUnversionedDataSlices(const TInputTable& inputTable)
{
    const auto& comparator = GetComparator(inputTable.TableIndex);

    for (const auto& inputChunk : inputTable.Chunks) {
        auto inputChunkSlice = CreateInputChunkSlice(inputChunk, RowBuffer_, comparator);
        TDataSlice::TChunkSliceList inputChunkSliceList;

        inputChunkSliceList.emplace_back(std::move(inputChunkSlice));
        auto dataSlice = New<TDataSlice>(
            EDataSourceType::UnversionedTable,
            std::move(inputChunkSliceList),
            TInputSliceLimit());

        AddDataSlice(inputTable.TableIndex, dataSlice);
    }
}

TComparator TMultiTablePartitioner::GetComparator(int tableIndex)
{
    YT_VERIFY(tableIndex < std::ssize(DataSourceDirectory_->DataSources()));

    return DataSourceDirectory_->DataSources()[tableIndex]->Schema()->ToComparator();
}

void TMultiTablePartitioner::FixLimitsInOrderedDynamicStore(
    int tableIndex,
    const std::vector<NChunkClient::TInputChunkPtr>& inputChunks)
{
    YT_VERIFY(tableIndex < std::ssize(DataSourceDirectory_->DataSources()));

    const auto& dataSource = DataSourceDirectory_->DataSources()[tableIndex];
    YT_VERIFY(dataSource->GetType() == EDataSourceType::UnversionedTable);
    YT_VERIFY(!dataSource->Schema()->IsSorted());

    std::vector<size_t> dynamicStores;
    THashMap<i64, i64> maxStaticStoreUpperRowIndexForTablet;

    for (const auto& [chunkIndex, inputChunk] : Enumerate(inputChunks)) {
        if (inputChunk->IsOrderedDynamicStore()) {
            dynamicStores.push_back(chunkIndex);
        } else {
            YT_VERIFY(inputChunk->GetTableRowIndex() >= 0);
            YT_VERIFY(inputChunk->GetTotalRowCount() >= 0);

            maxStaticStoreUpperRowIndexForTablet[inputChunk->GetTabletIndex()] = std::max(
                maxStaticStoreUpperRowIndexForTablet[inputChunk->GetTabletIndex()],
                inputChunk->GetTableRowIndex() + inputChunk->GetTotalRowCount());
        }
    }

    for (const auto& chunkIndex : dynamicStores) {
        auto& inputChunk = inputChunks[chunkIndex];

        // Rows in ordered dynamic stores go after rows in static stores of the ordered dynamic table.
        auto& lowerRowIndex = maxStaticStoreUpperRowIndexForTablet[inputChunk->GetTabletIndex()];

        if (!inputChunk->LowerLimit()) {
            inputChunk->LowerLimit() = std::make_unique<TReadLimit>();
        }
        if (!inputChunk->LowerLimit()->GetRowIndex()) {
            inputChunk->LowerLimit()->SetRowIndex(lowerRowIndex);
        }
        if (!inputChunk->UpperLimit()) {
            inputChunk->UpperLimit() = std::make_unique<TReadLimit>();
        }
        if (!inputChunk->UpperLimit()->GetRowIndex()) {
            YT_VERIFY(inputChunk->GetTotalRowCount() >= 0);
            lowerRowIndex += inputChunk->GetTotalRowCount();
            inputChunk->UpperLimit()->SetRowIndex(lowerRowIndex);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NNative
