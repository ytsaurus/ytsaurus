#include "subquery.h"

#include "chunk_spec_cache.h"
#include "config.h"
#include "helpers.h"
#include "host.h"
#include "index.h"
#include "job_size_constraints.h"
#include "query_analyzer.h"
#include "query_context.h"
#include "conversion.h"
#include "subquery_spec.h"
#include "table.h"
#include "virtual_column.h"

#include <yt/yt/server/lib/chunk_pools/helpers.h>
#include <yt/yt/server/lib/chunk_pools/unordered_chunk_pool.h>
#include <yt/yt/server/lib/chunk_pools/sorted_chunk_pool.h>

#include <yt/yt/server/lib/controller_agent/job_size_constraints.h>
#include <yt/yt/server/lib/controller_agent/read_range_registry.h>
#include <yt/yt/server/lib/controller_agent/structs.h>

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/chunk_spec.h>
#include <yt/yt/ytlib/chunk_client/chunk_spec_fetcher.h>
#include <yt/yt/ytlib/chunk_client/data_slice.h>
#include <yt/yt/ytlib/chunk_client/data_slice_descriptor.h>
#include <yt/yt/ytlib/chunk_client/data_source.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>
#include <yt/yt/ytlib/chunk_client/input_chunk_slice.h>

#include <yt/yt/ytlib/chunk_pools/chunk_stripe.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>
#include <yt/yt/ytlib/object_client/object_attribute_cache.h>

#include <yt/yt/ytlib/security_client/permission_cache.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/chunk_slice_fetcher.h>
#include <yt/yt/ytlib/table_client/columnar_statistics_fetcher.h>
#include <yt/yt/ytlib/table_client/row_level_security.h>
#include <yt/yt/ytlib/table_client/table_read_spec.h>
#include <yt/yt/ytlib/table_client/table_ypath_proxy.h>
#include <yt/yt/ytlib/table_client/virtual_value_directory.h>

#include <yt/yt/client/table_client/key_bound.h>
#include <yt/yt/client/table_client/comparator.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/tablet_client/table_mount_cache.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt_proto/yt/client/chunk_client/proto/chunk_meta.pb.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/logging/log.h>
#include <yt/yt/core/misc/protobuf_helpers.h>
#include <yt/yt/core/ypath/helpers.h>
#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/iterator/functools.h>

#include <Columns/IColumn.h>

#include <DataTypes/DataTypeNullable.h>

#include <Storages/MergeTree/KeyCondition.h>

#include <Storages/VirtualColumnsDescription.h>

#include <cmath>

namespace NYT::NClickHouseServer {

using namespace NApi;
using namespace NChunkClient;
using namespace NChunkPools;
using namespace NConcurrency;
using namespace NControllerAgent;
using namespace NCypressClient;
using namespace NNodeTrackerClient;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;
using namespace NLogging;

using NYT::ToProto;
using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EKeyConditionScale,
    (Partition)
    (Tablet)
    (TopLevelDataSlice)
);

class TInputFetcher
    : public TRefCounted
{
public:
    DEFINE_BYREF_RW_PROPERTY(TDataSourceDirectoryPtr, DataSourceDirectory, New<TDataSourceDirectory>());
    DEFINE_BYREF_RW_PROPERTY(TInputStreamDirectory, InputStreamDirectory);
    DEFINE_BYREF_RW_PROPERTY(TChunkStripeListPtr, ResultStripeList, New<TChunkStripeList>());
    using TMiscExtMap = THashMap<TChunkId, TRefCountedMiscExtPtr>;
    DEFINE_BYREF_RW_PROPERTY(TMiscExtMap, MiscExtMap);
    //! Number of operands to join. May be either 1 (if no JOIN present or joinee is not a YT table) or 2 (otherwise).
    DEFINE_BYREF_RW_PROPERTY(int, OperandCount, 0);
    DEFINE_BYREF_RW_PROPERTY(std::vector<TTablePtr>, InputTables);
    DEFINE_BYREF_RW_PROPERTY(std::vector<std::shared_ptr<IChytIndexStat>>, IndexStats);
    DEFINE_BYREF_RW_PROPERTY(std::optional<TColumnarStatistics>, TableStatistics);

public:
    TInputFetcher(
        TStorageContext* storageContext,
        std::vector<TTableSchemaPtr> operandSchemas,
        std::vector<std::vector<TTablePtr>> operands,
        std::vector<std::optional<DB::KeyCondition>> keyConditions,
        std::vector<NChunkClient::TReadRange> keyReadRanges,
        bool needTableStatistics,
        const std::vector<std::string>& realColumnNames,
        const std::vector<std::string>& virtualColumnNames,
        std::optional<TClickHouseIndexBuilder> indexBuilder,
        TTransactionId transactionId)
        : StorageContext_(storageContext)
        , QueryContext_(StorageContext_->QueryContext)
        , Client_(QueryContext_->Client())
        , TransactionId_(transactionId)
        , Invoker_(QueryContext_->Host->GetClickHouseFetcherInvoker())
        , OperandSchemas_(std::move(operandSchemas))
        , KeyConditions_(std::move(keyConditions))
        , KeyReadRanges_(std::move(keyReadRanges))
        , NeedTableStatistics_(needTableStatistics)
        , RealColumnNames_(realColumnNames)
        , VirtualColumnNames_(virtualColumnNames)
        , IndexBuilder_(std::move(indexBuilder))
        , Config_(QueryContext_->Host->GetConfig()->Subquery)
        , RowBuffer_(QueryContext_->RowBuffer)
        , Logger(StorageContext_->Logger)
    {
        Y_UNUSED(StorageContext_);

        OperandCount_ = operands.size();
        for (int operandIndex = 0; operandIndex < OperandCount_; ++operandIndex) {
            for (auto& table : operands[operandIndex]) {
                table->OperandIndex = operandIndex;
                InputTables_.emplace_back(std::move(table));
            }
            KeyColumnDataTypes_.push_back(ToDataTypes(*OperandSchemas_[operandIndex]->ToKeys(), StorageContext_->Settings->Conversion));
        }
        if (KeyConditions_.empty()) {
            KeyConditions_.resize(OperandCount_, std::nullopt);
        }
        CanBeTrueOnTable_.assign(InputTables_.size(), true);
    }

    TFuture<void> Fetch()
    {
        return BIND(&TInputFetcher::DoFetch, MakeWeak(this))
            .AsyncVia(Invoker_)
            .Run();
    }

    TFuture<void> FetchTablesAndStatistics()
    {
        return BIND(&TInputFetcher::DoFetchTablesAndStatistics, MakeWeak(this))
            .AsyncVia(Invoker_)
            .Run();
    }

private:
    const TStorageContext* StorageContext_;
    TQueryContext* QueryContext_;

    NApi::NNative::IClientPtr Client_;

    TTransactionId TransactionId_;

    IInvokerPtr Invoker_;

    std::vector<TTableSchemaPtr> OperandSchemas_;
    std::vector<std::optional<DB::KeyCondition>> KeyConditions_;
    std::vector<TReadRange> KeyReadRanges_;

    bool NeedTableStatistics_ = false;

    std::vector<std::string> RealColumnNames_;
    std::vector<std::string> VirtualColumnNames_;

    std::optional<TClickHouseIndexBuilder> IndexBuilder_;

    //! Per-table flag indicating if table is not discarded by 'where' condition.
    //! We do not delete such tables from InputTables_ since it can corrupt $table_index.
    //! We do not need to fetch chunk specs for such 'useless' tables.
    std::vector<bool> CanBeTrueOnTable_;

    std::vector<DB::DataTypes> KeyColumnDataTypes_;

    TSubqueryConfigPtr Config_;

    TRowBufferPtr RowBuffer_;

    std::vector<TChunkStripePtr> ResultStripes_;

    // Table index to input data slices.
    std::vector<std::vector<TDataSlicePtr>> InputDataSlices_;

    std::vector<TTableReadSpec> TableReadSpecs_;

    struct TChunkSpecFetchers
    {
        TMasterChunkSpecFetcherPtr Master;
        TTabletChunkSpecFetcherPtr Tablet;
    };
    THashMap<std::optional<std::string>, TChunkSpecFetchers> ChunkSpecFetchers_;
    TChunkSpecCachePtr ChunkSpecCache_;
    std::vector<int> CachedTableIndices_;
    std::vector<TChunkSpecCache::TRequest> CacheRequests_;

    TLogger Logger;

    void DoFetchTablesAndStatistics()
    {
        if (auto virtualColumnIndexStat = FilterTablesByVirtualColumnIndex(); virtualColumnIndexStat != nullptr) {
            IndexStats_.push_back(virtualColumnIndexStat);
        }

        FetchTables();

        if (Config_->UseColumnarStatistics) {
            THashMap<std::optional<std::string>, TColumnarStatisticsFetcherPtr> columnarStatisticsFetchers;
            auto getColumnarStatisticsFetcher = [&] (const std::optional<std::string>& cluster) {
                auto& fetcher = columnarStatisticsFetchers[cluster];
                if (!fetcher) {
                    auto client = QueryContext_->Client(cluster);
                    fetcher = New<TColumnarStatisticsFetcher>(
                        Invoker_,
                        client,
                        TColumnarStatisticsFetcher::TOptions{
                            .Config = Config_->ColumnarStatisticsFetcher,
                            .NodeDirectory = client->GetNativeConnection()->GetNodeDirectory(),
                            .Mode = (NeedTableStatistics_ ? EColumnarStatisticsFetcherMode::FromNodes : EColumnarStatisticsFetcherMode::FromMaster),
                            .AggregatePerTableStatistics = NeedTableStatistics_,
                            .Logger = Logger,
                        });
                }
                return fetcher;
            };

            YT_VERIFY(OperandSchemas_.size() == ResultStripes_.size());
            for (const auto& [resultStripe, schema] : Zip(ResultStripes_, OperandSchemas_)) {
                auto columnStableNames = MapNamesToStableNames(
                    *schema,
                    RealColumnNames_,
                    NonexistentColumnName);
                for (auto& inputDataSlice : resultStripe->DataSlices()) {
                    for (auto& inputChunkSlice : inputDataSlice->ChunkSlices) {
                        const auto& inputChunk = inputChunkSlice->GetInputChunk();
                        auto tableIndex = inputChunk->GetTableIndex();
                        YT_VERIFY(tableIndex < std::ssize(InputTables_));
                        getColumnarStatisticsFetcher(InputTables_[tableIndex]->Path.GetCluster())
                            ->AddChunk(inputChunk, columnStableNames);
                    }
                }
            }

            std::vector<TFuture<void>> fetchFutures;
            fetchFutures.reserve(columnarStatisticsFetchers.size());
            for (const auto& [_, fetcher] : columnarStatisticsFetchers) {
                fetchFutures.push_back(fetcher->Fetch());
            }
            WaitFor(AllSucceeded(fetchFutures))
                .ThrowOnError();

            for (const auto& [_, fetcher] : columnarStatisticsFetchers) {
                fetcher->ApplyColumnSelectivityFactors();
            }

            if (NeedTableStatistics_) {
                bool foundTableStatistics = false;
                TColumnarStatistics aggregateTableStatistics;
                for (const auto& [cluster, fetcher] : columnarStatisticsFetchers) {
                    for (const auto& [tableIndex, tableStatistics] : Enumerate(fetcher->GetTableStatistics())) {
                        YT_VERIFY(tableIndex < InputTables_.size());
                        if (InputTables_[tableIndex]->Path.GetCluster() != cluster) {
                            continue;
                        }
                        if (tableStatistics.GetColumnCount() == 0) {
                            TableStatistics_ = std::nullopt;
                            return;
                        }
                        aggregateTableStatistics += tableStatistics;
                        foundTableStatistics = true;
                    }
                }
                if (foundTableStatistics) {
                    TableStatistics_ = std::move(aggregateTableStatistics);
                }
            }
        }
    }

    //! Fetch input tables. Result goes to ResultStripeList_.
    void DoFetch()
    {
        if (QueryContext_->SessionSettings->DynamicTable->EnableDynamicStoreRead) {
            for (const auto& table : InputTables_) {
                table->CheckDynamicStoreRead()
                    .ThrowOnError();
            }
        }

        DoFetchTablesAndStatistics();

        i64 totalFilteredRowCount = 0;
        i64 totalFilteredDataWeight = 0;
        for (int operandIndex = 0; operandIndex < std::ssize(ResultStripes_); ++operandIndex) {
            auto& stripe = ResultStripes_[operandIndex];
            auto& dataSlices = stripe->DataSlices();

            auto removePred = [&] (const TDataSlicePtr& dataSlice) {
                if (!dataSlice->LowerLimit().KeyBound && !dataSlice->UpperLimit().KeyBound) {
                    return false;
                }
                return !GetRangeMask(
                    EKeyConditionScale::TopLevelDataSlice,
                    dataSlice->LowerLimit().KeyBound,
                    dataSlice->UpperLimit().KeyBound,
                    operandIndex).can_be_true;
            };

            auto it = std::remove_if(dataSlices.begin(), dataSlices.end(), [&] (const TDataSlicePtr& dataSlice) {
                bool needToRemove = removePred(dataSlice);

                using namespace NStatisticPath;
                if (needToRemove) {
                    QueryContext_->AddStatisticsSample("/input_fetcher/filtered_data_slices/row_count"_SP, dataSlice->GetRowCount());
                    totalFilteredRowCount += dataSlice->GetRowCount();
                    QueryContext_->AddStatisticsSample("/input_fetcher/filtered_data_slices/data_weight"_SP, dataSlice->GetDataWeight());
                    totalFilteredDataWeight += dataSlice->GetDataWeight();
                } else {
                    QueryContext_->AddStatisticsSample("/input_fetcher/data_slices/row_count"_SP, dataSlice->GetRowCount());
                    QueryContext_->AddStatisticsSample("/input_fetcher/data_slices/data_weight"_SP, dataSlice->GetDataWeight());
                }

                return needToRemove;
            });
            dataSlices.resize(it - dataSlices.begin());

            ResultStripeList_->AddStripe(std::move(stripe));
        }

        const auto& stripeListStatistics = ResultStripeList_->GetAggregateStatistics();

        YT_TLOG_INFO("Input fetched")
            .With("StripeListStatistics", stripeListStatistics)
            .With("TotalFilteredRowCount", totalFilteredRowCount);

        IndexStats_.push_back(CreateKeyConditionIndexStat(
            stripeListStatistics.RowCount,
            stripeListStatistics.DataWeight,
            totalFilteredRowCount,
            totalFilteredDataWeight));
    }

    //! Create set index for present virtual columns.
    TClickHouseIndexPtr CreateVirtualColumnIndex()
    {
        DB::NamesAndTypesList namesAndTypes;

        for (const auto& column : VirtualColumnNames_) {
            auto nameAndType = VirtualColumns.tryGet(column);
            YT_VERIFY(nameAndType);
            namesAndTypes.emplace_back(*nameAndType);
        }

        return IndexBuilder_->CreateIndex(namesAndTypes, "set");
    }

    //! Check if query condition can be true on tables. Fill CanBeTrueOnTable_.
    std::shared_ptr<IChytIndexStat> FilterTablesByVirtualColumnIndex()
    {
        if (VirtualColumnNames_.empty() || !IndexBuilder_.has_value()) {
            return nullptr;
        }

        auto index = CreateVirtualColumnIndex();
        const auto& condition = index->Condition();

        // For example if 'where' condition does not depend on virtual columns.
        if (condition->alwaysUnknownOrTrue()) {
            return nullptr;
        }

        int discardedByIndex = 0;

        // Relative tableIndex for each operand.
        std::vector<int> operandTableIndexes(2);

        auto aggregator = index->CreateAggregator();

        for (int tableIndex = 0; tableIndex < std::ssize(InputTables_); ++tableIndex) {
            const auto& table = InputTables_[tableIndex];
            auto operandIndex = table->OperandIndex;

            // TODO(dakovalkov): It looks like CreateVirtualValueDirectory(), generalize it?

            DB::Block virtualValues;
            const auto& sampleBlock = index->Description().sample_block;

            for (const auto& [_, type, name] : sampleBlock.getColumnsWithTypeAndName()) {
                auto column = type->createColumn();

                if (name == TableIndexColumnName) {
                    column->insert(static_cast<Int64>(operandTableIndexes[operandIndex]));
                } else if (name == TablePathColumnName) {
                    const auto& path = InputTables_[tableIndex]->Path.GetPath();
                    column->insert(std::string(path.data(), path.size()));
                } else if (name == TableKeyColumnName) {
                    auto [_, baseName] = DirNameAndBaseName(InputTables_[tableIndex]->Path.GetPath());
                    column->insert(std::string(baseName.data(), baseName.size()));
                } else {
                    // Unreachable.
                    YT_ABORT();
                }
                virtualValues.insert({std::move(column), type, name});
            }

            size_t position = 0;
            aggregator->update(virtualValues, &position, /*limit*/ 1);
            // Aggregator should read rows and update position.
            YT_VERIFY(position == 1);

            auto granule = aggregator->getGranuleAndReset();

            if (!condition->mayBeTrueOnGranule(granule)) {
                CanBeTrueOnTable_[tableIndex] = false;
                ++discardedByIndex;
            }

            ++operandTableIndexes[operandIndex];
        }

        YT_TLOG_DEBUG("Tables were filtered by virtual column index")
            .With("TotalTableCount", InputTables_.size())
            .With("DiscardedByIndex", discardedByIndex);

        if (discardedByIndex > 0) {
            return CreateVirtualColumnIndexStat(discardedByIndex, InputTables_.size());
        }
        return nullptr;
    }

    //! Fetch all tables and fill ResultStripes_.
    void FetchTables()
    {
        int unversionedTableCount = 0;
        int versionedTableCount = 0;
        for (const auto& table : InputTables_) {
            if (table->IsSortedDynamic()) {
                ++versionedTableCount;
            } else {
                ++unversionedTableCount;
            }
        }

        YT_TLOG_INFO("Fetching input tables")
            .With("UnversionedTableCount", unversionedTableCount)
            .With("VersionedTableCount", versionedTableCount);

        // We fetch table read spec for each table separately, put them into TableReadSpecs_ vector,
        // which will later be joined by JoinTableReadSpecs function.
        TableReadSpecs_.resize(InputTables_.size());
        FetchTableReadSpecs();

        YT_TLOG_INFO("Input tables fetched, preparing data slices");

        auto [dataSourceDirectory, dataSliceDescriptors] = JoinTableReadSpecs(TableReadSpecs_);
        YT_VERIFY(dataSourceDirectory->DataSources().size() == InputTables_.size());

        // Transform (single-chunk) data slice descriptors into data slices.
        // NB: by this moment versioned chunk data slice descriptors store separate chunk specs,
        // so they are not "correct" from the dynamic table point of view.
        InputDataSlices_.resize(InputTables_.size());
        for (auto& dataSliceDescriptor : dataSliceDescriptors) {
            RegisterDataSlice(dataSliceDescriptor);
        }

        // Fix slices for dynamic tables.
        for (size_t tableIndex = 0; tableIndex < InputTables_.size(); ++tableIndex) {
            if (InputTables_[tableIndex]->IsSortedDynamic()) {
                CombineVersionedDataSlices(tableIndex);
            }
        }

        // Put data slices to their destination stripes.
        ResultStripes_.resize(OperandCount_);
        for (auto& stripe : ResultStripes_) {
            stripe = New<TChunkStripe>();
        }

        // InputTables_ contains tables for both operands.
        // For $table_index column we need to calculate the index regarding the corresponding operand.
        std::vector<int> operandTableIndexes(2);

        for (size_t tableIndex = 0; tableIndex < InputTables_.size(); ++tableIndex) {
            auto operandIndex = InputTables_[tableIndex]->OperandIndex;

            if (!VirtualColumnNames_.empty()) {
                YT_VERIFY(!dataSourceDirectory->DataSources()[tableIndex]->GetVirtualValueDirectory());
                dataSourceDirectory->DataSources()[tableIndex]->SetVirtualValueDirectory(
                    CreateVirtualValueDirectory(tableIndex, operandTableIndexes[operandIndex]));
            }

            for (auto& dataSlice : InputDataSlices_[tableIndex]) {
                dataSlice->SetInputStreamIndex(tableIndex);

                if (!VirtualColumnNames_.empty()) {
                    dataSlice->VirtualRowIndex = 0;
                }

                ResultStripes_[operandIndex]->DataSlices().emplace_back(std::move(dataSlice));
            }

            ++operandTableIndexes[operandIndex];
        }

        DataSourceDirectory_ = std::move(dataSourceDirectory);

        std::vector<NChunkPools::TInputStreamDescriptor> inputStreams;
        for (const auto& [tableIndex, dataSource] : Enumerate(DataSourceDirectory_->DataSources())) {
            auto& descriptor = inputStreams.emplace_back(
                /*isTeleportable*/ false,
                /*isPrimary*/ true,
                /*isVersioned*/ dataSource->GetType() == EDataSourceType::VersionedTable);
            descriptor.SetTableIndex(tableIndex);
        }
        InputStreamDirectory_ = TInputStreamDirectory(std::move(inputStreams));

        YT_TLOG_INFO("Data slices ready");
    }

    //! Store values for columns $table_index, $table_path, etc.
    TVirtualValueDirectoryPtr CreateVirtualValueDirectory(int tableIndex, int operandTableIndex)
    {
        if (InputTables_[tableIndex]->Dynamic) {
            THROW_ERROR_EXCEPTION("Virtual columns are not supported for dynamic tables (CHYT-506)");
        }

        auto directory = New<TVirtualValueDirectory>();
        directory->NameTable = TNameTable::FromKeyColumns(VirtualColumnNames_);

        TUnversionedOwningRowBuilder rowBuilder(VirtualColumnNames_.size());

        for (const auto& column : VirtualColumnNames_) {
            auto id = directory->NameTable->GetIdOrThrow(column);

            if (column == TableIndexColumnName) {
                rowBuilder.AddValue(MakeUnversionedInt64Value(operandTableIndex, id));
            } else if (column == TablePathColumnName) {
                rowBuilder.AddValue(MakeUnversionedStringValue(InputTables_[tableIndex]->Path.GetPath(), id));
            } else if (column == TableKeyColumnName) {
                auto [_, baseName] = DirNameAndBaseName(InputTables_[tableIndex]->Path.GetPath());
                rowBuilder.AddValue(MakeUnversionedStringValue(baseName, id));
            } else {
                THROW_ERROR_EXCEPTION("Unknown virtual column %Qv", column);
            }
        }

        auto row = rowBuilder.FinishRow();

        std::vector<TColumnSchema> columnSchemas;
        columnSchemas.reserve(VirtualColumnNames_.size());
        for (const auto& column : VirtualColumnNames_) {
            auto id = directory->NameTable->GetIdOrThrow(column);
            columnSchemas.emplace_back(column, MakeLogicalType(GetLogicalType(row[id].Type), /*required*/ true));
        }
        directory->Schema = New<TTableSchema>(std::move(columnSchemas));

        TUnversionedRowsBuilder rowsBuilder;
        rowsBuilder.AddRow(row.Get());
        directory->Rows = rowsBuilder.Build();

        return directory;
    }

    //! Make proper versioned data slices from single-chunk unversioned data slices.
    void CombineVersionedDataSlices(int tableIndex)
    {
        auto& dataSlices = InputDataSlices_[tableIndex];

        std::vector<TInputChunkSlicePtr> chunkSlices;
        chunkSlices.reserve(dataSlices.size());

        // Extract physical chunk slices to combine them into versioned data slices.
        for (auto& dataSlice : dataSlices) {
            for (auto& chunkSlice : dataSlice->ChunkSlices) {
                chunkSlices.emplace_back(std::move(chunkSlice));
            }
        }

        dataSlices = CombineVersionedChunkSlices(chunkSlices, InputTables_[tableIndex]->Comparator);
    }

    //! When reading from dynamic tables, it is generally a good idea to start with checking each of the tablets
    //! against key condition in order to reduce number of chunk specs to be fetched from master.
    //! This method does such optimization.
    void InferDynamicTableRangesFromPivotKeys()
    {
        YT_TLOG_DEBUG("Inferring dynamic table ranges from tablet pivot keys");
        for (const auto& inputTable : InputTables_) {
            if (!inputTable->IsSortedDynamic()) {
                // We do not need to infer ranges for static or ordered dynamic tables.
                continue;
            }
            if (inputTable->Path.HasNontrivialRanges()) {
                // We skip tables with non-trivial ranges.
                YT_TLOG_DEBUG("Skipping table as it already has non-trivial ranges")
                    .With("Table", inputTable->Path);
                continue;
            }

            std::vector<TReadRange> ranges;

            const auto& tablets = inputTable->TableMountInfo->Tablets;

            TOwningKeyBound lowerBound;

            auto flushRange = [&] (TOwningKeyBound upperBound) {
                YT_VERIFY(lowerBound);
                auto& range = ranges.emplace_back();
                range.LowerLimit().KeyBound() = lowerBound;
                range.UpperLimit().KeyBound() = upperBound;
                lowerBound = TOwningKeyBound();
            };

            for (ui32 index = 0; index < tablets.size(); ++index) {
                const auto& lowerPivotKey = (TOwningKeyBound::FromRow() >= tablets[index]->PivotKey);
                const auto& upperPivotKey = (index + 1 < tablets.size())
                    ? (TOwningKeyBound::FromRow() < tablets[index + 1]->PivotKey)
                    : TOwningKeyBound::MakeUniversal(/*isUpper*/ true);

                if (GetRangeMask(
                        EKeyConditionScale::Tablet,
                        lowerPivotKey,
                        upperPivotKey,
                        inputTable->OperandIndex).can_be_true)
                {
                    if (!lowerBound) {
                        lowerBound = lowerPivotKey;
                    }
                } else {
                    if (lowerBound) {
                        flushRange(lowerPivotKey.Invert());
                    }
                }
            }

            if (lowerBound) {
                flushRange(TOwningKeyBound::MakeUniversal(/*isUpper*/ true));
            }

            YT_TLOG_DEBUG("Dynamic table ranges inferred from tablet pivot keys")
                .With("Table", inputTable->Path)
                .With("Ranges", ranges);
            inputTable->Path.SetRanges(ranges);
        }
    }

    void InitializeChunkSpecFetchers()
    {
        for (const auto& table : InputTables_) {
            auto cluster = table->Path.GetCluster();
            if (ChunkSpecFetchers_.contains(cluster)) {
                continue;
            }

            auto client = QueryContext_->Client(cluster);
            auto& fetchers = ChunkSpecFetchers_[cluster];
            fetchers.Master = New<TMasterChunkSpecFetcher>(
                client,
                client->GetNativeConnection()->GetNodeDirectory(),
                Invoker_,
                TMasterChunkSpecFetcherOptions{
                    .MasterReadOptions = *QueryContext_->SessionSettings->FetchChunksReadOptions,
                    .MaxChunksPerFetch = Config_->MaxChunksPerFetch,
                    .MaxChunksPerLocateRequest = Config_->MaxChunksPerLocateRequest,
                    .FetchRequestInitializer = [=, this] (const TChunkOwnerYPathProxy::TReqFetchPtr& req, int tableIndex) {
                        req->set_fetch_all_meta_extensions(false);
                        req->add_extension_tags(TProtoExtensionTag<NChunkClient::NProto::TMiscExt>::Value);
                        req->add_extension_tags(TProtoExtensionTag<NTableClient::NProto::TBoundaryKeysExt>::Value);
                        req->add_extension_tags(TProtoExtensionTag<NTableClient::NProto::THeavyColumnStatisticsExt>::Value);
                        if (!QueryContext_->SessionSettings->DynamicTable->EnableDynamicStoreRead) {
                            req->set_omit_dynamic_stores(true);
                        }
                        if (InputTables_[tableIndex]->ExternalTransactionId) {
                            SetTransactionId(req, InputTables_[tableIndex]->ExternalTransactionId);
                        } else {
                            SetTransactionId(req, QueryContext_->GetReadTransactionId(cluster));
                        }
                        SetSuppressAccessTracking(req, true);
                        SetSuppressExpirationTimeoutRenewal(req, true);
                    },
                },
                Logger);

            TTabletChunkSpecFetcher::TOptions options{
                .Client = client,
                .RowBuffer = RowBuffer_,
                .InitializeFetchRequest = [=, this] (TTabletChunkSpecFetcher::TRequest* req) {
                    req->set_fetch_all_meta_extensions(true);
                    req->add_extension_tags(TProtoExtensionTag<NChunkClient::NProto::TMiscExt>::Value);
                    req->add_extension_tags(TProtoExtensionTag<NTableClient::NProto::TBoundaryKeysExt>::Value);
                    req->add_extension_tags(TProtoExtensionTag<NTableClient::NProto::THeavyColumnStatisticsExt>::Value);
                    if (!QueryContext_->SessionSettings->DynamicTable->EnableDynamicStoreRead) {
                        req->set_omit_dynamic_stores(true);
                    }
                }
            };
            fetchers.Tablet = New<TTabletChunkSpecFetcher>(std::move(options), Invoker_, Logger);
        }

        // GetChunkSpecCache() returns nullptr whenever TSubqueryConfig::ChunkSpecCache is unset.
        ChunkSpecCache_ = QueryContext_->Host->GetChunkSpecCache();
    }

    void AddTableForFetching(const TTablePtr& table, int tableIndex)
    {
        if (ChunkSpecCache_ && IsChunkSpecCacheEligible(table)) {
            CachedTableIndices_.push_back(tableIndex);
            CacheRequests_.push_back(TChunkSpecCache::TRequest{
                .ObjectId = table->ObjectId,
                .ExternalCellTag = table->ExternalCellTag,
                .ChunkCount = table->ChunkCount,
                .MinContentRevision = table->ContentRevision,
                .MinChunkMergerRevision = table->ChunkMergerRevision,
            });
            return;
        }

        auto ranges = table->Path.GetNewRanges(table->Comparator, table->Schema->GetKeyColumnTypes());

        // TODO(achulkov2): Support ordered tables in tablet chunk spec fetcher?
        if (table->IsSortedDynamic() && QueryContext_->SessionSettings->DynamicTable->FetchFromTablets &&
            QueryContext_->SessionSettings->Execution->TableReadLockMode == ETableReadLockMode::None &&
            table->TableMountInfo->MountedTablets.size() == table->TableMountInfo->Tablets.size())
        {
            ChunkSpecFetchers_.at(table->Path.GetCluster()).Tablet->Add(
                FromObjectId(table->ObjectId),
                table->ChunkCount,
                tableIndex,
                ranges);
        } else {
            ChunkSpecFetchers_.at(table->Path.GetCluster()).Master->Add(
                table->ObjectId,
                table->ExternalCellTag,
                // XXX(achulkov2, babenko): YT-11825
                table->IsOrderedDynamic() ? -1 : table->ChunkCount,
                tableIndex,
                ranges);
        }
    }

    bool IsChunkSpecCacheEligible(const TTablePtr& table) const
    {
        return !table->Path.GetCluster()
            && !table->Dynamic
            && !table->ExternalTransactionId
            && !table->Path.HasNontrivialRanges();
    }

    void FetchTableReadSpecs()
    {
        i64 totalChunkCount = 0;
        for (const auto& inputTable : InputTables_) {
            totalChunkCount += inputTable->ChunkCount;
        }
        YT_TLOG_INFO("Fetching tables")
            .With("TableCount", InputTables_.size())
            .With("TotalChunkCount", totalChunkCount);

        if (StorageContext_->Settings->InferDynamicTableRangesFromPivotKeys) {
            InferDynamicTableRangesFromPivotKeys();
        }

        InitializeChunkSpecFetchers();

        for (int tableIndex = 0; tableIndex < static_cast<int>(InputTables_.size()); ++tableIndex) {
            const auto& table = InputTables_[tableIndex];
            TableReadSpecs_[tableIndex].DataSourceDirectory = New<TDataSourceDirectory>();
            auto& dataSource = TableReadSpecs_[tableIndex].DataSourceDirectory->DataSources().emplace_back();
            if (table->IsSortedDynamic()) {
                dataSource = MakeVersionedDataSource(
                    /*path*/ std::nullopt,
                    table->Schema,
                    /*columns*/ std::nullopt,
                    // TODO(max42): YT-10402, omitted inaccessible columns
                    /*omittedInaccessibleColumns*/ {},
                    table->Path.GetTimestamp().value_or(
                        QueryContext_->GetDynamicTableReadTimestamp(table->Path.GetCluster())),
                    table->Path.GetRetentionTimestamp().value_or(NullTimestamp),
                    /*columnRenameDescriptors*/ {});
            } else {
                dataSource = MakeUnversionedDataSource(
                    std::nullopt /*path*/,
                    table->Schema,
                    std::nullopt /*columns*/,
                    // TODO(max42): YT-10402, omitted inaccessible columns
                    /*omittedInaccessibleColumns*/ {},
                    /*columnRenameDescriptors*/ {});
            }
            dataSource->SetClusterName(NScheduler::TClusterName(table->Path.GetCluster()));

            dataSource->SetRlsReadSpec(
                TRlsReadSpec::BuildFromRowLevelAclAndTableSchema(
                    table->Schema,
                    table->RowLevelAcl,
                    Client_->GetOptions().GetAuthenticatedUser(),
                    Logger()));

            // We do not need to fetch anything if table was filtered by index.
            if (CanBeTrueOnTable_[tableIndex]) {
                if (OperandCount_ == 1 && !table->Path.HasNontrivialRanges() && !KeyReadRanges_.empty()) {
                    table->Path.SetRanges(KeyReadRanges_);
                }

                AddTableForFetching(table, tableIndex);
            }
        }


        std::vector<TErrorOr<std::vector<NChunkClient::NProto::TChunkSpec>>> cacheResults;
        TDuration chunkSpecsFetchTime;

        {
            NProfiling::TWallTimer chunkSpecsFetchTimer;

            auto cacheFuture = CachedTableIndices_.empty()
                ? MakeFuture(std::vector<TErrorOr<std::vector<NChunkClient::NProto::TChunkSpec>>>())
                : ChunkSpecCache_->GetChunkSpecs(
                    std::move(CacheRequests_),
                    Client_,
                    *QueryContext_->SessionSettings->FetchChunksReadOptions);

            if (auto breakpointFilename = QueryContext_->SessionSettings->Testing->ChunkSpecFetcherBreakpoint) {
                HandleBreakpoint(*breakpointFilename, Client_);
                YT_TLOG_DEBUG("Chunk spec fetcher handled breakpoint")
                    .With("Breakpoint", *breakpointFilename);
            }

            std::vector<TFuture<void>> asyncResults = {cacheFuture.AsVoid()};
            for (const auto& [_, fetchers] : ChunkSpecFetchers_) {
                asyncResults.push_back(fetchers.Master->Fetch());
                asyncResults.push_back(fetchers.Tablet->Fetch());
            }

            WaitFor(AllSucceeded(asyncResults))
                .ThrowOnError();

            cacheResults = cacheFuture.GetOrCrash().ValueOrThrow();

            chunkSpecsFetchTime = chunkSpecsFetchTimer.GetElapsedTime();
            QueryContext_->Host->GetChunkSpecsFetchTimeCounter().Record(chunkSpecsFetchTime);
        }

        int chunkCount = 0;
        for (auto& [_, fetchers] : ChunkSpecFetchers_) {
            for (auto& chunkSpec : Concatenate(fetchers.Master->ChunkSpecs(), fetchers.Tablet->ChunkSpecs())) {
                chunkCount++;
                auto tableIndex = chunkSpec.table_index();

                // Table indices will be properly reassigned later by JoinTableReadSpecs.
                chunkSpec.set_table_index(0);
                TableReadSpecs_[tableIndex].DataSliceDescriptors.emplace_back(TDataSliceDescriptor(std::move(chunkSpec)));
            }
        }

        YT_VERIFY(cacheResults.size() == CachedTableIndices_.size());
        for (int index = 0; index < std::ssize(CachedTableIndices_); ++index) {
            auto tableIndex = CachedTableIndices_[index];
            auto& chunkSpecsOrError = cacheResults[index];
            THROW_ERROR_EXCEPTION_IF_FAILED(
                chunkSpecsOrError,
                "Error fetching cached chunk specs for table %v",
                InputTables_[tableIndex]->Path);
            for (auto& chunkSpec : chunkSpecsOrError.Value()) {
                chunkCount++;
                TableReadSpecs_[tableIndex].DataSliceDescriptors.emplace_back(TDataSliceDescriptor(std::move(chunkSpec)));
            }
        }

        {
            using namespace NStatisticPath;
            QueryContext_->AddStatisticsSample("/input_fetcher/chunk_specs_fetch_time_us"_SP, chunkSpecsFetchTime.MicroSeconds());
        }

        YT_LOG_INFO("Chunk specs fetched (ChunkCount: %v, FetchTime: %v)", chunkCount, chunkSpecsFetchTime);
    }

    //! Wrap chunk spec from data slice descriptor into data slice,
    //! keep its misc ext and push it to InputDataSlices_[tableIndex].
    void RegisterDataSlice(TDataSliceDescriptor& dataSliceDescriptor)
    {
        auto& chunkSpec = dataSliceDescriptor.GetSingleChunk();

        auto tableIndex = chunkSpec.table_index();
        const auto& comparator = InputTables_[tableIndex]->Comparator;
        int keyLength = comparator.GetLength();

        auto inputChunk = New<TInputChunk>(chunkSpec, keyLength);

        auto miscExt = FindProtoExtension<NChunkClient::NProto::TMiscExt>(chunkSpec.chunk_meta().extensions());
        if (miscExt) {
            // Note that misc extension for given chunk may already be present as same chunk may appear several times.
            MiscExtMap_.emplace(inputChunk->GetChunkId(), New<TRefCountedMiscExt>(*miscExt));
        } else {
            MiscExtMap_.emplace(inputChunk->GetChunkId(), nullptr);
        }

        auto chunkSlice = CreateInputChunkSlice(std::move(inputChunk), RowBuffer_, comparator);
        if (OperandSchemas_[InputTables_[tableIndex]->OperandIndex]->IsSorted()) {
            InferLimitsFromBoundaryKeys(chunkSlice, RowBuffer_, /*keyColumnCount*/ std::nullopt, comparator);
        }
        auto dataSlice = CreateUnversionedInputDataSlice(chunkSlice);

        dataSlice->VirtualRowIndex = dataSliceDescriptor.VirtualRowIndex;

        InputDataSlices_[tableIndex].emplace_back(std::move(dataSlice));
    }

    BoolMask GetRangeMask(EKeyConditionScale scale, const TKeyBound& lowerBound, const TKeyBound& upperBound, int operandIndex)
    {
        const auto& keyCondition = KeyConditions_[operandIndex];
        const auto& keyColumnDataTypes = KeyColumnDataTypes_[operandIndex];
        const auto& schema = OperandSchemas_[operandIndex];

        YT_TLOG_TRACE("Checking range mask")
            .With("Scale", scale)
            .With("LowerBound", lowerBound)
            .With("UpperBound", upperBound)
            .With("OperandIndex", operandIndex)
            .With("KeyCondition", keyCondition ? keyCondition->toString() : "(n/a)");

        if (!keyCondition ||
            !StorageContext_->Settings->EnableKeyConditionFiltering ||
            keyCondition->alwaysUnknownOrTrue())
        {
            YT_TLOG_TRACE("Can not process key condition");
            return BoolMask(true, true);
        }

        int usedKeyColumnCount = keyCondition->getKeyIndices().size();
        YT_VERIFY(usedKeyColumnCount <= OperandSchemas_[operandIndex]->GetKeyColumnCount());

        auto chKeys = ToClickHouseKeys(
            lowerBound,
            upperBound,
            *schema,
            keyColumnDataTypes,
            usedKeyColumnCount,
            StorageContext_->Settings->MakeUpperBoundInclusive);

        auto toFormattable = [&] (DB::FieldRef* fields, int keyColumnUsed) {
            return MakeFormattableView(
                TRange(fields, fields + keyColumnUsed),
                [&] (auto* builder, DB::FieldRef field) { builder->AppendString(TStringBuf(field.dump())); });
        };

        YT_TLOG_TRACE("Chunk keys were successfully converted to CH keys")
            .With("LowerBound", lowerBound)
            .With("UpperBound", upperBound)
            .With("MinKey", toFormattable(chKeys.MinKey.data(), usedKeyColumnCount))
            .With("MaxKey", toFormattable(chKeys.MaxKey.data(), usedKeyColumnCount));

        if (keyCondition->getKeyOrder().compareTuples(
                chKeys.MinKey.data(),
                chKeys.MaxKey.data(),
                usedKeyColumnCount) > 0)
        {
            // Bound conversion is approximate, so keep ranges with crossed bounds.
            return BoolMask(true, true);
        }

        YT_TLOG_TRACE("Checking if predicate can be true in range")
            .With("Scale", scale)
            .With("KeyColumnCount", usedKeyColumnCount)
            .With("MinKey", toFormattable(chKeys.MinKey.data(), usedKeyColumnCount))
            .With("MaxKey", toFormattable(chKeys.MaxKey.data(), usedKeyColumnCount));

        BoolMask result = BoolMask(keyCondition->mayBeTrueInRange(
            usedKeyColumnCount,
            chKeys.MinKey.data(),
            chKeys.MaxKey.data(),
            keyColumnDataTypes), false);

        YT_TLOG_EVENT(
            Logger,
            StorageContext_->Settings->LogKeyConditionDetails ? ELogLevel::Debug : ELogLevel::Trace,
            "Range mask")
            .With("Scale", scale)
            .With("LowerBound", lowerBound)
            .With("UpperBound", upperBound)
            .With("CanBeTrue", result.can_be_true);
        return result;
    }
};

DEFINE_REFCOUNTED_TYPE(TInputFetcher)

////////////////////////////////////////////////////////////////////////////////

TQueryInput FetchInput(
    TStorageContext* storageContext,
    std::vector<TTableSchemaPtr> operandSchemas,
    std::vector<std::vector<TTablePtr>> tables,
    std::vector<std::optional<DB::KeyCondition>> keyConditions,
    std::vector<NChunkClient::TReadRange> keyReadRanges,
    bool needTableStatistics,
    const std::vector<std::string>& realColumnNames,
    const std::vector<std::string>& virtualColumnNames,
    std::optional<TClickHouseIndexBuilder> indexBuilder,
    NTransactionClient::TTransactionId transactionId)
{
    auto inputFetcher = New<TInputFetcher>(
        storageContext,
        std::move(operandSchemas),
        std::move(tables),
        std::move(keyConditions),
        std::move(keyReadRanges),
        needTableStatistics,
        realColumnNames,
        virtualColumnNames,
        indexBuilder,
        transactionId);

    WaitFor(inputFetcher->Fetch())
        .ThrowOnError();

    return TQueryInput{
        .OperandCount = inputFetcher->OperandCount(),
        .InputTables = std::move(inputFetcher->InputTables()),
        .StripeList = std::move(inputFetcher->ResultStripeList()),
        .MiscExtMap = std::move(inputFetcher->MiscExtMap()),
        .DataSourceDirectory = std::move(inputFetcher->DataSourceDirectory()),
        .InputStreamDirectory = std::move(inputFetcher->InputStreamDirectory()),
        .IndexStats = std::move(inputFetcher->IndexStats()),
        .TableStatistics = std::move(inputFetcher->TableStatistics()),
    };
}

std::optional<TColumnarStatistics> FetchStatistics(
    TStorageContext* storageContext,
    std::vector<TTableSchemaPtr> operandSchemas,
    std::vector<std::vector<TTablePtr>> tables,
    const std::vector<std::string>& realColumnNames,
    NTransactionClient::TTransactionId transactionId)
{
    auto inputFetcher = New<TInputFetcher>(
        storageContext,
        std::move(operandSchemas),
        std::move(tables),
        /*keyConditions*/ std::vector<std::optional<DB::KeyCondition>>(),
        /*keyReadRanges*/ std::vector<NChunkClient::TReadRange>(),
        /*needTableStatistics*/ true,
        realColumnNames,
        /*virtualColumnNames*/ std::vector<std::string>(),
        /*indexBuilder*/ std::nullopt,
        transactionId);

    WaitFor(inputFetcher->FetchTablesAndStatistics())
        .ThrowOnError();

    return inputFetcher->TableStatistics();
}

void LogSubqueryDebugInfo(const std::vector<TSubquery>& subqueries, TStringBuf phase, const TLogger& logger)
{
    const auto& Logger = logger;

    i64 totalChunkCount = 0;
    i64 totalDataWeight = 0;
    i64 totalRowCount = 0;
    i64 maxDataWeight = -1;
    i64 minDataWeight = 1024 * 1024 * 1_TB;
    int maxChunkCount = -1;
    int minChunkCount = 1'000'000'000;

    if (subqueries.empty()) {
        YT_TLOG_INFO("Subquery result is empty")
            .With("Phase", phase);
        return;
    }

    for (const auto& subquery : subqueries) {
        const auto& stripeListStatistics = subquery.StripeList->GetAggregateStatistics();
        totalChunkCount += stripeListStatistics.ChunkCount;
        totalDataWeight += stripeListStatistics.DataWeight;
        totalRowCount += stripeListStatistics.RowCount;
        maxDataWeight = std::max(maxDataWeight, stripeListStatistics.DataWeight);
        minDataWeight = std::min(minDataWeight, stripeListStatistics.DataWeight);
        maxChunkCount = std::max(maxChunkCount, stripeListStatistics.ChunkCount);
        minChunkCount = std::min(minChunkCount, stripeListStatistics.ChunkCount);
    }

    YT_TLOG_INFO("Subquery debug info")
        .With("Phase", phase)
        .With("SubqueryCount", subqueries.size())
        .With("TotalChunkCount", totalChunkCount)
        .With("AvgChunkCount", static_cast<double>(totalChunkCount) / subqueries.size())
        .With("MinChunkCount", minChunkCount)
        .With("MaxChunkCount", maxChunkCount)
        .With("TotalDataWeight", totalDataWeight)
        .With("AvgDataWeight", static_cast<double>(totalDataWeight) / subqueries.size())
        .With("MinDataWeight", minDataWeight)
        .With("MaxDataWeight", maxDataWeight)
        .With("TotalRowCount", totalRowCount)
        .With("AvgRowCount", static_cast<double>(totalRowCount) / subqueries.size());
}

std::vector<TSubquery> BuildThreadSubqueries(
    const TQueryInput& queryInput,
    const TQueryAnalysisResult& queryAnalysisResult,
    int jobCount,
    std::optional<double> samplingRate,
    const TStorageContext* storageContext,
    const TSubqueryConfigPtr& config)
{
    const auto& inputStripeListStatistics = queryInput.StripeList->GetAggregateStatistics();

    auto* queryContext = storageContext->QueryContext;
    const auto& Logger = storageContext->Logger;

    YT_TLOG_INFO("Building subqueries")
        .With("TotalDataWeight", inputStripeListStatistics.DataWeight)
        .With("TotalChunkCount", inputStripeListStatistics.ChunkCount)
        .With("TotalRowCount", inputStripeListStatistics.RowCount)
        .With("JobCount", jobCount)
        .With("PoolKind", queryAnalysisResult.PoolKind)
        .With("ReadInOrderMode", queryAnalysisResult.ReadInOrderMode)
        .With("SamplingRate", samplingRate)
        .With("KeyColumnCount", queryAnalysisResult.KeyColumnCount);

    std::vector<TSubquery> subqueries;

    if (inputStripeListStatistics.RowCount * samplingRate.value_or(1.0) < 1.0) {
        YT_TLOG_INFO("Total row count times sampling rate is less than 1, returning empty subqueries");
        return subqueries;
    }

    auto jobSizeSpec = CreateClickHouseJobSizeSpec(
        queryContext->SessionSettings->Execution,
        config,
        inputStripeListStatistics.DataWeight,
        inputStripeListStatistics.RowCount,
        jobCount,
        samplingRate,
        queryAnalysisResult.ReadInOrderMode,
        Logger);

    IPersistentChunkPoolPtr chunkPool;

    TComparator comparator;
    if (queryAnalysisResult.PoolKind == EPoolKind::Unordered) {
        chunkPool = CreateUnorderedChunkPool(
            TUnorderedChunkPoolOptions{
                .JobSizeConstraints = jobSizeSpec.JobSizeConstraints,
                .RowBuffer = queryContext->RowBuffer,
                .Logger = queryContext->Logger.WithTag("Name", "Root"),
            },
            TInputStreamDirectory({TInputStreamDescriptor(false /*isTeleportable*/, true /*isPrimary*/, false /*isVersioned*/)}));
    } else if (queryAnalysisResult.PoolKind == EPoolKind::Sorted) {
        YT_VERIFY(queryAnalysisResult.KeyColumnCount);
        comparator = TComparator{std::vector<ESortOrder>(*queryAnalysisResult.KeyColumnCount, ESortOrder::Ascending)};

        std::vector<IChunkSliceFetcherPtr> chunkSliceFetchers;
        std::vector<int> tableIndexToFetcherIndex;
        THashMap<std::optional<std::string>, int> clusterToFetcherIndex;
        tableIndexToFetcherIndex.reserve(queryInput.InputTables.size());

        for (const auto& table : queryInput.InputTables) {
            auto cluster = table->Path.GetCluster();
            auto [it, inserted] = clusterToFetcherIndex.emplace(
                cluster,
                static_cast<int>(chunkSliceFetchers.size()));
            if (inserted) {
                auto client = queryContext->Client(cluster);
                chunkSliceFetchers.push_back(CreateChunkSliceFetcher(
                    queryContext->Host->GetConfig()->Subquery->ChunkSliceFetcher,
                    client->GetNativeConnection()->GetNodeDirectory(),
                    queryContext->Host->GetClickHouseFetcherInvoker(),
                    /*chunkScraper*/ nullptr,
                    client,
                    queryContext->RowBuffer,
                    queryContext->Logger.WithTag("Cluster", cluster.value_or("local"))));
            }
            tableIndexToFetcherIndex.push_back(it->second);
        }

        auto chunkSliceFetcher = CreateCombiningChunkSliceFetcher(
            std::move(chunkSliceFetchers),
            std::move(tableIndexToFetcherIndex));

        chunkPool = CreateSortedChunkPool(
            TSortedChunkPoolOptions{
                .SortedJobOptions = TSortedJobOptions{
                    .EnableKeyGuarantee = true,
                    .PrimaryComparator = comparator,
                    .PrimaryPrefixLength = *queryAnalysisResult.KeyColumnCount,
                    .ValidateOrder = false,
                    .MaxTotalSliceCount = std::numeric_limits<int>::max() / 2,
                    .JobSizeTrackerOptions = jobSizeSpec.JobSizeTrackerOptions,
                },
                .JobSizeConstraints = jobSizeSpec.JobSizeConstraints,
                .RowBuffer = queryContext->RowBuffer,
                .Logger = queryContext->Logger.WithTag("Name", "Root"),
            },
            CreateCallbackChunkSliceFetcherFactory(BIND([chunkSliceFetcher = std::move(chunkSliceFetcher)] {
                return chunkSliceFetcher;
            })),
            queryInput.InputStreamDirectory);
    } else {
        Y_UNREACHABLE();
    }

    auto adjustDataSliceForPool = [&] (const TDataSlicePtr& dataSlice) {
        if (queryAnalysisResult.PoolKind == EPoolKind::Unordered) {
            dataSlice->LowerLimit().KeyBound = TKeyBound();
            dataSlice->UpperLimit().KeyBound = TKeyBound();

            if (dataSlice->Type == EDataSourceType::UnversionedTable) {
                for (const auto& chunkSlice : dataSlice->ChunkSlices) {
                    chunkSlice->LowerLimit().KeyBound = TKeyBound();
                    chunkSlice->UpperLimit().KeyBound = TKeyBound();
                }
            }

        } else {
            YT_VERIFY(queryAnalysisResult.KeyColumnCount);
            dataSlice->LowerLimit().KeyBound = ShortenKeyBound(dataSlice->LowerLimit().KeyBound, *queryAnalysisResult.KeyColumnCount, queryContext->RowBuffer);
            dataSlice->UpperLimit().KeyBound = ShortenKeyBound(dataSlice->UpperLimit().KeyBound, *queryAnalysisResult.KeyColumnCount, queryContext->RowBuffer);

            if (dataSlice->Type == EDataSourceType::UnversionedTable) {
                // Keep physical chunk-slice bounds aligned with the logical data-slice bounds.
                for (const auto& chunkSlice : dataSlice->ChunkSlices) {
                    chunkSlice->LowerLimit().KeyBound = dataSlice->LowerLimit().KeyBound;
                    chunkSlice->UpperLimit().KeyBound = dataSlice->UpperLimit().KeyBound;
                }
            }
        }
    };

    TReadRangeRegistry inputReadRangeRegistry;

    for (const auto& chunkStripe : queryInput.StripeList->Stripes()) {
        for (const auto& dataSlice : chunkStripe->DataSlices()) {
            if ((dataSlice->LowerLimit().KeyBound && !dataSlice->LowerLimit().KeyBound.IsUniversal()) ||
                (dataSlice->UpperLimit().KeyBound && !dataSlice->UpperLimit().KeyBound.IsUniversal()))
            {
                inputReadRangeRegistry.RegisterDataSlice(dataSlice);
            }
            adjustDataSliceForPool(dataSlice);
        }

        chunkPool->Add(chunkStripe);
    }
    chunkPool->Finish();

    while (true) {
        auto cookie = chunkPool->Extract();
        if (cookie == IChunkPoolOutput::NullCookie) {
            break;
        }
        auto& subquery = subqueries.emplace_back();
        subquery.StripeList = chunkPool->GetStripeList(cookie);

        for (const auto& chunkStripe : subquery.StripeList->Stripes()) {
            for (const auto& dataSlice : chunkStripe->DataSlices()) {
                if (dataSlice->ReadRangeIndex) {
                    auto comparator = queryInput.DataSourceDirectory->DataSources()[dataSlice->GetTableIndex()]->GetComparator();
                    inputReadRangeRegistry.ApplyReadRange(dataSlice, comparator);
                }
            }
        }

        subquery.Cookie = cookie;
        if (queryAnalysisResult.PoolKind == EPoolKind::Sorted) {
            auto bounds = static_cast<ISortedChunkPool*>(chunkPool.Get())->GetBounds(cookie);
            subquery.Bounds.first = TOwningKeyBound::FromRowUnchecked(
                TUnversionedOwningRow(bounds.first.Prefix),
                bounds.first.IsInclusive,
                bounds.first.IsUpper);
            subquery.Bounds.second = TOwningKeyBound::FromRowUnchecked(
                TUnversionedOwningRow(bounds.second.Prefix),
                bounds.second.IsInclusive,
                bounds.second.IsUpper);
        }
    }

    // Pools do not produce results suitable for further query analysis.
    // For each subquery, we produce a single potentially empty slice for each operand.
    // Each slice contains a flattened list of all corresponding data slices.
    // In the end, each stripe list contains exactly one or two stripes, depending
    // on the number of operands.
    for (auto& subquery : subqueries) {
        std::vector<TChunkStripePtr> flattenedStripes(queryInput.OperandCount);
        for (int operandIndex = 0; operandIndex < queryInput.OperandCount; ++operandIndex) {
            flattenedStripes[operandIndex] = New<TChunkStripe>();
        }

        for (const auto& stripe : subquery.StripeList->Stripes()) {
            int operandIndex = queryInput.InputTables[stripe->GetTableIndex()]->OperandIndex;
            YT_VERIFY(operandIndex >= 0);
            YT_VERIFY(operandIndex < queryInput.OperandCount);
            auto& flattenedStripe = flattenedStripes[operandIndex];
            for (const auto& dataSlice : stripe->DataSlices()) {
                flattenedStripe->DataSlices().push_back(dataSlice);
            }
        }

        auto flattenedStripeList = New<TChunkStripeList>();
        flattenedStripeList->Reserve(flattenedStripes.size());

        for (auto& stripe : flattenedStripes) {
            flattenedStripeList->AddStripe(std::move(stripe));
        }

        subquery.StripeList.Swap(flattenedStripeList);
    }

    YT_TLOG_INFO("Pool produced subqueries")
        .With("SubqueryCount", subqueries.size());
    LogSubqueryDebugInfo(subqueries, "AfterPool", Logger);

    if (samplingRate && *samplingRate != 1.0) {
        double sampledSubqueryCount = std::round(*samplingRate * subqueries.size());
        YT_TLOG_INFO("Leaving random subqueries to perform sampling")
            .With("SubqueryCount", subqueries.size())
            .With("SampledSubqueryCount", sampledSubqueryCount);
        std::mt19937 gen;
        std::shuffle(subqueries.begin(), subqueries.end(), gen);
        subqueries.resize(std::min<int>(subqueries.size(), sampledSubqueryCount));
        LogSubqueryDebugInfo(subqueries, "AfterSampling", Logger);
    }

    // TODO(dakovalkov): Should we do it for Unordered chunk pool for the sake of better caching?
    if (queryAnalysisResult.PoolKind == EPoolKind::Sorted) {
        // Data between jobs can not overlap (because of |EnableKeyGuarantee|), therefore we could sort by bounds.
        std::sort(subqueries.begin(), subqueries.end(), [&] (const TSubquery& lhs, const TSubquery& rhs) {
            return comparator.CompareKeyBounds(lhs.Bounds.first, rhs.Bounds.first) < 0;
        });
        LogSubqueryDebugInfo(subqueries, "AfterSort", Logger);
    }

    // Enlarge subqueries if needed.
    {
        std::vector<TSubquery> enlargedSubqueries;
        for (size_t leftIndex = 0, rightIndex = 0; leftIndex < subqueries.size(); leftIndex = rightIndex) {
            i64 dataWeight = 0;
            while (rightIndex < subqueries.size()) {
                dataWeight += subqueries[rightIndex].StripeList->GetAggregateStatistics().DataWeight;
                rightIndex++;
                if (dataWeight >= config->MinDataWeightPerThread) {
                    break;
                }
            }
            if (leftIndex + 1 == rightIndex) {
                enlargedSubqueries.emplace_back(std::move(subqueries[leftIndex]));
            } else {
                YT_TLOG_DEBUG("Joining several subqueries together")
                    .With("LeftIndex", leftIndex)
                    .With("RightIndex", rightIndex)
                    .With("DataWeight", dataWeight);
                auto& enlargedSubquery = enlargedSubqueries.emplace_back();
                enlargedSubquery.StripeList = New<TChunkStripeList>();
                std::vector<TChunkStripePtr> stripes(subqueries[leftIndex].StripeList->Stripes().size());
                for (auto& stripe : stripes) {
                    stripe = New<TChunkStripe>();
                }
                for (size_t index = leftIndex; index < rightIndex; ++index) {
                    for (size_t stripeIndex = 0; stripeIndex < stripes.size(); ++stripeIndex) {
                        for (auto& dataSlice : subqueries[index].StripeList->Stripes()[stripeIndex]->DataSlices()) {
                            stripes[stripeIndex]->DataSlices().emplace_back(std::move(dataSlice));
                        }
                    }
                }

                for (auto& stripe : stripes) {
                    enlargedSubquery.StripeList->AddStripe(std::move(stripe));
                }

                enlargedSubquery.Bounds = {subqueries[leftIndex].Bounds.first, subqueries[rightIndex - 1].Bounds.second};
                // This cookie is used as a hint for sorting in storage distributor, so the following line is ok.
                enlargedSubquery.Cookie = subqueries[leftIndex].Cookie;
            }
        }
        subqueries.swap(enlargedSubqueries);
        LogSubqueryDebugInfo(subqueries, "AfterEnlarging", Logger);
    }

    return subqueries;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
