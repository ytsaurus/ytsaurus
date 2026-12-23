#include "input_manager.h"

#include "helpers.h"
#include "input_transaction_manager.h"
#include "table.h"
#include "task.h"

#include <yt/yt/server/controller_agent/config.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/chunk_scraper.h>
#include <yt/yt/ytlib/chunk_client/chunk_spec_fetcher.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>

#include <yt/yt/ytlib/object_client/helpers.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/chunk_slice_fetcher.h>
#include <yt/yt/ytlib/table_client/chunk_slice_size_fetcher.h>
#include <yt/yt/ytlib/table_client/columnar_statistics_fetcher.h>
#include <yt/yt/ytlib/table_client/table_ypath_proxy.h>

#include <yt/yt/ytlib/tablet_client/helpers.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/client/table_client/check_schema_compatibility.h>

#include <yt/yt/client/scheduler/public.h>

#include <yt/yt/core/concurrency/periodic_yielder.h>

#include <yt/yt/core/misc/expiration_verifier.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <library/cpp/iterator/concatenate.h>

namespace NYT::NControllerAgent::NControllers {

using namespace NApi;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;
using namespace NConcurrency;
using namespace NChunkClient;
using namespace NChunkPools;
using namespace NScheduler;
using namespace NObjectClient;
using namespace NCypressClient;
using namespace NNodeTrackerClient;

using NYT::ToProto;
using NYT::FromProto;

using NLogging::TLogger;
using NTableClient::NProto::TBoundaryKeysExt;
using NTableClient::NProto::THeavyColumnStatisticsExt;
using NTableClient::NProto::THunkChunkRefsExt;

using NApi::NNative::IClientPtr;

namespace {

template <class TReturn, class... TArgs>
auto MakeSafe(TWeakPtr<IInputManagerHost> weakHost, TCallback<TReturn(TArgs...)> callback)
{
    return BIND_NO_PROPAGATE(
        [weakHost, callback = std::move(callback)] (TArgs&&... args) {
            auto strongHost = weakHost.Lock();
            YT_VERIFY(strongHost);
            strongHost->InvokeSafely([&] () {
                callback.Run(std::forward<TArgs>(args)...);
            });
        });
}

bool AreAllElementsEqual(const auto& container, auto compare)
{
    auto invertCompare = [&compare] (const auto& lhs, const auto& rhs) {
        return !compare(lhs, rhs);
    };
    // std::adjacent_find with inverted compare function finds a pair which has different elements.
    return std::adjacent_find(container.begin(), container.end(), invertCompare) == container.end();
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TInputManager::TStripeDescriptor::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Stripe);
    PHOENIX_REGISTER_FIELD(2, Cookie);
    PHOENIX_REGISTER_FIELD(3, Task);
    PHOENIX_REGISTER_FIELD(4, WaitingChunkCount);
}

PHOENIX_DEFINE_TYPE(TInputManager::TStripeDescriptor);

////////////////////////////////////////////////////////////////////////////////

int TInputManager::TInputChunkDescriptor::GetTableIndex() const
{
    YT_VERIFY(!InputChunks.empty());
    return InputChunks[0]->GetTableIndex();
}

bool TInputManager::TInputChunkDescriptor::IsWaiting() const
{
    return State == EInputChunkState::Waiting || State == EInputChunkState::OnProbation;
}

void TInputManager::TInputChunkDescriptor::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, InputStripes);
    PHOENIX_REGISTER_FIELD(2, InputChunks);
    PHOENIX_REGISTER_FIELD(3, State);
}

PHOENIX_DEFINE_TYPE(TInputManager::TInputChunkDescriptor);

////////////////////////////////////////////////////////////////////////////////

TUnavailableChunksWatcher::TUnavailableChunksWatcher(std::vector<IFetcherChunkScraperPtr> chunkScrapers)
    : ChunkScrapers_(std::move(chunkScrapers))
{ }

i64 TUnavailableChunksWatcher::GetUnavailableChunkCount() const
{
    i64 chunkCount = 0;
    for (const auto& scraper : ChunkScrapers_) {
        // NB(coteeq): Can be null if UnavailableChunkStrategy != EUnavailableChunkAction::Wait.
        if (scraper) {
            chunkCount += scraper->GetUnavailableChunkCount();
        }
    }
    return chunkCount;
}

////////////////////////////////////////////////////////////////////////////////

TCombiningSamplesFetcher::TCombiningSamplesFetcher(
    std::vector<TSamplesFetcherPtr> samplesFetchers)
    : SamplesFetchers_(std::move(samplesFetchers))
{ }

TFuture<void> TCombiningSamplesFetcher::Fetch() const
{
    std::vector<TFuture<void>> fetchFutures;
    for (const auto& fetcher : SamplesFetchers_) {
        fetchFutures.push_back(fetcher->Fetch());
    }
    return AllSucceeded(fetchFutures);
}

std::vector<TSample> TCombiningSamplesFetcher::GetSamples() const
{
    std::vector<TSample> samples;
    for (const auto& fetcher : SamplesFetchers_) {
        const auto& newSamples = fetcher->GetSamples();
        samples.insert(
            samples.end(),
            newSamples.begin(),
            newSamples.end());
    }
    return samples;
}

////////////////////////////////////////////////////////////////////////////////

TNodeDirectoryBuilderFactory::TNodeDirectoryBuilderFactory(
    NProto::TJobSpecExt* jobSpecExt,
    TInputManagerPtr inputManager,
    EOperationType operationType)
    : JobSpecExt_(jobSpecExt)
    , InputManager_(std::move(inputManager))
    , IsRemoteCopy_(operationType == EOperationType::RemoteCopy)
{ }

std::shared_ptr<TNodeDirectoryBuilder> TNodeDirectoryBuilderFactory::GetNodeDirectoryBuilder(
    const TChunkStripePtr& stripe)
{
    YT_VERIFY(stripe->GetTableIndex() < std::ssize(InputManager_->InputTables_));
    const auto& clusterName = InputManager_->InputTables_[stripe->GetTableIndex()]->ClusterName;
    if (!IsRemoteCopy_ && IsLocal(clusterName)) {
        // Local node directory is filled by exe-node (see also job.proto).
        // Except for the RemoteCopy operations.
        return nullptr;
    }

    if (!Builders_.contains(clusterName)) {
        NNodeTrackerClient::NProto::TNodeDirectory* protoNodeDirectory;
        if (IsLocal(clusterName)) {
            protoNodeDirectory = JobSpecExt_->mutable_input_node_directory();
        } else {
            auto* remoteClusterProto = &((*JobSpecExt_->mutable_remote_input_clusters())[*clusterName.Underlying()]);
            protoNodeDirectory = remoteClusterProto->mutable_node_directory();
        }
        Builders_.emplace(
            clusterName,
            std::make_shared<TNodeDirectoryBuilder>(
                InputManager_->GetClusterOrCrash(clusterName)->NodeDirectory(),
                protoNodeDirectory));
    }

    return Builders_[clusterName];
}

////////////////////////////////////////////////////////////////////////////////

TInputCluster::TInputCluster(
    TClusterName name,
    TLogger logger)
    : Name_(std::move(name))
    , Logger(logger.WithTag("Cluster", Name_))
{ }

void TInputCluster::InitializeClient(IClientPtr localClient)
{
    if (IsLocal(Name_)) {
        Client_ = localClient;
    } else {
        Client_ = localClient
            ->GetNativeConnection()
            ->GetClusterDirectory()
            ->GetConnectionOrThrow(*Name_.Underlying())
            ->CreateNativeClient(localClient->GetOptions());
    }
}

void TInputCluster::ReportIfHasUnavailableChunks() const
{
    if (!UnavailableInputChunkIds_.empty()) {
        YT_TLOG_INFO("Have pending unavailable input chunks")
            .With("Cluster", Name_)
            .With("SampleChunkIds", MakeShrunkFormattableView(UnavailableInputChunkIds_, TDefaultFormatter(), SampleChunkIdCount));
    }
}

void TInputCluster::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Name_);
    PHOENIX_REGISTER_FIELD(2, Logger);
    PHOENIX_REGISTER_FIELD(3, NodeDirectory_);
    PHOENIX_REGISTER_FIELD(4, InputTables_);
    PHOENIX_REGISTER_FIELD(5, UnavailableInputChunkIds_);
    PHOENIX_REGISTER_FIELD(6, PathToInputTables_);
}

PHOENIX_DEFINE_TYPE(TInputCluster);

TLogger TInputCluster::GetLogger() const
{
    return Logger;
}

////////////////////////////////////////////////////////////////////////////////

TInputManager::TInputManager(IInputManagerHost* host, TLogger logger)
    : Host_(host)
    , Logger(std::move(logger))
{ }

void TInputManager::InitializeClients(IClientPtr client)
{
    for (const auto& [_, cluster] : Clusters_) {
        cluster->InitializeClient(client);
    }
}

void TInputManager::InitializeStructures(
    IClientPtr client,
    const TInputTransactionManagerPtr& inputTransactionManager,
    TClusterResolverPtr clusterResolver)
{
    YT_VERIFY(inputTransactionManager);
    InputTables_.clear();
    Clusters_.clear();
    ClusterResolver_ = std::move(clusterResolver);

    auto ensureCluster = [&](const auto& name) {
        if (!Clusters_.contains(name)) {
            const auto& cluster = Clusters_.emplace(name, New<TInputCluster>(name, Logger)).first->second;
            cluster->InitializeClient(client);
        }
    };

    for (const auto& path : Host_->GetInputTablePaths()) {
        auto clusterName = ClusterResolver_->GetClusterName(path);
        auto table = New<TInputTable>(
            path,
            inputTransactionManager->GetTransactionIdForObject(path));
        table->ColumnRenameDescriptors = path.GetColumnRenameDescriptors().value_or(TColumnRenameDescriptors());
        table->ClusterName = clusterName;
        ensureCluster(clusterName);

        GetClusterOrCrash(clusterName)->InputTables().push_back(table);
        InputTables_.push_back(table);
    }

    if (inputTransactionManager->GetLocalInputTransactionId()) {
        ensureCluster(LocalClusterName);
    }
}

void TInputCluster::LockTables()
{
    //! TODO(ignat): Merge in with lock input files method.
    YT_TLOG_INFO("Locking input tables");

    auto proxy = CreateObjectServiceWriteProxy(Client_);
    auto batchReq = proxy.ExecuteBatchWithRetries(Client_->GetNativeConnection()->GetConfig()->ChunkFetchRetries);

    // Making sure to lock only unique tables to avoid redundant lock requests.
    // It's not unusual for a table to occur multiple times as input in the spec.
    // (A typical scenario is working with multiple ranges of the same table.)
    // NB: Assuming table->Path is normalized.
    THashMap<std::pair<TYPath, TTransactionId>, std::vector<TInputTable*>> pathToInputTables(std::ssize(InputTables_));
    for (const auto& table : InputTables_) {
        pathToInputTables[std::pair{table->GetPath(), *table->TransactionId}].push_back(table.Get());
    }

    for (const auto& [pathTransactionIdPair, tables] : pathToInputTables) {
        auto req = TTableYPathProxy::Lock(pathTransactionIdPair.first);
        req->Tag() = &pathTransactionIdPair;
        req->set_mode(ToProto(ELockMode::Snapshot));
        SetTransactionId(req, pathTransactionIdPair.second);
        GenerateMutationId(req);
        batchReq->AddRequest(req);
    }

    auto batchRspOrError = WaitFor(batchReq->Invoke());
    THROW_ERROR_EXCEPTION_IF_FAILED(GetCumulativeError(batchRspOrError), "Error locking input tables");

    const auto& batchRsp = batchRspOrError.Value();
    for (const auto& rspOrError : batchRsp->GetResponses<TCypressYPathProxy::TRspLock>()) {
        const auto& rsp = rspOrError.Value();
        const auto& pathTransactionIdPair = *std::any_cast<const std::pair<TYPath, TTransactionId>*>(rsp->Tag());
        auto& inputTables = GetOrCrash(pathToInputTables, pathTransactionIdPair);
        auto objectId = FromProto<TObjectId>(rsp->node_id());
        auto revision = FromProto<NHydra::TRevision>(rsp->revision());
        auto externalCellTag = FromProto<TCellTag>(rsp->external_cell_tag());
        auto optionalExternalTransactionId = YT_OPTIONAL_FROM_PROTO(*rsp, external_transaction_id, TTransactionId);
        for (auto& table : inputTables) {
            table->ObjectId = objectId;
            table->Revision = revision;
            table->ExternalCellTag = externalCellTag;
            table->ExternalTransactionId = optionalExternalTransactionId.value_or(*table->TransactionId);
            PathToInputTables_[table->GetPath()].push_back(table);
        }
    }
}

void TInputManager::LockInputTables()
{
    std::vector<TFuture<void>> lockFutures;
    for (const auto& [name, cluster] : Clusters_) {
        lockFutures.push_back(
            BIND(&TInputCluster::LockTables, cluster)
                .AsyncVia(GetCurrentInvoker())
                .Run());
    }
    WaitFor(AllSucceeded(lockFutures))
        .ThrowOnError();
}

void TInputCluster::ValidateOutputTableLockedCorrectly(const TOutputTablePtr& outputTable) const
{
    if (auto it = PathToInputTables_.find(outputTable->GetPath())) {
        for (const auto& inputTable : it->second) {
            // NB: remote copy is a special case.
            // XXX(coteeq): Is it possible for table to change its cell, but remain on the same cluster?
            if (CellTagFromId(inputTable->ObjectId) != CellTagFromId(outputTable->ObjectId)) {
                continue;
            }
            if (inputTable->ObjectId != outputTable->ObjectId || inputTable->Revision != outputTable->Revision) {
                THROW_ERROR_EXCEPTION(
                    NScheduler::EErrorCode::OperationFailedWithInconsistentLocking,
                    "Table %v has changed between taking input and output locks",
                    inputTable->GetPath())
                    .With("input_object_id", inputTable->ObjectId)
                    .With("input_revision", inputTable->Revision)
                    .With("output_object_id", outputTable->ObjectId)
                    .With("output_revision", outputTable->Revision);
            }
        }
    }
}

void TInputManager::ValidateOutputTableLockedCorrectly(const TOutputTablePtr& outputTable) const
{
    if (auto clusterIter = Clusters_.find(LocalClusterName); clusterIter != Clusters_.end()) {
        clusterIter->second->ValidateOutputTableLockedCorrectly(outputTable);
    }
}

IFetcherChunkScraperPtr TInputManager::CreateFetcherChunkScraper(const TInputClusterPtr& cluster) const
{
    return Host_->GetSpec()->UnavailableChunkStrategy == EUnavailableChunkAction::Wait
        ? NChunkClient::CreateFetcherChunkScraper(
            Host_->GetConfig()->ChunkScraper,
            Host_->GetCancelableInvoker(),
            Host_->GetChunkScraperHeavyInvoker(),
            Host_->GetChunkLocationThrottlerManager(),
            cluster->Client(),
            cluster->NodeDirectory(),
            Logger)
        : nullptr;
}

IFetcherChunkScraperPtr TInputManager::CreateFetcherChunkScraper(const TClusterName& clusterName) const
{
    return CreateFetcherChunkScraper(GetOrCrash(Clusters_, clusterName));
}

TMasterChunkSpecFetcherPtr TInputManager::CreateChunkSpecFetcher(
    const TInputClusterPtr& cluster,
    EChunkListContentType chunkListContentType) const
{
    auto yielder = CreatePeriodicYielder(PrepareYieldPeriod);

    auto chunkSpecFetcher = New<TMasterChunkSpecFetcher>(
        cluster->Client(),
        cluster->NodeDirectory(),
        Host_->GetCancelableInvoker(EOperationControllerQueue::Default),
        TMasterChunkSpecFetcherOptions{
            .MaxChunksPerFetch = Host_->GetConfig()->MaxChunksPerFetch,
            .MaxChunksPerLocateRequest = Host_->GetConfig()->MaxChunksPerLocateRequest,
            .FetchRequestInitializer = [&] (const TChunkOwnerYPathProxy::TReqFetchPtr& req, int tableIndex) {
                const auto& table = InputTables_[tableIndex];
                req->set_fetch_all_meta_extensions(false);
                req->add_extension_tags(TProtoExtensionTag<NChunkClient::NProto::TMiscExt>::Value);

                if (table->Path.GetColumns() && Host_->GetSpec()->InputTableColumnarStatistics->Enabled.value_or(Host_->GetConfig()->UseColumnarStatisticsDefault)) {
                    req->add_extension_tags(TProtoExtensionTag<THeavyColumnStatisticsExt>::Value);
                }
                if (table->Dynamic || Host_->IsBoundaryKeysFetchEnabled()) {
                    req->add_extension_tags(TProtoExtensionTag<TBoundaryKeysExt>::Value);
                }
                if (table->Dynamic) {
                    // NB: Unfrozen input tables are copied best-effort: unflushed dynamic stores are omitted.
                    if (!Host_->GetSpec()->EnableDynamicStoreRead.value_or(true) ||
                        Host_->GetSpec()->AllowUnfrozenInputTables)
                    {
                        req->set_omit_dynamic_stores(true);
                    }
                    if (Host_->GetOperationType() == EOperationType::RemoteCopy) {
                        req->set_throw_on_chunk_views(true);
                    }
                    req->add_extension_tags(TProtoExtensionTag<THunkChunkRefsExt>::Value);
                }
                // NB: We always fetch parity replicas since
                // erasure reader can repair data on flight.
                req->set_fetch_parity_replicas(true);
                AddCellTagToSyncWith(req, table->ObjectId);
                SetTransactionId(req, table->ExternalTransactionId);
            },
            .ChunkListContentType = chunkListContentType,
        },
        Logger);

    for (int tableIndex = 0; tableIndex < std::ssize(InputTables_); ++tableIndex) {
        yielder.TryYield();

        const auto& table = InputTables_[tableIndex];
        // NB(coteeq): I could've used cluster.InputTables, but I need
        // passthrough numbering along InputTables_.
        if (table->ClusterName != cluster->Name()) {
            continue;
        }

        if (chunkListContentType == EChunkListContentType::Hunk &&
            Host_->GetOperationType() != EOperationType::RemoteCopy &&
            (!table->Dynamic || !table->Schema->Filter(table->Path.GetColumns())->HasHunkColumns()))
        {
            continue;
        }

        // NB: Hunk chunk lists do not support read ranges.
        auto ranges = chunkListContentType == EChunkListContentType::Hunk
            ? std::vector<TReadRange>{TReadRange()}
            : table->Path.GetNewRanges(table->Comparator, table->Schema->GetKeyColumnTypes());

        // XXX(max42): does this ever happen?
        if (ranges.empty()) {
            continue;
        }

        bool hasColumnSelectors = table->Path.GetColumns().operator bool();

        if (std::ssize(ranges) > Host_->GetConfig()->MaxRangesOnTable) {
            THROW_ERROR_EXCEPTION(
                "Too many ranges on table: maximum allowed %v, actual %v",
                Host_->GetConfig()->MaxRangesOnTable,
                ranges.size())
                .With("table_path", table->Path);
        }

        YT_TLOG_DEBUG("Adding input table for fetch")
            .With("Path", table->GetPath())
            .With("Id", table->ObjectId)
            .With("Dynamic", table->Dynamic)
            .With("ChunkCount", table->ChunkCount)
            .With("RangeCount", ranges.size())
            .With("HasColumnSelectors", hasColumnSelectors)
            .With("EnableDynamicStoreRead", Host_->GetSpec()->EnableDynamicStoreRead);

        chunkSpecFetcher->Add(
            table->ObjectId,
            table->ExternalCellTag,
            table->Dynamic && !table->Schema->IsSorted() ? TUserObject::UndefinedChunkCount : table->ChunkCount,
            tableIndex,
            ranges);
    }

    return chunkSpecFetcher;
}

TFetchInputTablesStatistics TInputManager::FetchInputTables()
{
    auto yielder = CreatePeriodicYielder(PrepareYieldPeriod);

    TFetchInputTablesStatistics fetchStatistics;

    bool useChunkSliceStatistics = true;
    if (auto error = Host_->GetUseChunkSliceStatisticsError(); Host_->GetSpec()->UseChunkSliceStatistics && !error.IsOK()) {
        Host_->SetOperationAlert(EOperationAlertType::UseChunkSliceStatisticsDisabled, error);
        useChunkSliceStatistics = false;
    }

    THashMap<TClusterName, TColumnarStatisticsFetcherPtr> columnarStatisticsFetchers;
    THashMap<TClusterName, TChunkSliceSizeFetcherPtr> chunkSliceSizeFetchers;

    for (const auto& [clusterName, cluster] : Clusters_) {
        columnarStatisticsFetchers[clusterName] = New<TColumnarStatisticsFetcher>(
            Host_->GetCancelableInvoker(),
            cluster->Client(),
            TColumnarStatisticsFetcher::TOptions{
                .Config = Host_->GetConfig()->Fetcher,
                .NodeDirectory = cluster->NodeDirectory(),
                .ChunkScraper = CreateFetcherChunkScraper(cluster),
                .Mode = Host_->GetSpec()->InputTableColumnarStatistics->Mode,
                .EnableEarlyFinish = Host_->GetConfig()->EnableColumnarStatisticsEarlyFinish,
                .Logger = Logger,
                .EnableReadSizeEstimation = Host_->GetSpec()->EnableReadSizeEstimation,
            });

        if (useChunkSliceStatistics) {
            chunkSliceSizeFetchers[clusterName] = New<TChunkSliceSizeFetcher>(
                Host_->GetConfig()->Fetcher,
                cluster->NodeDirectory(),
                Host_->GetCancelableInvoker(),
                /*chunkScraper*/ CreateFetcherChunkScraper(cluster),
                cluster->Client(),
                Logger);
        }
    }

    YT_TLOG_INFO("Fetching input tables");

    THashMap<TClusterName, TMasterChunkSpecFetcherPtr> chunkSpecFetchers;
    std::vector<TFuture<void>> fetchChunkSpecFutures;
    for (const auto& [clusterName, cluster] : Clusters_) {
        auto fetcher = CreateChunkSpecFetcher(cluster, EChunkListContentType::Main);
        chunkSpecFetchers.emplace(clusterName, fetcher);
        fetchChunkSpecFutures.push_back(fetcher->Fetch());
    }

    auto hasHunkColumns = [&] {
        return std::find_if(InputTables_.begin(), InputTables_.end(), [] (const auto& table) {
            return table->Schema->HasHunkColumns();
        }) != InputTables_.end();
    };

    auto hasSelectedHunkColumns = [&] {
        return AnyOf(InputTables_, [] (const auto& table) {
            return table->Dynamic && table->Schema->Filter(table->Path.GetColumns())->HasHunkColumns();
        });
    };

    THashMap<TClusterName, TMasterChunkSpecFetcherPtr> hunkChunkSpecFetchers;
    std::vector<THashSet<TChunkId>> tableHunkChunks;
    // NB: Prefetched hunk chunks bypass the unavailable chunk strategy, so they are only fetched under Wait.
    bool fetchHunkChunkSpecs =
        hasHunkColumns() &&
        (Host_->GetOperationType() == EOperationType::RemoteCopy
            ? Host_->GetConfig()->EnableHunksRemoteCopy
            : Host_->GetConfig()->EnableHunkChunkReplicaPrefetch &&
                hasSelectedHunkColumns() &&
                Host_->GetSpec()->UnavailableChunkStrategy == EUnavailableChunkAction::Wait);
    if (fetchHunkChunkSpecs) {
        tableHunkChunks.resize(InputTables_.size());
        for (const auto& [clusterName, cluster] : Clusters_) {
            auto fetcher = CreateChunkSpecFetcher(cluster, EChunkListContentType::Hunk);
            hunkChunkSpecFetchers.emplace(clusterName, fetcher);
            fetchChunkSpecFutures.push_back(fetcher->Fetch());
        }
    }

    // TODO(coteeq): This is a barrier and probably deserves to be removed.
    WaitFor(AllSucceeded(fetchChunkSpecFutures))
        .ThrowOnError();

    YT_TLOG_INFO("Input tables fetched");

    auto processHunkChunk = [&] (const NChunkClient::NProto::TChunkSpec& chunkSpec) {
        yielder.TryYield();

        auto chunkId = FromProto<TChunkId>(chunkSpec.chunk_id());
        if (IsJournalChunkId(chunkId) && Host_->GetOperationType() == EOperationType::RemoteCopy) {
            THROW_ERROR_EXCEPTION("Journal hunk chunks are not supported yet");
        }
    };

    for (const auto& [_, chunkSpecFetcher] : hunkChunkSpecFetchers) {
        for (const auto& chunkSpec : chunkSpecFetcher->ChunkSpecs()) {
            processHunkChunk(chunkSpec);
        }
    }

    auto processChunk = [&] (const NChunkClient::NProto::TChunkSpec& chunkSpec) {
        yielder.TryYield();

        int tableIndex = chunkSpec.table_index();
        auto& table = InputTables_[tableIndex];
        auto& columnarStatisticsFetcher = columnarStatisticsFetchers[table->ClusterName];
        auto& chunkSliceSizeFetcher = chunkSliceSizeFetchers[table->ClusterName];

        // NB: Hunk storage keeps hunks in journal chunks; their replicas are not prefetched.
        if (FromProto<EChunkFormat>(chunkSpec.chunk_meta().format()) == EChunkFormat::HunkJournal) {
            return;
        }

        auto inputChunk = New<TInputChunk>(
            chunkSpec,
            /*keyColumnCount*/ table->Comparator.GetLength());
        inputChunk->SetTableIndex(tableIndex);
        inputChunk->SetChunkIndex(fetchStatistics.ChunkCount++);

        if (inputChunk->IsDynamicStore() && !table->Schema->IsSorted()) {
            if (!InputHasOrderedDynamicStores_) {
                YT_TLOG_DEBUG("Operation input has ordered dynamic stores, job interrupts are disabled")
                    .With("TableId", table->ObjectId)
                    .With("TablePath", table->GetPath());
                InputHasOrderedDynamicStores_ = true;
            }
        }

        if (inputChunk->HunkChunkRefsExt()) {
            YT_VERIFY(table->Schema->HasHunkColumns());
            YT_VERIFY(table->Dynamic || !table->Schema->IsSorted());
        }

        if (inputChunk->GetRowCount() > 0 || inputChunk->IsFile() || inputChunk->IsHunk()) {
            // Input chunks may have zero row count in case of unsensible read range with coinciding
            // lower and upper row index. We skip such chunks.
            // NB(coteeq): File chunks have zero rows as well, but we want to be able to remote_copy them.
            // NB(alexelexa): As well as hunk chunks.

            if (inputChunk->IsHunk()) {
                YT_VERIFY(std::ssize(tableHunkChunks) > tableIndex);
                auto [it, inserted] = tableHunkChunks[tableIndex].insert(inputChunk->GetChunkId());
                if (inserted) {
                    if (Host_->GetOperationType() == EOperationType::RemoteCopy) {
                        table->HunkChunks.emplace_back(inputChunk);
                    }

                    RegisterInputChunk(inputChunk);
                }
            } else {
                table->Chunks.emplace_back(inputChunk);
                RegisterInputChunk(inputChunk);
            }

            for (const auto& extension : chunkSpec.chunk_meta().extensions().extensions()) {
                fetchStatistics.ExtensionSize += extension.data().size();
            }

            bool shouldSkipChunkInFetchers =
                (inputChunk->IsHunk() && Host_->GetOperationType() != EOperationType::RemoteCopy) ||
                (inputChunk->IsUnavailable(Host_->GetChunkAvailabilityPolicy()) &&
                    Host_->GetSpec()->UnavailableChunkStrategy == EUnavailableChunkAction::Skip);

            // We only fetch chunk slice sizes for unversioned table chunks with non-trivial limits.
            // We do not fetch slice sizes in cases when ChunkSliceFetcher should later be used, since it performs similar computations and will misuse the scaling factors.
            // To be more exact, we do not fetch slice sizes in operations that use any of the two sorted controllers.
            bool willFetchChunkSliceStatistics =
                !shouldSkipChunkInFetchers &&
                chunkSliceSizeFetcher &&
                !table->IsVersioned() &&
                !inputChunk->IsCompleteChunk() &&
                Host_->GetSpec()->UseChunkSliceStatistics;
            if (willFetchChunkSliceStatistics) {
                YT_VERIFY(!inputChunk->IsFile());

                if (auto columns = table->Path.GetColumns()) {
                    chunkSliceSizeFetcher->AddChunk(inputChunk, MapNamesToStableNames(*table->Schema, *columns, NonexistentColumnName));
                } else {
                    chunkSliceSizeFetcher->AddChunk(inputChunk);
                }
            }

            // We fetch columnar statistics only for the tables that have column selectors specified.
            // NB: We do not fetch columnar statistics for chunks for which chunk slice statistics are fetched
            // because chunk slice statistics already take columns into consideration.
            auto hasColumnSelectors = table->Path.GetColumns().has_value();
            if (!shouldSkipChunkInFetchers &&
                !willFetchChunkSliceStatistics &&
                hasColumnSelectors &&
                Host_->GetSpec()->InputTableColumnarStatistics->Enabled.value_or(Host_->GetConfig()->UseColumnarStatisticsDefault))
            {
                auto stableColumnNames = MapNamesToStableNames(
                    *table->Schema,
                    *table->Path.GetColumns(),
                    NonexistentColumnName);
                columnarStatisticsFetcher->AddChunk(inputChunk, stableColumnNames, table->Schema);
            }

            if (hasColumnSelectors) {
                inputChunk->SetValuesPerRow(table->Path.GetColumns()->size());
            } else if (table->Schema && table->Schema->IsStrict()) {
                inputChunk->SetValuesPerRow(table->Schema->Columns().size());
            }
        }
    };

    for (const auto& [_, chunkSpecFetcher] : Concatenate(chunkSpecFetchers, hunkChunkSpecFetchers)) {
        for (const auto& chunkSpec : chunkSpecFetcher->ChunkSpecs()) {
            processChunk(chunkSpec);
        }
    }

    std::vector<TFuture<void>> statisticsFutures;
    for (const auto& [clusterName, fetcher] : columnarStatisticsFetchers) {
        if (fetcher->GetChunkCount() > 0) {
            YT_TLOG_INFO("Fetching chunk columnar statistics for tables with column selectors")
                .With("Cluster", clusterName)
                .With("ChunkCount", fetcher->GetChunkCount());
            Host_->MaybeCancel(ECancelationStage::ColumnarStatisticsFetch);

            auto applySelectivityFactors =
                BIND([fetcher, Logger = GetClusterOrCrash(clusterName)->GetLogger()] {
                    YT_TLOG_INFO("Columnar statistics fetched");
                    fetcher->ApplyColumnSelectivityFactors();
                })
                    .AsyncVia(GetCurrentInvoker());

            statisticsFutures.push_back(
                fetcher->Fetch().Apply(applySelectivityFactors));
        }
    }

    for (const auto& [clusterName, fetcher] : chunkSliceSizeFetchers) {
        if (fetcher && fetcher->GetChunkCount() > 0) {
            YT_TLOG_INFO("Fetching input chunk slice statistics for input tables")
                .With("Cluster", clusterName)
                .With("ChunkCount", fetcher->GetChunkCount());

            auto applySelectivityFactors =
                BIND([fetcher, Logger = GetClusterOrCrash(clusterName)->GetLogger()] {
                    YT_TLOG_INFO("Input chunk slice statistics fetched");
                    fetcher->ApplyBlockSelectivityFactors();
                })
                    .AsyncVia(GetCurrentInvoker());

            statisticsFutures.push_back(
                fetcher->Fetch().Apply(applySelectivityFactors));
        }
    }

    WaitFor(AllSucceeded(statisticsFutures))
        .ThrowOnError();

    for (auto& [_, fetcher] : columnarStatisticsFetchers) {
        VerifyEventualExpiration(std::move(fetcher), Logger);
    }
    for (auto& [_, fetcher] : chunkSliceSizeFetchers) {
        VerifyEventualExpiration(std::move(fetcher), Logger);
    }

    YT_TLOG_INFO("All statistics fetched from nodes");

    // TODO(galtsev): remove after YT-20281 is fixed
    if (AnyOf(InputTables_, IsStaticTableWithHunks)) {
        InputHasStaticTableWithHunks_ = true;
        YT_TLOG_INFO("Static tables with hunks found, disabling job splitting");
    }

    return fetchStatistics;
}

void TInputManager::Prepare()
{
    if (!InputTables_.empty()) {
        FetchInputTablesAttributes();
        for (const auto& table : InputTables_) {
            if (table->IsFile()) {
                TError error;
                if (table->Path.GetColumns()) {
                    error = TError("Input file path must not contain column selectors");
                }
                if (
                    table->Path.Attributes().Contains("upper_limit") ||
                    table->Path.Attributes().Contains("lower_limit") ||
                    table->Path.Attributes().Contains("ranges")) {
                    error = TError("Input file path must not contain row selectors");
                }

                if (!error.IsOK()) {
                    error.Add("path", table->Path);
                    THROW_ERROR error;
                }
            }
        }
    } else {
        YT_TLOG_INFO("Operation has no input tables");
    }
}

void TInputManager::FetchInputTablesAttributes()
{
    YT_TLOG_INFO("Getting input tables attributes");

    // NB(coteeq): Transaction id may still be NullTransactionId.
    YT_VERIFY(
        AllOf(
            InputTables_,
            [] (const auto& table) {
                return table->TransactionId.has_value();
            }));

    std::vector<TFuture<void>> getBasicAttributesFutures;
    for (const auto& [_, cluster] : Clusters_) {
        auto getAttributes = BIND([&] {
            GetUserObjectBasicAttributes(
                cluster->Client(),
                MakeUserObjectList(cluster->InputTables()),
                /*defaultTransactionId*/ NullTransactionId,
                Logger,
                Host_->GetInputTablePermission(),
                TGetUserObjectBasicAttributesOptions{
                    .OmitInaccessibleColumns = Host_->GetSpec()->OmitInaccessibleColumns,
                    .OmitInaccessibleRows = Host_->GetSpec()->OmitInaccessibleRows,
                    .PopulateSecurityTags = true,
                    .RenameColumns = true,
                });

            for (const auto& table : cluster->InputTables()) {
                if (table->Path.HasRowIndexInRanges() && table->RowLevelAcl) {
                    THROW_ERROR_EXCEPTION("Cannot use ranges with \"row_index\" to read a table with row-level ACL")
                        .With("path", table->Path);
                }
            }
        });

        getBasicAttributesFutures.push_back(
            getAttributes
                .AsyncVia(GetCurrentInvoker())
                .Run());
    }

    WaitFor(AllSucceeded(getBasicAttributesFutures))
        .ThrowOnError();

    Host_->ValidateInputTablesTypes();

    std::vector<TYsonString> omittedInaccessibleColumnsList;
    for (const auto& table : InputTables_) {
        if (!table->OmittedInaccessibleColumns.empty()) {
            omittedInaccessibleColumnsList.push_back(BuildYsonStringFluently()
                .BeginMap()
                    .Item("path").Value(table->GetPath())
                    .Item("columns").Value(table->OmittedInaccessibleColumns)
                .EndMap());
        }
    }
    if (!omittedInaccessibleColumnsList.empty()) {
        auto error = TError("Some columns of input tables are inaccessible and were omitted")
            .With("input_tables", omittedInaccessibleColumnsList);
        Host_->SetOperationAlert(EOperationAlertType::OmittedInaccessibleColumnsInInputTables, error);
    }

    THashMap<TCellTag, std::vector<TInputTablePtr>> externalCellTagToTables;
    for (const auto& table : InputTables_) {
        externalCellTagToTables[table->ExternalCellTag].push_back(table);
    }

    std::vector<TFuture<TObjectServiceProxy::TRspExecuteBatchPtr>> asyncResults;
    for (const auto& [externalCellTag, tables] : externalCellTagToTables) {
        YT_VERIFY(
            AreAllElementsEqual(
                tables,
                [] (const auto& lhs, const auto& rhs) {
                    return lhs->ClusterName == rhs->ClusterName;
                }));
        auto proxy = CreateObjectServiceReadProxy(
            GetClusterOrCrash(tables[0]->ClusterName)->Client(),
            EMasterChannelKind::Follower,
            externalCellTag);
        auto batchReq = proxy.ExecuteBatch();
        for (const auto& table : tables) {
            auto req = TTableYPathProxy::Get(table->GetObjectIdPath() + "/@");
            ToProto(req->mutable_attributes()->mutable_keys(), std::vector<std::string>{
                "dynamic",
                "chunk_count",
                "retained_timestamp",
                "schema_mode",
                "schema_id",
                "unflushed_timestamp",
                "content_revision",
                "primary_medium",
                "enable_dynamic_store_read",
                "tablet_state",
                "account",
                "mount_config",
                "hunk_storage_id",
            });
            AddCellTagToSyncWith(req, table->ObjectId);
            SetTransactionId(req, table->ExternalTransactionId);
            req->Tag() = table;
            batchReq->AddRequest(req);
        }

        asyncResults.push_back(batchReq->Invoke());
    }

    auto checkError = [] (const auto& error) {
        THROW_ERROR_EXCEPTION_IF_FAILED(error, "Error getting attributes of input tables");
    };

    auto result = WaitFor(AllSucceeded(asyncResults));
    checkError(result);

    THashMap<TInputTablePtr, IAttributeDictionaryPtr> tableAttributes;
    for (const auto& batchRsp : result.Value()) {
        checkError(GetCumulativeError(batchRsp));
        for (const auto& rspOrError : batchRsp->GetResponses<TTableYPathProxy::TRspGet>()) {
            const auto& rsp = rspOrError.Value();
            auto attributes = ConvertToAttributes(TYsonString(rsp->value()));
            auto table = std::any_cast<TInputTablePtr>(rsp->Tag());
            tableAttributes.emplace(std::move(table), std::move(attributes));
        }
    }

    if (Host_->GetConfig()->ForbidOperationsOnOffshoreMedia) {
        const auto& mediumDirectory = Host_->GetMediumDirectory();
        for (const auto& [table, attributes] : tableAttributes) {
            auto mediumName = attributes->Get<std::string>("primary_medium");
            auto mediumDescriptor = mediumDirectory->FindByName(mediumName);
            if (mediumDescriptor && mediumDescriptor->IsOffshore()) {
                THROW_ERROR_EXCEPTION(
                    "Operations on tables with offshore medium are forbidden by controller agent configuration")
                    .With("table_path", table->GetPath())
                    .With("primary_medium", mediumName);
            }
        }
    }

    bool needFetchSchemas = !InputTables_.empty() && InputTables_[0]->Type == EObjectType::Table;

    if (needFetchSchemas) {
        // Fetch the schemas based on schema IDs. We didn't fetch the schemas initially to allow deduplication
        // if there are multiple tables sharing same schema.
        for (const auto& [table, attributes] : tableAttributes) {
            table->SchemaId = attributes->Get<TGuid>("schema_id");
        }

        std::vector<TFuture<void>> fetchSchemasFutures;
        for (const auto& [_, cluster] : Clusters_) {
            fetchSchemasFutures.push_back(
                BIND([client = cluster->Client(), tables = cluster->InputTables()] {
                    FetchTableSchemas(
                        client,
                        tables);
                })
                    .AsyncVia(GetCurrentInvoker())
                    .Run());
        }

        WaitFor(AllSucceeded(fetchSchemasFutures))
            .ThrowOnError();
    }

    for (const auto& [index, table] : SEnumerate(InputTables_)) {
        table->RlsReadSpec = TRlsReadSpec::BuildFromRowLevelAclAndTableSchema(
            table->Schema,
            table->RowLevelAcl,
            Host_->GetAuthenticatedUser(),
            Logger().WithTag("TableIndex", index));
        YT_TLOG_INFO_IF(table->RlsReadSpec, "Input table has non-trivial RLS read spec")
            .With("Path", table->GetPath())
            .With("TableIndex", index)
            .With("RlsReadSpec", table->RlsReadSpec);
    }

    bool haveTablesWithEnabledDynamicStoreRead = false;

    for (const auto& [table, attributes] : tableAttributes) {
        table->ChunkCount = attributes->Get<int>("chunk_count");
        table->ContentRevision = attributes->Get<NHydra::TRevision>("content_revision");
        table->Account = attributes->Get<std::string>("account");
        if (table->Type == EObjectType::File) {
            // NB(coteeq): Files have none of the following attributes.
            continue;
        }

        table->Dynamic = attributes->Get<bool>("dynamic");
        if (table->Schema->IsSorted()) {
            table->Comparator = table->Schema->ToComparator();
        }
        table->SchemaMode = attributes->Get<ETableSchemaMode>("schema_mode");
        table->HunkStorageId = attributes->Get<THunkStorageId>("hunk_storage_id", NullObjectId);

        haveTablesWithEnabledDynamicStoreRead |= attributes->Get<bool>("enable_dynamic_store_read", false);

        // Validate that timestamp is correct.
        ValidateDynamicTableTimestamp(
            table->Path,
            table->Dynamic,
            *table->Schema,
            *attributes,
            !Host_->GetSpec()->EnableDynamicStoreRead.value_or(true));

        YT_TLOG_INFO("Input table locked")
            .With("Path", table->GetPath())
            .With("ObjectId", table->ObjectId)
            .With("Schema", *table->Schema)
            .With("Dynamic", table->Dynamic)
            .With("ChunkCount", table->ChunkCount)
            .With("SecurityTags", table->SecurityTags)
            .WithFormat("Revision", "%x", table->Revision)
            .WithFormat("ContentRevision", "%x", table->ContentRevision);

        // NB(coteeq): This MUST happen after creation of table->RlsReadSpec.
        // Otherwise we will mess up column names for RLS.
        if (!table->ColumnRenameDescriptors.empty()) {
            if (table->Path.GetTeleport()) {
                THROW_ERROR_EXCEPTION("Cannot rename columns in table with teleport")
                    .With("table_path", table->Path);
            }
            YT_TLOG_DEBUG("Start renaming columns of input table");
            auto description = Format("input table %v", table->GetPath());
            table->Schema = RenameColumnsInSchema(
                description,
                table->Schema,
                table->Dynamic,
                table->ColumnRenameDescriptors,
                /*changeStableName*/ !Host_->GetConfig()->EnableTableColumnRenaming);
            YT_TLOG_DEBUG("Columns of input table are renamed")
                .With("Path", table->GetPath())
                .With("NewSchema", *table->Schema)
                .With("RenamedOmittedInaccessibleColumns", table->OmittedInaccessibleColumns);
        }

        if (Host_->GetOperationType() == EOperationType::RemoteCopy) {
            if (table->Dynamic) {
                if (!Host_->GetConfig()->EnableVersionedRemoteCopy) {
                    THROW_ERROR_EXCEPTION("Remote copy for dynamic tables is disabled")
                        .With("table_path", table->Path);
                }

                auto tabletState = attributes->Get<ETabletState>("tablet_state");
                if (tabletState != ETabletState::Frozen && tabletState != ETabletState::Unmounted) {
                    if (!Host_->GetSpec()->AllowUnfrozenInputTables) {
                        THROW_ERROR_EXCEPTION("Input table has tablet state %Qlv: expected %Qlv or %Qlv",
                            tabletState,
                            ETabletState::Frozen,
                            ETabletState::Unmounted)
                            .With("table_path", table->Path);
                    }
                }
            } else if (table->Schema->HasHunkColumns()) {
                // NB: This is due to prohibition of remote copy of journal hunk chunks.
                THROW_ERROR_EXCEPTION("Remote copy for static tables with hunks is not supported")
                    .With("table_path", table->Path);
            }

            if (table->Schema->HasHunkColumns()) {
                if (!Host_->GetConfig()->EnableHunksRemoteCopy &&
                    !Host_->GetSpec()->BypassHunkRemoteCopyProhibition.value_or(false))
                {
                    THROW_ERROR_EXCEPTION("Remote copy for tables with hunks is disabled")
                        .With("table_path", table->Path);
                }

                if (!Host_->GetConfig()->EnableCompressionDictionaryRemoteCopy && HasCompressionDictionaries(attributes)) {
                    THROW_ERROR_EXCEPTION("Remote copy for tables with compression dictionaries is not supported")
                        .With("table_path", table->Path);
                }
            }

            if (table->HunkStorageId) {
                THROW_ERROR_EXCEPTION("Remote copy for tables connected to hunk storage is not supported")
                    .With("table_path", table->Path);
            }
        }
    }

    if (Host_->GetSpec()->EnableDynamicStoreRead == true && !haveTablesWithEnabledDynamicStoreRead) {
        Host_->SetOperationAlert(
            EOperationAlertType::NoTablesWithEnabledDynamicStoreRead,
            TError(
                "enable_dynamic_store_read in operation spec set to true, "
                "but no input tables have @enable_dynamic_store_read attribute set"));
    }
}

void TInputManager::AdjustSchemas(const TTableSchema::TSystemColumnOptions& systemColumnOptions)
{
    for (const auto& table: InputTables_) {
        table->Schema = table->Schema->WithSystemColumns({
            .EnableTableIndex = systemColumnOptions.EnableTableIndex,
            // Row index for sorted dynamic tables cannot be computed.
            .EnableRowIndex = systemColumnOptions.EnableRowIndex && (!table->Dynamic || !table->Schema->IsSorted()),
            .EnableRangeIndex = systemColumnOptions.EnableRangeIndex,
        });
    }
}

void TInputManager::InitInputChunkScrapers()
{
    for (const auto& [clusterName, cluster] : Clusters_) {
        YT_VERIFY(!cluster->ChunkScraper());
        cluster->ChunkScraper() = New<TChunkScraper>(
            Host_->GetConfig()->ChunkScraper,
            Host_->GetCancelableInvoker(),
            Host_->GetChunkScraperHeavyInvoker(),
            Host_->GetChunkLocationThrottlerManager(),
            cluster->Client(),
            cluster->NodeDirectory(),
            MakeSafe(
                MakeWeak(Host_),
                BIND(&TInputManager::OnInputChunkBatchLocated, MakeWeak(this))),
            Host_->GetChunkAvailabilityPolicy(),
            Logger.WithTag("Cluster", clusterName));
    }

    for (const auto& [chunkId, chunkDescriptor] : InputChunkMap_) {
        if (!IsDynamicTabletStoreType(TypeFromId(chunkId))) {
            auto cluster = GetClusterOrCrash(chunkDescriptor);
            cluster->ChunkScraper()->Add(chunkId);
        }
    }

    for (const auto& [clusterName, cluster] : Clusters_) {
        for (auto chunkId : cluster->UnavailableInputChunkIds()) {
            cluster->ChunkScraper()->OnChunkBecameUnavailable(chunkId);
        }
        if (!cluster->UnavailableInputChunkIds().empty()) {
            YT_TLOG_INFO("Waiting for unavailable input chunks")
                .With("Cluster", clusterName)
                .With("Count", cluster->UnavailableInputChunkIds().size())
                .With("SampleIds", MakeShrunkFormattableView(cluster->UnavailableInputChunkIds(), TDefaultFormatter(), SampleChunkIdCount));
            cluster->ChunkScraper()->Start();
        }
    }
}

bool TInputManager::CanInterruptJobs() const
{
    for (auto& table : InputTables_) {
        // TODO(galtsev): Hot fix for YT-23460, see also YT-17003.
        if (table->Path.GetForeign() && table->Path.GetNewRanges(table->Comparator).size() > 1) {
            return false;
        }

        // TODO(dave11ar): Hot fix for YT-26795.
        if (table->Path.GetVersionedReadOptions().ReadMode != EVersionedIOMode::Default) {
            return false;
        }
    }

    return !InputHasOrderedDynamicStores_ && !InputHasStaticTableWithHunks_;
}

bool TInputManager::HasRowLevelAcl() const
{
    return AnyOf(InputTables_, [] (const auto& table) { return table->RowLevelAcl.has_value(); });
}

bool TInputManager::HasSkippedInputChunks() const
{
    return HasSkippedInputChunks_;
}

const std::vector<TInputTablePtr>& TInputManager::GetInputTables() const
{
    return InputTables_;
}

void TInputManager::RegisterInputStripe(
    const TChunkStripePtr& stripe,
    const TTaskPtr& task)
{
    THashSet<TChunkId> visitedChunks;

    auto stripeDescriptor = New<TStripeDescriptor>();
    stripeDescriptor->Stripe = stripe;
    stripeDescriptor->Task = task;
    stripeDescriptor->Cookie = task->GetChunkPoolInput()->Add(stripe);

    auto registerChunk = [&] (TChunkId chunkId) {
        if (!visitedChunks.insert(chunkId).second) {
            return false;
        }

        auto& chunkDescriptor = GetOrCrash(InputChunkMap_, chunkId);
        chunkDescriptor.InputStripes.push_back(stripeDescriptor);

        if (chunkDescriptor.IsWaiting()) {
            ++stripeDescriptor->WaitingChunkCount;
        }

        return true;
    };

    bool prefetchHunkChunks =
        Host_->GetConfig()->EnableHunkChunkReplicaPrefetch &&
        Host_->GetOperationType() != EOperationType::RemoteCopy;
    for (const auto& dataSlice : stripe->DataSlices()) {
        for (const auto& slice : dataSlice->ChunkSlices) {
            auto inputChunk = slice->GetInputChunk();
            if (!registerChunk(inputChunk->GetChunkId())) {
                continue;
            }

            const auto& hunkChunkRefsExt = inputChunk->HunkChunkRefsExt();
            if (!prefetchHunkChunks || !hunkChunkRefsExt) {
                continue;
            }

            for (const auto& hunkChunkRef : hunkChunkRefsExt->refs()) {
                auto hunkChunkId = FromProto<TChunkId>(hunkChunkRef.chunk_id());
                if (InputChunkMap_.contains(hunkChunkId)) {
                    registerChunk(hunkChunkId);
                }
            }
        }
    }

    if (stripeDescriptor->WaitingChunkCount > 0) {
        task->GetChunkPoolInput()->Suspend(stripeDescriptor->Cookie);
    }
}

TInputChunkPtr TInputManager::GetInputChunk(
    TChunkId chunkId,
    std::optional<int> chunkIndex) const
{
    auto inputChunk = FindInputChunk(chunkId, chunkIndex);
    YT_VERIFY(inputChunk);
    return inputChunk;
}

TInputChunkPtr TInputManager::FindInputChunk(
    TChunkId chunkId,
    std::optional<int> chunkIndex) const
{
    const auto* chunkDescriptor = InputChunkMap_.FindPtr(chunkId);
    if (!chunkDescriptor) {
        return nullptr;
    }

    const auto& inputChunks = chunkDescriptor->InputChunks;
    if (!chunkIndex) {
        YT_VERIFY(!inputChunks.empty());
        return inputChunks.front();
    }

    auto chunkIt = std::find_if(
        inputChunks.begin(),
        inputChunks.end(),
        [&] (const TInputChunkPtr& inputChunk) -> bool {
            return inputChunk->GetChunkIndex() == chunkIndex;
        });
    return chunkIt == inputChunks.end() ? nullptr : *chunkIt;
}

void TInputManager::OnInputChunkBatchLocated(
    const std::vector<TScrapedChunkInfo>& chunkBatch)
{
    YT_ASSERT_INVOKER_AFFINITY(Host_->GetCancelableInvoker());

    for (const auto& chunkInfo : chunkBatch) {
        if (chunkInfo.Availability == EChunkAvailability::Missing) {
            // We must have locked all the relevant input chunks, but when user transaction is aborted
            // there can be a race between operation completion and chunk scraper.
            Host_->OnOperationFailed(TError("Input chunk %v is missing", chunkInfo.ChunkId));
            return;
        }

        auto& descriptor = GetOrCrash(InputChunkMap_, chunkInfo.ChunkId);
        YT_VERIFY(!descriptor.InputChunks.empty());

        if (chunkInfo.Availability == EChunkAvailability::Unavailable) {
            OnInputChunkUnavailable(chunkInfo.ChunkId, &descriptor, EChunkUnavailabilitySource::Scraper);
        } else {
            OnInputChunkAvailable(chunkInfo.ChunkId, chunkInfo.Replicas, &descriptor);
        }
    }

    YT_TLOG_DEBUG("Located another batch of chunks")
        .With("Count", size(chunkBatch));

    for (const auto& [_, cluster] : Clusters_) {
        cluster->ReportIfHasUnavailableChunks();
        // NB(apollo1321): It is safe to stop chunk scrapers only after processing all scraped chunks.
        // Otherwise we can stop chunk scraper prematurely and operation will hang forever.
        if (cluster->UnavailableInputChunkIds().empty()) {
            cluster->ChunkScraper()->Stop();
        }
    }
}

void TInputManager::OnInputChunkAvailable(
    TChunkId chunkId,
    const TChunkReplicaList& replicas,
    TInputChunkDescriptor* descriptor)
{
    YT_ASSERT_INVOKER_AFFINITY(Host_->GetCancelableInvoker(EOperationControllerQueue::Default));

    if (!descriptor->IsWaiting()) {
        return;
    }

    UnregisterUnavailableInputChunk(chunkId);

    // Update replicas in place for all input chunks with current chunkId.
    for (const auto& chunkSpec : descriptor->InputChunks) {
        chunkSpec->SetReplicas(replicas);
    }

    descriptor->State = EInputChunkState::Active;

    for (auto& inputStripe : descriptor->InputStripes) {
        YT_VERIFY(inputStripe->WaitingChunkCount > 0);
        --inputStripe->WaitingChunkCount;
        if (inputStripe->WaitingChunkCount > 0) {
            continue;
        }

        const auto& task = inputStripe->Task;
        task->GetChunkPoolInput()->Resume(inputStripe->Cookie);
        Host_->UpdateTask(task.Get());
    }
}

void TInputManager::OnInputChunkUnavailable(
    TChunkId chunkId,
    TInputChunkDescriptor* descriptor,
    EChunkUnavailabilitySource source)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(Host_->GetCancelableInvokerPool());

    auto failOperation = [&] {
        Host_->OnOperationFailed(TError(
            NChunkClient::EErrorCode::ChunkUnavailable,
            "Input chunk %v is unavailable",
            chunkId));
    };

    bool probationEnabled = Host_->GetConfig()->EnableChunkProbationForFailTactics;
    bool wasOnProbation = descriptor->State == EInputChunkState::OnProbation;
    bool confirmedByScraper = wasOnProbation && source == EChunkUnavailabilitySource::Scraper;

    if (descriptor->State != EInputChunkState::Active) {
        if (probationEnabled && confirmedByScraper) {
            failOperation();
        }

        if (!probationEnabled && wasOnProbation) {
            // The chunk entered probation before the flag was disabled.
            failOperation();
        }
        return;
    }

    RegisterUnavailableInputChunk(chunkId);

    switch (Host_->GetSpec()->UnavailableChunkTactics) {
        case EUnavailableChunkAction::Fail:
            if (probationEnabled) {
                MarkInputChunkWaiting(descriptor, EInputChunkState::OnProbation);
            } else {
                MarkInputChunkWaiting(descriptor, EInputChunkState::Waiting);
                failOperation();
            }
            break;

        case EUnavailableChunkAction::Skip: {
            HasSkippedInputChunks_ = true;
            descriptor->State = EInputChunkState::Skipped;
            for (const auto& inputStripe : descriptor->InputStripes) {
                auto& dataSlices = inputStripe->Stripe->DataSlices();
                dataSlices.erase(
                    std::remove_if(
                        dataSlices.begin(),
                        dataSlices.end(),
                        [&] (const TDataSlicePtr& slice) {
                            if (slice->IsTrivial()) {
                                return chunkId == slice->GetSingleUnversionedChunk()->GetChunkId();
                            }
                            //FIXME(savrus) allow data slices to be unavailable.
                            Host_->OnOperationFailed(TError(
                                NChunkClient::EErrorCode::ChunkUnavailable,
                                "Dynamic table chunk %v became unavailable",
                                chunkId));
                            return true;
                        }),
                    dataSlices.end());

                // Store information that chunk disappeared in the chunk mapping.
                for (const auto& chunk : descriptor->InputChunks) {
                    inputStripe->Task->GetChunkMapping()->OnChunkDisappeared(chunk);
                }

                Host_->UpdateTask(inputStripe->Task.Get());
            }
            break;
        }

        case EUnavailableChunkAction::Wait:
            MarkInputChunkWaiting(descriptor, EInputChunkState::Waiting);
            break;

        default:
            YT_ABORT();
    }
}

void TInputManager::MarkInputChunkWaiting(TInputChunkDescriptor* descriptor, EInputChunkState state)
{
    YT_VERIFY(descriptor->State == EInputChunkState::Active);
    descriptor->State = state;
    YT_VERIFY(descriptor->IsWaiting());
    for (const auto& inputStripe : descriptor->InputStripes) {
        if (inputStripe->WaitingChunkCount == 0) {
            inputStripe->Task->GetChunkPoolInput()->Suspend(inputStripe->Cookie);
        }
        ++inputStripe->WaitingChunkCount;
    }
}

void TInputManager::RegisterUnavailableInputChunks(bool reportIfFound)
{
    for (const auto& [_, cluster] : Clusters_) {
        cluster->UnavailableInputChunkIds().clear();
    }
    for (const auto& [chunkId, chunkDescriptor] : InputChunkMap_) {
        if (chunkDescriptor.IsWaiting()) {
            RegisterUnavailableInputChunk(chunkId);
        }
    }

    if (reportIfFound) {
        for (const auto& [_, cluster] : Clusters_) {
            cluster->ReportIfHasUnavailableChunks();
        }
    }

    InitInputChunkScrapers();
}

void TInputManager::RegisterUnavailableInputChunk(TChunkId chunkId)
{
    auto& cluster = GetClusterOrCrash(chunkId);
    InsertOrCrash(cluster->UnavailableInputChunkIds(), chunkId);

    YT_TLOG_TRACE("Input chunk is unavailable")
        .With("ChunkId", chunkId);
}

void TInputManager::UnregisterUnavailableInputChunk(TChunkId chunkId)
{
    auto& cluster = GetClusterOrCrash(chunkId);
    EraseOrCrash(cluster->UnavailableInputChunkIds(), chunkId);

    YT_TLOG_TRACE("Input chunk is no longer unavailable")
        .With("ChunkId", chunkId);
}

const TInputClusterPtr& TInputManager::GetClusterOrCrash(const TClusterName& clusterName) const
{
    return GetOrCrash(Clusters_, clusterName);
}

const TInputClusterPtr& TInputManager::GetClusterOrCrash(NChunkClient::TChunkId chunkId) const
{
    return GetClusterOrCrash(InputTables_[GetOrCrash(InputChunkMap_, chunkId).GetTableIndex()]->ClusterName);
}

const TInputClusterPtr& TInputManager::GetClusterOrCrash(const TInputChunkDescriptor& chunkDescriptor) const
{
    return GetClusterOrCrash(InputTables_[chunkDescriptor.GetTableIndex()]->ClusterName);
}

void TInputManager::BuildUnavailableInputChunksYson(TFluentAny fluent) const
{
    fluent
        .BeginMap()
            .DoFor(Clusters_, [] (TFluentMap fluent, const auto& clusterNameAndCluster) {
                const auto& [name, cluster] = clusterNameAndCluster;
                fluent
                    .Item(ToStringViaBuilder(name))
                    .Value(cluster->UnavailableInputChunkIds());
            })
        .EndMap();
}

int TInputManager::GetUnavailableInputChunkCount() const
{
    int chunkCount = 0;
    for (const auto& [_, cluster] : Clusters_) {
        chunkCount += std::ssize(cluster->UnavailableInputChunkIds());
    }
    return chunkCount;
}

bool TInputManager::OnInputChunkFailed(TChunkId chunkId, TJobId jobId)
{
    auto it = InputChunkMap_.find(chunkId);
    if (it != InputChunkMap_.end()) {
        YT_TLOG_DEBUG("Input chunk has failed")
            .With("ChunkId", chunkId)
            .With("JobId", jobId);
        auto* descriptor = &it->second;
        auto tactics = Host_->GetSpec()->UnavailableChunkTactics;
        if (tactics == EUnavailableChunkAction::Wait ||
            (tactics == EUnavailableChunkAction::Fail && Host_->GetConfig()->EnableChunkProbationForFailTactics))
        {
            // Scrape unavailable chunk only if we need it.
            auto scraper = GetClusterOrCrash(*descriptor)->ChunkScraper();
            YT_VERIFY(scraper);
            scraper->OnChunkBecameUnavailable(chunkId);
            scraper->Start();
        }
        OnInputChunkUnavailable(chunkId, descriptor, EChunkUnavailabilitySource::Job);
        return true;
    }
    // This is an intermediate chunk.
    return false;
}

void TInputManager::RegisterInputChunk(const TInputChunkPtr& inputChunk)
{
    auto chunkId = inputChunk->GetChunkId();

    // Insert an empty TInputChunkDescriptor if a new chunkId is encountered.
    auto& chunkDescriptor = InputChunkMap_[chunkId];
    chunkDescriptor.InputChunks.push_back(inputChunk);

    if (inputChunk->IsUnavailable(Host_->GetChunkAvailabilityPolicy())) {
        chunkDescriptor.State = EInputChunkState::Waiting;
    }
}

////////////////////////////////////////////////////////////////////////////////


// NB: must preserve order of chunks in the input tables, no shuffling.
std::vector<TInputChunkPtr> TInputManager::CollectPrimaryChunks(bool versioned, std::optional<TClusterName> clusterName) const
{
    std::vector<TInputChunkPtr> result;
    const auto& tables = clusterName ? GetClusterOrCrash(*clusterName)->InputTables() : InputTables_;
    for (const auto& table : tables) {
        if (!table->IsForeign() && ((table->Dynamic && table->Schema->IsSorted()) == versioned)) {
            for (const auto& chunk : Concatenate(table->Chunks, table->HunkChunks)) {
                if (chunk->IsUnavailable(Host_->GetChunkAvailabilityPolicy())) {
                    switch (Host_->GetSpec()->UnavailableChunkStrategy) {
                        case EUnavailableChunkAction::Skip:
                            continue;

                        case EUnavailableChunkAction::Wait:
                            // Do nothing.
                            break;

                        default:
                            YT_ABORT();
                    }
                }
                result.push_back(chunk);
            }
        }
    }
    return result;
}

std::vector<TInputChunkPtr> TInputManager::CollectPrimaryUnversionedChunks() const
{
    return CollectPrimaryChunks(false);
}

std::vector<TInputChunkPtr> TInputManager::CollectPrimaryVersionedChunks() const
{
    return CollectPrimaryChunks(true);
}

std::pair<NTableClient::IChunkSliceFetcherPtr, TUnavailableChunksWatcherPtr> TInputManager::CreateChunkSliceFetcher() const
{
    std::vector<IChunkSliceFetcherPtr> chunkSliceFetchers;
    std::vector<IFetcherChunkScraperPtr> fetcherChunkScrapers;
    THashMap<TClusterName, int> clusterOrder;
    for (const auto& [clusterName, cluster] : Clusters_) {
        clusterOrder[clusterName] = clusterOrder.size();

        fetcherChunkScrapers.push_back(CreateFetcherChunkScraper(cluster));
        chunkSliceFetchers.push_back(
            NTableClient::CreateChunkSliceFetcher(
                Host_->GetConfig()->ChunkSliceFetcher,
                cluster->NodeDirectory(),
                Host_->GetCancelableInvoker(),
                fetcherChunkScrapers.back(),
                cluster->Client(),
                Host_->GetRowBuffer(),
                Logger.WithTag("Cluster", clusterName)));
    }

    std::vector<int> tableIndexToFetcherIndex;
    for (const auto& table : InputTables_) {
        tableIndexToFetcherIndex.push_back(clusterOrder[table->ClusterName]);
    }

    return std::pair(
        NTableClient::CreateCombiningChunkSliceFetcher(
            std::move(chunkSliceFetchers),
            std::move(tableIndexToFetcherIndex)),
        New<TUnavailableChunksWatcher>(std::move(fetcherChunkScrapers)));
}

std::pair<TCombiningSamplesFetcherPtr, TUnavailableChunksWatcherPtr> TInputManager::CreateSamplesFetcher(
    const NTableClient::TTableSchemaPtr& sampleSchema,
    const NTableClient::TRowBufferPtr& rowBuffer,
    i64 sampleCount,
    int maxSampleSize) const
{
    std::vector<IFetcherChunkScraperPtr> fetcherChunkScrapers;
    fetcherChunkScrapers.reserve(size(Clusters_));
    std::vector<TSamplesFetcherPtr> samplesFetchers;
    samplesFetchers.reserve(size(Clusters_));

    for (const auto& [clusterName, cluster] : Clusters_) {
        fetcherChunkScrapers.push_back(CreateFetcherChunkScraper(cluster));

        auto samplesFetcher = New<TSamplesFetcher>(
            Host_->GetConfig()->Fetcher,
            ESamplingPolicy::Sorting,
            sampleCount,
            sampleSchema->GetColumnNames(),
            maxSampleSize,
            cluster->NodeDirectory(),
            Host_->GetCancelableInvoker(),
            rowBuffer,
            fetcherChunkScrapers.back(),
            cluster->Client(),
            Logger);

        for (const auto& chunk : CollectPrimaryChunks(/*versioned*/ false, clusterName)) {
            if (!chunk->IsDynamicStore()) {
                samplesFetcher->AddChunk(chunk);
            }
        }
        for (const auto& chunk : CollectPrimaryChunks(/*versioned*/ true, clusterName)) {
            if (!chunk->IsDynamicStore()) {
                samplesFetcher->AddChunk(chunk);
            }
        }

        samplesFetchers.push_back(std::move(samplesFetcher));
    }
    return std::pair(
        New<TCombiningSamplesFetcher>(std::move(samplesFetchers)),
        New<TUnavailableChunksWatcher>(std::move(fetcherChunkScrapers)));
}

////////////////////////////////////////////////////////////////////////////////

TFuture<NYTree::IAttributeDictionaryPtr> TInputManager::FetchSingleInputTableAttributes(
    const std::optional<std::vector<std::string>>& attributeKeys) const
{
    YT_VERIFY(InputTables_.size() == 1 && Clusters_.size() == 1);
    const auto& table = InputTables_[0];
    const auto& cluster = Clusters_.begin()->second;
    auto proxy = CreateObjectServiceReadProxy(cluster->Client(), EMasterChannelKind::Follower);
    auto req = TObjectYPathProxy::Get(table->GetObjectIdPath() + "/@");
    SetTransactionId(req, *table->TransactionId);

    if (attributeKeys) {
        ToProto(req->mutable_attributes()->mutable_keys(), *attributeKeys);
    }

    return proxy.Execute(req).Apply(
        BIND([table] (const TErrorOr<TObjectYPathProxy::TRspGetPtr>& rspOrError) {
            THROW_ERROR_EXCEPTION_IF_FAILED(rspOrError, "Error getting attributes of input table %v",
                table->GetPath());

            return ConvertToAttributes(TYsonString(rspOrError.Value()->value()));
        }));
}

////////////////////////////////////////////////////////////////////////////////

const TNodeDirectoryPtr& TInputManager::GetNodeDirectory(const TClusterName& clusterName) const
{
    return GetOrCrash(Clusters_, clusterName)->NodeDirectory();
}

IClientPtr TInputManager::GetClient(const TClusterName& clusterName) const
{
    return GetOrCrash(Clusters_, clusterName)->Client();
}

////////////////////////////////////////////////////////////////////////////////

void TInputManager::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Host_);
    PHOENIX_REGISTER_FIELD(2, Logger);
    PHOENIX_REGISTER_FIELD(3, InputTables_);
    PHOENIX_REGISTER_FIELD(4, InputChunkMap_);
    PHOENIX_REGISTER_FIELD(5, InputHasStaticTableWithHunks_);
    PHOENIX_REGISTER_FIELD(6, InputHasOrderedDynamicStores_);
    PHOENIX_REGISTER_FIELD(7, Clusters_);
    PHOENIX_REGISTER_FIELD(8, ClusterResolver_);
    PHOENIX_REGISTER_FIELD(9, HasSkippedInputChunks_,
        .SinceVersion(ESnapshotVersion::PersistSkippedInputChunks));
}

PHOENIX_DEFINE_TYPE(TInputManager);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NControllerAgent::NControllers
