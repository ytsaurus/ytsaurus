#include "consumer_controller.h"

#include "config.h"
#include "helpers.h"
#include "pass_profiler.h"
#include "profile_manager.h"
#include "snapshot.h"
#include "snapshot_representation.h"

#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>

#include <yt/yt/ytlib/queue_client/dynamic_state.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/queue_client/consumer_client.h>
#include <yt/yt/client/queue_client/helpers.h>

#include <yt/yt/client/table_client/helpers.h>

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <library/cpp/yt/system/atomic_object.h>

#include <library/cpp/iterator/functools.h>

namespace NYT::NQueueAgent {

using namespace NApi;
using namespace NHiveClient;
using namespace NLogging;
using namespace NQueueClient;
using namespace NConcurrency;
using namespace NTracing;
using namespace NYPath;
using namespace NYson;
using namespace NHiveClient;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NYTree;
using namespace NProfiling;

using namespace std::placeholders;

////////////////////////////////////////////////////////////////////////////////

class TConsumerSnapshotBuildSession final
{
public:
    TConsumerSnapshotBuildSession(
        TConsumerReference ref,
        TConsumerTableRowConstPtr row,
        std::optional<TReplicatedTableMappingTableRow> replicatedTableMappingRow,
        TConsumerSnapshotPtr previousConsumerSnapshot,
        std::vector<TConsumerRegistrationTableRow> registrations,
        TLogger logger,
        TQueueAgentClientDirectoryPtr clientDirectory,
        const IObjectStore* store,
        std::vector<bool> isVerboseLoggingQueue,
        TInstant passInstant)
        : PreviousConsumerSnapshot_(std::move(previousConsumerSnapshot))
        , Registrations_(std::move(registrations))
        , Logger(logger)
        , ClientDirectory_(std::move(clientDirectory))
        , Store_(store)
        , IsVerboseLoggingQueue_(std::move(isVerboseLoggingQueue))
        , PassInstant_(passInstant)
        , ConsumerSnapshot_(New<TConsumerSnapshot>(std::move(ref), std::move(row)))
    {
        ConsumerSnapshot_->ReplicatedTableMappingRow = std::move(replicatedTableMappingRow);
    }

    TConsumerSnapshotPtr Build()
    {
        ConsumerSnapshot_->PassIndex = PreviousConsumerSnapshot_->PassIndex + 1;
        ConsumerSnapshot_->PassInstant = PassInstant_;

        if (ConsumerSnapshot_->Row->QueueAgentBanned.value_or(false)) {
            ConsumerSnapshot_->Banned = true;

            // NB(apachee): Instead of relying on invariant that BannedSince is present when Banned is true
            // check BannedSince directly to avoid the hassle of guaranteeing said invariant.
            if (PreviousConsumerSnapshot_->BannedSince) {
                ConsumerSnapshot_->BannedSince = PreviousConsumerSnapshot_->BannedSince;
            } else {
                ConsumerSnapshot_->BannedSince = ConsumerSnapshot_->PassInstant;
            }

            ConsumerSnapshot_->Error = TError("Consumer is banned by \"queue_agent_banned\" attribute")
                .With("banned_since", ConsumerSnapshot_->BannedSince);

            return ConsumerSnapshot_;
        }

        try {
            GuardedBuild();
        } catch (const std::exception& ex) {
            ConsumerSnapshot_->Error = ex;
            YT_TLOG_DEBUG("Error building consumer snapshot")
                .With(ConsumerSnapshot_->Error);
        }

        return ConsumerSnapshot_;
    }

private:
    const TConsumerSnapshotPtr PreviousConsumerSnapshot_;
    const std::vector<TConsumerRegistrationTableRow> Registrations_;
    const TLogger Logger;
    const TQueueAgentClientDirectoryPtr ClientDirectory_;
    const IObjectStore* Store_;
    const std::vector<bool> IsVerboseLoggingQueue_;
    const TInstant PassInstant_;

    TConsumerSnapshotPtr ConsumerSnapshot_;

    void GuardedBuild()
    {
        YT_TLOG_DEBUG("Building consumer snapshot")
            .With("PassIndex", ConsumerSnapshot_->PassIndex);

        ValidateConsumer(*ConsumerSnapshot_->Row, ConsumerSnapshot_->ReplicatedTableMappingRow);

        auto clientContext = ClientDirectory_->GetDataReadContext(*ConsumerSnapshot_->Row, ConsumerSnapshot_->ReplicatedTableMappingRow, /*onlyDataReplicas*/ true);
        auto clientRichYPath = TRichYPath(clientContext.Path);
        if (auto name = ConsumerSnapshot_->Ref.GetQueueConsumerName()) {
            clientRichYPath.SetQueueConsumerName(*name);
        }
        auto consumerClient = CreateConsumerClient(clientContext.Client, clientRichYPath, *ConsumerSnapshot_->Row->Schema);

        std::vector<TTablePath> queuePaths;
        std::vector<TFuture<TSubConsumerSnapshotPtr>> subSnapshotFutures;
        for (const auto& [registrationIndex, registration] : Enumerate(Registrations_)) {
            auto queuePath = registration.Queue;
            auto queueSnapshot = Store_->FindQueueSnapshot(queuePath);
            if (!queueSnapshot) {
                YT_TLOG_DEBUG("Snapshot is missing for the queue while building subconsumer snapshot")
                    .With("Queue", queuePath);
                auto errorQueueSnapshot = New<TQueueSnapshot>(TQueueTableRow{.Path = queuePath});
                errorQueueSnapshot->Error = TError("Queue %v snapshot is missing", queuePath);
                queueSnapshot = std::move(errorQueueSnapshot);
            }
            queuePaths.push_back(queuePath);
            subSnapshotFutures.push_back(BIND(
                &TConsumerSnapshotBuildSession::BuildSubConsumerSnapshot,
                MakeStrong(this),
                consumerClient,
                queuePath,
                Passed(std::move(queueSnapshot)),
                IsVerboseLoggingQueue_[registrationIndex])
                .AsyncVia(GetCurrentInvoker())
                .Run());
        }

        // Cannot throw unless cancellation occurs.
        auto subConsumerSnapshotOrErrors = WaitFor(AllSet(std::move(subSnapshotFutures)).AsUnique())
            .ValueOrThrow();

        for (const auto& [queuePath, subConsumerSnapshotOrError] : Zip(queuePaths, subConsumerSnapshotOrErrors)) {
            TSubConsumerSnapshotPtr subConsumerSnapshot;
            if (subConsumerSnapshotOrError.IsOK()) {
                subConsumerSnapshot = std::move(subConsumerSnapshotOrError.Value());
            } else {
                YT_TLOG_DEBUG("Error building subconsumer snapshot")
                    .With("Queue", queuePath)
                    .With(subConsumerSnapshotOrError);
                subConsumerSnapshot = New<TSubConsumerSnapshot>();
                subConsumerSnapshot->Error = std::move(subConsumerSnapshotOrError);
            }
            ConsumerSnapshot_->SubSnapshots[queuePath] = std::move(subConsumerSnapshot);
        }

        ConsumerSnapshot_->Registrations = Registrations_;

        YT_TLOG_DEBUG("Consumer snapshot built");
    }

    TSubConsumerSnapshotPtr BuildSubConsumerSnapshot(
        IConsumerClientPtr consumerClient,
        TTablePath queuePath,
        TQueueSnapshotConstPtr queueSnapshot,
        bool enableVerboseLogging)
    {
        auto Logger = this->Logger().WithTag("Queue", queuePath);

        YT_TLOG_DEBUG("Building subconsumer snapshot")
            .With("PassIndex", ConsumerSnapshot_->PassIndex);
        auto logFinally = Finally([&] {
            YT_TLOG_DEBUG("Subconsumer snapshot built");
        });

        auto subSnapshot = New<TSubConsumerSnapshot>();
        subSnapshot->QueueProfilingTag = queueSnapshot->Row.QueueProfilingTag;

        if (!queueSnapshot->Error.IsOK()) {
            subSnapshot->Error = queueSnapshot->Error;

            if (enableVerboseLogging) {
                YT_TLOG_DEBUG("Queue snapshot has an error")
                    .With(subSnapshot->Error);
            }
            return subSnapshot;
        }

        subSnapshot->HasCumulativeDataWeightColumn = queueSnapshot->HasCumulativeDataWeightColumn;

        // Assume partition count to be the same as the partition count in the current queue snapshot.
        const auto partitionCount = queueSnapshot->PartitionCount;
        subSnapshot->PartitionCount = partitionCount;
        // Allocate partition snapshots.
        subSnapshot->PartitionSnapshots.resize(partitionCount);
        for (auto& consumerPartitionSnapshot : subSnapshot->PartitionSnapshots) {
            consumerPartitionSnapshot = New<TConsumerPartitionSnapshot>();
            consumerPartitionSnapshot->NextRowIndex = 0;
        }

        if (enableVerboseLogging) {
            YT_TLOG_DEBUG("Collecting partition infos from consumer table");
        }

        {
            auto subConsumerClient = consumerClient->GetSubConsumerClient(/*queueClient*/ nullptr, ToCrossClusterReference(queuePath));
            auto consumerPartitionInfos = WaitFor(subConsumerClient->CollectPartitions(partitionCount, /*withLastConsumeTime*/ true))
                .ValueOrThrow();

            for (const auto& consumerPartitionInfo : consumerPartitionInfos) {
                auto partitionIndex = consumerPartitionInfo.PartitionIndex;

                if (partitionIndex >= partitionCount) {
                    // Probably that is a row for an obsolete partition. Just ignore it.
                    continue;
                }

                auto& subConsumerPartitionSnapshot = subSnapshot->PartitionSnapshots[partitionIndex];

                subConsumerPartitionSnapshot->NextRowIndex = consumerPartitionInfo.NextRowIndex;
                subConsumerPartitionSnapshot->LastConsumeTime = consumerPartitionInfo.LastConsumeTime;

                if (consumerPartitionInfo.ConsumerMeta) {
                    subConsumerPartitionSnapshot->CumulativeDataWeight = consumerPartitionInfo.ConsumerMeta->CumulativeDataWeight;
                    if (consumerPartitionInfo.ConsumerMeta->OffsetTimestamp) {
                        subConsumerPartitionSnapshot->NextRowCommitTime = TimestampToInstant(*consumerPartitionInfo.ConsumerMeta->OffsetTimestamp).first;
                    }
                }
            }
        }

        for (const auto& [partitionIndex, subConsumerPartitionSnapshot] : Enumerate(subSnapshot->PartitionSnapshots)) {
            subConsumerPartitionSnapshot->ConsumeIdleTime = TInstant::Now() - subConsumerPartitionSnapshot->LastConsumeTime;

            TConsumerPartitionSnapshotPtr previousPartitionSnapshot = nullptr;
            if (auto it = PreviousConsumerSnapshot_->SubSnapshots.find(queuePath); it != PreviousConsumerSnapshot_->SubSnapshots.end()) {
                const auto& previousSubSnapshot = it->second;
                if (partitionIndex < previousSubSnapshot->PartitionSnapshots.size()) {
                    previousPartitionSnapshot = previousSubSnapshot->PartitionSnapshots[partitionIndex];
                }
            }

            if (previousPartitionSnapshot) {
                subConsumerPartitionSnapshot->ReadRate = previousPartitionSnapshot->ReadRate;
            }

            subConsumerPartitionSnapshot->ReadRate.RowCount.Update(subConsumerPartitionSnapshot->NextRowIndex);

            const auto& queuePartitionSnapshot = queueSnapshot->PartitionSnapshots[partitionIndex];
            if (queuePartitionSnapshot->Error.IsOK()) {
                // NB: may be negative if the consumer is ahead of the partition.
                subConsumerPartitionSnapshot->UnreadRowCount =
                    queuePartitionSnapshot->UpperRowIndex - subConsumerPartitionSnapshot->NextRowIndex;

                if (subConsumerPartitionSnapshot->UnreadRowCount < 0) {
                    subConsumerPartitionSnapshot->Disposition = EConsumerPartitionDisposition::Ahead;
                } else if (subConsumerPartitionSnapshot->UnreadRowCount == 0) {
                    subConsumerPartitionSnapshot->Disposition = EConsumerPartitionDisposition::UpToDate;
                } else if (subConsumerPartitionSnapshot->UnreadRowCount <= queuePartitionSnapshot->AvailableRowCount) {
                    subConsumerPartitionSnapshot->Disposition = EConsumerPartitionDisposition::PendingConsumption;
                } else if (subConsumerPartitionSnapshot->UnreadRowCount > queuePartitionSnapshot->AvailableRowCount) {
                    subConsumerPartitionSnapshot->Disposition = EConsumerPartitionDisposition::Expired;
                } else {
                    Y_UNREACHABLE();
                }
            } else {
                subConsumerPartitionSnapshot->Error = queuePartitionSnapshot->Error;
            }
        }

        std::vector<TFuture<void>> futures;

        if (enableVerboseLogging) {
            YT_TLOG_DEBUG("Start to collect timestamps")
                .With("HasTimestampColumn", queueSnapshot->HasTimestampColumn);
        }

        if (queueSnapshot->HasTimestampColumn) {
            futures.emplace_back(BIND(&TConsumerSnapshotBuildSession::CollectTimestamps, MakeStrong(this), Logger, queueSnapshot, subSnapshot, enableVerboseLogging)
                .AsyncVia(GetCurrentInvoker())
                .Run());
        }

        if (enableVerboseLogging) {
            YT_TLOG_DEBUG("Start to collect cumulative data weight")
                .With("HasCumulativeDataWeightColumn", queueSnapshot->HasCumulativeDataWeightColumn);
        }

        if (queueSnapshot->HasCumulativeDataWeightColumn) {
            futures.emplace_back(BIND(&TConsumerSnapshotBuildSession::CollectCumulativeDataWeights, MakeStrong(this), Logger, queueSnapshot, subSnapshot)
                .AsyncVia(GetCurrentInvoker())
                .Run());
        }

        WaitFor(AllSucceeded(futures))
            .ThrowOnError();

        if (enableVerboseLogging) {
            YT_TLOG_DEBUG("Start to calculate processing lags and read rates")
                .With("PartitionCount", subSnapshot->PartitionSnapshots.size());
        }

        for (const auto& [partitionIndex, subConsumerPartitionSnapshot] : Enumerate(subSnapshot->PartitionSnapshots)) {
            if (subConsumerPartitionSnapshot->CumulativeDataWeight) {
                subConsumerPartitionSnapshot->ReadRate.DataWeight.Update(*subConsumerPartitionSnapshot->CumulativeDataWeight);
            }

            const auto& queuePartitionSnapshot = queueSnapshot->PartitionSnapshots[partitionIndex];
            if (queuePartitionSnapshot->Error.IsOK()) {
                subConsumerPartitionSnapshot->UnreadDataWeight = OptionalSub(
                    queuePartitionSnapshot->CumulativeDataWeight,
                    subConsumerPartitionSnapshot->CumulativeDataWeight);
            }

            // If consumer has read all rows in the partition, we assume its processing lag to be zero;
            // otherwise the processing lag is defined as the duration since the commit time of the next
            // row in the partition to be read by the consumer.
            subConsumerPartitionSnapshot->ProcessingLag = subConsumerPartitionSnapshot->NextRowCommitTime
                ? TInstant::Now() - *subConsumerPartitionSnapshot->NextRowCommitTime
                : TDuration::Zero();

            if (enableVerboseLogging) {
                YT_TLOG_DEBUG("New subconsumer snapshot")
                    .With("PassIndex", ConsumerSnapshot_->PassIndex)
                    .With("PartitionIndex", partitionIndex)
                    .With("UnreadRowCount", subConsumerPartitionSnapshot->UnreadRowCount)
                    .With("NextRowIndex", subConsumerPartitionSnapshot->NextRowIndex)
                    .With("Disposition", subConsumerPartitionSnapshot->Disposition)
                    .With("CumulativeDataWeight", subConsumerPartitionSnapshot->CumulativeDataWeight.value_or(-1))
                    .With("UnreadDataWeight", subConsumerPartitionSnapshot->UnreadDataWeight.value_or(-1))
                    .With("NextRowCommitTime", subConsumerPartitionSnapshot->NextRowCommitTime.value_or(TInstant()))
                    .With("ProcessingLag", subConsumerPartitionSnapshot->ProcessingLag);
            }
        }

        auto aggregationTime = TInstant::Now();
        for (const auto& partitionSnapshot : subSnapshot->PartitionSnapshots) {
            subSnapshot->ReadRate.Merge(partitionSnapshot->ReadRate, aggregationTime);
        }

        return subSnapshot;
    }

    void CollectTimestamps(
        const TLogger& logger,
        const TQueueSnapshotConstPtr& queueSnapshot,
        const TSubConsumerSnapshotPtr& subSnapshot,
        bool enableVerboseLogging)
    {
        const auto& Logger = logger;

        // TODO(nadya73): Use CollectPartitionRowInfos.
        YT_TLOG_DEBUG("Collecting consumer timestamps");

        auto clientContext = ClientDirectory_->GetDataReadContext(queueSnapshot->Row, queueSnapshot->ReplicatedTableMappingRow);

        TStringBuilder queryBuilder;
        queryBuilder.AppendFormat("[$tablet_index], [$timestamp] from [%v] where ([$tablet_index], [$row_index]) in (",
            clientContext.Path);
        bool isFirstTuple = true;

        for (const auto& [partitionIndex, consumerPartitionSnapshot] : Enumerate(subSnapshot->PartitionSnapshots)) {
            if (consumerPartitionSnapshot->Error.IsOK() && consumerPartitionSnapshot->Disposition == EConsumerPartitionDisposition::PendingConsumption) {
                if (!isFirstTuple) {
                    queryBuilder.AppendString(", ");
                }
                queryBuilder.AppendFormat("(%vu, %vu)", partitionIndex, consumerPartitionSnapshot->NextRowIndex);
                isFirstTuple = false;
            }
        }

        queryBuilder.AppendString(")");

        if (isFirstTuple) {
            return;
        }

        // Calculate next row commit times and processing lags.
        auto query = queryBuilder.Flush();
        TSelectRowsOptions options;
        options.ReplicaConsistency = EReplicaConsistency::Sync;
        if (enableVerboseLogging) {
            YT_TLOG_DEBUG("Executing query for next row commit times")
                .With("Query", query);
        } else {
            YT_TLOG_TRACE("Executing query for next row commit times")
                .With("Query", query);
        }
        auto result = WaitFor(clientContext.Client->SelectRows(query))
            .ValueOrThrow();

        for (const auto& row : result.Rowset->GetRows()) {
            YT_VERIFY(row.GetCount() == 2);
            auto tabletIndex = FromUnversionedValue<i64>(row[0]);

            auto& consumerPartitionSnapshot = subSnapshot->PartitionSnapshots[tabletIndex];

            if (auto commitTimestamp = FromUnversionedValue<std::optional<ui64>>(row[1])) {
                consumerPartitionSnapshot->NextRowCommitTime = TimestampToInstant(NTransactionClient::TTimestamp(*commitTimestamp)).first;
            }
        }

        YT_TLOG_DEBUG("Consumer timestamps collected");
    }

    void CollectCumulativeDataWeights(
        const TLogger& logger,
        const TQueueSnapshotConstPtr& queueSnapshot,
        const TSubConsumerSnapshotPtr& subSnapshot)
    {
        const auto& Logger = logger;

        YT_TLOG_DEBUG("Collecting consumer cumulative data weights");

        std::vector<std::pair<int, i64>> tabletAndRowIndices;

        for (const auto& [partitionIndex, consumerPartitionSnapshot] : Enumerate(subSnapshot->PartitionSnapshots)) {
            const auto& queuePartitionSnapshot = queueSnapshot->PartitionSnapshots[partitionIndex];
            // Partition should not be erroneous and previous row should exist.
            if (consumerPartitionSnapshot->Error.IsOK() &&
                consumerPartitionSnapshot->NextRowIndex > queuePartitionSnapshot->LowerRowIndex)
            {
                tabletAndRowIndices.emplace_back(partitionIndex, consumerPartitionSnapshot->NextRowIndex - 1);
            }
        }

        auto clientContext = ClientDirectory_->GetDataReadContext(queueSnapshot->Row, queueSnapshot->ReplicatedTableMappingRow);

        auto params = TCollectPartitionRowInfoParams{
            .HasCumulativeDataWeightColumn = true,
        };

        auto result = WaitFor(CollectPartitionRowInfos(clientContext.Path, clientContext.Client, tabletAndRowIndices, params, Logger()))
            .ValueOrThrow();

        for (const auto& [tabletIndex, partitionInfo] : result) {
            auto& consumerPartitionSnapshot = subSnapshot->PartitionSnapshots[tabletIndex];

            const auto& partitionRowInfo = partitionInfo.begin()->second;

            if (!consumerPartitionSnapshot->CumulativeDataWeight) {
                consumerPartitionSnapshot->CumulativeDataWeight = partitionRowInfo.CumulativeDataWeight;
            }
        }

        YT_TLOG_DEBUG("Consumer cumulative data weights collected");
    }
};

class TConsumerController
    : public IObjectController
{
public:
    TConsumerController(
        bool leading,
        TConsumerReference ref,
        TConsumerTableRowConstPtr row,
        const std::optional<TReplicatedTableMappingTableRow>& replicatedTableMappingRow,
        const IObjectStore* store,
        const TQueueControllerDynamicConfigPtr& dynamicConfig,
        const TProfiler& profiler,
        TQueueAgentClientDirectoryPtr clientDirectory,
        IInvokerPtr invoker)
        : Leading_(leading)
        , ConsumerRow_(row)
        , ReplicatedTableMappingRow_(replicatedTableMappingRow)
        , ConsumerRef_(std::move(ref))
        , ObjectStore_(store)
        , DynamicConfig_(dynamicConfig)
        , ClientDirectory_(std::move(clientDirectory))
        , Invoker_(std::move(invoker))
        , Logger(ConsumerControllerLogger()
            .WithTag("Consumer", ConsumerRef_)
            .WithTag("Leading", Leading_))
        , PassExecutor_(New<TPeriodicExecutor>(
            Invoker_,
            BIND(&TConsumerController::Pass, MakeWeak(this)),
            dynamicConfig->PassPeriod))
        , BaseProfiler_(profiler)
        , ProfileManager_(CreateConsumerProfileManager(profiler, Logger, ConsumerRef_.GetQueueConsumerName(), *row, leading))
        , PassProfiler_(New<TPassProfiler>(ProfileManager_.Acquire()->GetProfiler(EProfilerScope::ObjectPass)))
    {
        // Prepare initial erroneous snapshot.
        auto consumerSnapshot = New<TConsumerSnapshot>(ConsumerRef_, std::move(row));
        consumerSnapshot->ReplicatedTableMappingRow = replicatedTableMappingRow;
        consumerSnapshot->Error = TError("Consumer is not processed yet");
        ConsumerSnapshot_.Store(std::move(consumerSnapshot));
    }

    void Initialize() const
    {
        PassExecutor_->Start();

        YT_TLOG_INFO("Consumer controller started");
    }

    void OnRowUpdated(std::any row) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        const auto& consumerRow = std::any_cast<TConsumerTableRowConstPtr>(row);

        auto oldRow = ConsumerRow_.Exchange(consumerRow);
        if (oldRow->QueueConsumerProfilingTag != consumerRow->QueueConsumerProfilingTag) {
            ProfileManager_.Store(CreateConsumerProfileManager(BaseProfiler_, Logger, ConsumerRef_.GetQueueConsumerName(), *consumerRow, Leading_));
            PassProfiler_.Store(New<TPassProfiler>(ProfileManager_.Acquire()->GetProfiler(EProfilerScope::ObjectPass)));
        }
    }

    void OnReplicatedTableMappingRowUpdated(const std::optional<TReplicatedTableMappingTableRow>& row) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        ReplicatedTableMappingRow_.Store(row);
    }

    void OnDynamicConfigChanged(
        const TQueueControllerDynamicConfigPtr& oldConfig,
        const TQueueControllerDynamicConfigPtr& newConfig) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        DynamicConfig_.Exchange(newConfig);

        PassExecutor_->SetPeriod(newConfig->PassPeriod);

        YT_TLOG_DEBUG("Updated consumer controller dynamic config")
            .With("OldConfig", ConvertToYsonString(oldConfig, EYsonFormat::Text))
            .With("NewConfig", ConvertToYsonString(newConfig, EYsonFormat::Text));
    }

    void Stop() override
    {
        YT_UNUSED_FUTURE(PassExecutor_->Stop());
    }

    TRefCountedPtr GetLatestSnapshot() const override
    {
        return ConsumerSnapshot_.Acquire();
    }

    void BuildOrchid(IYsonConsumer* consumer) const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto consumerSnapshot = ConsumerSnapshot_.Acquire();

        YT_TLOG_DEBUG("Building consumer controller orchid")
            .With("PassIndex", consumerSnapshot->PassIndex);

        BuildYsonFluently(consumer).BeginMap()
            .Item("leading").Value(Leading_)
            .Item("pass_index").Value(consumerSnapshot->PassIndex)
            .Item("pass_instant").Value(consumerSnapshot->PassInstant)
            .Item("row").Value(consumerSnapshot->Row)
            .Item("replicated_table_mapping_row").Value(consumerSnapshot->ReplicatedTableMappingRow)
            .Item("status").Do(std::bind(BuildConsumerStatusYson, consumerSnapshot, _1))
            .Item("partitions").Do(std::bind(BuildConsumerPartitionListYson, consumerSnapshot, _1))
        .EndMap();
    }

    bool IsLeading() const override
    {
        return Leading_;
    }

private:
    bool Leading_;
    TAtomicConsumerTableRowConstPtr ConsumerRow_;
    TAtomicObject<std::optional<TReplicatedTableMappingTableRow>> ReplicatedTableMappingRow_;
    const TConsumerReference ConsumerRef_;
    const IObjectStore* ObjectStore_;
    using TQueueControllerDynamicConfigAtomicPtr = TAtomicIntrusivePtr<TQueueControllerDynamicConfig>;
    TQueueControllerDynamicConfigAtomicPtr DynamicConfig_;

    const TQueueAgentClientDirectoryPtr ClientDirectory_;
    const IInvokerPtr Invoker_;

    using TConsumerSnapshotAtomicPtr = TAtomicIntrusivePtr<TConsumerSnapshot>;
    TConsumerSnapshotAtomicPtr ConsumerSnapshot_;

    const TLogger Logger;
    const TPeriodicExecutorPtr PassExecutor_;

    const TProfiler BaseProfiler_;

    TAtomicIntrusivePtr<IConsumerProfileManager> ProfileManager_;
    TAtomicIntrusivePtr<TPassProfiler> PassProfiler_;

    void Pass()
    {
        YT_ASSERT_INVOKER_AFFINITY(Invoker_);
        auto startTime = TInstant::Now();
        auto previousConsumerSnapshot = ConsumerSnapshot_.Acquire();
        auto passProfiler = PassProfiler_.Acquire();
        if (previousConsumerSnapshot) {
            passProfiler->OnStart(previousConsumerSnapshot->PassIndex + 1, startTime);
        }

        auto traceContextGuard = TTraceContextGuard(TTraceContext::NewRoot("ConsumerControllerPass"));

        YT_TLOG_INFO("Consumer controller pass started");

        TRichYPath consumerRef(ConsumerRef_);
        auto config = DynamicConfig_.Acquire();
        bool enableVerboseLogging = config->EnableVerboseLogging;

        auto it = std::find(config->DelayedObjects.begin(), config->DelayedObjects.end(), consumerRef);
        if (it != config->DelayedObjects.end()) {
            // NB(apachee): Since this should only be used for debug, it is a warning in case "delayed_objects" field is left non-empty accidentally.
            YT_TLOG_WARNING("This pass is delayed since consumer is present in \"delayed_objects\" field of dynamic config")
                .With("DelayDuration", config->ControllerDelay);
            TDelayedExecutor::WaitForDuration(config->ControllerDelay);
        }

        auto registrations = ObjectStore_->GetRegistrations(ConsumerRef_, EObjectKind::Consumer);
        YT_TLOG_INFO("Registrations fetched")
            .With("RegistrationCount", registrations.size());
        for (const auto& registration : registrations) {
            YT_TLOG_DEBUG("Relevant registration")
                .With("Queue", registration.Queue)
                .With("Consumer", registration.Consumer)
                .With("Vital", registration.Vital);
        }

        std::vector<bool> isVerboseLoggingQueue(registrations.size());
        if (enableVerboseLogging) {
            auto consumerIt = std::find(config->VerboseLoggingObjects.begin(), config->VerboseLoggingObjects.end(), consumerRef);
            auto isVerboseLoggingConsumer = consumerIt != config->VerboseLoggingObjects.end();

            if (isVerboseLoggingConsumer) {
                for (const auto& [registrationIndex, registration] : Enumerate(registrations)) {
                    auto queueIt = std::find(config->VerboseLoggingObjects.begin(), config->VerboseLoggingObjects.end(), static_cast<TRichYPath>(registration.Queue));
                    isVerboseLoggingQueue[registrationIndex] = queueIt != config->VerboseLoggingObjects.end();
                }
            }
        }

        auto nextConsumerSnapshot = New<TConsumerSnapshotBuildSession>(
            ConsumerRef_,
            ConsumerRow_.Acquire(),
            ReplicatedTableMappingRow_.Load(),
            previousConsumerSnapshot,
            std::move(registrations),
            Logger,
            ClientDirectory_,
            ObjectStore_,
            std::move(isVerboseLoggingQueue),
            startTime)
            ->Build();
        ConsumerSnapshot_.Store(nextConsumerSnapshot);

        YT_TLOG_INFO("Consumer snapshot updated");

        auto finalizePass = Finally([&] {
            YT_TLOG_INFO("Consumer controller pass finished");
            passProfiler->OnFinish(TInstant::Now() - startTime);
        });

        if (nextConsumerSnapshot->Banned) {
            YT_TLOG_INFO("Skipping consumer controller leading logic because consumer is banned")
                .With(nextConsumerSnapshot->Error);

            return;
        }

        if (Leading_) {
            YT_TLOG_DEBUG("Consumer controller is leading, performing mutating operations");

            ProfileManager_.Acquire()->Profile(previousConsumerSnapshot, nextConsumerSnapshot);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

bool UpdateConsumerController(
    IObjectControllerPtr& controller,
    bool leading,
    TConsumerReference ref,
    TConsumerTableRowConstPtr tableRow,
    const std::optional<TReplicatedTableMappingTableRow>& replicatedTableMappingRow,
    const IObjectStore* store,
    const TQueueControllerDynamicConfigPtr& dynamicConfig,
    const TQueueAgentClientDirectoryPtr& clientDirectory,
    IInvokerPtr invoker)
{
    if (controller && controller->IsLeading() == leading) {
        return false;
    }

    auto newController = New<TConsumerController>(
        leading,
        std::move(ref),
        std::move(tableRow),
        replicatedTableMappingRow,
        store,
        dynamicConfig,
        QueueAgentProfiler(),
        std::move(clientDirectory),
        std::move(invoker));
    newController->Initialize();
    controller = newController;
    return true;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueueAgent
