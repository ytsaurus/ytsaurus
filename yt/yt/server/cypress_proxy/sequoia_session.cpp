#include "sequoia_session.h"

#include "acd_fetcher.h"
#include "actions.h"
#include "action_helpers.h"
#include "bootstrap.h"
#include "dynamic_config_manager.h"
#include "helpers.h"
#include "master_connector.h"
#include "user_directory.h"

#include <yt/yt/server/lib/security_server/access_log.h>

#include <yt/yt/server/lib/sequoia/cypress_transaction.h>
#include <yt/yt/server/lib/sequoia/helpers.h>

#include <yt/yt/server/lib/transaction_server/helpers.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/object_client/master_ypath_proxy.h>

#include <yt/yt/ytlib/sequoia_client/connection.h>
#include <yt/yt/ytlib/sequoia_client/prerequisite_revision.h>
#include <yt/yt/ytlib/sequoia_client/record_helpers.h>
#include <yt/yt/ytlib/sequoia_client/transaction.h>

#include <yt/yt/ytlib/sequoia_client/records/child_nodes.record.h>
#include <yt/yt/ytlib/sequoia_client/records/node_id_to_path.record.h>
#include <yt/yt/ytlib/sequoia_client/records/path_to_node_id.record.h>
#include <yt/yt/ytlib/sequoia_client/records/doomed_transactions.record.h>
#include <yt/yt/ytlib/sequoia_client/records/transactions.record.h>
#include <yt/yt/ytlib/sequoia_client/records/transaction_replicas.record.h>

#include <yt/yt/ytlib/transaction_client/action.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/rpc/dispatcher.h>

#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/iterator/enumerate.h>
#include <library/cpp/iterator/zip.h>

#include <stack>

namespace NYT::NCypressProxy {

using namespace NApi;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NObjectClient;
using namespace NRpc;
using namespace NSequoiaClient;
using namespace NSequoiaServer;
using namespace NServer;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYson;
using namespace NYTree;

using TCypressTransactionAncestryView = TSequoiaSession::TCypressTransactionAncestryView;
using TCypressTransactionDepths = TSequoiaSession::TCypressTransactionDepths;

template <class T>
using TStack = std::stack<T, std::vector<T>>;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = CypressProxyLogger;

////////////////////////////////////////////////////////////////////////////////

void VerifyCypressTransactionAncestryInitialized(TCypressTransactionAncestryView ancestry)
{
    // Ancestry has to contain at least trunk (null transaction ID).
    YT_VERIFY(!ancestry.Empty());
    // First entry is always trunk.
    YT_VERIFY(!ancestry.Front());
}

TCypressTransactionDepths EnumerateCypressTransactionAncestry(TCypressTransactionAncestryView ancestry)
{
    VerifyCypressTransactionAncestryInitialized(ancestry);

    // NB: Transactions have to be sorted by depth in ascending order.
    TCypressTransactionDepths depths;
    depths.reserve(ancestry.size());
    for (auto [index, cypressTransactionId] : Enumerate(ancestry)) {
        depths.emplace(cypressTransactionId, index);
    }
    return depths;
}

TStringBuf GetPrimarySortKeyForRecord(const NRecords::TChildNode& record)
{
    return record.Key.ChildKey;
}

TStringBuf GetPrimarySortKeyForRecord(const NRecords::TPathToNodeId& record)
{
    return record.Key.Path.Underlying();
}

template <class TRecord>
void SortRecordsByTransactionDepth(
    std::vector<TRecord>* record,
    const TCypressTransactionDepths& transactionDepths)
{
    // NB: We cannot sort as part of select query because transaction IDs
    // are stored as strings.
    SortBy(*record, [&] (const TRecord& record) {
        return std::pair(
            GetPrimarySortKeyForRecord(record),
            GetOrCrash(transactionDepths, record.Key.TransactionId));
    });
}

////////////////////////////////////////////////////////////////////////////////

void FillProgenitorTransactionCache(
    TProgenitorTransactionCache* cache,
    TRange<std::optional<NRecords::TPathToNodeId>> parentRecords,
    TRange<std::optional<NRecords::TPathToNodeId>> currentRecords)
{
    YT_VERIFY(cache);

    // Since it is lookup result here record count must always be the same.
    // Exception is scion since it doesn't have a parent so #parentRecords is
    // empty.
    YT_VERIFY(parentRecords.Empty() || parentRecords.Size() == currentRecords.Size());

    const TMangledSequoiaPath* currentPath = nullptr;

    // Find the progenitor tx under which such path exists.
    // NB: Absence of the record for some transactions means that path wasn't
    // changed in this transaction (i.e. neither new node was created nor
    // existing node was removed or replaced).
    for (const auto& record : currentRecords) {
        if (!record.has_value()) {
            continue;
        }

        if (!currentPath) {
            cache->Path.emplace(record->Key.Path, record->Key.TransactionId);
            currentPath = &record->Key.Path;
        } else {
            // All records must have the same path.
            YT_VERIFY(record->Key.Path == *currentPath);
        }
    }

    if (!currentPath) {
        return;
    }

    for (const auto& record : currentRecords) {
        // Every non-tombstone record represents created or existing node so it
        // can be used to fill ProgenitorTxCache for "node_id_to_path" Sequoia
        // table.
        if (record.has_value() && !IsTombstone(*record)) {
            cache->Node.emplace(record->NodeId, record->Key.TransactionId);
        }
    }

    if (parentRecords.Empty()) {
        // NB: Scions and snapshot nodes don't have a parent.
        return;
    }

    YT_VERIFY(parentRecords.Size() == currentRecords.Size());

    // Note that (parentId, childKey, childId, progenitorTxId) is always like a
    // (non-null parentId, childKey, non-null childId). Therefore, for each
    // non-null parent ID we need to try to find the closest non-null child ID.
    // Transaction of child must _not_ be less deeper than the parent's one.

    const int maxTransactionDepth = std::ssize(parentRecords);
    const auto childKey = TAbsolutePath(*currentPath).GetBaseName();

    auto parentNodeWithoutProgenitorTransaction = NullObjectId;
    for (int transactionDepth : std::views::iota(0, maxTransactionDepth)) {
        if (const auto& parentRecord = parentRecords[transactionDepth]) {
            if (IsTombstone(*parentRecord)) {
                parentNodeWithoutProgenitorTransaction = NullObjectId;
            } else {
                parentNodeWithoutProgenitorTransaction = parentRecord->NodeId;
            }
        }

        if (const auto& childRecord = currentRecords[transactionDepth]) {
            if (parentNodeWithoutProgenitorTransaction && !IsTombstone(*childRecord)) {
                cache->Child.emplace(
                    std::pair(parentNodeWithoutProgenitorTransaction, std::string(childKey)),
                    childRecord->Key.TransactionId);
                parentNodeWithoutProgenitorTransaction = NullObjectId;
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

template <class T>
concept CSelectedSubtreeTraverserCallback =
    requires (
        T* callback,
        TRange<NRecords::TPathToNodeId> parentRecords,
        TRange<NRecords::TPathToNodeId> currentRecords)
    {
        { callback ->ProcessPath(parentRecords, currentRecords) } -> std::same_as<void>;
    };

//! For each path in subtree returns the deepest fork if it is not a tombstone.
class TPathForkResolver
{
public:
    void ProcessPath(
        TRange<NRecords::TPathToNodeId> /*parentRecords*/,
        TRange<NRecords::TPathToNodeId> currentRecords)
    {
        YT_VERIFY(!currentRecords.Empty());

        const auto& deepestFork = currentRecords.Back();
        if (!IsTombstone(deepestFork)) {
            Result_.push_back({
                .Id = deepestFork.NodeId,
                .Path = TAbsolutePath(deepestFork.Key.Path),
            });
        }
    }

    std::vector<TCypressNodeDescriptor> GetResult() &&
    {
        return std::move(Result_);
    }

private:
    std::vector<TCypressNodeDescriptor> Result_;
};
static_assert(CSelectedSubtreeTraverserCallback<TPathForkResolver>);

class TProgenitorTransactionCacheFiller
{
public:
    TProgenitorTransactionCacheFiller(
        TProgenitorTransactionCache* progenitorTransactionCache,
        const TCypressTransactionDepths& cypressTransactionDepths)
        : ProgenitorTransactionCache_(*progenitorTransactionCache)
        , CypressTransactionDepths_(cypressTransactionDepths)
    { }

    // This method does almost the same as FillProgenitorTransactionCache() but
    // uses the "select" result rather than "lookup" one.
    void ProcessPath(
        TRange<NRecords::TPathToNodeId> parentRecords,
        TRange<NRecords::TPathToNodeId> currentRecords)
    {
        YT_VERIFY(!currentRecords.Empty());

        auto parsedPath = TAbsolutePath(currentRecords.Front().Key.Path);

        // Progenitor transaction for path record is always the first record
        // since records are sorted by transaction depth.
        ProgenitorTransactionCache_.Path.emplace(
            currentRecords.Front().Key.Path,
            currentRecords.Front().Key.TransactionId);

        for (const auto& record : currentRecords) {
            // For every node ID there are no more than 2 records in
            // "path_to_node_id" Sequoia table: the record with progenitor
            // transaction ID and (possibly) the tombstone. Use the first one
            // to determine progenitor transaction id.
            // Note, that there is no any snapshot records in "path_to_node_id"
            // Sequoia table.
            if (!IsTombstone(record)) {
                ProgenitorTransactionCache_.Node.emplace(record.NodeId, record.Key.TransactionId);
            }
        }

        if (!parentRecords.empty()) {
            auto childKey = parsedPath.GetBaseName();

            int childForkIndex = 0;
            for (int parentForkIndex : std::views::iota(0, std::ssize(parentRecords))) {
                const auto& parentRecord = parentRecords[parentForkIndex];
                const auto* nextParentRecord = parentForkIndex + 1 < std::ssize(parentRecords)
                    ? &parentRecords[parentForkIndex + 1]
                    : nullptr;

                if (IsTombstone(parentRecord)) {
                    continue;
                }

                // Find first (progenitor) non-tombstone child.
                while (childForkIndex < std::ssize(currentRecords))
                {
                    const auto& childRecord = currentRecords[childForkIndex];
                    if (IsTombstone(childRecord)) {
                        ++childForkIndex;
                        continue;
                    }

                    if (GetTransactionDepth(parentRecord) > GetTransactionDepth(childRecord)) {
                        ++childForkIndex;
                        continue;
                    }

                    // Closest child found.
                    break;
                }

                if (childForkIndex == std::ssize(currentRecords)) {
                    break;
                }

                if (nextParentRecord &&
                    GetTransactionDepth(*nextParentRecord) <= GetTransactionDepth(currentRecords[childForkIndex]))
                {
                    // Found child record belongs to next (i.e. under deeper transaction) parent.
                    continue;
                }

                ProgenitorTransactionCache_.Child.emplace(
                    std::pair(parentRecord.NodeId, std::string(childKey)),
                    currentRecords[childForkIndex].Key.TransactionId);
            }
        }
    }

private:
    TProgenitorTransactionCache& ProgenitorTransactionCache_;
    const TCypressTransactionDepths& CypressTransactionDepths_;

    int GetTransactionDepth(const NRecords::TPathToNodeId& record) const
    {
        return GetOrCrash(CypressTransactionDepths_, record.Key.TransactionId);
    }
};
static_assert(CSelectedSubtreeTraverserCallback<TProgenitorTransactionCacheFiller>);

template <CSelectedSubtreeTraverserCallback... TCallback>
void TraverseSelectedSubtree(
    std::vector<NRecords::TPathToNodeId> records,
    const TCypressTransactionDepths& transactionDepths,
    TCallback*... callback)
{
    SortRecordsByTransactionDepth(&records, transactionDepths);

    TStack<TRange<NRecords::TPathToNodeId>> currentAncestors;
    auto it = records.begin();
    while (it != records.end()) {
        // Find records related to the next path.
        auto currentEnd = std::find_if(
            it,
            records.end(),
            [&] (const NRecords::TPathToNodeId& record) {
                return it->Key.Path != record.Key.Path;
            });

        TRange<NRecords::TPathToNodeId> currentRecords(
            records.data() + (it - records.begin()),
            currentEnd - it);

        // Actualize current ancestors.
        const auto& currentPath = currentRecords.Front().Key.Path;
        while (
            !currentAncestors.empty() &&
            !currentPath.Underlying().starts_with(currentAncestors.top().Front().Key.Path.Underlying()))
        {
            currentAncestors.pop();
        }

        TRange<NRecords::TPathToNodeId> parentRecords;
        if (!currentAncestors.empty()) {
            parentRecords = currentAncestors.top();
        }

        (callback->ProcessPath(parentRecords, currentRecords), ...);

        currentAncestors.push(currentRecords);
        it = currentEnd;
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

TAccessLogTransactionInfo::TAccessLogTransactionInfo(std::vector<TAccessLogTransactionEntry> entries)
    : Entries_(std::move(entries))
{ }

void TAccessLogTransactionInfo::WriteTransactionInfo(IYsonConsumer* consumer) const
{
    int size = std::ssize(Entries_);
    for (int index = 0; index < size; ++index) {
        const auto& entry = Entries_[index];

        auto fluent = BuildYsonMapFragmentFluently(consumer);
        fluent.Item("transaction_id").Value(entry.Id);
        if (entry.Attributes) {
            auto attributes = ConvertTo<IMapNodePtr>(entry.Attributes);
            if (auto child = attributes->FindChild("title")) {
                fluent.Item("transaction_title").Value(child);
            }
            for (const char* key : {"operation_id", "operation_title", "operation_type"}) {
                if (auto child = attributes->FindChild(key)) {
                    fluent.Item(key).Value(child);
                }
            }
        }

        if (index + 1 < size) {
            consumer->OnKeyedItem("parent");
            consumer->OnBeginMap();
        }
    }

    for (int index = 0; index + 1 < size; ++index) {
        consumer->OnEndMap();
    }
}

TTransactionId TAccessLogTransactionInfo::GetTransactionId() const
{
    return Entries_.empty() ? NullTransactionId : Entries_.front().Id;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

DEFINE_REFCOUNTED_TYPE(TSequoiaSession)

TTransactionId TSequoiaSession::GetCurrentCypressTransactionId() const
{
    return CypressTransactionAncestry_.back();
}

const NSecurityServer::ITransactionAccessLogInfo& TSequoiaSession::GetAccessLogTransactionInfo() const
{
    return AccessLogTransactionInfo_;
}

TSequoiaSession::TSubtree TSequoiaSession::TPagedSubtreeFetcher::FetchNextPage()
{
    auto records = WaitFor(SelectSubtree(
        Owner_->SequoiaTransaction_,
        RootPath_,
        Owner_->CypressTransactionAncestry_,
        PageSize_,
        CursorPath_))
        .ValueOrThrow();

    if (std::ssize(records) == PageSize_) {
        // Fork resolve requires full rows scope per node, yet the last node's
        // records may be trimmed. Process them at next iteration.
        auto cursorPath = records.back().Key.Path;
        while (records.back().Key.Path == cursorPath) {
            records.pop_back();
        }
        CursorPath_ = TAbsolutePath(cursorPath);
    } else {
        ShouldContinue_ = false;
    }

    TPathForkResolver forkResolver;

    TraverseSelectedSubtree(
        std::move(records),
        Owner_->CypressTransactionDepths_,
        &forkResolver);

    return {.Nodes = std::move(forkResolver).GetResult()};
}

TSequoiaSession::TPagedSubtreeFetcher::TPagedSubtreeFetcher(
    TAbsolutePathBuf rootPath,
    int pageSize,
    TSequoiaSession* owner)
    : RootPath_(rootPath)
    , PageSize_(pageSize)
    , Owner_(owner)
{ }

TSequoiaSessionPtr TSequoiaSession::Start(
    IBootstrap* bootstrap,
    const TAuthenticationIdentity& authenticationIdentity,
    std::string description,
    TTransactionId cypressTransactionId,
    const std::vector<TTransactionId>& cypressPrerequisiteTransactionIds)
{
    const auto& sequoiaConnection = bootstrap->GetSequoiaConnection();
    auto sequoiaClient = sequoiaConnection->CreateClient(authenticationIdentity);
    auto dynamicConfig = bootstrap->GetDynamicConfigManager()->GetConfig();

    // Best effort pre-check for mutating requests before starting execution of master commit sessions,
    // doesn't guarantee that prerequisite transactions will be alive during execution on master.
    if (dynamicConfig->ObjectService->EnableFastPathPrerequisiteTransactionCheck) {
        CheckPrerequisiteTransactions(sequoiaClient, cypressPrerequisiteTransactionIds)
            .ThrowOnError();
    }

    // TODO(danilalexeev): YT-24575. Get authentication identity from sequoia client
    // once it's made authenticated in the context of the YT-25826 changes.
    const auto& userDirectory = bootstrap->GetUserDirectory();
    auto authenticatedUser = userDirectory->GetUserByNameOrAliasOrThrow(authenticationIdentity.User);

    auto clientOptions = NNative::TClientOptions::FromAuthenticationIdentity(authenticationIdentity);
    auto nativeAuthenticatedClient = bootstrap->GetNativeConnection()->CreateNativeClient(clientOptions);

    const auto& masterConnector = bootstrap->GetMasterConnector();

    TTransactionStartOptions transactionStartOptions;
    transactionStartOptions.Attributes = CreateEphemeralAttributes();
    transactionStartOptions.Attributes->Set("title", description);

    auto sequoiaTransaction = WaitFor(
        StartCypressProxyTransaction(
            sequoiaClient,
            ESequoiaTransactionType::CypressModification,
            masterConnector->GetSequoiaTransactionFeatures(),
            cypressPrerequisiteTransactionIds,
            transactionStartOptions))
        .ValueOrThrow();

    std::vector<TTransactionId> cypressTransactions;
    std::vector<NDetail::TAccessLogTransactionEntry> accessLogTransactionChain;

    if (cypressTransactionId) {
        auto cypressTransactionRecords = WaitFor(sequoiaTransaction->LookupRows(
            std::vector<NRecords::TTransactionKey>{{.TransactionId = cypressTransactionId}}))
            .ValueOrThrow();
        YT_VERIFY(cypressTransactionRecords.size() == 1);

        const auto& record = cypressTransactionRecords[0];
        if (!record.has_value()) {
            NTransactionServer::ThrowNoSuchTransaction(cypressTransactionId);
        }

        auto doomedTransactionRecords = WaitFor(sequoiaTransaction->LookupRows(
            std::vector<NRecords::TDoomedTransactionKey>{{.TransactionId = cypressTransactionId}}))
            .ValueOrThrow();
        YT_VERIFY(doomedTransactionRecords.size() == 1);
        if (doomedTransactionRecords[0].has_value()) {
            THROW_ERROR_EXCEPTION(
                NSequoiaClient::EErrorCode::SequoiaRetriableError,
                "Transaction %v is marked as doomed",
                cypressTransactionId);
        }

        cypressTransactions.resize(2 + record->AncestorIds.size());
        cypressTransactions[0] = NullTransactionId;
        std::copy(
            record->AncestorIds.begin(),
            record->AncestorIds.end(),
            cypressTransactions.begin() + 1);
        cypressTransactions.back() = cypressTransactionId;

        accessLogTransactionChain.reserve(1 + record->AncestorIds.size());
        accessLogTransactionChain.push_back({
            .Id = cypressTransactionId,
            .Attributes = record->Attributes,
        });
        for (int i = std::ssize(record->AncestorIds) - 1; i >= 0; --i) {
            accessLogTransactionChain.push_back({
                .Id = record->AncestorIds[i],
            });
        }
    } else {
        cypressTransactions = {NullTransactionId};
    }

    return New<TSequoiaSession>(
        bootstrap,
        std::move(sequoiaTransaction),
        std::move(cypressTransactions),
        std::move(nativeAuthenticatedClient),
        std::move(authenticatedUser),
        std::move(accessLogTransactionChain));
}

void TSequoiaSession::MaybeLockAndReplicateCypressTransaction()
{
    auto cypressTransactionId = GetCurrentCypressTransactionId();

    if (!cypressTransactionId) {
        return;
    }

    // To prevent concurrent finishing of this Cypress tx.
    // NB: to figure out the reason of usage shared write lock instead of shared
    // read see comment above TSequoiaMutation in
    // lib/sequoia/cypress_transaction.cpp.
    SequoiaTransaction_->LockRow(
        NRecords::TTransactionKey{.TransactionId = cypressTransactionId},
        SequoiaTransaction_->GetFeatures().UseSharedWriteLocksForCypressTransactions.value_or(true)
            ? ELockType::SharedWrite
            : ELockType::SharedStrong);

    auto affectedCellTags = SequoiaTransaction_->GetAffectedMasterCellTags();
    Erase(affectedCellTags, CellTagFromId(cypressTransactionId));

    std::vector<NRecords::TTransactionReplicaKey> replicaKeys(affectedCellTags.size());
    std::transform(affectedCellTags.begin(), affectedCellTags.end(), replicaKeys.begin(), [&] (TCellTag cellTag) {
        return NRecords::TTransactionReplicaKey{
            .TransactionId = cypressTransactionId,
            .CellTag = cellTag,
        };
    });

    auto replicas = WaitFor(SequoiaTransaction_->LookupRows(replicaKeys))
        .ValueOrThrow();

    TCellTagList dstCellTags;
    for (int i = 0; i < std::ssize(affectedCellTags); ++i) {
        if (!replicas[i].has_value()) {
            dstCellTags.push_back(affectedCellTags[i]);
        }
    }

    // Fast path.
    if (dstCellTags.empty()) {
        return;
    }

    auto coordinatorCellId = Bootstrap_
        ->GetNativeConnection()
        ->GetMasterCellId(CellTagFromId(cypressTransactionId));

    // TODO(kvk1920): design a way to "stick" 2 Sequoia transactions together
    // to reduce latency. For now, there are 3 necessary waiting points in
    // Sequoia transaction:
    //   1. coordinator prepare;
    //   2. participants prepare;
    //   3. coordinator commit.
    // If Cypress transaction replication is needed we are waiting 6 times
    // because of additional Sequoia transaction for replication. If we could
    // execute main Sequoia transaction's prepare right in the same mutation as
    // additional Sequoia transaction's commit we could eliminate 2 of 3 waiting
    // points of main Sequoia transactions. The final cost of verb execution
    // with Cypress transaction replication may be 1 + 1/3 Sequoia transactions
    // instead of 2.

    WaitFor(ReplicateCypressTransactionToCells(
        SequoiaTransaction_->GetClient(),
        {cypressTransactionId},
        dstCellTags,
        coordinatorCellId,
        SequoiaTransaction_->GetFeatures(),
        NRpc::TDispatcher::Get()->GetHeavyInvoker(),
        Logger()))
        .ThrowOnError();
}

void TSequoiaSession::Commit(TCellId coordinatorCellId)
{
    YT_VERIFY(coordinatorCellId);

    if (coordinatorCellId && TypeFromId(coordinatorCellId) == EObjectType::MasterCell) {
        RequireLatePrepareOnNativeCellFor(coordinatorCellId);
    }

    ProcessAcquiredCypressLocksInSequoia();

    MaybeLockAndReplicateCypressTransaction();

    SequoiaTransaction_->AddBarrierTags({NNative::SequoiaCypressOrderingTag});

    const auto& options = SequoiaTransaction_->GetOptions();
    if (options.Features.UseCoarseGrainedOrderingTags.value_or(true)) {
        SequoiaTransaction_->AddStrongOrderingTags({NNative::SequoiaCypressOrderingTag});
    }

    WaitFor(SequoiaTransaction_->Commit({
            .CoordinatorCellId = coordinatorCellId,
            .CoordinatorPrepareMode = ETransactionCoordinatorPrepareMode::Late,
        })
        .Apply(BIND([] (const TError& error) -> TError {
            if (error.IsOK()) {
                return error;
            }

            if (error.FindMatching(NSequoiaClient::EErrorCode::InvalidSequoiaReign)) {
                YT_TLOG_ALERT("Failed to commit Sequoia transaction")
                    .With(error);

                return WrapCypressProxyRegistrationError(std::move(error));
            }

            return error;
        })))
        .ThrowOnError();

    Finished_ = true;
}

void TSequoiaSession::RequireLatePrepare(TCellTag coordinatorCellTag)
{
    YT_VERIFY(coordinatorCellTag);

    // This is a check that late prepare mode was either not requested or the
    // same coordinator cell tag was specified.

    if (!RequiredCoordinatorCellTag_) {
        RequiredCoordinatorCellTag_ = coordinatorCellTag;
    } else {
        YT_VERIFY(RequiredCoordinatorCellTag_ == coordinatorCellTag);
    }
}

void TSequoiaSession::RequireLatePrepareOnNativeCellFor(TNodeId nodeId)
{
    RequireLatePrepare(CellTagFromId(nodeId));
}

TSequoiaSession::~TSequoiaSession()
{
    if (!Finished_) {
        Abort();
    }
}

void TSequoiaSession::Abort()
{
    Finished_ = true;
}

TCellTag TSequoiaSession::RemoveRootstock(TNodeId rootstockId)
{
    NCypressServer::NProto::TReqRemoveNode reqRemoveRootstock;
    ToProto(reqRemoveRootstock.mutable_node_id(), rootstockId);
    SequoiaTransaction_->AddTransactionAction(
        CellTagFromId(rootstockId),
        MakeTransactionActionData(reqRemoveRootstock));
    return CellTagFromId(rootstockId);
}

TLockId TSequoiaSession::LockNodeExplicitly(
    TNodeId nodeId,
    ELockMode lockMode,
    const std::optional<std::string>& childKey,
    const std::optional<std::string>& attributeKey,
    TTimestamp timestamp,
    bool waitable)
{
    YT_VERIFY(GetCurrentCypressTransactionId());

    // This method can be used only to implement "lock" verb so no nodes could
    // be created in the current Sequoia tx.
    YT_VERIFY(!JustCreated(nodeId));

    RequireLatePrepareOnNativeCellFor(nodeId);

    if (lockMode == ELockMode::Snapshot) {
        auto resolvedNode = FindNodePath(nodeId);
        // Node must be already resolved before.
        YT_VERIFY(resolvedNode);

        std::optional<TYPath> targetPath;
        if (auto it = CachedLinkTargetPaths_.find(nodeId); it != CachedLinkTargetPaths_.end()) {
            targetPath = it->second;
        }

        CreateSnapshotLockInSequoia(
            {nodeId, GetCurrentCypressTransactionId()},
            resolvedNode->Path,
            targetPath,
            SequoiaTransaction_);
    }

    AcquireCypressLockInSequoia(nodeId, lockMode);

    return ExplicitlyLockNodeInMaster(
        {nodeId, GetCurrentCypressTransactionId()},
        lockMode,
        childKey,
        attributeKey,
        timestamp,
        waitable,
        SequoiaTransaction_);
}

void TSequoiaSession::LockNodeImplicitly(
    NCypressClient::TNodeId nodeId,
    NCypressClient::ELockMode lockMode,
    const std::optional<std::string>& childKey,
    const std::optional<std::string>& attributeKey)
{
    YT_VERIFY(GetCurrentCypressTransactionId());
    YT_VERIFY(lockMode == ELockMode::Shared || (!childKey && !attributeKey));

    // If method creates a node, then it needs a tx action to be sent to master,
    // and that action might as well take implicit lock. Doing so will eliviate
    // some contention on dynamic tables.
    YT_VERIFY(!JustCreated(nodeId));

    if (lockMode == ELockMode::Snapshot) {
        auto resolvedNode = FindNodePath(nodeId);
        // Node must be already resolved before.
        YT_VERIFY(resolvedNode);

        std::optional<TYPath> targetPath;
        if (auto it = CachedLinkTargetPaths_.find(nodeId); it != CachedLinkTargetPaths_.end()) {
            targetPath = it->second;
        }

        CreateSnapshotLockInSequoia(
            {nodeId, GetCurrentCypressTransactionId()},
            resolvedNode->Path,
            targetPath,
            SequoiaTransaction_);
    }

    AcquireCypressLockInSequoia(nodeId, lockMode);

    ImplicitlyLockNodeInMaster(
        {nodeId, GetCurrentCypressTransactionId()},
        lockMode,
        childKey,
        attributeKey,
        SequoiaTransaction_);
}

void TSequoiaSession::UnlockNode(TNodeId nodeId, bool snapshot)
{
    YT_VERIFY(GetCurrentCypressTransactionId());

    // This method can be used only to implement "unlock" verb so no nodes could
    // be created in the current Sequoia tx.
    YT_VERIFY(!JustCreated(nodeId));

    RequireLatePrepareOnNativeCellFor(nodeId);

    if (snapshot) {
        RemoveSnapshotLockFromSequoia(
            {nodeId, GetCurrentCypressTransactionId()},
            SequoiaTransaction_);
    }

    return UnlockNodeInMaster({nodeId, GetCurrentCypressTransactionId()}, SequoiaTransaction_);
}

void TSequoiaSession::ValidateTransactionPresence()
{
    if (!CypressTransactionAncestry_.back()) {
        THROW_ERROR_EXCEPTION("Operation cannot be performed outside of a transaction");
    }
}

const TAcdFetcherPtr& TSequoiaSession::GetAcdFetcher() const
{
    return AcdFetcher_;
}

const TUserDescriptorPtr& TSequoiaSession::GetCurrentAuthenticatedUser() const
{
    return AuthenticatedUser_;
}

TNodeIdToConstAttributes TSequoiaSession::FetchInheritableAttributes(
    TRange<TCypressNodeDescriptor> nodes,
    bool duringCopy)
{
    return FetchInheritableAttributes({nodes}, duringCopy);
}

TNodeIdToConstAttributes TSequoiaSession::FetchInheritableAttributes(
    std::initializer_list<TRange<TCypressNodeDescriptor>> nodeRanges,
    bool duringCopy)
{
    const auto& masterConnector = Bootstrap_->GetMasterConnector();
    auto inheritableAttributeList = duringCopy
        ? masterConnector->GetSupportedInheritableDuringCopyAttributeKeys()
        : masterConnector->GetSupportedInheritableAttributeKeys();

    std::vector<TNodeId> nodeIds(std::accumulate(
        nodeRanges.begin(),
        nodeRanges.end(),
        size_t(0),
        [] (size_t sum, const auto& range) { return sum + range.size(); }));
    {
        auto it = nodeIds.begin();
        for (auto nodes : nodeRanges) {
            std::ranges::transform(nodes, it, [] (const TCypressNodeDescriptor& node) { return node.Id; });
            it += nodes.size();
        }
    }

    return WaitFor(FetchNodeAttributesFromMaster(nodeIds, TAttributeFilter(*inheritableAttributeList)))
        .ValueOrThrow();
}

TFuture<TNodeIdToConstAttributes> TSequoiaSession::FetchNodeAttributesFromMaster(
    TRange<TNodeId> nodeIds,
    const TAttributeFilter& attributeFilter) const
{
    auto requestTemplate = TYPathProxy::Get("&/@");
    ToProto(requestTemplate->mutable_attributes(), attributeFilter);

    auto batcher = CreateGetBatcher(requestTemplate, nodeIds);
    return batcher.Invoke()
        .Apply(BIND([] (const TMasterYPathProxy::TVectorizedGetBatcher::TVectorizedResponse& nodeIdToRspOrError) {
            TNodeIdToConstAttributes result;
            result.reserve(std::ssize(nodeIdToRspOrError));
            for (const auto& [nodeId, rspOrError] : nodeIdToRspOrError) {
                result.emplace(
                    nodeId,
                    ConvertToAttributes(TYsonString(rspOrError.ValueOrThrow()->value())));
            }
            return result;
        }));
}

TFuture<IConstAttributeDictionaryPtr> TSequoiaSession::FetchSingleObjectAttributes(
    TObjectId objectId,
    const TAttributeFilter& attributeFilter) const
{
    auto requestTemplate = TYPathProxy::Get("&/@");
    if (attributeFilter) {
        ToProto(requestTemplate->mutable_attributes(), attributeFilter);
    }

    auto batcher = CreateGetBatcher(requestTemplate, {objectId});
    return batcher.Invoke()
        .Apply(BIND([=] (const TMasterYPathProxy::TVectorizedGetBatcher::TVectorizedResponse& rsp) -> IConstAttributeDictionaryPtr {
            const auto& value = GetOrCrash(rsp, objectId).ValueOrThrow();
            return ConvertToAttributes(TYsonString(value->value()));
        }));
}

const NNative::IClientPtr& TSequoiaSession::GetNativeAuthenticatedClient() const
{
    return NativeAuthenticatedClient_;
}

TMasterYPathProxy::TVectorizedGetBatcher TSequoiaSession::CreateGetBatcher(
    const TYPathProxy::TReqGetPtr& requestTemplate,
    TRange<TObjectId> objectIds,
    std::optional<ETreeScope> scope) const
{
    auto dynamicConfig = Bootstrap_->GetDynamicConfigManager()->GetConfig();
    auto subbatchSize = dynamicConfig->DefaultVectorizedSubbatchSize;

    if (scope) {
        auto it = dynamicConfig->VectorizedSubbatchSizeOverrides.find(*scope);
        if (it != dynamicConfig->VectorizedSubbatchSizeOverrides.end()) {
            subbatchSize = it->second;
        }
    }

    SetSuppressAccessLogging(requestTemplate, true);
    SetSuppressAccessTracking(requestTemplate, true);
    SetSuppressExpirationTimeoutRenewal(requestTemplate, true);

    return TMasterYPathProxy::CreateGetBatcher(
        GetNativeAuthenticatedClient(),
        requestTemplate,
        objectIds,
        GetCurrentCypressTransactionId(),
        subbatchSize);
}

void TSequoiaSession::AcquireCypressLockInSequoia(
    TNodeId nodeId,
    ELockMode mode)
{
    if (JustCreated(nodeId)) {
        // We don't have to check conflicts if node hasn't been created before
        // current Sequoia tx.
        return;
    }

    AcquiredCypressLocks_.push_back({
        .NodeId = nodeId,
        .IsSnapshot = mode == ELockMode::Snapshot,
    });
}

void TSequoiaSession::ProcessAcquiredCypressLocksInSequoia()
{
    YT_VERIFY(RequiredCoordinatorCellTag_);

    for (const auto& lock : AcquiredCypressLocks_) {
        auto nodeCellTag = CellTagFromId(lock.NodeId);
        auto latePrepare = nodeCellTag == RequiredCoordinatorCellTag_;

        std::vector<NRecords::TNodeIdToPathKey> rowsToLock;
        auto lockType = ELockType::None;

        if (lock.IsSnapshot && latePrepare) {
            // Using current transaction instead of trunk to avoid conflicts
            // with 2PC locks in ancestor transactions.

            lockType = ELockType::SharedStrong;
            rowsToLock.push_back({
                .NodeId = lock.NodeId,
                .TransactionId = GetCurrentCypressTransactionId(),
            });
        } else if (latePrepare) {
            lockType = ELockType::SharedStrong;
            rowsToLock.push_back({
                .NodeId = lock.NodeId,
                .TransactionId = NullTransactionId,
            });
        } else {
            lockType = ELockType::Exclusive;

            rowsToLock.reserve(CypressTransactionAncestry_.size());

            // Should conflict with both non-snapshot late prepare locks and
            // snapshot locks in ancestor transactions.
            for (auto cypressTransactionId : CypressTransactionAncestry_) {
                rowsToLock.push_back({
                    .NodeId = lock.NodeId,
                    .TransactionId = cypressTransactionId,
                });
            }
        }

        for (const auto& key : rowsToLock) {
            SequoiaTransaction_->LockRow(key, lockType);
        }
    }
}

bool TSequoiaSession::JustCreated(TObjectId id)
{
    return SequoiaTransaction_->CouldGenerateId(id);
}

void TSequoiaSession::SetNode(
    TNodeId nodeId,
    const TYsonString& value,
    const TSuppressableAccessTrackingOptions& options)
{
    // NB: Force flag is irrelevant when setting node's value.
    DoSetNode(
        nodeId,
        /*path*/ "",
        value,
        /*force*/ false,
        /*effectiveAcl*/ {},
        options);
}

void TSequoiaSession::SetNodeAttribute(
    TNodeId nodeId,
    TYPathBuf path,
    const TYsonString& value,
    bool force,
    const TYsonString& effectiveAcl,
    const TSuppressableAccessTrackingOptions& options)
{
    YT_VERIFY(path.StartsWith("/@"));
    DoSetNode(nodeId, path, value, force, effectiveAcl, options);
}

void TSequoiaSession::MultisetNodeAttributes(
    TNodeId nodeId,
    TYPathBuf path,
    const std::vector<TMultisetAttributesSubrequest>& subrequests,
    bool force,
    const TYsonString& effectiveAcl,
    const TSuppressableAccessTrackingOptions& options)
{
    AcquireCypressLockInSequoia(nodeId, ELockMode::Shared);

    NYT::NCypressProxy::MultisetNodeAttributes(
        {nodeId, GetCurrentCypressTransactionId()},
        path,
        subrequests,
        force,
        effectiveAcl,
        options,
        SequoiaTransaction_);
}

void TSequoiaSession::RemoveNodeAttribute(
    TNodeId nodeId,
    TYPathBuf path,
    bool force,
    const TYsonString& effectiveAcl)
{
    AcquireCypressLockInSequoia(nodeId, ELockMode::Shared);

    NYT::NCypressProxy::RemoveNodeAttribute(
        {nodeId, GetCurrentCypressTransactionId()},
        path,
        force,
        effectiveAcl,
        SequoiaTransaction_);
}

bool TSequoiaSession::IsMapNodeEmpty(TNodeId nodeId)
{
    // TODO(kvk1920): optimize. Emptiness check could be done simplier then the
    // whole subtree fetch.

    YT_VERIFY(IsSequoiaCompositeNodeType(TypeFromId(nodeId)));

    return WaitFor(FetchChildren(nodeId))
        .ValueOrThrow()
        .empty();
}

void TSequoiaSession::ValidateNodeExistence(TNodeId nodeId)
{
    auto records = WaitFor(SequoiaTransaction_->SelectRows<NRecords::TNodeIdToPath>({
        .WhereConjuncts = {
            Format("node_id = %Qv", nodeId),
            "fork_kind != \"tombstone\"",
        },
        .Limit = 1,
    }))
        .ValueOrThrow();

    if (records.empty()) {
        THROW_ERROR_EXCEPTION(NYTree::EErrorCode::ResolveError, "No such object %v", nodeId);
    }
}

void TSequoiaSession::DetachAndRemoveSingleNode(
    TNodeId nodeId,
    TAbsolutePathBuf path,
    TNodeId parentId)
{
    // It's weird to create and remove node in the same Sequoia transaction.
    YT_VERIFY(!JustCreated(nodeId));
    YT_VERIFY(!JustCreated(parentId));

    // Just a sanity check.
    YT_VERIFY(parentId || TypeFromId(nodeId) == EObjectType::Scion);

    if (TypeFromId(nodeId) != EObjectType::Scion) {
        RequireLatePrepareOnNativeCellFor(parentId);
        AcquireCypressLockInSequoia(parentId, ELockMode::Shared);

        DetachChild(
            {parentId, GetCurrentCypressTransactionId()},
            path.GetBaseName(),
            /*options*/ {},
            ProgenitorTransactionCache_,
            SequoiaTransaction_);
    }

    RemoveNode(
        {nodeId, GetCurrentCypressTransactionId()},
        path,
        ProgenitorTransactionCache_,
        SequoiaTransaction_);
}

TSequoiaSession::TSubtree TSequoiaSession::FetchSubtree(TAbsolutePathBuf path)
{
    auto records = WaitFor(SelectSubtree(SequoiaTransaction_, path, CypressTransactionAncestry_))
        .ValueOrThrow();

    TProgenitorTransactionCacheFiller cacheFiller(
        &ProgenitorTransactionCache_,
        CypressTransactionDepths_);
    TPathForkResolver forkResolver;

    TraverseSelectedSubtree(
        std::move(records),
        CypressTransactionDepths_,
        &cacheFiller,
        &forkResolver);

    return TSubtree{.Nodes = std::move(forkResolver).GetResult()};
}

TSequoiaSession::TPagedSubtreeFetcher TSequoiaSession::FetchPagedSubtree(NSequoiaClient::TAbsolutePathBuf path)
{
    auto dynamicConfig = Bootstrap_->GetDynamicConfigManager()->GetConfig();
    return TPagedSubtreeFetcher(path, /*pageSize*/ dynamicConfig->SelectSubtreeRowsLimit, this);
}

void TSequoiaSession::DetachAndRemoveSubtree(
    const TSubtree& subtree,
    TNodeId parentId,
    bool detachInLatePrepare)
{
    for (auto node : subtree.Nodes) {
        AcquireCypressLockInSequoia(node.Id, ELockMode::Exclusive);
    }

    // NB: Scions don't have parents.
    if (parentId) {
        if (detachInLatePrepare) {
            RequireLatePrepareOnNativeCellFor(parentId);
        }

        AcquireCypressLockInSequoia(parentId, ELockMode::Shared);
    }

    RemoveSelectedSubtree(
        subtree.Nodes,
        SequoiaTransaction_,
        GetCurrentCypressTransactionId(),
        ProgenitorTransactionCache_,
        /*removeRoot*/ true,
        parentId);
}

TNodeId TSequoiaSession::CopySubtree(
    const TSubtree& sourceSubtree,
    const TNodeIdToConstAttributes& sourceInheritableAttributes,
    TAbsolutePathBuf destinationRoot,
    TNodeId destinationSubtreeRootParentId,
    const IAttributeDictionary* destinationInheritedAttributes,
    const std::vector<TResolvedPrerequisiteRevision>& prerequisiteRevisions,
    const TCopyOptions& options,
    std::vector<TNodeId>* clonedNodeIds)
{
    // To copy simlinks properly we have to fetch their target paths.

    std::vector<TNodeId> linkIds;
    for (const auto& node : sourceSubtree.Nodes) {
        if (IsLinkType(TypeFromId(node.Id))) {
            linkIds.push_back(node.Id);
        }
    }
    for (const auto& revision : prerequisiteRevisions) {
        AcquireCypressLockInSequoia(revision.NodeId, ELockMode::Exclusive);
    }

    auto links = GetLinkTargetPaths(linkIds);

    auto createdSubtreeRootId = NCypressProxy::CopySubtree(
        sourceSubtree.Nodes,
        sourceSubtree.Nodes[0].Path,
        sourceInheritableAttributes,
        destinationRoot,
        destinationSubtreeRootParentId,
        destinationInheritedAttributes,
        GetCurrentCypressTransactionId(),
        options,
        links,
        ProgenitorTransactionCache_,
        SequoiaTransaction_,
        clonedNodeIds);

    AttachChild(
        {destinationSubtreeRootParentId, GetCurrentCypressTransactionId()},
        createdSubtreeRootId,
        destinationRoot.GetBaseName(),
        /*options*/ {},
        ProgenitorTransactionCache_,
        SequoiaTransaction_);

    return createdSubtreeRootId;
}

void TSequoiaSession::ClearSubtree(
    const TSubtree& subtree,
    const TSuppressableAccessTrackingOptions& options)
{
    auto targetNodeId = subtree.Nodes.front().Id;
    RequireLatePrepareOnNativeCellFor(targetNodeId);
    AcquireCypressLockInSequoia(targetNodeId, ELockMode::Exclusive);

    RemoveSelectedSubtree(
        subtree.Nodes,
        SequoiaTransaction_,
        GetCurrentCypressTransactionId(),
        ProgenitorTransactionCache_,
        /*removeRoot*/ false,
        /*subtreeParentId*/ NullObjectId,
        /*options*/ options);
}

std::optional<TSequoiaSession::TResolvedNodeId> TSequoiaSession::FindNodePath(TNodeId id)
{
    std::vector<NRecords::TNodeIdToPathKey> keys(CypressTransactionAncestry_.size());
    std::transform(
        CypressTransactionAncestry_.rbegin(),
        CypressTransactionAncestry_.rend(),
        keys.begin(),
        [=] (TTransactionId cypressTransactionId) -> NRecords::TNodeIdToPathKey {
            return {.NodeId = id, .TransactionId = cypressTransactionId};
        });

    auto rsp = WaitFor(SequoiaTransaction_->LookupRowsPartial(keys))
        .ValueOrThrow();
    YT_VERIFY(rsp.size() == CypressTransactionAncestry_.size());

    // Note that we've requested records with order of transactions from nested
    // to progenitor.
    for (auto& record : rsp) {
        if (!record.has_value()) {
            continue;
        }

        // Id row was locked but not written it can appear with "null" in
        // non-key columns because of dyntables bug. Since such rows are never
        // written into "node_id_to_path" Sequoia table the can be just filtered
        // out.
        if (!record->ForkKind.has_value() && !record->Path.has_value()) {
            continue;
        }

        if (record->ForkKind == EForkKind::Tombstone) {
            return std::nullopt;
        }

        if (IsLinkType(TypeFromId(id))) {
            CachedLinkTargetPaths_.emplace(id, std::move(*record->TargetPath));
        }

        return TResolvedNodeId{
            .Path = TAbsolutePath::UnsafeMakeCanonicalPath(std::move(*record->Path)),
            .IsSnapshot = record->ForkKind == EForkKind::Snapshot,
        };
    }

    return std::nullopt;
}

THashMap<TNodeId, TYPath> TSequoiaSession::GetLinkTargetPaths(TRange<TNodeId> linkIds)
{
    THashMap<TNodeId, TYPath> result;
    result.reserve(linkIds.Size());

    std::vector<TNodeId> linkIdsToFetch;

    for (auto linkId : linkIds) {
        YT_VERIFY(IsLinkType(TypeFromId(linkId)));

        auto it = CachedLinkTargetPaths_.find(linkId);
        if (it != CachedLinkTargetPaths_.end()) {
            result.emplace(it->first, it->second);
        } else {
            linkIdsToFetch.push_back(linkId);
        }
    }

    // Fast path.
    if (linkIdsToFetch.empty()) {
        return result;
    }

    // TODO(danilalexeev or kvk1920): Remove the duplicate code.
    auto keys = std::vector<NRecords::TNodeIdToPathKey>(linkIdsToFetch.size() * CypressTransactionAncestry_.size());
    for (int index = 0; index < std::ssize(linkIdsToFetch); ++index) {
        std::transform(
            CypressTransactionAncestry_.begin(),
            CypressTransactionAncestry_.end(),
            keys.begin() + index * CypressTransactionAncestry_.size(),
            [&] (auto cypressTransactionId) -> NRecords::TNodeIdToPathKey {
                return {
                    .NodeId = linkIdsToFetch[index],
                    .TransactionId = cypressTransactionId,
                };
            });
    }

    auto responses = WaitFor(SequoiaTransaction_->LookupRows(keys))
        .ValueOrThrow();

    auto records = TRange(responses);
    for (int index = 0; index < std::ssize(linkIdsToFetch); ++index) {
        auto linkRecords = records.Slice(
            index * CypressTransactionAncestry_.size(),
            (index + 1) * CypressTransactionAncestry_.size());
        // Find record with the deepest transaction for each path.
        for (int transactionIndex = std::ssize(CypressTransactionAncestry_) - 1; transactionIndex >= 0; --transactionIndex) {
            if (const auto& record = linkRecords[transactionIndex]; record.has_value()) {
                auto nodeId = record->Key.NodeId;
                CachedLinkTargetPaths_.emplace(nodeId, record->TargetPath);
                result.emplace(nodeId, std::move(record->TargetPath));
                break;
            }
        }
    }

    return result;
}

TYPath TSequoiaSession::GetLinkTargetPath(TNodeId linkId)
{
    return GetLinkTargetPaths(TRange(&linkId, 1)).at(linkId);
}

namespace {

bool ArePrefixes(TRange<TAbsolutePathBuf> prefixes)
{
    YT_VERIFY(prefixes.Front().Underlying() == "/");

    for (int i = 1; i < std::ssize(prefixes); ++i) {
        if (!prefixes[i].Underlying().StartsWith(prefixes[i - 1].Underlying())) {
            return false;
        }
    }

    return true;
}

} // namespace

std::vector<TNodeId> TSequoiaSession::FindNodeIds(TRange<TAbsolutePathBuf> paths)
{
    YT_VERIFY(ArePrefixes(paths));

    auto keys = std::vector<NRecords::TPathToNodeIdKey>(paths.size() * CypressTransactionAncestry_.size());
    for (int index = 0; index < std::ssize(paths); ++index) {
        std::transform(
            CypressTransactionAncestry_.begin(),
            CypressTransactionAncestry_.end(),
            keys.begin() + index * CypressTransactionAncestry_.size(),
            [&] (auto cypressTransactionId) -> NRecords::TPathToNodeIdKey {
                return {
                    .Path = paths[index].ToMangledSequoiaPath(),
                    .TransactionId = cypressTransactionId,
                };
            });
    }

    auto rsps = WaitFor(SequoiaTransaction_->LookupRows(keys))
        .ValueOrThrow();

    auto records = TRange(rsps);
    for (int index = 0; index < std::ssize(paths); ++index) {
        FillProgenitorTransactionCache(
            &ProgenitorTransactionCache_,
            index == 0
                ? TRange<std::optional<NRecords::TPathToNodeId>>{}
                : records.Slice(
                    (index - 1) * CypressTransactionAncestry_.size(),
                    index * CypressTransactionAncestry_.size()),
            records.Slice(
                index * CypressTransactionAncestry_.size(),
                (index + 1) * CypressTransactionAncestry_.size()));
    }

    std::vector<TNodeId> result(paths.size());

    for (int pathIndex = 0; pathIndex < std::ssize(paths); ++pathIndex) {
        auto pathRecords = TRange(rsps).Slice(
            pathIndex * CypressTransactionAncestry_.size(),
            (pathIndex + 1) * CypressTransactionAncestry_.size());
        // Find record with the deepest transaction for each path.
        for (int transactionIndex = std::ssize(CypressTransactionAncestry_) - 1; transactionIndex >= 0; --transactionIndex) {
            const auto& record = pathRecords[transactionIndex];
            if (record.has_value()) {
                result[pathIndex] = record->NodeId;
                break;
            }
        }
    }
    return result;
}

TNodeId TSequoiaSession::CreateMapNodeChain(
    TAbsolutePathBuf startPath,
    TNodeId startId,
    const IAttributeDictionary* inheritedAttributes,
    TRange<std::string> names,
    const TSuppressableAccessTrackingOptions& options)
{
    // We suppose that |startId| has existed before current Sequoia tx.
    YT_VERIFY(!JustCreated(startId));

    // Creation of subtree has to be done in late prepare on that cell which
    // owns the attachment point (node which already exists).
    RequireLatePrepareOnNativeCellFor(startId);

    // NB: This is the only node which was visible before current Sequoia
    // request so there can be concurrent (Cypress) lock request for this node.
    // To simplify conflict detection we C-lock this node in late prepare.
    if (!names.Empty()) {
        AcquireCypressLockInSequoia(startId, ELockMode::Shared);
    }

    return CreateIntermediateMapNodes(
        startPath,
        {startId, GetCurrentCypressTransactionId()},
        names,
        options,
        inheritedAttributes,
        ProgenitorTransactionCache_,
        SequoiaTransaction_);
}

TNodeId TSequoiaSession::CreateNode(
    EObjectType type,
    TAbsolutePathBuf path,
    const IAttributeDictionary* explicitAttributes,
    const IAttributeDictionary* inheritedAttributes,
    TNodeId parentId,
    const TSuppressableAccessTrackingOptions& options)
{
    auto createdNodeId = SequoiaTransaction_->GenerateObjectId(type);

    AcquireCypressLockInSequoia(createdNodeId, ELockMode::Exclusive);

    NCypressProxy::CreateNode(
        {createdNodeId, GetCurrentCypressTransactionId()},
        parentId,
        path,
        explicitAttributes,
        inheritedAttributes,
        ProgenitorTransactionCache_,
        SequoiaTransaction_);

    AttachChild(
        {parentId, GetCurrentCypressTransactionId()},
        createdNodeId,
        path.GetBaseName(),
        options,
        ProgenitorTransactionCache_,
        SequoiaTransaction_);

    return createdNodeId;
}

TNodeId TSequoiaSession::MaterializeNodeOnMaster(
    NObjectClient::NProto::TReqMaterializeNode* originalRequest,
    TCellTag cellTagHint,
    EObjectType type,
    TNodeId /*existingNodeId*/)
{
    // TODO(h0pless): externalize. YT-26855.

    auto createdNodeId = SequoiaTransaction_->GenerateObjectId(type, cellTagHint);

    NCypressProxy::MaterializeNodeOnMaster(
        {createdNodeId, GetCurrentCypressTransactionId()},
        originalRequest,
        SequoiaTransaction_);

    return createdNodeId;
}

void TSequoiaSession::AssembleTreeCopy(
    TNodeId rootNodeId,
    TNodeId rootParentId,
    TAbsolutePathBuf rootPath,
    bool preserveAcl,
    bool preserveModificationTime,
    const TNodeIdToChildDescriptors& nodeIdToChildrenInfo,
    const TNodeIdToConstAttributes& linkNodeIdToAttributes)
{
    auto cypressTransactionId = GetCurrentCypressTransactionId();
    TCypressChildDescriptor rootNodeInfo = {
        .ParentId = rootParentId,
        .ChildId = rootNodeId,
        .ChildKey = rootPath.GetBaseName(),
    };

    std::vector<std::pair<TCypressChildDescriptor, int>> traverseQueue;
    traverseQueue.emplace_back(rootNodeInfo, 0);

    TSuppressableAccessTrackingOptions accessTrackingOptions = {
        .SuppressAccessTracking = true,
        // Can be set to "true", FinishNodeMaterialization will touch the node if needed anyway.
        .SuppressModificationTracking = preserveModificationTime,
        .SuppressExpirationTimeoutRenewal = true,
    };

    auto currentPath = TAbsolutePath(rootPath.GetDirPath());
    int previousDepth = -1;
    while (!traverseQueue.empty()) {
        auto [nodeInfo, currentDepth] = traverseQueue.back();
        traverseQueue.pop_back();

        while (previousDepth >= currentDepth) {
            // Drop last literal in path.
            currentPath = currentPath.GetDirPath();
            --previousDepth;
        }

        currentPath.Append(nodeInfo.ChildKey);

        for (const auto& childInfo : GetOrCrash(nodeIdToChildrenInfo, nodeInfo.ChildId)) {
            traverseQueue.emplace_back(childInfo, currentDepth + 1);

            // NB: Sequoia transaction has automated action sorting,
            // so the order of action registration does not matter.
            AttachChild(
                {nodeInfo.ChildId, GetCurrentCypressTransactionId()},
                childInfo.ChildId,
                childInfo.ChildKey,
                accessTrackingOptions,
                ProgenitorTransactionCache_,
                SequoiaTransaction_);
        }

        std::optional<TYPath> linkNodeTargetPath;
        if (IsLinkType(TypeFromId(nodeInfo.ChildId))) {
            const auto& attributes = GetOrCrash(linkNodeIdToAttributes, nodeInfo.ChildId);
            linkNodeTargetPath = attributes->Get<TYPath>(EInternedAttributeKey::TargetPath.Unintern());
        }

        NCypressProxy::MaterializeNodeInSequoia(
            {nodeInfo.ChildId, cypressTransactionId},
            nodeInfo.ParentId,
            currentPath,
            linkNodeTargetPath,
            preserveAcl,
            preserveModificationTime,
            ProgenitorTransactionCache_,
            SequoiaTransaction_);

        previousDepth = currentDepth;
    }

    AttachChild(
        {rootParentId, GetCurrentCypressTransactionId()},
        rootNodeId,
        rootPath.GetBaseName(),
        accessTrackingOptions,
        ProgenitorTransactionCache_,
        SequoiaTransaction_);
}

TFuture<std::vector<TCypressChildDescriptor>> TSequoiaSession::FetchChildren(TNodeId nodeId)
{
    YT_VERIFY(IsSequoiaCompositeNodeType(TypeFromId(nodeId)));

    auto transactionDepths = EnumerateCypressTransactionAncestry(CypressTransactionAncestry_);

    return SequoiaTransaction_->SelectRows<NRecords::TChildNode>({
        .WhereConjuncts = {
            Format("parent_id = %Qv", nodeId),
            BuildMultipleTransactionSelectCondition(CypressTransactionAncestry_),
        },
        .OrderBy = {"child_key"},
    }).AsUnique().Apply(BIND([transactionDepths = std::move(transactionDepths)] (
        std::vector<NRecords::TChildNode>&& records)
    {
        SortRecordsByTransactionDepth(&records, transactionDepths);

        std::vector<TCypressChildDescriptor> result;
        for (const auto& [index, record] : Enumerate(records)) {
            // Find the entry with the deepest transaction for each child key.
            if (index + 1 == records.size() || records[index + 1].Key.ChildKey != record.Key.ChildKey) {
                if (!record.ChildId) {
                    // Skip tombstone.
                    continue;
                }

                result.push_back({
                    .ParentId = record.Key.ParentId,
                    .ChildId = record.ChildId,
                    .ChildKey = record.Key.ChildKey,
                });
            }
        }
        return result;
    }));
}

void TSequoiaSession::DoSetNode(
    TNodeId nodeId,
    TYPathBuf path,
    const TYsonString& value,
    bool force,
    const TYsonString& effectiveAcl,
    const TSuppressableAccessTrackingOptions& options)
{
    // "set" verb can touch not more than one previously existed node. To make
    // reads of this node atomic we have to use late prepare here.
    if (!JustCreated(nodeId)) {
        RequireLatePrepareOnNativeCellFor(nodeId);
    }

    AcquireCypressLockInSequoia(nodeId, ELockMode::Exclusive);

    NYT::NCypressProxy::SetNode(
        {nodeId, GetCurrentCypressTransactionId()},
        path,
        value,
        force,
        effectiveAcl,
        options,
        SequoiaTransaction_);
}

TSequoiaSession::TSequoiaSession(
    IBootstrap* bootstrap,
    ISequoiaTransactionPtr sequoiaTransaction,
    std::vector<TTransactionId> cypressTransactionIds,
    NNative::IClientPtr nativeAuthenticatedClient,
    TUserDescriptorPtr authenticatedUser,
    std::vector<NDetail::TAccessLogTransactionEntry> accessLogTransactionChain)
    : SequoiaTransaction_(sequoiaTransaction)
    , Bootstrap_(bootstrap)
    , CypressTransactionAncestry_(std::move(cypressTransactionIds))
    , CypressTransactionDepths_(EnumerateCypressTransactionAncestry(CypressTransactionAncestry_))
    , NativeAuthenticatedClient_(std::move(nativeAuthenticatedClient))
    , AuthenticatedUser_(std::move(authenticatedUser))
    , AccessLogTransactionInfo_(std::move(accessLogTransactionChain))
    , AcdFetcher_(New<TAcdFetcher>(std::move(sequoiaTransaction)))
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
