#include "mapper.h"

#include "helpers.h"
#include "record_consumer.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>

#include <yt/yt/server/master/chunk_server/chunk_owner_base.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>
#include <yt/yt/server/master/cypress_server/helpers.h>
#include <yt/yt/server/master/cypress_server/link_node.h>
#include <yt/yt/server/master/cypress_server/link_node_type_handler.h>
#include <yt/yt/server/master/cypress_server/node_detail.h>
#include <yt/yt/server/master/cypress_server/node.h>

#include <yt/yt/server/master/object_server/attribute_set.h>

#include <yt/yt/server/master/security_server/group.h>

#include <yt/yt/server/master/sequoia_server/ground_update_queue_manager.h>

#include <yt/yt/server/master/transaction_server/transaction.h>

#include <yt/yt/server/lib/sequoia/cypress_transaction.h>

#include <yt/yt/ytlib/sequoia_client/records/acls.record.h>
#include <yt/yt/ytlib/sequoia_client/records/child_forks.record.h>
#include <yt/yt/ytlib/sequoia_client/records/child_nodes.record.h>
#include <yt/yt/ytlib/sequoia_client/records/dependent_transactions.record.h>
#include <yt/yt/ytlib/sequoia_client/records/node_forks.record.h>
#include <yt/yt/ytlib/sequoia_client/records/node_id_to_path.record.h>
#include <yt/yt/ytlib/sequoia_client/records/node_snapshots.record.h>
#include <yt/yt/ytlib/sequoia_client/records/path_to_node_id.record.h>
#include <yt/yt/ytlib/sequoia_client/records/transaction_descendants.record.h>
#include <yt/yt/ytlib/sequoia_client/records/transaction_replicas.record.h>
#include <yt/yt/ytlib/sequoia_client/records/transactions.record.h>

#include <yt/yt/ytlib/sequoia_client/table_descriptor.h>
#include <yt/yt/ytlib/sequoia_client/ypath_detail.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/key.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/cpp/mapreduce/interface/client.h>

#include <library/cpp/yson/node/node_builder.h>

#include <library/cpp/yt/containers/enum_indexed_array.h>

#include <library/cpp/yt/string/enum.h>

#include <algorithm>
#include <iterator>

namespace NYT::NSequoiaReconstructor {

using namespace NCellMaster;
using namespace NCypressServer;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NSequoiaServer;
using namespace NSequoiaClient;
using namespace NTransactionServer;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

class TSequoiaReconstructorMapProcessor
{
public:
    TSequoiaReconstructorMapProcessor(TBootstrap* bootstrap, TRecordsConsumer* consumer)
        : Bootstrap_(bootstrap)
        , Consumer_(consumer)
    { }

    void ProcessNode(const TCypressNode* node)
    {
        YT_VERIFY(node->IsNative());

        // A zombie keeps its ACL until the garbage collector clears the owner.
        if (node->IsTrunk() && node->IsSequoia()) {
            WriteAclsForTrunkNode(node);
        }

        if (!IsObjectAlive(node->GetTrunkNode())) {
            return;
        }

        if (node->GetType() == EObjectType::Link) {
            ProcessCypressLinkNode(node->As<TLinkNode>());
            return;
        }

        YT_VERIFY(IsSequoiaId(node->GetId()));

        if (node->IsTrunk()) {
            ProcessTrunkNode(node);
        } else {
            ProcessBranchedNode(node);
        }

        if (node->GetType() == EObjectType::SequoiaMapNode || node->GetType() == EObjectType::Scion) {
            ProcessMapNode(node->As<TSequoiaMapNode>());
        }
    }

    void ProcessTransaction(const TTransaction* transaction)
    {
        YT_VERIFY(transaction->IsCypressTransaction());

        if (transaction->IsNative()) {
            ProcessNativeTransaction(transaction);
        } else {
            ProcessTransactionReplica(transaction);
        }
    }

private:
    TBootstrap* Bootstrap_;
    TRecordsConsumer* Consumer_;

    void ProcessCypressLinkNode(const TLinkNode* node)
    {
        if (!node->GetReachable() ||
            !node->ImmutableSequoiaProperties() ||
            !ShouldMirrorCypressLink(Bootstrap_, node))
        {
            return;
        }

        WriteNodeIdToPath(node, EForkKind::Regular);
        WritePathToNodeId(node);
    }

    void ProcessTrunkNode(const TCypressNode* trunkNode)
    {
        YT_VERIFY(!trunkNode->GetTransaction());
        YT_VERIFY(trunkNode->IsTrunk());

        if (trunkNode->GetReachable()) {
            WriteNodeIdToPath(trunkNode, EForkKind::Regular);
            WritePathToNodeId(trunkNode);
        }
    }

    void ProcessBranchedNode(const TCypressNode* branchedNode)
    {
        const auto* trunkNode = branchedNode->GetTrunkNode();
        YT_VERIFY(trunkNode);
        YT_VERIFY(branchedNode != trunkNode);
        YT_VERIFY(branchedNode->GetTransaction());

        const auto* originatorNode = branchedNode->GetOriginator();

        if (branchedNode->MutableSequoiaProperties()->Tombstone) {
            if (originatorNode->GetReachable()) {
                // In case of tombstone we should check that originator node is reachable for node_id_to_path tables.
                WriteNodeIdToPath(branchedNode, EForkKind::Tombstone);
                WriteNodeFork(branchedNode);

                if (GetOldestReachableBranchingAncestor(branchedNode) == branchedNode->GetTrunkNode()) {
                    // We don't write PathToNodeIdInfo for every trunk node to optimize out later reduce.
                    // However, for reachable trunk nodes that were removed inside transactions, we need to add this records.
                    // During the reduce stage all tombstone records that have no records for ancestor transactions will be filtered out.
                    WritePathToNodeChange(branchedNode->GetTrunkNode());
                }
            }
            // We may need to write tombstone records for nodes that were removed from every transaction.
            // This will happen if the same path exists in some ancestor transactions (it will be checked during reduce stage).
            WritePathToNodeChange(branchedNode);
        } else if (branchedNode->GetLockMode() == NCypressServer::ELockMode::Snapshot) {
            WriteNodeIdToPath(branchedNode, EForkKind::Snapshot);
            WriteSnapshotNodeRow(branchedNode);
        } else if (branchedNode->GetReachable()) {
            if (!originatorNode->GetReachable()) {
                // The node should be created in this transaction.
                WriteNodeIdToPath(branchedNode, EForkKind::Regular);
                WriteNodeFork(branchedNode);
                WritePathToNodeChange(branchedNode);
            }
        }

    }

    void WriteNodeIdToPath(const TCypressNode* node, EForkKind forkKind)
    {
        if (Consumer_->NodeIdToPath) {
            auto row = NRecords::TNodeIdToPath{
                .Key = {.NodeId = node->GetId(), .TransactionId = GetObjectId(node->GetTransaction())},
                .Path = node->ImmutableSequoiaProperties()->Path,
                .TargetPath = GetTargetPathOrEmpty(node),
                .ForkKind = forkKind,
            };

            Consumer_->NodeIdToPath->Consume(row);
        }
    }

    NYPath::TYPath GetTargetPathOrEmpty(const TCypressNode* node)
    {
        if (!IsLinkType(node->GetType())) {
            return "";
        }

        const auto* link = node->As<TLinkNode>();
        YT_VERIFY(link);
        return link->GetTargetPath();
    }

    void WriteNodeFork(const TCypressNode* node)
    {
        if (Consumer_->NodeForks) {
            YT_VERIFY(node->GetTransaction());

            auto row = NRecords::TNodeFork{
                .Key = {.TransactionId = node->GetTransaction()->GetId(), .NodeId = node->GetId()},
                .Path = node->ImmutableSequoiaProperties()->Path,
                .TargetPath = GetTargetPathOrEmpty(node),
            };

            const auto* oldestReachableBranchingAncestor = GetOldestReachableBranchingAncestor(node);
            YT_VERIFY(oldestReachableBranchingAncestor);

            row.ProgenitorTransactionId = GetObjectId(oldestReachableBranchingAncestor->GetTransaction());

            Consumer_->NodeForks->Consume(row);
        }
    }

    const TCypressNode* GetOldestReachableBranchingAncestor(const TCypressNode* node)
    {
        const TCypressNode* oldestReachableBranchingAncestor = nullptr;

        while (true) {
            if (node->GetReachable()) {
                oldestReachableBranchingAncestor = node;
            }
            if (node->IsTrunk()) {
                break;
            }

            YT_VERIFY(node->GetTransaction());
            node = node->GetOriginator();
        }
        return oldestReachableBranchingAncestor;
    }

    void WriteSnapshotNodeRow(const TCypressNode* node)
    {
        if (Consumer_->NodeSnapshots) {
            Consumer_->NodeSnapshots->Consume(NRecords::TNodeSnapshot{
                .Key = {.TransactionId = node->GetTransaction()->GetId(), .NodeId = node->GetId()},
                .Dummy = 0,
            });
        }
    }

    void WritePathToNodeId(const TCypressNode* node)
    {
        YT_VERIFY(node->IsTrunk() || !IsSequoiaId(node->GetId()));
        YT_VERIFY(node->GetReachable());

        if (Consumer_->PathToNodeId) {
            auto path = node->ImmutableSequoiaProperties()->Path;
            Consumer_->PathToNodeId->Consume(NRecords::TPathToNodeId{
                .Key = {
                    .Path = TAbsolutePath::MakeCanonicalPathOrThrow(path).ToMangledSequoiaPath(),
                    .TransactionId = GetObjectId(node->GetTransaction()),
                },
                .NodeId = node->GetId(),
            });
        }
    }

    void WritePathToNodeChange(const TCypressNode* node)
    {
        if (Consumer_->PathToNodeChanges) {
            TPathToNodeChangeRecord pathToNodeChange;

            auto path = node->ImmutableSequoiaProperties()->Path;
            pathToNodeChange.Path = TAbsolutePath::MakeCanonicalPathOrThrow(path).ToMangledSequoiaPath();

            if (node->GetReachable()) {
                pathToNodeChange.NodeId = node->GetId();
            }
            if (node->GetTransaction()) {
                pathToNodeChange.TransactionId = node->GetTransaction()->GetId();
            }

            while (!node->IsTrunk()) {
                pathToNodeChange.TransactionAncestors.push_back(node->GetTransaction()->GetId());
                node = node->GetOriginator();
            }
            pathToNodeChange.TransactionAncestors.push_back(NullTransactionId);

            Consumer_->PathToNodeChanges->Consume(pathToNodeChange);
        }
    }

    void WriteAclsForTrunkNode(const TCypressNode* node)
    {
        YT_VERIFY(node->IsTrunk());

        if (Consumer_->Acls && node->Acd().GetOwner()) {
            Consumer_->Acls->Consume(NRecords::TAcls{
                .Key = {.NodeId = node->GetId()},
                .Acl = ConvertToYsonString(node->Acd().Acl()),
                .Inherit = node->Acd().Inherit(),
            });
        }
    }

    void ProcessMapNode(const TSequoiaMapNode* mapNode)
    {
        if (!Consumer_->ChildNodes && !Consumer_->ChildForks) {
            return;
        }

        if (mapNode->IsTrunk()) {
            ProcessTrunkMapNode(mapNode);
        } else {
            ProcessBranchedMapNode(mapNode);
        }
    }

    void ProcessTrunkMapNode(const TSequoiaMapNode* trunkNode)
    {
        YT_VERIFY(trunkNode->IsTrunk());

        if (!trunkNode->GetReachable()) {
            return;
        }

        for (const auto& [key, childId] : trunkNode->KeyToChild()) {
            YT_VERIFY(childId, "Trunk node has empty child");
            WriteChildNode(trunkNode, key, childId);
        }
    }

    void ProcessBranchedMapNode(const TSequoiaMapNode* branchedNode)
    {
        YT_VERIFY(!branchedNode->IsTrunk());
        YT_VERIFY(branchedNode->GetTransaction());

        // Snapshot locks copy the visible children without writing any child rows.
        if (branchedNode->GetLockMode() == NCypressServer::ELockMode::Snapshot) {
            return;
        }

        // Recursive removal leaves child tombstones on the removed parent's branch.
        if (!branchedNode->GetReachable() && !branchedNode->MutableSequoiaProperties()->Tombstone) {
            return;
        }

        for (const auto& [key, childId] : branchedNode->KeyToChild()) {
            const auto* progenitor = FindChildProgenitor(branchedNode, key, childId);
            if (!progenitor) {
                // The child was created and removed in this transaction.
                continue;
            }

            WriteChildNode(branchedNode, key, childId);
            WriteChildFork(branchedNode, key, childId, GetObjectId(progenitor->GetTransaction()));
        }
    }

    const TSequoiaMapNode* FindChildProgenitor(
        const TSequoiaMapNode* parent,
        const std::string& key,
        NCypressServer::TNodeId childId)
    {
        // A key keeps its progenitor across replacements.
        const TSequoiaMapNode* progenitor = childId ? parent : nullptr;

        // A clone's unreachable trunk may still contain the source child IDs.
        for (const auto* ancestor = parent->GetOriginator();
            ancestor && ancestor->GetReachable();
            ancestor = ancestor->GetOriginator())
        {
            const auto* mapNode = ancestor->As<TSequoiaMapNode>();
            if (GetOrDefault(mapNode->KeyToChild(), key, NullObjectId)) {
                progenitor = mapNode;
            }
        }
        return progenitor;
    }

    void WriteChildNode(
        const TSequoiaMapNode* parent,
        const std::string& key,
        NCypressServer::TNodeId childId)
    {
        if (Consumer_->ChildNodes) {
            auto row = NRecords::TChildNode{
                .Key = {.ParentId = parent->GetId(), .TransactionId = GetObjectId(parent->GetTransaction()), .ChildKey = key},
                .ChildId = childId,
            };

            Consumer_->ChildNodes->Consume(row);
        }
    }

    void WriteChildFork(
        const TSequoiaMapNode* parent,
        const std::string& key,
        NCypressServer::TNodeId childId,
        NObjectClient::TTransactionId progenitorTransactionId)
    {
        if (Consumer_->ChildForks) {
            Consumer_->ChildForks->Consume(NRecords::TChildFork{
                .Key = {.TransactionId = parent->GetTransaction()->GetId(), .ParentId = parent->GetId(), .ChildKey = key},
                .ChildId = childId,
                .ProgenitorTransactionId = progenitorTransactionId,
            });
        }
    }

    void ProcessNativeTransaction(const TTransaction* transaction)
    {
        YT_VERIFY(transaction->IsNative());

        std::vector<NObjectClient::TTransactionId> ancestorIds;
        auto ancestor = transaction->GetParent();
        while (ancestor) {
            WriteTransactionDescendant(ancestor, transaction);

            ancestorIds.push_back(ancestor->GetId());
            ancestor = ancestor->GetParent();
        }
        // Transaction ancestor ids should be ordered from most oldest to newest parent.
        std::ranges::reverse(ancestorIds);

        std::vector<NObjectClient::TTransactionId> prerequisiteTransactionIds;
        for (auto prerequisiteTransaction : transaction->PrerequisiteTransactions()) {
            WriteDependentTransaction(prerequisiteTransaction, transaction);

            prerequisiteTransactionIds.push_back(prerequisiteTransaction->GetId());
        }

        WriteTransaction(transaction, std::move(ancestorIds), std::move(prerequisiteTransactionIds));
    }

    void ProcessTransactionReplica(const TTransaction* transaction)
    {
        YT_VERIFY(!transaction->IsNative());
        WriteTransactionReplica(transaction);
    }

    void WriteDependentTransaction(TTransactionRawPtr prerequisite, const TTransaction* dependent)
    {
        if (Consumer_->DependentTransactions) {
            Consumer_->DependentTransactions->Consume(NRecords::TDependentTransaction{
                .Key = {.TransactionId = prerequisite->GetId(), .DependentTransactionId = dependent->GetId()},
                .Dummy = 0,
            });
        }
    }

    void WriteTransactionDescendant(TTransactionRawPtr ancestor, const TTransaction* descendant)
    {
        if (Consumer_->TransactionDescendants) {
            Consumer_->TransactionDescendants->Consume(NRecords::TTransactionDescendant{
                .Key = {.TransactionId = ancestor->GetId(), .DescendantId = descendant->GetId()},
                .Dummy = 0,
            });
        }
    }

    void WriteTransaction(
        const TTransaction* transaction,
        std::vector<NObjectClient::TTransactionId>&& ancestorIds,
        std::vector<NObjectClient::TTransactionId>&& prerequisiteTransactionIds)
    {
        if (Consumer_->Transactions) {
            TAttributeSet::TAttributeMap attributes;

            if (transaction->GetTitle()) {
                attributes["title"] = ConvertToYsonString(transaction->GetTitle());
            }

            if (transaction->GetAttributes()) {
                for (const auto& [attributeName, attributeValue] : transaction->GetAttributes()->Attributes()) {
                    if (ShouldMirrorTransactionAttributeToSequoia(attributeName)) {
                        attributes[attributeName] = attributeValue;
                    }
                }
            }

            Consumer_->Transactions->Consume(NRecords::TTransaction{
                .Key = {.TransactionId = transaction->GetId()},
                .AncestorIds = std::move(ancestorIds),
                .Attributes = ConvertToYsonString(attributes),
                .PrerequisiteTransactionIds = std::move(prerequisiteTransactionIds),
            });
        }
    }

    void WriteTransactionReplica(const TTransaction* transaction)
    {
        if (Consumer_->TransactionReplicas) {
            Consumer_->TransactionReplicas->Consume(NRecords::TTransactionReplica{
                .Key = {.TransactionId = transaction->GetId(), .CellTag = Bootstrap_->GetCellTag()},
                .Dummy = 0,
            });
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class T>
void ProcessObjects(
    const T& objectsMap,
    auto shouldProcessObject,
    auto processObject,
    auto getObjectKey,
    i64 jobCount,
    i64 jobIndex)
{
    std::vector<typename T::mapped_type> objectsToProcess;

    for (auto [objectId, object] : objectsMap) {
        if (shouldProcessObject(object)) {
            if (jobCount == 1) {
                processObject(object);
            } else {
                objectsToProcess.push_back(object);
            }
        }
    }

    SortBy(objectsToProcess, getObjectKey);

    i64 startIndex = jobIndex * std::ssize(objectsToProcess) / jobCount;
    i64 endIndex = (jobIndex + 1) * std::ssize(objectsToProcess) / jobCount;
    for (i64 index = startIndex; index < endIndex; ++index) {
        processObject(objectsToProcess[index]);
    }
}

////////////////////////////////////////////////////////////////////////////////

void DumpQueueDeltas(
    TBootstrap* bootstrap,
    const THashMap<EOutputTableType, int>& tableIndexes,
    TTableWriter<TNode>* writer)
{
    TEnumIndexedArray<ESequoiaTable, THashSet<NTableClient::TKey>> seenKeys;
    auto visitRecord = [&] (ESequoiaTable table, NTableClient::TUnversionedRow row, EGroundUpdateAction action) {
        auto it = std::ranges::find(QueueDeltaTables, table, &TQueueDeltaTable::Table);
        if (it == std::end(QueueDeltaTables)) {
            THROW_ERROR_EXCEPTION("Unsupported Ground update queue table %Qlv", table);
        }
        if (action != EGroundUpdateAction::Write && action != EGroundUpdateAction::Delete) {
            THROW_ERROR_EXCEPTION("Unsupported Ground update queue action %Qlv", action);
        }

        // Writes replace the whole row. The first occurrence in reverse order determines its final state.
        const auto* descriptor = ITableDescriptor::Get(table)->GetRecordDescriptor();
        auto key = NTableClient::TKey::FromRow(row, descriptor->GetSchema()->GetKeyColumnCount());
        if (!seenKeys[table].insert(key).second) {
            return;
        }

        // Queue records omit computed keys. Sort evaluates them for both writes and deletes.
        const auto& nameTable = descriptor->GetNameTable();
        TNode delta;
        TNodeBuilder builder(&delta);
        builder.OnBeginMap();
        for (const auto& value : row) {
            builder.OnKeyedItem(nameTable->GetNameOrThrow(value.Id));
            Serialize(value, &builder);
        }
        builder.OnEndMap();
        delta["action"] = TString(FormatEnum(action));
        writer->AddRow(delta, GetOrCrash(tableIndexes, it->Output));
    };

    bootstrap->GetGroundUpdateQueueManager()->VisitPendingRecordsInReverse(
        EGroundUpdateQueue::Sequoia,
        visitRecord);
}

////////////////////////////////////////////////////////////////////////////////

class TSequoiaReconstructorMapper
    : public IMapper<TTableReader<TNode>, TTableWriter<TNode>>
{
public:
    void Do(TReader* reader, TWriter* writer) override
    {
        auto getJobConfig = [] (auto* rowReader) {
            const auto& configNode = rowReader->GetRow()["config"];
            return ConvertTo<TYtMapJobConfigPtr>(TYsonString(configNode.AsString()));
        };

        auto config = getJobConfig(reader);

        auto consumer = CreateMapperRecordsConsumer(config, writer);
        const bool dumpQueueDeltas = std::ranges::any_of(QueueDeltaTables, [&] (const auto& entry) {
            return config->TableIndexes.contains(entry.Output);
        });

        RunWithBootstrap(
            config->MasterConfigFile,
            config->SnapshotFile,
            config->ChangelogFiles,
            config->ConsistentState,
            [&] (TBootstrap* bootstrap) {
                for (auto& cursor : *reader) {
                    auto jobConfig = getJobConfig(&cursor);
                    // Every shard loads the whole snapshot. Export the queue once per cell.
                    if (dumpQueueDeltas && jobConfig->JobIndex == 0) {
                        DumpQueueDeltas(bootstrap, config->TableIndexes, writer);
                    }
                    ExecuteSequoiaReconstructorMap(
                        bootstrap,
                        &consumer,
                        jobConfig->JobCount,
                        jobConfig->JobIndex);
                }
            },
            /*abortProcessAfterFinish*/ false);
    }
};

REGISTER_MAPPER(TSequoiaReconstructorMapper);

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

void ExecuteSequoiaReconstructorMap(
    TBootstrap* bootstrap,
    TRecordsConsumer* consumer,
    int jobCount,
    int jobIndex)
{
    TSequoiaReconstructorMapProcessor mapper(bootstrap, consumer);

    if (consumer->NodeForks ||
        consumer->NodeSnapshots ||
        consumer->NodeIdToPath ||
        consumer->ChildNodes ||
        consumer->ChildForks ||
        consumer->PathToNodeId ||
        consumer->PathForks ||
        consumer->PathToNodeChanges ||
        consumer->Acls)
    {
        ProcessObjects(
            bootstrap->GetCypressManager()->Nodes(),
            /*shouldProcessObject*/ [] (const auto* node) {
                return node->IsNative() &&
                    (IsSequoiaId(node->GetId()) || node->GetType() == EObjectType::Link);
            },
            /*processObject*/ [&mapper] (const auto* node) {
                mapper.ProcessNode(node);
            },
            /*getObjectKey*/ [] (const auto* node) {
                return std::make_tuple(node->GetId(), GetObjectId(node->GetTransaction()));
            },
            jobCount,
            jobIndex);
    }

    if (consumer->Transactions ||
        consumer->TransactionDescendants ||
        consumer->DependentTransactions ||
        consumer->TransactionReplicas)
    {
        ProcessObjects(
            bootstrap->GetTransactionManager()->Transactions(),
            /*shouldProcessObject*/ [] (const auto* transaction) {
                return IsObjectAlive(transaction) &&
                    IsCypressTransactionMirroredToSequoia(transaction->GetId());
            },
            /*processObject*/ [&mapper] (const auto* transaction) {
                mapper.ProcessTransaction(transaction);
            },
            /*getObjectKey*/ [] (const auto* transaction) {
                return transaction->GetId();
            },
            jobCount,
            jobIndex);
    }
}

////////////////////////////////////////////////////////////////////////////////

::TIntrusivePtr<IMapperBase> CreateYtMapper()
{
    return ::MakeIntrusive<TSequoiaReconstructorMapper>();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaReconstructor
