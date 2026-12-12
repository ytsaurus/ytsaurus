#include "chunk_requisition.h"

#include "chunk_manager.h"
#include "domestic_medium.h"
#include "private.h"

#include <yt/yt/server/master/cell_master/automaton.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/object_server/object_manager.h>

#include <yt/yt/server/master/security_server/security_manager.h>

#include <yt/yt/ytlib/chunk_client/helpers.h>

#include <yt/yt/ytlib/object_client/public.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/misc/serialize.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NChunkServer {

using namespace NChunkClient;
using namespace NObjectClient;
using namespace NYTree;

using NYT::ToProto;
using NYT::FromProto;

constinit const auto Logger = ChunkServerLogger;

////////////////////////////////////////////////////////////////////////////////

TReplicationPolicy& TReplicationPolicy::operator|=(TReplicationPolicy rhs)
{
    if (this == &rhs) {
        return *this;
    }

    SetReplicationFactor(std::max(GetReplicationFactor(), rhs.GetReplicationFactor()));
    SetDataPartsOnly(GetDataPartsOnly() && rhs.GetDataPartsOnly());

    return *this;
}

void TReplicationPolicy::RegisterMetadata(auto&& registrar)
{
    // NB: Bit fields cannot be bound by reference.
    registrar.PropertyField(
        /*tag*/ 1,
        "ReplicationFactor_",
        [] (const TThis* this_) -> ui8 {
            return this_->ReplicationFactor_;
        },
        [] (TThis* this_, ui8 replicationFactor) {
            this_->ReplicationFactor_ = replicationFactor;
        })();
    registrar.PropertyField(
        /*tag*/ 2,
        "DataPartsOnly_",
        [] (const TThis* this_) -> bool {
            return this_->DataPartsOnly_;
        },
        [] (TThis* this_, bool dataPartsOnly) {
            this_->DataPartsOnly_ = dataPartsOnly;
        })();
}

PHOENIX_DEFINE_TYPE(TReplicationPolicy);

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, TReplicationPolicy policy, TStringBuf /*spec*/)
{
    builder->AppendFormat("{ReplicationFactor: %v, DataPartsOnly: %v}",
        policy.GetReplicationFactor(),
        policy.GetDataPartsOnly());
}

namespace {

void SerializeAsMapFragment(TReplicationPolicy policy, NYson::IYsonConsumer* consumer)
{
    BuildYsonMapFragmentFluently(consumer)
        .Item("replication_factor").Value(policy.GetReplicationFactor())
        .Item("data_parts_only").Value(policy.GetDataPartsOnly());
}

} // namespace

void Serialize(TReplicationPolicy policy, NYson::IYsonConsumer* consumer)
{
    BuildYsonFluently(consumer)
        .DoMap([&] (auto fluentMap) {
            SerializeAsMapFragment(policy, fluentMap.GetConsumer());
        });
}

void Deserialize(TReplicationPolicy& policy, NYTree::INodePtr node)
{
    auto map = node->AsMap();
    auto replicationFactor = map->GetChildValueOrThrow<i64>("replication_factor");
    if (replicationFactor != 0) {
        ValidateReplicationFactor(replicationFactor);
    }
    auto dataPartsOnly = map->GetChildValueOrThrow<bool>("data_parts_only");

    policy.SetReplicationFactor(replicationFactor);
    policy.SetDataPartsOnly(dataPartsOnly);
}

////////////////////////////////////////////////////////////////////////////////

TChunkReplication::TEntry::TEntry(int mediumIndex, TReplicationPolicy policy)
    : MediumIndex_(static_cast<ui16>(mediumIndex))
    , Policy_(policy)
{
    YT_VERIFY(MediumIndex_ == mediumIndex);
}

void TChunkReplication::TEntry::RegisterMetadata(auto&& registrar)
{
    registrar.VirtualField(
        1,
        "MediumIndex_",
        [] (TThis* this_, auto& context) {
            // COMPAT(achulkov2)
            // Copy contexts are unversioned and use the current medium index format.
            if (auto version = context.GetVersion();
                version != 0 && version < ToUnderlying(NCellMaster::EMasterReign::IncreaseMaxMediumCount))
            {
                this_->MediumIndex_ = NYT::Load<ui8>(context);
            } else {
                NYT::Load(context, this_->MediumIndex_);
            }
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, this_->MediumIndex_);
        })();
    PHOENIX_REGISTER_FIELD(2, Policy_);
}

PHOENIX_DEFINE_TYPE(TChunkReplication::TEntry);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunkReplication::TEntry);

////////////////////////////////////////////////////////////////////////////////

void TChunkReplication::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Entries_);
    PHOENIX_REGISTER_FIELD(2, Vital_);
}

void TChunkReplication::ClearEntries()
{
    Entries_.clear();
}

bool TChunkReplication::IsValid() const
{
    for (const auto& entry : Entries_) {
        if (entry.Policy() && !entry.Policy().GetDataPartsOnly()) {
            // At least one medium has complete data.
            return true;
        }
    }

    return false;
}

int TChunkReplication::GetSize() const
{
    return std::ssize(Entries_);
}

bool TChunkReplication::IsDurable(const IChunkManagerPtr& chunkManager, bool isErasureChunk) const
{
    int totalReplicationFactor = 0;
    for (auto entry : Entries_) {
        auto* medium = chunkManager->GetMediumByIndex(entry.GetMediumIndex());
        if (medium->IsOffshore()) {
            return true;
        }

        YT_VERIFY(medium->IsDomestic());
        if (!medium->AsDomestic()->GetTransient()) {
            if (isErasureChunk) {
                return true;
            }

            totalReplicationFactor += entry.Policy().GetReplicationFactor();
        }
    }

    return totalReplicationFactor >= MinVitalReplicationFactor;
}

bool TChunkReplication::IsDurabilityRequired(const IChunkManagerPtr& chunkManager, bool isErasureChunk) const
{
    return GetVital() && IsDurable(chunkManager, isErasureChunk);
}

PHOENIX_DEFINE_TYPE(TChunkReplication);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunkReplication);

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, const TChunkReplication& replication, TStringBuf /*spec*/)
{
    return builder->AppendFormat(
        "{Vital: %v, Media: {%v}}",
        replication.GetVital(),
        MakeFormattableView(
            replication,
            [&] (TStringBuilderBase* aBuilder, const TChunkReplication::TEntry& entry) {
                aBuilder->AppendFormat("%v: %v", entry.GetMediumIndex(), entry.Policy());
            }));
}

////////////////////////////////////////////////////////////////////////////////

TSerializableChunkReplication::TSerializableChunkReplication(
    const TChunkReplication& replication,
    const IChunkManagerPtr& chunkManager)
{
    for (auto entry : replication) {
        if (entry.Policy()) {
            auto* medium = chunkManager->GetMediumByIndex(entry.GetMediumIndex());
            YT_VERIFY(IsObjectAlive(medium));
            YT_VERIFY(Entries_.emplace(medium->GetName(), entry.Policy()).second);
        }
    }
}

void TSerializableChunkReplication::ToChunkReplication(
    TChunkReplication* replication,
    const IChunkManagerPtr& chunkManager) const
{
    replication->ClearEntries();

    for (const auto& [name, policy] : Entries_) {
        auto* medium = chunkManager->GetMediumByNameOrThrow(name);
        auto mediumIndex = medium->GetIndex();
        replication->Set(mediumIndex, policy);
    }
}

void TSerializableChunkReplication::Serialize(NYson::IYsonConsumer* consumer) const
{
    BuildYsonFluently(consumer)
        .Value(Entries_);
}

void TSerializableChunkReplication::Deserialize(INodePtr node)
{
    YT_VERIFY(node);

    Entries_ = ConvertTo<std::map<std::string, TReplicationPolicy>>(node);
}

void Serialize(const TSerializableChunkReplication& serializer, NYson::IYsonConsumer* consumer)
{
    serializer.Serialize(consumer);
}

void Deserialize(TSerializableChunkReplication& serializer, INodePtr node)
{
    serializer.Deserialize(node);
}

////////////////////////////////////////////////////////////////////////////////

TSerializableTransferableChunkReplication::TSerializableTransferableChunkReplication(
    const TChunkReplication& replication,
    const IChunkManagerPtr& chunkManager)
{
    for (auto entry : replication) {
        if (entry.Policy()) {
            auto* medium = chunkManager->GetMediumByIndex(entry.GetMediumIndex());
            YT_VERIFY(IsObjectAlive(medium));
            EmplaceOrCrash(Entries_, medium->GetId(), entry.Policy());
        }
    }
}

void TSerializableTransferableChunkReplication::Serialize(NYson::IYsonConsumer* consumer) const
{
    BuildYsonFluently(consumer)
        .DoMapFor(Entries_, [] (TFluentMap map, const auto& pair) {
            map.Item(FromObjectId(pair.first)).Value(pair.second);
        });
}

void Serialize(const TSerializableTransferableChunkReplication& serializer, NYson::IYsonConsumer* consumer)
{
    serializer.Serialize(consumer);
}

////////////////////////////////////////////////////////////////////////////////

void ValidateChunkReplication(
    const IChunkManagerPtr& chunkManager,
    const TChunkReplication& replication,
    std::optional<int> primaryMediumIndex)
{
    if (!replication.IsValid()) {
        THROW_ERROR_EXCEPTION(
            "At least one medium should store replicas (including parity parts); "
            "configuring otherwise would result in a data loss");
    }

    if (primaryMediumIndex) {
        const auto* primaryMedium = chunkManager->GetMediumByIndex(*primaryMediumIndex);
        const auto& policy = replication.Get(*primaryMediumIndex);
        if (!policy) {
            THROW_ERROR_EXCEPTION("Medium %Qv is not configured and cannot be made primary",
                primaryMedium->GetName());
        }
        if (policy.GetDataPartsOnly()) {
            THROW_ERROR_EXCEPTION("Medium %Qv stores no parity parts and cannot be made primary",
                primaryMedium->GetName());
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

void TRequisitionEntry::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Account);
    PHOENIX_REGISTER_FIELD(2, MediumIndex);
    PHOENIX_REGISTER_FIELD(3, ReplicationPolicy);
    PHOENIX_REGISTER_FIELD(4, Committed);
}

PHOENIX_DEFINE_TYPE(TRequisitionEntry);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TRequisitionEntry);

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, const TRequisitionEntry& entry, TStringBuf /*spec*/)
{
    // NB: entry.Account is not necessarily active or even alive.
    return builder->AppendFormat(
        "{AccountId: %v, MediumIndex: %v, ReplicationPolicy: %v, Committed: %v}",
        entry.Account->GetId(),
        entry.MediumIndex,
        entry.ReplicationPolicy,
        entry.Committed);
}

////////////////////////////////////////////////////////////////////////////////

TChunkRequisition::TActiveEntriesConstIterator::TActiveEntriesConstIterator(
    TChunkRequisition::TEntries::const_iterator underlying,
    TChunkRequisition::TEntries::const_iterator underlyingEnd)
    : Underlying_(std::move(underlying))
    , UnderlyingEnd_(std::move(underlyingEnd))
{
    SkipToNextActiveEntry();
}

TChunkRequisition::TActiveEntriesConstIterator& TChunkRequisition::TActiveEntriesConstIterator::operator++()
{
    YT_ASSERT(Underlying_ != UnderlyingEnd_);
    ++Underlying_;
    SkipToNextActiveEntry();

    return *this;
}

TChunkRequisition::TActiveEntriesConstIterator TChunkRequisition::TActiveEntriesConstIterator::operator++(int)
{
    auto result = *this;
    operator++();
    return result;
}

void TChunkRequisition::TActiveEntriesConstIterator::SkipToNextActiveEntry()
{
    for ( ; Underlying_ != UnderlyingEnd_; ++Underlying_) {
        if (IsObjectActive(Underlying_->Account)) {
            break;
        }
    }
}

TChunkRequisition::TActiveEntriesConstIterator::reference TChunkRequisition::TActiveEntriesConstIterator::operator*() const
{
    YT_ASSERT(Underlying_ != UnderlyingEnd_);
    return *Underlying_;
}

TChunkRequisition::TActiveEntriesConstIterator::pointer TChunkRequisition::TActiveEntriesConstIterator::operator->() const
{
    return &operator*();
}

bool TChunkRequisition::TActiveEntriesConstIterator::operator==(const TActiveEntriesConstIterator& rhs) const
{
    YT_ASSERT(UnderlyingEnd_ == rhs.UnderlyingEnd_);
    return Underlying_ == rhs.Underlying_;
}

bool TChunkRequisition::TActiveEntriesConstIterator::operator==(const TActiveEntriesEndConstIterator& /*rhs*/) const
{
    return Underlying_ == UnderlyingEnd_;
}

////////////////////////////////////////////////////////////////////////////////

bool TChunkRequisition::TActiveEntriesEndConstIterator::operator==(const TActiveEntriesEndConstIterator& /*rhs*/) const
{
    return true;
}

bool TChunkRequisition::TActiveEntriesEndConstIterator::operator==(const TActiveEntriesConstIterator& rhs) const
{
    return rhs.operator==(*this);
}

////////////////////////////////////////////////////////////////////////////////

void ToProto(NProto::TReqUpdateChunkRequisition::TChunkRequisition* protoRequisition, const TChunkRequisition& requisition)
{
    protoRequisition->set_vital(requisition.GetVital());
    for (const auto& entry : requisition.AllEntries()) {
        auto* protoEntry = protoRequisition->add_entries();
        ToProto(protoEntry->mutable_account_id(), entry.Account->GetId());
        protoEntry->set_medium_index(entry.MediumIndex);
        protoEntry->set_replication_factor(entry.ReplicationPolicy.GetReplicationFactor());
        protoEntry->set_data_parts_only(entry.ReplicationPolicy.GetDataPartsOnly());
        protoEntry->set_committed(entry.Committed);
    }
}

void FromProto(
    TChunkRequisition* requisition,
    const NProto::TReqUpdateChunkRequisition::TChunkRequisition& protoRequisition,
    const NSecurityServer::ISecurityManagerPtr& securityManager)
{
    requisition->SetVital(protoRequisition.vital());

    for (const auto& entry : protoRequisition.entries()) {
        auto* account = securityManager->FindAccount(FromProto<NSecurityServer::TAccountId>(entry.account_id()));

        // NB: An account may be removed between replicator sending a requisition and chunk manager receiving it.
        if (!IsObjectActive(account)) {
            continue;
        }

        requisition->AddEntry(
            account,
            entry.medium_index(),
            TReplicationPolicy(entry.replication_factor(), entry.data_parts_only()),
            entry.committed());
    }
}

void TChunkRequisition::RegisterMetadata(auto&& registrar)
{
    registrar.BeforeSave([] (const TThis* this_, auto& /*context*/) {
        this_->AssertEntriesSorted();
    });

    PHOENIX_REGISTER_FIELD(1, Entries_);
    PHOENIX_REGISTER_FIELD(2, Vital_);

    registrar.AfterLoad([] (TThis* this_, auto& /*context*/) {
        this_->AssertEntriesSorted();
    });
}

void TChunkRequisition::AssertEntriesSorted() const
{
    YT_ASSERT(std::is_sorted(Entries_.begin(), Entries_.end()));
}

void TChunkRequisition::CorrectReplicationFactor(const IChunkManagerPtr& chunkManager, bool isErasureChunk)
{
    static_assert(MinReplicationFactor <= 1 && 1 <= MaxReplicationFactor,
        "Replication factor limits are incorrect.");

    for (auto& entry : Entries_) {
        auto* medium = chunkManager->GetMediumByIndex(entry.MediumIndex);
        if (isErasureChunk || medium->IsOffshore()) {
            auto& replicationPolicy = entry.ReplicationPolicy;
            if (!replicationPolicy) {
                YT_TLOG_ALERT("Medium is disabled for requisition entry, ignore replication factor set")
                    .With("Requisition", *this)
                    .With("RequisitionEntry", entry);
                continue;
            }
            replicationPolicy.SetReplicationFactor(1);
        }
    }
}

TChunkRequisition& TChunkRequisition::operator|=(const TChunkRequisition& rhs)
{
    if (this == &rhs) {
        return *this;
    }

    Vital_ = Vital_ || rhs.Vital_;
    AggregateEntries(rhs.Entries_);

    return *this;
}

void TChunkRequisition::AggregateWith(
    const TChunkReplication& replication,
    NSecurityServer::TAccount* account,
    bool committed)
{
    YT_ASSERT(account);

    Vital_ = Vital_ || replication.GetVital();

    for (auto entry : replication) {
        if (entry.Policy()) {
            Entries_.emplace_back(account, entry.GetMediumIndex(), entry.Policy(), committed);
        }
    }

    NormalizeEntries();
}

TChunkReplication TChunkRequisition::ToReplication() const
{
    TChunkReplication result;
    result.SetVital(Vital_);

    auto foundCommitted = false;
    for (const auto& entry : Entries_) {
        if (entry.Committed) {
            result.Aggregate(entry.MediumIndex, entry.ReplicationPolicy);
            foundCommitted = true;
        }
    }

    if (!foundCommitted) {
        for (const auto& entry : Entries_) {
            result.Aggregate(entry.MediumIndex, entry.ReplicationPolicy);
        }
    }

    return result;
}

TPhysicalReplication TChunkRequisition::ToPhysicalReplication() const
{
    TPhysicalReplication physicalReplication;

    for (const auto& entry : Entries_) {
        ++physicalReplication.MediumCount;
        physicalReplication.ReplicaCount += entry.ReplicationPolicy.GetReplicationFactor();
    }

    return physicalReplication;
}

void TChunkRequisition::AggregateEntries(const TEntries& newEntries)
{
    if (newEntries.empty()) {
        return;
    }

    Entries_.reserve(Entries_.size() + newEntries.size());
    Entries_.insert(Entries_.end(), newEntries.begin(), newEntries.end());

    NormalizeEntries();
}

void TChunkRequisition::NormalizeEntries()
{
    Entries_.erase(
        std::remove_if(
            Entries_.begin(),
            Entries_.end(),
            [] (const TRequisitionEntry& entry) { return !entry.ReplicationPolicy; }),
        Entries_.end());

    std::sort(Entries_.begin(), Entries_.end());
    Entries_.erase(std::unique(Entries_.begin(), Entries_.end()), Entries_.end());

    if (Entries_.empty()) {
        return;
    }

    // Second, merge entries by "account, medium, committed" triplets.
    auto mergeRangeBegin = Entries_.begin();
    for (auto mergeRangeIt = mergeRangeBegin + 1; mergeRangeIt != Entries_.end(); ++mergeRangeIt) {
        YT_ASSERT(
            (mergeRangeBegin->Account == mergeRangeIt->Account) ==
            (mergeRangeBegin->Account->GetId() == mergeRangeIt->Account->GetId()));

        if (mergeRangeBegin->Account == mergeRangeIt->Account &&
            mergeRangeBegin->MediumIndex == mergeRangeIt->MediumIndex &&
            mergeRangeBegin->Committed == mergeRangeIt->Committed)
        {
            mergeRangeBegin->ReplicationPolicy |= mergeRangeIt->ReplicationPolicy;
        } else {
            ++mergeRangeBegin;
            // Avoid self-assignment.
            if (mergeRangeBegin != mergeRangeIt) {
                *mergeRangeBegin = *mergeRangeIt;
            }
        }
    }
    Entries_.erase(mergeRangeBegin + 1, Entries_.end());

    YT_ASSERT(std::is_sorted(Entries_.begin(), Entries_.end()));
}

void TChunkRequisition::AddEntry(
    NSecurityServer::TAccount* account,
    int mediumIndex,
    TReplicationPolicy replicationPolicy,
    bool committed)
{
    YT_ASSERT(account);
    Entries_.emplace_back(account, mediumIndex, replicationPolicy, committed);
}

PHOENIX_DEFINE_TYPE(TChunkRequisition);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunkRequisition);

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, const TChunkRequisition& requisition, TStringBuf /*spec*/)
{
    builder->AppendFormat(
        "{Vital: %v, Entries: {%v}}",
        requisition.GetVital(),
        MakeFormattableView(
            requisition.AllEntries(),
            [] (TStringBuilderBase* builder, const TRequisitionEntry& entry) {
                FormatValue(builder, entry);
            }));
}

////////////////////////////////////////////////////////////////////////////////

TSerializableChunkRequisition::TSerializableChunkRequisition(
    const TChunkRequisition& requisition,
    const IChunkManagerPtr& chunkManager)
{
    Entries_.reserve(requisition.GetAllEntryCount()); // An upper bound.
    for (const auto& entry : requisition.ActiveEntries()) {
        auto account = entry.Account;
        auto* medium = chunkManager->GetMediumByIndex(entry.MediumIndex);

        Entries_.push_back(TEntry{account->GetName(), medium->GetName(), entry.ReplicationPolicy, entry.Committed});
    }
}

void TSerializableChunkRequisition::Serialize(NYson::IYsonConsumer* consumer) const
{
    BuildYsonFluently(consumer).
        Value(Entries_);
}

void TSerializableChunkRequisition::Deserialize(NYTree::INodePtr node)
{
    YT_VERIFY(node);

    Entries_ = ConvertTo<std::vector<TEntry>>(node);
}

void Serialize(const TSerializableChunkRequisition::TEntry& entry, NYson::IYsonConsumer* consumer)
{
    BuildYsonFluently(consumer)
        .BeginMap()
            .Item("account").Value(entry.Account)
            .Item("medium").Value(entry.Medium)
            .Item("replication_policy").Value(entry.ReplicationPolicy)
            .Item("committed").Value(entry.Committed)
        .EndMap();
}

void Deserialize(TSerializableChunkRequisition::TEntry& entry, NYTree::INodePtr node)
{
    auto map = node->AsMap();
    entry.Account = map->GetChildOrThrow("account")->AsString()->GetValue();
    entry.Medium = map->GetChildOrThrow("medium")->AsString()->GetValue();
    Deserialize(entry.ReplicationPolicy, map->GetChildOrThrow("replication_policy"));
    entry.Committed = map->GetChildOrThrow("committed")->AsBoolean()->GetValue();
}

void Serialize(const TSerializableChunkRequisition& serializer, NYson::IYsonConsumer* consumer)
{
    serializer.Serialize(consumer);
}

void Deserialize(TSerializableChunkRequisition& serializer, NYTree::INodePtr node)
{
    serializer.Deserialize(node);
}

////////////////////////////////////////////////////////////////////////////////

void TChunkRequisitionRegistry::TIndexedItem::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, RefCount);
    PHOENIX_REGISTER_FIELD(2, Requisition);
    // Replication and PhysicalReplication are not persisted as they're restored from Requisition.

    registrar.AfterLoad([] (TThis* this_, auto& /*context*/) {
        this_->Replication = this_->Requisition.ToReplication();
        this_->PhysicalReplication = this_->Requisition.ToPhysicalReplication();
    });
}

PHOENIX_DEFINE_TYPE(TChunkRequisitionRegistry::TIndexedItem);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunkRequisitionRegistry::TIndexedItem);

////////////////////////////////////////////////////////////////////////////////

void TChunkRequisitionRegistry::Clear()
{
    NextIndex_ = EmptyChunkRequisitionIndex;
    IndexToItem_.clear();
    RequisitionToIndex_.clear();
}

void TChunkRequisitionRegistry::EnsureBuiltinRequisitionsInitialized(
    TTestingTag,
    NSecurityServer::TAccount* /*chunkWiseAccountingMigrationAccount*/)
{
    DoEnsureBuiltinRequisitionsInitialized(/*objectManager*/ nullptr);
}

void TChunkRequisitionRegistry::EnsureBuiltinRequisitionsInitialized(
    const NObjectServer::IObjectManagerPtr& objectManager)
{
    YT_VERIFY(objectManager);

    DoEnsureBuiltinRequisitionsInitialized(objectManager);
}

void TChunkRequisitionRegistry::DoEnsureBuiltinRequisitionsInitialized(
    const NObjectServer::IObjectManagerPtr& objectManager)
{
    if (IndexToItem_.contains(EmptyChunkRequisitionIndex)) {
        return;
    }

    YT_VERIFY(Insert(TChunkRequisition(), objectManager) == EmptyChunkRequisitionIndex);

    // Artificial reference - always keep builtin requisitions.
    Ref(EmptyChunkRequisitionIndex);
}

void TChunkRequisitionRegistry::RegisterMetadata(auto&& registrar)
{
    using TSortedIndexItem = std::pair<TChunkRequisitionIndex, TIndexedItem>;

    // NB: Ref counts are persisted as part of indexed items; the reverse index is restored on load.
    registrar.VirtualField(
        /*tag*/ 1,
        "IndexToItem_",
        [] (TThis* this_, auto& context) {
            auto sortedIndex = NYT::Load<std::vector<TSortedIndexItem>>(context);

            this_->IndexToItem_.reserve(sortedIndex.size());
            this_->RequisitionToIndex_.reserve(sortedIndex.size());

            auto version = context.GetVersion();
            for (const auto& [requisitionIndex, indexedItem] : sortedIndex) {
                // COMPAT(theevilbird)
                if ((version < NCellMaster::EMasterReign::RemoveChunkWiseAccountingMigrationAccount ||
                    (NCellMaster::EMasterReign::Start_27_1 <= version && version < NCellMaster::EMasterReign::RemoveChunkWiseAccountingMigrationAccount_27_1)) &&
                    MigrationChunkRequisitionIndex <= requisitionIndex && requisitionIndex <= MigrationErasureChunkRequisitionIndex)
                {
                    YT_VERIFY(indexedItem.RefCount == 1);
                    continue;
                }

                this_->IndexToItem_.emplace(requisitionIndex, indexedItem);
                this_->RequisitionToIndex_.emplace(indexedItem.Requisition, requisitionIndex);
            }

            YT_VERIFY(this_->IndexToItem_.contains(EmptyChunkRequisitionIndex));
        },
        [] (const TThis* this_, auto& context) {
            std::vector<TSortedIndexItem> sortedIndex(this_->IndexToItem_.begin(), this_->IndexToItem_.end());
            std::sort(
                sortedIndex.begin(),
                sortedIndex.end(),
                [] (const TSortedIndexItem& lhs, const TSortedIndexItem& rhs) {
                    return lhs.first < rhs.first;
                });
            NYT::Save(context, sortedIndex);
        })();

    PHOENIX_REGISTER_FIELD(2, NextIndex_);

    registrar.AfterLoad([] (TThis* this_, auto& /*context*/) {
        YT_VERIFY(!this_->IndexToItem_.contains(this_->NextIndex_));
    });
}

TChunkRequisitionIndex TChunkRequisitionRegistry::GetOrCreate(
    const TChunkRequisition& requisition,
    const NObjectServer::IObjectManagerPtr& objectManager)
{
    auto it = RequisitionToIndex_.find(requisition);
    if (it != RequisitionToIndex_.end()) {
        YT_ASSERT(IndexToItem_.find(it->second) != IndexToItem_.end());
        return it->second;
    }

    return Insert(requisition, objectManager);
}

std::optional<TChunkRequisitionIndex> TChunkRequisitionRegistry::Find(
    const TChunkRequisition& requisition) const
{
    auto it = RequisitionToIndex_.find(requisition);
    return it != RequisitionToIndex_.end() ? it->second : std::optional<TChunkRequisitionIndex>();
}

TChunkRequisitionIndex TChunkRequisitionRegistry::Insert(
    const TChunkRequisition& requisition,
    const NObjectServer::IObjectManagerPtr& objectManager)
{
    auto index = GenerateIndex();

    TIndexedItem item;
    item.Requisition = requisition;
    item.Replication = requisition.ToReplication();
    item.PhysicalReplication = requisition.ToPhysicalReplication();
    item.RefCount = 0; // This is ok, Ref()/Unref() will be called soon.
    YT_VERIFY(IndexToItem_.emplace(index, item).second);
    YT_VERIFY(RequisitionToIndex_.emplace(requisition, index).second);

    // TODO(danilalexeev): YT-28820. Remove the test-only support for a null object manager once
    // `Migration*RequisitionIndex` values are dropped.
    if (objectManager) {
        // Since requisitions are sometimes created by aggregating other requisitions,
        // there's no guarantee that accounts are alive (not to mention active).
        for (const auto& entry : requisition.AllEntries()) {
            objectManager->WeakRefObject(entry.Account);
        }
    }

    YT_TLOG_DEBUG("Requisition created")
        .With("RequisitionIndex", index)
        .With("Requisition", requisition);

    return index;
}

void TChunkRequisitionRegistry::Erase(
    TChunkRequisitionIndex index,
    const NObjectServer::IObjectManagerPtr& objectManager)
{
    auto it = IndexToItem_.find(index);
    // Copy: we need the requisition to weak-unref accounts, and we need
    // accounts to hash requisitions when erasing them.
    auto requisition = it->second.Requisition;

    YT_TLOG_DEBUG("Requisition removed")
        .With("RequisitionIndex", index)
        .With("Requisition", requisition);

    YT_VERIFY(RequisitionToIndex_.erase(requisition) == 1);
    IndexToItem_.erase(it);

    for (const auto& entry : requisition.AllEntries()) {
        objectManager->WeakUnrefObject(entry.Account);
    }
}

void TChunkRequisitionRegistry::Ref(TChunkRequisitionIndex index)
{
    auto& item = GetOrCrash(IndexToItem_, index);
    ++item.RefCount;
    YT_TLOG_TRACE("Requisition referenced")
        .With("RequisitionIndex", index)
        .With("RefCount", item.RefCount);
}

void TChunkRequisitionRegistry::Unref(
    TChunkRequisitionIndex index,
    const NObjectServer::IObjectManagerPtr& objectManager)
{
    auto& item = GetOrCrash(IndexToItem_, index);
    YT_VERIFY(item.RefCount != 0);
    --item.RefCount;

    YT_TLOG_TRACE("Requisition unreferenced")
        .With("RequisitionIndex", index)
        .With("RefCount", item.RefCount);

    if (item.RefCount == 0) {
        Erase(index, objectManager);
    }
}

void TChunkRequisitionRegistry::Serialize(
    NYson::IYsonConsumer* consumer,
    const IChunkManagerPtr& chunkManager) const
{
    using TSortedIndexItem = std::pair<TChunkRequisitionIndex, TIndexedItem>;

    std::vector<TSortedIndexItem> sortedIndex(IndexToItem_.begin(), IndexToItem_.end());
    std::sort(
        sortedIndex.begin(),
        sortedIndex.end(),
        [] (const TSortedIndexItem& lhs, const TSortedIndexItem& rhs) {
            return lhs.first < rhs.first;
        });

    BuildYsonFluently(consumer)
        .DoMapFor(sortedIndex, [&] (TFluentMap fluent, const TSortedIndexItem& pair) {
            auto index = pair.first;
            const auto& item = pair.second;
            const auto& requisition = item.Requisition;
            auto refCount = item.RefCount;
            TSerializableChunkRequisition requisitionSerializer(requisition, chunkManager);
            fluent
                .Item(ToString(index))
                .BeginMap()
                    .Item("ref_counter").Value(refCount)
                    .Item("vital").Value(requisition.GetVital())
                    .Item("entries").Value(requisitionSerializer)
                .EndMap();
        });
}

PHOENIX_DEFINE_TYPE(TChunkRequisitionRegistry);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunkRequisitionRegistry);

////////////////////////////////////////////////////////////////////////////////

TSerializableChunkRequisitionRegistry::TSerializableChunkRequisitionRegistry(
    const IChunkManagerPtr& chunkManager)
    : ChunkManager_(chunkManager)
{ }

void TSerializableChunkRequisitionRegistry::Serialize(NYson::IYsonConsumer* consumer) const
{
    const auto* registry = ChunkManager_->GetChunkRequisitionRegistry();
    registry->Serialize(consumer, ChunkManager_);
}

void Serialize(const TSerializableChunkRequisitionRegistry& serializer, NYson::IYsonConsumer* consumer)
{
    serializer.Serialize(consumer);
}

////////////////////////////////////////////////////////////////////////////////

const TChunkRequisition& TEphemeralRequisitionRegistry::GetRequisition(TChunkRequisitionIndex index) const
{
    return GetOrCrash(IndexToRequisition_, index);
}

TChunkRequisitionIndex TEphemeralRequisitionRegistry::GetOrCreateIndex(const TChunkRequisition& requisition)
{
    auto it = RequisitionToIndex_.find(requisition);
    if (it != RequisitionToIndex_.end()) {
        YT_ASSERT(IndexToRequisition_.find(it->second) != IndexToRequisition_.end());
        return it->second;
    }

    return Insert(requisition);
}

void TEphemeralRequisitionRegistry::Clear()
{
    IndexToRequisition_.clear();
    RequisitionToIndex_.clear();
    NextIndex_ = 0;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
