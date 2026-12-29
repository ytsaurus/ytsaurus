#include "chunk.h"

#include "chunk_location.h"
#include "chunk_tree_statistics.h"
#include "domestic_medium.h"
#include "helpers.h"
#include "private.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/node_tracker_server/node.h>

#include <yt/yt/server/master/security_server/account.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>

#include <yt/yt/ytlib/chunk_client/proto/chunk_info.pb.h>
#include <yt/yt/ytlib/chunk_client/proto/chunk_service.pb.h>

#include <yt/yt/ytlib/journal_client/helpers.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/hunks.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NChunkServer {

using namespace NCellMaster;
using namespace NChunkClient;
using namespace NChunkClient::NProto;
using namespace NJournalClient;
using namespace NJournalClient;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NSecurityServer;
using namespace NTableServer;
using namespace NYTree;

using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

const TChunk::TEmptyChunkReplicasData TChunk::EmptyChunkReplicasData = {};

constinit const auto Logger = ChunkServerLogger;

////////////////////////////////////////////////////////////////////////////////

// COMPAT(shakurov)
using TLegacyChunkExportDataList32 = std::array<TChunkExportData, 32>;

} // namespace NYT::NChunkServer

// COMPAT(shakurov)
Y_DECLARE_PODTYPE(NYT::NChunkServer::TLegacyChunkExportDataList32);

namespace NYT::NChunkServer {

////////////////////////////////////////////////////////////////////////////////

void TChunkExportData::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, RefCounter);
    PHOENIX_REGISTER_FIELD(2, ChunkRequisitionIndex);
}

PHOENIX_DEFINE_TYPE(TChunkExportData);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunkExportData);

////////////////////////////////////////////////////////////////////////////////

TChunk::TChunk(TChunkId id)
    : TChunkTree(id)
    , ChunkMeta_(TImmutableChunkMeta::CreateNull())
    , UncompressedDataSize_(0)
    , DataWeight_(0)
    , ShardIndex_(GetChunkShardIndex(id))
    , AggregatedRequisitionIndex_(EmptyChunkRequisitionIndex)
    , LocalRequisitionIndex_(AggregatedRequisitionIndex_)
{ }

TChunkTreeStatistics TChunk::GetStatistics(bool includeReferencedHunkData) const
{
    if (IsHunkChunkFormat(GetChunkFormat())) {
        YT_TLOG_ALERT("Called chunk method GetStatistics that requires it to be of a non-hunk format")
            .With("ChunkId", Id_)
            .With("IncludeReferencedHunkData", includeReferencedHunkData)
            .With("ChunkFormat", GetChunkFormat());
    }

    TChunkTreeStatistics result;
    if (IsSealed()) {
        result.RowCount = GetRowCount();
        result.LogicalRowCount = GetRowCount();
        result.UncompressedDataSize = GetUncompressedDataSize();
        result.CompressedDataSize = GetCompressedDataSize();
        result.DataWeight = GetDataWeight();
        result.LogicalDataWeight = GetDataWeight();
        if (IsErasure()) {
            result.ErasureDiskSpace = GetDiskSpace();
        } else {
            result.RegularDiskSpace = GetDiskSpace();
        }
        result.ChunkCount = 1;
        result.Rank = 0;

        if (includeReferencedHunkData) {
            if (auto hunkChunkRefsExt = ChunkMeta_->FindExtension<NTableClient::NProto::THunkChunkRefsExt>()) {
                TEnumIndexedArray<NErasure::ECodec, i64> codecToDataSize;
                for (const auto& protoRef : hunkChunkRefsExt->refs()) {
                    result.HunkDataWeight += protoRef.total_hunk_length();
                    result.LogicalHunkDataWeight += protoRef.total_hunk_length();
                    auto hunkDataSize = NTableClient::ComputeHunkDataSize(protoRef);
                    result.HunkDataSize += hunkDataSize;
                    codecToDataSize[FromProto<NErasure::ECodec>(protoRef.erasure_codec())] += hunkDataSize;
                }

                for (int index = 0; index < std::ssize(codecToDataSize); ++index) {
                    auto codec = static_cast<NErasure::ECodec>(index);
                    auto codecDataSize = codecToDataSize[codec];
                    if (codecDataSize == 0) {
                        continue;
                    }

                    if (codec == NErasure::ECodec::None) {
                        result.HunkRegularDiskSpace += codecDataSize;
                    } else {
                        // NB: Include size of parity parts to disk space statistics.
                        result.HunkErasureDiskSpace += ComputeDiskSpaceFromDataSize(codecDataSize, codec);
                    }
                }
            }
        }
    }

    return result;
}

THunkChunkTreeStatistics TChunk::GetHunkStatistics() const
{
    if (!IsHunkChunkFormat(GetChunkFormat())) {
        YT_TLOG_ALERT("Called chunk method GetHunkStatistics that requires it to be of a hunk format")
            .With("ChunkId", Id_)
            .With("ChunkFormat", GetChunkFormat());
    }

    THunkChunkTreeStatistics result;
    if (IsSealed()) {
        auto referencedDiskSpace = ComputeDiskSpaceFromDataSize(GetUncompressedDataSize(), GetErasureCodec());
        if (IsErasure()) {
            result.ReferencedErasureDiskSpace = referencedDiskSpace;
            result.ErasureDiskSpace = GetDiskSpace();
        } else {
            result.ReferencedRegularDiskSpace = referencedDiskSpace;
            result.RegularDiskSpace = GetDiskSpace();
        }
        result.ChunkCount = 1;
    }
    return result;
}

i64 TChunk::GetPartDiskSpace() const
{
    auto result = GetDiskSpace();
    auto codecId = GetErasureCodec();
    if (codecId != NErasure::ECodec::None) {
        auto* codec = NErasure::GetCodecOrThrow(codecId);
        result /= codec->GetParams().TotalPartCount;
    }

    return result;
}

std::string TChunk::GetLowercaseObjectName() const
{
    switch (GetType()) {
        case EObjectType::Chunk:
            return Format("chunk %v", GetId());
        case EObjectType::ErasureChunk:
            return Format("erasure chunk %v", GetId());
        case EObjectType::JournalChunk:
            return Format("journal chunk %v", GetId());
        case EObjectType::ErasureJournalChunk:
            return Format("erasure journal chunk %v", GetId());
        default:
            YT_ABORT();
    }
}

std::string TChunk::GetCapitalizedObjectName() const
{
    switch (GetType()) {
        case EObjectType::Chunk:
            return Format("Chunk %v", GetId());
        case EObjectType::ErasureChunk:
            return Format("Erasure chunk %v", GetId());
        case EObjectType::JournalChunk:
            return Format("Journal chunk %v", GetId());
        case EObjectType::ErasureJournalChunk:
            return Format("Erasure journal chunk %v", GetId());
        default:
            YT_ABORT();
    }
}

TYPath TChunk::GetObjectPath() const
{
    return Format("//sys/chunks/%v", GetId());
}

void TChunk::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TChunkTree>();

    PHOENIX_REGISTER_FIELD(1, ChunkMeta_);
    PHOENIX_REGISTER_FIELD(2, AggregatedRequisitionIndex_);
    PHOENIX_REGISTER_FIELD(3, LocalRequisitionIndex_);
    PHOENIX_REGISTER_FIELD(4, ReadQuorum_);
    PHOENIX_REGISTER_FIELD(5, WriteQuorum_);
    PHOENIX_REGISTER_FIELD(6, LogReplicaLagLimit_);
    PHOENIX_REGISTER_FIELD(7, DiskSpace_);
    PHOENIX_REGISTER_FIELD(8, Schema_);
    PHOENIX_REGISTER_FIELD(9, ErasureCodec_);

#define XX(tag, flag)        \
    registrar.PropertyField( \
        tag,                 \
        #flag,               \
        &TThis::Get##flag,   \
        &TThis::Set##flag)();

    XX(10, Movable)
    XX(11, Overlayed)
    XX(12, StripedErasure)
    XX(13, Sealable)
    XX(14, HistoricallyNonVital)

#undef XX

    registrar.VirtualField(
        /*tag*/ 15,
        "Parents_",
        [] (TThis* this_, auto& context) {
            auto parents = NYT::Load<TCompactVector<TChunkTreeRawPtr, TypicalChunkParentCount>>(context);
            for (auto parent : parents) {
                ++this_->Parents_[parent];
            }
        },
        [] (const TThis* this_, auto& context) {
            // COMPAT(shakurov)
            TCompactVector<TChunkTreeRawPtr, TypicalChunkParentCount> parents;
            for (auto [chunkTree, refCount] : this_->Parents_) {
                for (auto i = 0; i < refCount; ++i) {
                    parents.push_back(chunkTree);
                }
            }
            std::sort(parents.begin(), parents.end(), TObjectIdComparer());
            NYT::Save(context, parents);
        })();

    registrar.VirtualField(
        /*tag*/ 16,
        "ReplicasData_",
        [] (TThis* this_, auto& context) {
            // NB: Replicas data type depends on ErasureCodec_, which is loaded above.
            if (NYT::Load<bool>(context)) {
                this_->MutableReplicasData()->Load(context);
            }
        },
        [] (const TThis* this_, auto& context) {
            if (this_->ReplicasData_) {
                NYT::Save(context, true);
                this_->ReplicasData_->Save(context);
            } else {
                NYT::Save(context, false);
            }
        })();

    PHOENIX_REGISTER_FIELD(17, PerCellExportData_,
        .template Serializer<TUniquePtrSerializer<>>());
    PHOENIX_REGISTER_FIELD(18, EndorsementRequired_);
    PHOENIX_REGISTER_FIELD(19, ConsistentReplicaPlacementHash_);

    registrar.AfterLoad([] (TThis* this_, auto& context) {
        YT_VERIFY(
            !this_->PerCellExportData_ ||
            std::any_of(
                this_->PerCellExportData_->begin(),
                this_->PerCellExportData_->end(),
                [] (auto pair) { return pair.second.RefCounter != 0; }));

        // COMPAT(theevilbird)
        if (context.GetVersion() < NCellMaster::EMasterReign::RemoveChunkWiseAccountingMigrationAccount ||
            (NCellMaster::EMasterReign::Start_27_1 <= context.GetVersion() &&
             context.GetVersion() < NCellMaster::EMasterReign::RemoveChunkWiseAccountingMigrationAccount_27_1))
        {
            auto verifyMigrationRequisition = [] (TChunkRequisitionIndex index) {
                YT_VERIFY(index < MigrationChunkRequisitionIndex || MigrationErasureChunkRequisitionIndex < index);
            };

            verifyMigrationRequisition(this_->AggregatedRequisitionIndex_);
            verifyMigrationRequisition(this_->LocalRequisitionIndex_);
            if (this_->PerCellExportData_) {
                for (const auto& [_, chunkExportData] : *this_->PerCellExportData_) {
                    verifyMigrationRequisition(chunkExportData.ChunkRequisitionIndex);
                }
            }
        }

        if (auto miscExt = this_->ChunkMeta_->FindExtension<TMiscExt>()) {
            // NB: For hunk chunks can still be not confirmed because we create meta when the chunk is referenced via hunk refs.

            // COMPAT(akozhikhov)
            if (context.GetVersion() < NCellMaster::EMasterReign::HunkChunkTreeStatisticsOverhaul ||
                (context.GetVersion() >= NCellMaster::EMasterReign::Start_26_2 &&
                 context.GetVersion() < NCellMaster::EMasterReign::HunkChunkTreeStatisticsOverhaul_26_2))
            {
                YT_VERIFY(this_->IsConfirmed());

                if (IsHunkChunkFormat(this_->GetChunkFormat())) {
                    miscExt->set_data_weight(0);
                    miscExt->set_uncompressed_data_size(0);
                }
            }

            this_->OnMiscExtUpdated(*miscExt);
        } else {
            YT_VERIFY(!this_->IsConfirmed());
        }
    });
}

void TChunk::AddParent(TChunkTree* parent)
{
    ++Parents_[parent];
}

void TChunk::RemoveParent(TChunkTree* parent)
{
    auto it = Parents_.find(parent);
    YT_VERIFY(it != Parents_.end());
    if (--it->second == 0) {
        Parents_.erase(it);
    }
}

int TChunk::GetParentCount() const
{
    auto result = 0;
    for (auto [parent, cardinality] : Parents_) {
        result += cardinality;
    }
    return result;
}

bool TChunk::HasParents() const
{
    return !Parents_.empty();
}

void TChunk::AddReplica(
    TAugmentedStoredChunkReplicaPtr replica,
    const TMedium* medium,
    bool approved)
{
    auto* data = MutableReplicasData();

    if (medium->IsOffshore()) {
        if (replica.GetStoredReplicaType() == EStoredReplicaType::ChunkLocation) {
            YT_TLOG_ALERT("Attempted to add chunk location replica with offshore medium, ignored")
                .With("ChunkId", GetId())
                .With("MediumIndex", medium->GetIndex());
            return;
        }
        if (replica.GetEffectiveMediumIndex() != medium->GetIndex()) {
            YT_TLOG_ALERT("Offshore replica medium index differs from medium index, ignored")
                .With("ChunkId", GetId())
                .With("OffshoreReplicaMediumIndex", replica.GetEffectiveMediumIndex())
                .With("MediumIndex", medium->GetIndex());
            return;
        }

        for (const auto& storedReplica : data->StoredReplicaList()) {
            if (storedReplica == replica) {
                YT_TLOG_DEBUG("Attempted to add already existing offshore replica, ignored")
                    .With("ChunkId", GetId())
                    .With("ReplicaState", replica.GetReplicaState())
                    .With("ReplicaIndex", replica.GetReplicaIndex())
                    .With("MediumIndex", medium->GetIndex());
                return;
            }
        }

        if (approved) {
            ++data->ApprovedReplicaCount;
        } else {
            YT_TLOG_ALERT("Received unapproved offshore replica")
                .With("ChunkId", GetId())
                .With("MediumIndex", medium->GetIndex());
        }
        data->AddStoredReplica(replica);
        return;
    }

    auto* domesticMedium = medium->AsDomestic();
    if (IsJournal()) {
        for (auto& existingReplica : data->MutableStoredReplicas()) {
            if (existingReplica.ToGenericState() == replica.ToGenericState()) {
                existingReplica = replica;
                return;
            }
        }
    }

    if (approved) {
        ++data->ApprovedReplicaCount;
    }

    data->AddStoredReplica(replica);
    if (!domesticMedium->GetTransient()) {
        auto lastSeenReplicas = data->MutableLastSeenReplicas();
        auto nodeId = replica.GetNodeId();
        if (IsErasure()) {
            lastSeenReplicas[replica.GetReplicaIndex()] = nodeId;
        } else {
            // NB: there are only 3 classes derived from TChunkReplicasDataBase:
            //   - empty: not the case because all instances of this class are
            //     always const;
            //   - erasure: not the case;
            //   - regular.
            // So this static cast seems to be correct.
            // COMPAT(kvk1920): FixLastSeenReplicas.
            static_cast<TRegularChunkReplicasData*>(data)->AddLastSeenReplica(nodeId);
        }
    }
}

void TChunk::ClearLastSeenReplicas()
{
    if (!ReplicasData_) {
        return;
    }

    if (ReplicasData_->StoredReplicaList().empty()) {
        ReplicasData_.reset();
        return;
    }

    auto lastSeenReplicas = ReplicasData_->MutableLastSeenReplicas();
    std::fill(lastSeenReplicas.begin(), lastSeenReplicas.end(), InvalidNodeId);
    ReplicasData_->LastSeenReplicaCount = 0;
}

void TChunk::RemoveReplica(
    TChunkLocationPtrWithReplicaIndex replica,
    bool approved)
{
    auto* data = MutableReplicasData();
    if (approved) {
        --data->ApprovedReplicaCount;
        if (data->ApprovedReplicaCount < 0) {
            data->ApprovedReplicaCount = 0;
        }
    }

    const auto& storedReplicas = data->StoredReplicaList();
    for (int replicaIndex = 0; replicaIndex < std::ssize(storedReplicas); ++replicaIndex) {
        const auto& existingReplica = storedReplicas[replicaIndex];
        const auto* locationReplica = existingReplica.As<EStoredReplicaType::ChunkLocation>();
        if (!locationReplica) {
            continue;
        }
        if (locationReplica->AsChunkLocationPtr() == replica.GetPtr() && existingReplica.GetReplicaIndex() == replica.GetReplicaIndex()) {
            data->RemoveStoredReplica(replicaIndex);
            return;
        }
    }
    YT_TLOG_ALERT("Failed to remove chunk replica from chunk")
        .With("ChunkId", GetId())
        .With("Replica", replica);
}

void TChunk::ApproveReplica(TAugmentedStoredChunkReplicaPtr replica)
{
    if (replica.GetStoredReplicaType() == EStoredReplicaType::OffshoreMedia) {
        YT_TLOG_ALERT("Attempted to approve offshore medium replica, ignored")
            .With("ReplicaMediumIndex", replica.GetEffectiveMediumIndex())
            .With("ReplicaIndex", replica.GetReplicaIndex());
        return;
    }

    auto* data = MutableReplicasData();
    ++data->ApprovedReplicaCount;

    if (IsJournal()) {
        auto genericReplica = replica.ToGenericState();
        for (auto& existingReplica : data->MutableStoredReplicas()) {
            if (existingReplica.ToGenericState() == genericReplica) {
                existingReplica = replica;
                return;
            }
        }
        YT_ABORT();
    }
}

int TChunk::GetApprovedReplicaCount() const
{
    return ReplicasData().ApprovedReplicaCount;
}

void TChunk::SetApprovedReplicaCount(int count)
{
    MutableReplicasData()->ApprovedReplicaCount = count;
}

void TChunk::Confirm(const TChunkInfo& chunkInfo, const TChunkMeta& chunkMeta)
{
    i64 dataWeight = GetDataWeight();
    i64 uncompressedDataSize = GetUncompressedDataSize();

    ChunkMeta_ = FromProto<TImmutableChunkMetaPtr>(chunkMeta);

    SetDiskSpace(chunkInfo.disk_space());

    auto miscExt = ChunkMeta_->GetExtension<TMiscExt>();

    if (IsHunkChunkFormat(GetChunkFormat())) {
        if (GetChunkFormat() == EChunkFormat::HunkJournal &&
            (miscExt.uncompressed_data_size() != 0 ||
            miscExt.compressed_data_size() != 0 ||
            miscExt.data_weight() != 1))
        {
            YT_TLOG_ALERT("Encountered unexpected non-zero statistics upon hunk journal chunk confirmation")
                .With("ChunkId", GetId())
                .With("UncompressedDataSize", miscExt.uncompressed_data_size())
                .With("ActualUncompressedDataSize", uncompressedDataSize)
                .With("CompressedDataSize", miscExt.compressed_data_size())
                .With("DataWeight", miscExt.data_weight())
                .With("ActualDataWeight", dataWeight);
        }

        // NB: For hunk chunks these fields indicate referenced data that is filled independentely.
        miscExt.set_data_weight(dataWeight);
        miscExt.set_uncompressed_data_size(uncompressedDataSize);

        NChunkClient::NProto::TChunkMeta protoMeta;
        ToProto(&protoMeta, ChunkMeta_);
        SetProtoExtension(protoMeta.mutable_extensions(), miscExt);
        ChunkMeta_ = FromProto<TImmutableChunkMetaPtr>(protoMeta);
    } else if (dataWeight != 0 || uncompressedDataSize != 0) {
        YT_TLOG_ALERT("Encountered unexpected statistics upon confirmation of a non-hunk chunk")
            .With("ChunkId", GetId())
            .With("DataWeight", dataWeight)
            .With("NewDataWeight", miscExt.data_weight())
            .With("UncompressedDataSize", uncompressedDataSize)
            .With("NewUncompressedDataSize", miscExt.uncompressed_data_size());
    }

    OnMiscExtUpdated(miscExt);

    YT_VERIFY(IsConfirmed());
}

bool TChunk::GetMovable() const
{
    return Flags_.Movable;
}

void TChunk::SetMovable(bool value)
{
    Flags_.Movable = value;
}

bool TChunk::GetOverlayed() const
{
    return Flags_.Overlayed;
}

void TChunk::SetOverlayed(bool value)
{
    Flags_.Overlayed = value;
}

void TChunk::SetRowCount(i64 rowCount)
{
    YT_VERIFY(IsJournalChunkType(GetType()));

    auto miscExt = ChunkMeta_->GetExtension<TMiscExt>();
    miscExt.set_row_count(rowCount);

    NChunkClient::NProto::TChunkMeta protoMeta;
    ToProto(&protoMeta, ChunkMeta_);
    SetProtoExtension(protoMeta.mutable_extensions(), miscExt);
    ChunkMeta_ = FromProto<TImmutableChunkMetaPtr>(protoMeta);

    OnMiscExtUpdated(miscExt);
}

bool TChunk::IsConfirmed() const
{
    return ChunkMeta_->GetType() != EChunkType::Unknown;
}

bool TChunk::IsAvailable() const
{
    if (!ReplicasData_) {
        // Actually it makes no sense calling IsAvailable for foreign chunks.
        return false;
    }

    const auto& storedReplicas = ReplicasData_->StoredReplicaList();
    switch (GetType()) {
        case EObjectType::Chunk:
            return !storedReplicas.empty();

        case EObjectType::ErasureChunk:
        case EObjectType::ErasureJournalChunk: {
            auto* codec = NErasure::GetCodecOrThrow(GetErasureCodec());
            int dataPartCount = codec->GetParams().DataPartCount;
            NErasure::TPartIndexSet missingIndexSet((1 << dataPartCount) - 1);
            for (auto replica : storedReplicas) {
                missingIndexSet.reset(replica.GetReplicaIndex());
            }
            return missingIndexSet.none();
        }

        case EObjectType::JournalChunk: {
            if (std::ssize(storedReplicas) >= GetReadQuorum()) {
                return true;
            }
            for (auto replica : storedReplicas) {
                if (replica.GetReplicaState() == EChunkReplicaState::Sealed) {
                    return true;
                }
            }
            return false;
        }

        default:
            YT_ABORT();
    }
}

bool TChunk::IsSealed() const
{
    if (!IsConfirmed()) {
        return false;
    }

    if (!IsJournal()) {
        return true;
    }

    return Flags_.Sealed;
}

void TChunk::SetSealed(bool value)
{
    Flags_.Sealed = value;
}

bool TChunk::GetStripedErasure() const
{
    return Flags_.StripedErasure;
}

void TChunk::SetStripedErasure(bool value)
{
    Flags_.StripedErasure = value;
}

bool TChunk::GetSealable() const
{
    return Flags_.Sealable;
}

void TChunk::SetSealable(bool value)
{
    Flags_.Sealable = value;
}

bool TChunk::GetHistoricallyNonVital() const
{
    return Flags_.HistoricallyNonVital;
}

void TChunk::SetHistoricallyNonVital(bool value)
{
    Flags_.HistoricallyNonVital = value;
}

i64 TChunk::GetPhysicalSealedRowCount() const
{
    YT_VERIFY(Flags_.Sealed);
    return GetPhysicalChunkRowCount(GetRowCount(), GetOverlayed());
}

void TChunk::Seal(const TChunkSealInfo& info)
{
    YT_VERIFY(IsConfirmed() && !IsSealed());
    YT_VERIFY(!Flags_.Sealed);
    YT_VERIFY(GetRowCount() == 0);
    YT_VERIFY(GetCompressedDataSize() == 0);
    YT_VERIFY(GetDiskSpace() == 0);
    YT_VERIFY(IsHunkChunkFormat(GetChunkFormat()) || GetUncompressedDataSize() == 0);

    auto miscExt = ChunkMeta_->GetExtension<TMiscExt>();
    miscExt.set_sealed(true);
    if (info.has_first_overlayed_row_index()) {
        miscExt.set_first_overlayed_row_index(info.first_overlayed_row_index());
    }
    miscExt.set_row_count(info.row_count());

    // An approximation.
    auto diskSpace = info.uncompressed_data_size();
    if (IsErasure()) {
        auto* codec = NErasure::GetCodecOrThrow(GetErasureCodec());
        // NB: Chunk seal info contains statistics from a single replica hence we multiply.
        diskSpace *= codec->GetParams().TotalPartCount;
    }

    SetDiskSpace(diskSpace);

    if (IsHunkChunkFormat(GetChunkFormat())) {
        if (GetUncompressedDataSize() > GetDiskSpace()) {
            YT_TLOG_ALERT("Unexpected statistics upon seal of journal hunk chunk")
                .With("ChunkId", GetId())
                .With("UncompressedDataSize", GetUncompressedDataSize())
                .With("DiskSpace", GetDiskSpace());
        }
    } else {
        miscExt.set_uncompressed_data_size(info.uncompressed_data_size());
        miscExt.set_data_weight(info.uncompressed_data_size());
    }

    miscExt.set_compressed_data_size(info.compressed_data_size());

    NChunkClient::NProto::TChunkMeta protoMeta;
    ToProto(&protoMeta, ChunkMeta_);
    SetProtoExtension(protoMeta.mutable_extensions(), miscExt);
    ChunkMeta_ = FromProto<TImmutableChunkMetaPtr>(protoMeta);

    OnMiscExtUpdated(miscExt);
}

int TChunk::GetPhysicalReplicationFactor(int mediumIndex, const TChunkRequisitionRegistry* registry) const
{
    auto mediumReplicationPolicy = GetAggregatedReplication(registry).Get(mediumIndex);
    if (!mediumReplicationPolicy) {
        return 0;
    }

    if (IsErasure()) {
        const auto& codecParams = NErasure::GetCodecOrThrow(GetErasureCodec())->GetParams();
        return mediumReplicationPolicy.GetDataPartsOnly()
            ? codecParams.DataPartCount
            : codecParams.TotalPartCount;
    } else {
        return mediumReplicationPolicy.GetReplicationFactor();
    }
}

int TChunk::GetMaxReplicasPerFailureDomain(
    int mediumIndex,
    std::optional<int> replicationFactorOverride,
    const TChunkRequisitionRegistry* registry) const
{
    switch (GetType()) {
        case EObjectType::Chunk: {
            auto replicationFactor = replicationFactorOverride.value_or(GetAggregatedReplicationFactor(mediumIndex, registry));
            return std::max(replicationFactor - 1, 1);
        }

        case EObjectType::ErasureChunk: {
            auto* codec = NErasure::GetCodecOrThrow(GetErasureCodec());
            return codec->GetParams().GuaranteedRepairablePartCount;
        }

        case EObjectType::JournalChunk:
        case EObjectType::ErasureJournalChunk: {
            YT_ASSERT(!replicationFactorOverride);
            auto replicaCount = GetPhysicalReplicationFactor(mediumIndex, registry);
            // #ReadQuorum replicas are required to read journal chunk, so no more
            // than #replicaCount - #ReadQuorum replicas can be placed in the same rack.
            return std::max(replicaCount - ReadQuorum_, 1);
        }

        default:
            YT_ABORT();
    }
}

TChunkExportData TChunk::GetExportData(TCellTag cellTag) const
{
    return IsExported() ? GetOrDefault(*PerCellExportData_, cellTag) : TChunkExportData{};
}

bool TChunk::IsExportedToCell(TCellTag cellTag) const
{
    if (!IsExported()) {
        return false;
    }

    auto it = PerCellExportData_->find(cellTag);
    if (it == PerCellExportData_->end()) {
        return false;
    }

    if (it->second.RefCounter == 0) {
        YT_TLOG_ALERT("Chunk export data has zero reference counter")
            .With("ChunkId", GetId())
            .With("CellIndex", cellTag);
    }

    return true;
}

void TChunk::RefUsedRequisitions(TChunkRequisitionRegistry* registry) const
{
    registry->Ref(AggregatedRequisitionIndex_);
    registry->Ref(LocalRequisitionIndex_);

    if (!IsExported()) {
        return;
    }

    for (auto [cellTag, data] : *PerCellExportData_) {
        if (data.RefCounter != 0) {
            registry->Ref(data.ChunkRequisitionIndex);
        } else {
            YT_TLOG_ALERT("Chunk export data has zero reference counter")
                .With("ChunkId", GetId())
                .With("CellTag", cellTag);
        }
    }
}

void TChunk::UnrefUsedRequisitions(
    TChunkRequisitionRegistry* registry,
    const NObjectServer::IObjectManagerPtr& objectManager) const
{
    registry->Unref(AggregatedRequisitionIndex_, objectManager);
    registry->Unref(LocalRequisitionIndex_, objectManager);

    if (!IsExported()) {
        return;
    }

    for (auto [cellTag, data] : *PerCellExportData_) {
        if (data.RefCounter != 0) {
            registry->Unref(data.ChunkRequisitionIndex, objectManager);
        } else {
            YT_TLOG_ALERT("Chunk export data has zero reference counter")
                .With("ChunkId", GetId())
                .With("CellTag", cellTag);
        }
    }
}

inline TChunkRequisition TChunk::ComputeAggregatedRequisition(const TChunkRequisitionRegistry* registry)
{
    auto result = registry->GetRequisition(LocalRequisitionIndex_);

    // Shortcut for non-exported chunk.
    if (!IsExported()) {
        return result;
    }

    for (auto [cellTag, data] : *PerCellExportData_) {
        if (data.RefCounter != 0) {
            result |= registry->GetRequisition(data.ChunkRequisitionIndex);
        } else {
            YT_TLOG_ALERT("Chunk export data has zero reference counter")
                .With("ChunkId", GetId())
                .With("CellTag", cellTag);
        }
    }

    return result;
}

void TChunk::Export(TCellTag cellTag, TChunkRequisitionRegistry* registry)
{
    if (!PerCellExportData_) {
        PerCellExportData_ = std::make_unique<TCellTagToChunkExportData>();
    }

    auto [it, inserted] = PerCellExportData_->emplace(cellTag, TChunkExportData{});
    auto& data = it->second;
    ++data.RefCounter;
    if (inserted) {
        YT_VERIFY(data.RefCounter == 1);
        YT_VERIFY(data.ChunkRequisitionIndex == EmptyChunkRequisitionIndex);
        registry->Ref(data.ChunkRequisitionIndex);
        // NB: An empty requisition doesn't affect the aggregated requisition
        // and thus doesn't call for updating the latter.
    } else {
        YT_VERIFY(data.RefCounter > 1);
    }
}

void TChunk::Unexport(
    TCellTag cellTag,
    int importRefCounter,
    TChunkRequisitionRegistry* registry,
    const NObjectServer::IObjectManagerPtr& objectManager)
{
    YT_VERIFY(IsExported());

    auto it = GetIteratorOrCrash(*PerCellExportData_, cellTag);
    auto& data = it->second;
    if ((data.RefCounter -= importRefCounter) == 0) {
        registry->Unref(data.ChunkRequisitionIndex, objectManager);

        PerCellExportData_->erase(it);
        if (PerCellExportData_ && PerCellExportData_->empty()) {
            PerCellExportData_.reset();
        }

        UpdateAggregatedRequisitionIndex(registry, objectManager);
    }
}

i64 TChunk::GetMasterMemoryUsage() const
{
    auto memoryUsage =
        sizeof(TChunk) +
        sizeof(TChunkDynamicData) +
        ChunkMeta_->GetTotalByteSize();
    if (IsErasure()) {
        memoryUsage += sizeof(TErasureChunkReplicasData);
    } else {
        memoryUsage += sizeof(TRegularChunkReplicasData);
    }

    return memoryUsage;
}

EChunkType TChunk::GetChunkType() const
{
    return ChunkMeta_->GetType();
}

EChunkFormat TChunk::GetChunkFormat() const
{
    return ChunkMeta_->GetFormat();
}

bool TChunk::HasConsistentReplicaPlacementHash() const
{
    return
        ConsistentReplicaPlacementHash_ != NullConsistentReplicaPlacementHash &&
        !IsErasure(); // CRP with erasure is not supported.
}

int TChunk::CapTotalReplicationFactor(int replicationFactor, const TDomesticMediumConfigPtr& config) const
{
    switch (GetType()) {
        case EObjectType::Chunk:
        case EObjectType::JournalChunk:
            return std::min(replicationFactor, config->MaxReplicationFactor);
        case EObjectType::ErasureChunk:
        case EObjectType::ErasureJournalChunk:
            return replicationFactor;
        default:
            YT_ABORT();
    }
}

int TChunk::CapPerRackReplicationFactor(int replicationFactor, const TDomesticMediumConfigPtr& config) const
{
    replicationFactor = std::min(replicationFactor, config->MaxReplicasPerRack);

    switch (GetType()) {
        case EObjectType::Chunk:
            return std::min(replicationFactor, config->MaxRegularReplicasPerRack);
        case EObjectType::ErasureChunk:
            return std::min(replicationFactor, config->MaxErasureReplicasPerRack);
        case EObjectType::JournalChunk:
            return std::min(replicationFactor, config->MaxJournalReplicasPerRack);
        case EObjectType::ErasureJournalChunk:
            return std::min(replicationFactor, config->MaxErasureJournalReplicasPerRack);
        default:
            YT_ABORT();
    }
}

void TChunk::AccumulateNewlyReferencedHunkStatistics(i64 dataWeightDelta, i64 dataSizeDelta)
{
    // Chunks format is not known on master until chunk is confirmed.
    YT_VERIFY(!IsConfirmed() || IsHunkChunkFormat(GetChunkFormat()));

    auto newDataWeight = GetDataWeight() + dataWeightDelta;
    auto newUncompressedDataSize = GetUncompressedDataSize() + dataSizeDelta;

    if (newDataWeight < 0 || newUncompressedDataSize < 0) {
        YT_TLOG_ALERT("Encountered negative data statistics upon referencing hunk data")
            .With("ChunkId", GetId())
            .With("PreviousDataWeight", GetDataWeight())
            .With("PreviousDataSize", GetUncompressedDataSize())
            .With("DataWeightDelta", dataWeightDelta)
            .With("DataSizeDelta", dataSizeDelta);
    }

    TMiscExt miscExt;
    NChunkClient::NProto::TChunkMeta protoMeta;
    if (IsConfirmed()) {
        miscExt = ChunkMeta_->GetExtension<TMiscExt>();
        ToProto(&protoMeta, ChunkMeta_);
    }

    miscExt.set_data_weight(newDataWeight);
    miscExt.set_uncompressed_data_size(newUncompressedDataSize);

    SetProtoExtension(protoMeta.mutable_extensions(), miscExt);
    ChunkMeta_ = FromProto<TImmutableChunkMetaPtr>(protoMeta);

    OnMiscExtUpdated(miscExt);
}

void TChunk::OnMiscExtUpdated(const TMiscExt& miscExt)
{
    RowCount_ = miscExt.row_count();
    CompressedDataSize_ = miscExt.compressed_data_size();
    UncompressedDataSize_ = miscExt.uncompressed_data_size();
    DataWeight_ = miscExt.data_weight();
    auto firstOverlayedRowIndex = miscExt.has_first_overlayed_row_index()
        ? std::make_optional(miscExt.first_overlayed_row_index())
        : std::nullopt;
    SetFirstOverlayedRowIndex(firstOverlayedRowIndex);
    MaxBlockSize_ = miscExt.max_data_block_size();
    CompressionCodec_ = FromProto<NCompression::ECodec>(miscExt.compression_codec());
    SystemBlockCount_ = miscExt.system_block_count();
    SetSealed(miscExt.sealed());
    SetStripedErasure(miscExt.striped_erasure());
}

TStoredChunkReplicaList TChunk::GetStoredReplicaList(bool includeNonOnlineReplicas) const
{
    const auto& data = ReplicasData();
    auto replicas = data.StoredReplicaList();

    // COMPAT(grphil)
    if (!includeNonOnlineReplicas) {
        includeNonOnlineReplicas = GetBootstrap()->GetConfigManager()->GetConfig()->ChunkManager->AlwaysFetchNonOnlineReplicas;
    }

    if (!includeNonOnlineReplicas) {
        auto endIt = std::remove_if(replicas.begin(), replicas.end(), [] (const TAugmentedStoredChunkReplicaPtr& replica) {
            if (replica.GetStoredReplicaType() != EStoredReplicaType::ChunkLocation) {
                return false;
            }
            auto locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
            const auto* location = locationReplica->AsChunkLocationPtr();
            return !location->IsRegisteredOrOnline();
        });
        replicas.erase(endIt, replicas.end());
    }
    return replicas;
}

PHOENIX_DEFINE_TYPE(TChunk);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TChunk);

////////////////////////////////////////////////////////////////////////////////

template <size_t TypicalStoredReplicaCount, size_t MaxLastSeenReplicaCount, bool IsErasure>
TChunk::TReplicasData<TypicalStoredReplicaCount, MaxLastSeenReplicaCount, IsErasure>::TReplicasData()
{
    std::fill(LastSeenReplicas.begin(), LastSeenReplicas.end(), InvalidNodeId);
}

template <size_t TypicalStoredReplicaCount, size_t MaxLastSeenReplicaCount, bool IsErasure>
const TStoredChunkReplicaList& TChunk::TReplicasData<TypicalStoredReplicaCount, MaxLastSeenReplicaCount, IsErasure>::StoredReplicaList() const
{
    return StoredReplicas;
}

template <size_t TypicalStoredReplicaCount, size_t MaxLastSeenReplicaCount, bool IsErasure>
TMutableRange<TAugmentedStoredChunkReplicaPtr> TChunk::TReplicasData<TypicalStoredReplicaCount, MaxLastSeenReplicaCount, IsErasure>::MutableStoredReplicas()
{
    return TMutableRange(StoredReplicas);
}

template <size_t TypicalStoredReplicaCount, size_t MaxLastSeenReplicaCount, bool IsErasure>
void TChunk::TReplicasData<TypicalStoredReplicaCount, MaxLastSeenReplicaCount, IsErasure>::AddStoredReplica(TAugmentedStoredChunkReplicaPtr replica)
{
    StoredReplicas.push_back(replica);
}

template <size_t TypicalStoredReplicaCount, size_t MaxLastSeenReplicaCount, bool IsErasure>
void TChunk::TReplicasData<TypicalStoredReplicaCount, MaxLastSeenReplicaCount, IsErasure>::RemoveStoredReplica(int replicaIndex)
{
    std::swap(StoredReplicas[replicaIndex], StoredReplicas.back());
    StoredReplicas.pop_back();
    StoredReplicas.shrink_to_small();
}

template <size_t TypicalStoredReplicaCount, size_t MaxLastSeenReplicaCount, bool IsErasure>
void TChunk::TReplicasData<TypicalStoredReplicaCount, MaxLastSeenReplicaCount, IsErasure>::AddLastSeenReplica(TNodeId nodeId)
{
    if constexpr (MaxLastSeenReplicaCount > 0) {
        LastSeenReplicaCount =
            std::remove(LastSeenReplicas.begin(), LastSeenReplicas.begin() + LastSeenReplicaCount, nodeId) -
            LastSeenReplicas.begin();
        if (LastSeenReplicaCount == MaxLastSeenReplicaCount) {
            std::move(LastSeenReplicas.begin() + 1, LastSeenReplicas.end(), LastSeenReplicas.begin());
            --LastSeenReplicaCount;
        }
        LastSeenReplicas[LastSeenReplicaCount++] = nodeId;
    }
}

template <size_t TypicalStoredReplicaCount, size_t MaxLastSeenReplicaCount, bool IsErasure>
TRange<TNodeId> TChunk::TReplicasData<TypicalStoredReplicaCount, MaxLastSeenReplicaCount, IsErasure>::GetLastSeenReplicas() const
{
    return IsErasure
        ? TRange(LastSeenReplicas)
        : TRange(LastSeenReplicas.data(), LastSeenReplicaCount);
}

template <size_t TypicalStoredReplicaCount, size_t MaxLastSeenReplicaCount, bool IsErasure>
TMutableRange<TNodeId> TChunk::TReplicasData<TypicalStoredReplicaCount, MaxLastSeenReplicaCount, IsErasure>::MutableLastSeenReplicas()
{
    return TMutableRange(LastSeenReplicas);
}

template <size_t TypicalStoredReplicaCount, size_t MaxLastSeenReplicaCount, bool IsErasure>
void TChunk::TReplicasData<TypicalStoredReplicaCount, MaxLastSeenReplicaCount, IsErasure>::Load(NCellMaster::TLoadContext& context)
{
    using NYT::Load;

    Load(context, StoredReplicas);
    Load(context, LastSeenReplicas);
    Load(context, LastSeenReplicaCount);
    Load(context, ApprovedReplicaCount);
}

template <size_t TypicalStoredReplicaCount, size_t LastSeenReplicaCount, bool IsErasure>
void TChunk::TReplicasData<TypicalStoredReplicaCount, LastSeenReplicaCount, IsErasure>::Save(NCellMaster::TSaveContext& context) const
{
    using NYT::Save;

    // NB: RemoveReplica calls do not commute and their order is not
    // deterministic (i.e. when unregistering a node we traverse certain hashtables).
    TVectorSerializer<TDefaultSerializer, TSortedTag>::Save(context, StoredReplicas);
    Save(context, LastSeenReplicas);
    Save(context, LastSeenReplicaCount);
    Save(context, ApprovedReplicaCount);
}

////////////////////////////////////////////////////////////////////////////////

TChunkId TDummyNbdChunk::GetId() const
{
    return TChunkId();
}

bool TDummyNbdChunk::IsErasure() const
{
    return false;
}

int TDummyNbdChunk::GetMaxReplicasPerFailureDomain(
    int /*mediumIndex*/,
    std::optional<int> /*replicationFactorOverride*/,
    const TChunkRequisitionRegistry* /*registry*/) const
{
    return 1;
}

int TDummyNbdChunk::GetPhysicalReplicationFactor(int /*mediumIndex*/, const TChunkRequisitionRegistry* /*registry*/) const
{
    return 1;
}

int TDummyNbdChunk::CapTotalReplicationFactor(int replicationFactor, const TDomesticMediumConfigPtr&) const
{
    return replicationFactor;
}

int TDummyNbdChunk::CapPerRackReplicationFactor(int replicationFactor, const TDomesticMediumConfigPtr&) const
{
    return replicationFactor;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
