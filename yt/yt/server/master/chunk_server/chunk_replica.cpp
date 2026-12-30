#include "chunk_replica.h"

#include "chunk.h"
#include "medium_base.h"

#include <yt/yt/server/master/node_tracker_server/node.h>

#include <yt/yt/ytlib/chunk_client/public.h>

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

#include <library/cpp/yt/yson_string/string.h>

namespace NYT::NChunkServer {

using namespace NChunkClient;
using namespace NCellMaster;
using namespace NNodeTrackerClient;

using namespace NYson;
using namespace NYTree;

using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ChunkServerLogger;

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, TChunkPtrWithReplicaIndex value, TStringBuf /*spec*/)
{
    builder->AppendFormat("%v", value.GetPtr()->GetId());
    if (value.GetReplicaIndex() != GenericChunkReplicaIndex) {
        builder->AppendFormat("/%v", value.GetReplicaIndex());
    }
}

void FormatValue(TStringBuilderBase* builder, TChunkPtrWithReplicaInfo value, TStringBuf spec)
{
    FormatValue(builder, TChunkPtrWithReplicaIndex(value.GetPtr(), value.GetReplicaIndex()), spec);
    if (value.GetReplicaState() != EChunkReplicaState::Generic) {
        builder->AppendFormat(":%v", value.GetReplicaState());
    }
}

void FormatValue(TStringBuilderBase* builder, TChunkPtrWithReplicaAndMediumIndex value, TStringBuf spec)
{
    FormatValue(builder, TChunkPtrWithReplicaIndex(value.GetPtr(), value.GetReplicaIndex()), spec);
    if (value.GetMediumIndex() == AllMediaIndex) {
        builder->AppendString("@all");
    } else if (value.GetMediumIndex() != GenericMediumIndex) {
        builder->AppendFormat("@%v", value.GetMediumIndex());
    }
}

void FormatValue(TStringBuilderBase* builder, TChunkLocationPtrWithReplicaIndex value, TStringBuf /*spec*/)
{
    auto* location = value.GetPtr();
    builder->AppendFormat("%v(%v)",
        location->GetNode()->GetId(),
        location->GetUuid());
    if (value.GetReplicaIndex() != GenericChunkReplicaIndex) {
        builder->AppendFormat("/%v", value.GetReplicaIndex());
    }
}
void FormatValue(TStringBuilderBase* builder, TChunkLocationPtrWithReplicaInfo value, TStringBuf spec)
{
    FormatValue(builder, TChunkLocationPtrWithReplicaIndex(value.GetPtr(), value.GetReplicaIndex()), spec);
    if (value.GetReplicaState() != EChunkReplicaState::Generic) {
        builder->AppendFormat(":%v", value.GetReplicaState());
    }
}

void ToProto(ui64* protoValue, TNodePtrWithReplicaAndMediumIndex value)
{
    TChunkReplicaWithMedium replica(
        value.GetPtr() ? value.GetPtr()->GetId() : OffshoreNodeId,
        value.GetReplicaIndex(),
        value.GetMediumIndex());
    NChunkClient::ToProto(protoValue, replica);
}

void ToProto(ui32* protoValue, TNodePtrWithReplicaAndMediumIndex value)
{
    TChunkReplica replica(
        value.GetPtr()->GetId(),
        value.GetReplicaIndex());
    NChunkClient::ToProto(protoValue, replica);
}

void ToProto(ui32* protoValue, TNodePtrWithReplicaIndex value)
{
    TChunkReplica replica(value.GetPtr()->GetId(), value.GetReplicaIndex());
    NChunkClient::ToProto(protoValue, replica);
}

void ToProto(ui64* protoValue, TChunkLocationPtrWithReplicaIndex value)
{
    TNodePtrWithReplicaAndMediumIndex replica(
        value.GetPtr()->GetNode(),
        value.GetReplicaIndex(),
        value.GetPtr()->GetEffectiveMediumIndex());
    ToProto(protoValue, replica);
}

void ToProto(ui64* protoValue, TChunkLocationPtrWithReplicaInfo value)
{
    ToProto(protoValue, TChunkLocationPtrWithReplicaIndex(value.GetPtr(), value.GetReplicaIndex()));
}

void ToProto(ui32* protoValue, TChunkLocationPtrWithReplicaIndex value)
{
    TNodePtrWithReplicaIndex replica(value.GetPtr()->GetNode(), value.GetReplicaIndex());
    ToProto(protoValue, replica);
}

void ToProto(ui32* protoValue, TChunkLocationPtrWithReplicaInfo value)
{
    ToProto(protoValue, TChunkLocationPtrWithReplicaIndex(value.GetPtr(), value.GetReplicaIndex()));
}

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, TMediumPtrWithReplicaInfo value, TStringBuf /*spec*/)
{
    auto* medium = value.GetPtr();

    builder->AppendFormat("%v", medium->GetName());

    if (value.GetReplicaIndex() != GenericChunkReplicaIndex) {
        builder->AppendFormat("/%v", value.GetReplicaIndex());
    }

    if (value.GetReplicaState() != EChunkReplicaState::Generic) {
        builder->AppendFormat(":%v", value.GetReplicaState());
    }

    builder->AppendFormat("@%v", medium->GetIndex());
}

void ToProto(ui64* protoValue, TMediumPtrWithReplicaInfo value)
{
    // Only applicable to offshore replicas. Domestic replicas require real node ids.
    YT_TLOG_ALERT_IF(value.GetPtr()->IsOffshore(), "Attempted to serialize domestic medium as offshore")
        .With("MediumName", value.GetPtr()->GetName());

    TChunkReplicaWithMedium replica(
        NNodeTrackerClient::OffshoreNodeId,
        value.GetReplicaIndex(),
        value.GetPtr()->GetIndex());
    NChunkClient::ToProto(protoValue, replica);
}

////////////////////////////////////////////////////////////////////////////////

TChunkIdWithIndex ToChunkIdWithIndex(TChunkPtrWithReplicaIndex chunkWithIndex)
{
    auto* chunk = chunkWithIndex.GetPtr();
    YT_VERIFY(chunk);
    return TChunkIdWithIndex(chunk->GetId(), chunkWithIndex.GetReplicaIndex());
}

TChunkIdWithIndexes ToChunkIdWithIndexes(TChunkPtrWithReplicaAndMediumIndex chunkWithIndexes)
{
    auto* chunk = chunkWithIndexes.GetPtr();
    YT_VERIFY(chunk);
    return {chunk->GetId(), chunkWithIndexes.GetReplicaIndex(), chunkWithIndexes.GetMediumIndex()};
}

////////////////////////////////////////////////////////////////////////////////

void TSequoiaChunkReplica::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, ChunkId);
    PHOENIX_REGISTER_FIELD(2, ReplicaIndex);
    PHOENIX_REGISTER_FIELD(3, NodeId);
    PHOENIX_REGISTER_FIELD(4, LocationIndex);
}

PHOENIX_DEFINE_TYPE(TSequoiaChunkReplica);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TSequoiaChunkReplica);

////////////////////////////////////////////////////////////////////////////////

void FromProto(TSequoiaChunkReplica* replica, const NProto::TSequoiaReplicaInfo& protoReplica)
{
    replica->NodeId = FromProto<TNodeId>(protoReplica.node_id());
    replica->ReplicaIndex = protoReplica.replica_index();
    replica->ChunkId = FromProto<TChunkId>(protoReplica.chunk_id());
    replica->LocationIndex = FromProto<TChunkLocationIndex>(protoReplica.location_index());
}

void ToProto(NProto::TSequoiaReplicaInfo* protoReplica, const TSequoiaChunkReplica& replica)
{
    protoReplica->set_node_id(ToProto(replica.NodeId));
    protoReplica->set_replica_index(replica.ReplicaIndex);
    ToProto(protoReplica->mutable_chunk_id(), replica.ChunkId);
    protoReplica->set_location_index(ToProto(replica.LocationIndex));
}

void FormatValue(TStringBuilderBase* builder, const TSequoiaChunkReplica& value, TStringBuf /*spec*/)
{
    builder->AppendFormat("{ChunkId: %v, ReplicaIndex: %v, NodeId: %v, LocationIndex: %v, ReplicaState: %v, MediumIndex: %v}",
        value.ChunkId,
        value.ReplicaIndex,
        value.NodeId,
        value.LocationIndex,
        value.ReplicaState,
        value.MediumIndex);
}

////////////////////////////////////////////////////////////////////////////////

void BuildReplicasListYson(
    IYsonConsumer* consumer,
    const std::vector<TChunkReplicaWithLocationIndexAndState>& replicas)
{
    BuildYsonFluently(consumer)
        .DoListFor(replicas, [] (auto fluent, const auto& replica) {
            auto list = fluent
                .Item()
                .BeginList()
                    .Item().Value(replica.LocationIndex)
                    .Item().Value(replica.ReplicaIndex)
                    .Item().Value(replica.NodeId);

            if (replica.ReplicaState != EChunkReplicaState::Generic) {
                list.Item().Value(static_cast<ui64>(replica.ReplicaState));
            }
            list.EndList();
        });
}

TYsonString GetReplicasListYson(
    const std::vector<TChunkReplicaWithLocationIndexAndState>& replicas)
{
    return BuildYsonStringFluently()
        .Do([&] (auto fluent) {
            BuildReplicasListYson(fluent.GetConsumer(), replicas);
        });
}

TYsonString GetReplicasYson(
    const std::vector<TChunkReplicaWithLocationIndexAndState>& replicasToAdd,
    const std::vector<TChunkReplicaWithLocationIndexAndState>& replicasToRemove)
{
    return BuildYsonStringFluently()
        .BeginList()
            .Item().Do([&] (auto fluent) {
                BuildReplicasListYson(fluent.GetConsumer(), replicasToAdd);
            })
            .Item().Do([&] (auto fluent) {
                BuildReplicasListYson(fluent.GetConsumer(), replicasToRemove);
            })
        .EndList();
}

////////////////////////////////////////////////////////////////////////////////

void TChunkReplicaWithLocationIndexAndStateFormatter::operator()(
    TStringBuilderBase* builder,
    const TChunkReplicaWithLocationIndexAndState& replica) const
{
    builder->AppendFormat("{NodeId: %v, ReplicaIndex: %v, LocationIndex: %v, ReplicaState: %v}",
        replica.NodeId,
        replica.ReplicaIndex,
        replica.LocationIndex,
        replica.ReplicaState);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
