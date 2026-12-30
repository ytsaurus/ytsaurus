#include "backup.h"

#include <yt/yt/ytlib/tablet_client/proto/backup.pb.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NTabletClient {

////////////////////////////////////////////////////////////////////////////////

void TTableReplicaBackupDescriptor::Persist(const TStreamPersistenceContext& context)
{
    using NYT::Persist;

    Persist(context, ReplicaId);
    Persist(context, Mode);
    Persist(context, ReplicaPath);
}

void Serialize(
    const TTableReplicaBackupDescriptor& descriptor,
    NYson::IYsonConsumer* consumer)
{
    NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .Item("replica_id").Value(descriptor.ReplicaId)
            .Item("mode").Value(descriptor.Mode)
            .Item("replica_path").Value(descriptor.ReplicaPath)
        .EndMap();
}

void ToProto(
    NProto::TTableReplicaBackupDescriptor* protoDescriptor,
    const TTableReplicaBackupDescriptor& descriptor)
{
    using NYT::ToProto;

    ToProto(protoDescriptor->mutable_replica_id(), descriptor.ReplicaId);
    protoDescriptor->set_replica_mode(ToProto(descriptor.Mode));
    protoDescriptor->set_replica_path(descriptor.ReplicaPath);
}

void FromProto(
    TTableReplicaBackupDescriptor* descriptor,
    const NProto::TTableReplicaBackupDescriptor& protoDescriptor)
{
    using NYT::FromProto;

    FromProto(&descriptor->ReplicaId, protoDescriptor.replica_id());
    descriptor->Mode = FromProto<ETableReplicaMode>(protoDescriptor.replica_mode());
    descriptor->ReplicaPath = protoDescriptor.replica_path();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletClient
