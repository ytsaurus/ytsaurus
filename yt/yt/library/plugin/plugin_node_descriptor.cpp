#include "plugin_node_descriptor.h"

#include <yt/yt/library/plugin/proto/plugin_service.pb.h>

#include <yt/yt/core/misc/protobuf_helpers.h>
#include <yt/yt/core/misc/serialize.h>

namespace NYT::NPlugin {

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

void TPluginNodeDescriptor::Save(TStreamSaveContext& context) const
{
    using NYT::Save;

    Save(context, NodeId);
    Save(context, PluginId);
    Save(context, PathToPlugin);
}

void TPluginNodeDescriptor::Load(TStreamLoadContext& context)
{
    using NYT::Load;

    Load(context, NodeId);
    Load(context, PluginId);
    Load(context, PathToPlugin);
}

void ToProto(NProto::TPluginNodeDescriptor* protoDescriptor, const TPluginNodeDescriptor& descriptor)
{
    ToProto(protoDescriptor->mutable_node_id(), descriptor.NodeId);
    ToProto(protoDescriptor->mutable_plugin_id(), descriptor.PluginId);
    ToProto(protoDescriptor->mutable_path_to_plugin(), descriptor.PathToPlugin);
}

void FromProto(TPluginNodeDescriptor* descriptor, const NProto::TPluginNodeDescriptor& protoDescriptor)
{
    FromProto(&descriptor->NodeId, protoDescriptor.node_id());
    FromProto(&descriptor->PluginId, protoDescriptor.plugin_id());
    FromProto(&descriptor->PathToPlugin, protoDescriptor.path_to_plugin());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPlugin
