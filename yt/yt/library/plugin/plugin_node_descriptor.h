#pragma once

#include <yt/yt/core/misc/public.h>

#include <yt/yt/core/ypath/public.h>

#include <library/cpp/yt/misc/guid.h>

namespace NYT::NPlugin {

namespace NProto {
class TPluginNodeDescriptor;
} // namespace NProto

////////////////////////////////////////////////////////////////////////////////

struct TPluginNodeDescriptor
{
    TGuid NodeId;
    TGuid PluginId;
    NYPath::TYPath PathToPlugin;

    void Save(TStreamSaveContext& context) const;
    void Load(TStreamLoadContext& context);
};

void ToProto(NProto::TPluginNodeDescriptor* protoDescriptor, const TPluginNodeDescriptor& descriptor);
void FromProto(TPluginNodeDescriptor* descriptor, const NProto::TPluginNodeDescriptor& protoDescriptor);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPlugin
