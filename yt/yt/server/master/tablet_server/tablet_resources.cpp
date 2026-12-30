#include "tablet_resources.h"

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/security_server/helpers.h>

#include <yt/yt/server/lib/tablet_server/proto/tablet_manager.pb.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NTabletServer {

using namespace NYTree;
using namespace NSecurityServer;
using namespace NCellMaster;

////////////////////////////////////////////////////////////////////////////////

void TTabletResources::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, TabletCount_);
    PHOENIX_REGISTER_FIELD(2, TabletStaticMemory_);
}

PHOENIX_DEFINE_TYPE(TTabletResources);

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TTabletResources& tabletResources, NYTree::TFluentMap& fluent)
{
    fluent
        .Item("tablet_count").Value(tabletResources.GetTabletCount())
        .Item("tablet_static_memory").Value(tabletResources.GetTabletStaticMemory());
}

void Serialize(const TTabletResources& tabletResources, NYson::IYsonConsumer* consumer)
{
    auto fluent = BuildYsonFluently(consumer)
        .BeginMap();
    Serialize(tabletResources, fluent);
    fluent
        .EndMap();
}

void Deserialize(TTabletResources& tabletResources, const NYTree::INodePtr& node)
{
    auto map = node->AsMap();

    auto result = TTabletResources()
        .SetTabletCount(GetOptionalNonNegativeI64ChildOrThrow(map, "tablet_count"))
        .SetTabletStaticMemory(GetOptionalNonNegativeI64ChildOrThrow(map, "tablet_static_memory"));

    tabletResources = result;
}

////////////////////////////////////////////////////////////////////////////////

void TTabletCellBundleQuota::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Cpu_);
    PHOENIX_REGISTER_FIELD(2, Memory_);
    PHOENIX_REGISTER_FIELD(3, NetBytes_);
}

PHOENIX_DEFINE_TYPE(TTabletCellBundleQuota);

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TTabletCellBundleQuota& resources, NYTree::TFluentMap& fluent)
{
    fluent
        .OptionalItem("cpu", resources.GetCpu())
        .OptionalItem("memory", resources.GetMemory())
        .OptionalItem("net_bytes", resources.GetNetBytes());
}

void Serialize(const TTabletCellBundleQuota& resources, NYson::IYsonConsumer* consumer)
{
    auto fluent = BuildYsonFluently(consumer)
        .BeginMap();
    Serialize(resources, fluent);
    fluent
        .EndMap();
}

void Deserialize(TTabletCellBundleQuota& resources, const NYTree::INodePtr& node)
{
    auto getField = [] (const NYTree::IMapNodePtr& mapNode, const std::string& key)
        -> std::optional<i64>
    {
        auto fieldNode = mapNode->FindChild(key);
        if (!fieldNode) {
            return {};
        }

        auto result = fieldNode->AsInt64()->GetValue();
        if (result < 0) {
            THROW_ERROR_EXCEPTION("%Qv cannot be negative, found %v", key, result);
        }
        return result;
    };

    auto map = node->AsMap();

    auto result = TTabletCellBundleQuota()
        .SetCpu(getField(map, "cpu"))
        .SetMemory(getField(map, "memory"))
        .SetNetBytes(getField(map, "net_bytes"));

    resources = result;
}

////////////////////////////////////////////////////////////////////////////////

void TTabletCellBundleResources::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TTabletResources>();
    registrar.template BaseType<TTabletCellBundleQuota>();
}

PHOENIX_DEFINE_TYPE(TTabletCellBundleResources);

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TTabletCellBundleResources& resources, NYTree::TFluentMap& fluent)
{
    Serialize(static_cast<const TTabletResources&>(resources), fluent);
    Serialize(static_cast<const TTabletCellBundleQuota&>(resources), fluent);
}

void Serialize(const TTabletCellBundleResources& resources, NYson::IYsonConsumer* consumer)
{
    auto fluent = BuildYsonFluently(consumer)
        .BeginMap();
    Serialize(resources, fluent);
    fluent
        .EndMap();
}

void Deserialize(TTabletCellBundleResources& resources, const NYTree::INodePtr& node)
{
    Deserialize(static_cast<TTabletResources&>(resources), node);
    Deserialize(static_cast<TTabletCellBundleQuota&>(resources), node);
}

////////////////////////////////////////////////////////////////////////////////

void ToProto(NProto::TTabletResources* protoResources, const TTabletResources& resources)
{
    protoResources->set_tablet_count(resources.GetTabletCount());
    protoResources->set_tablet_static_memory(resources.GetTabletStaticMemory());
}

void FromProto(TTabletResources* resources, const NProto::TTabletResources& protoResources)
{
    resources->SetTabletCount(protoResources.tablet_count());
    resources->SetTabletStaticMemory(protoResources.tablet_static_memory());
}

TTabletResources operator+(TTabletResources lhs, const TTabletResources& rhs)
{
    return lhs += rhs;
}

TTabletResources& operator+=(TTabletResources& lhs, const TTabletResources& rhs)
{
    lhs.SetTabletCount(lhs.GetTabletCount() + rhs.GetTabletCount());
    lhs.SetTabletStaticMemory(lhs.GetTabletStaticMemory() + rhs.GetTabletStaticMemory());
    return lhs;
}

TTabletResources operator-(TTabletResources lhs, const TTabletResources& rhs)
{
    return lhs -= rhs;
}

TTabletResources& operator-=(TTabletResources& lhs, const TTabletResources& rhs)
{
    lhs.SetTabletCount(lhs.GetTabletCount() - rhs.GetTabletCount());
    lhs.SetTabletStaticMemory(lhs.GetTabletStaticMemory() - rhs.GetTabletStaticMemory());
    return lhs;
}

TTabletResources operator-(const TTabletResources& value)
{
    return TTabletResources()
        .SetTabletCount(-value.GetTabletCount())
        .SetTabletStaticMemory(-value.GetTabletStaticMemory());
}

void FormatValue(TStringBuilderBase* builder, const TTabletResources& resources, TStringBuf /*spec*/)
{
    builder->AppendFormat("{TabletCount: %v, TabletStaticMemory: %v}",
        resources.GetTabletCount(),
        resources.GetTabletStaticMemory());
}

////////////////////////////////////////////////////////////////////////////////

TTabletCellBundleQuota& operator+=(
    TTabletCellBundleQuota& lhs,
    const TTabletCellBundleQuota& rhs)
{
    auto add = [] (auto lhs, auto rhs) -> std::optional<i64> {
        if (lhs || rhs) {
            return lhs.value_or(0) + rhs.value_or(0);
        } else {
            return std::nullopt;
        }
    };

    lhs.SetCpu(add(lhs.GetCpu(), rhs.GetCpu()));
    lhs.SetMemory(add(lhs.GetMemory(), rhs.GetMemory()));
    lhs.SetNetBytes(add(lhs.GetNetBytes(), rhs.GetNetBytes()));

    return lhs;
}

TTabletCellBundleQuota& operator-=(
    TTabletCellBundleQuota& lhs,
    const TTabletCellBundleQuota& rhs)
{
    auto subtract = [] (auto lhs, auto rhs) -> std::optional<i64> {
        if (lhs || rhs) {
            YT_ASSERT(lhs);
            YT_ASSERT(lhs >= rhs.value_or(0));
            return lhs.value_or(0) - rhs.value_or(0);
        } else {
            return std::nullopt;
        }
    };

    lhs.SetCpu(subtract(lhs.GetCpu(), rhs.GetCpu()));
    lhs.SetMemory(subtract(lhs.GetMemory(), rhs.GetMemory()));
    lhs.SetNetBytes(subtract(lhs.GetNetBytes(), rhs.GetNetBytes()));

    return lhs;
}

////////////////////////////////////////////////////////////////////////////////

TTabletCellBundleResources& operator+=(
    TTabletCellBundleResources& lhs,
    const TTabletCellBundleResources& rhs)
{
    static_cast<TTabletResources&>(lhs) += static_cast<const TTabletResources&>(rhs);
    static_cast<TTabletCellBundleQuota&>(lhs) += static_cast<const TTabletCellBundleQuota&>(rhs);
    return lhs;
}

TTabletCellBundleResources& operator-=(
    TTabletCellBundleResources& lhs,
    const TTabletCellBundleResources& rhs)
{
    static_cast<TTabletResources&>(lhs) -= static_cast<const TTabletResources&>(rhs);
    static_cast<TTabletCellBundleQuota&>(lhs) -= static_cast<const TTabletCellBundleQuota&>(rhs);
    return lhs;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletServer
