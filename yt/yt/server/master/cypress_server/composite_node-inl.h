#ifndef COMPOSITE_NODE_INL_H_
#error "Direct inclusion of this file is not allowed, include composite_node.h"
// For the sake of sane code completion.
#include "composite_node.h"
#endif

#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/yt/string/string.h>

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

template <bool Transient>
void TCompositeCypressNode::TAttributes<Transient>::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, CompressionCodec);
    PHOENIX_REGISTER_FIELD(2, ErasureCodec);
    PHOENIX_REGISTER_FIELD(3, HunkErasureCodec);
    PHOENIX_REGISTER_FIELD(4, EnableStripedErasure);
    PHOENIX_REGISTER_FIELD(5, ReplicationFactor);
    PHOENIX_REGISTER_FIELD(6, Vital);
    PHOENIX_REGISTER_FIELD(7, Atomicity);
    PHOENIX_REGISTER_FIELD(8, CommitOrdering);
    PHOENIX_REGISTER_FIELD(9, InMemoryMode);
    // COMPAT(cherepashka)
    registrar.VirtualField(
        /*tag*/ 10,
        "OptimizeFor",
        [] (TThis* this_, auto& context) {
            this_->LoadOptimizeFor(context);
        },
        [] (const TThis* this_, auto& context) {
            NYT::Save(context, this_->OptimizeFor);
        })();
    PHOENIX_REGISTER_FIELD(11, ProfilingMode);
    PHOENIX_REGISTER_FIELD(12, ProfilingTag);
    PHOENIX_REGISTER_FIELD(13, ChunkMergerMode);
    PHOENIX_REGISTER_FIELD(14, PrimaryMediumIndex);
    PHOENIX_REGISTER_FIELD(15, Media);
    PHOENIX_REGISTER_FIELD(16, TabletCellBundle);
    PHOENIX_REGISTER_FIELD(17, ChaosCellBundle);
    PHOENIX_REGISTER_FIELD(18, HunkMedia);
    PHOENIX_REGISTER_FIELD(19, HunkPrimaryMediumIndex);
}

template <bool Transient>
void Serialize(const TCompositeCypressNode::TAttributes<Transient>& attributes, NYson::IYsonConsumer* consumer)
{
    NYTree::BuildYsonFluently(consumer)
        .DoMap([&] (NYTree::TFluentMap fluent) {
#define XX(fieldName, attributeKey) \
            fluent.Item(CamelCaseToUnderscoreCase(#fieldName)).Value(attributes.fieldName);
            FOR_EACH_INHERITABLE_ATTRIBUTE(XX)
#undef XX
        });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
