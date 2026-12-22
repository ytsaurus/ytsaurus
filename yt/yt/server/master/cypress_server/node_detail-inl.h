#ifndef NODE_DETAIL_INL_H_
#error "Direct inclusion of this file is not allowed, include node_detail.h"
// For the sake of sane code completion.
#include "node_detail.h"
#endif

#include <yt/yt/core/ytree/serialize.h>

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

template <class TValue>
void TScalarNode<TValue>::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TCypressNode>();

    PHOENIX_REGISTER_FIELD(1, Value_);
}

template <class TChild>
void TMapNodeImpl<TChild>::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TCompositeCypressNode>();

    PHOENIX_REGISTER_FIELD(1, ChildCountDelta_);
    PHOENIX_REGISTER_FIELD(2, Children_);
}

template <class TNonOwnedChild>
void Serialize(const TMapNodeChildren<TNonOwnedChild>& children, NYson::IYsonConsumer* consumer)
{
    NYTree::BuildYsonFluently(consumer)
        .DoMapFor(children.KeyToChild(), [] (NYTree::TFluentMap fluent, const auto& item) {
            const auto& [key, child] = item;
            fluent.Item(key).Value(child);
        });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
