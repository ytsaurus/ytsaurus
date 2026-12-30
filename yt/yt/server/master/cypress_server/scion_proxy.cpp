#include "scion_proxy.h"

#include "scion_node.h"
#include "scion_proxy_detail.h"

#include <yt/yt/server/lib/misc/interned_attributes.h>

namespace NYT::NCypressServer {

using namespace NCellMaster;
using namespace NObjectServer;
using namespace NTransactionServer;
using namespace NYTree;
using namespace NYson;
using namespace NServer;

////////////////////////////////////////////////////////////////////////////////

TScionNode* TScionProxy::GetThisImpl()
{
    return TNontemplateCypressNodeProxyBase::GetThisImpl<TScionNode>();
}

void TScionProxy::ListSystemAttributes(std::vector<TAttributeDescriptor>* descriptors)
{
    TBase::ListSystemAttributes(descriptors);

    descriptors->push_back(EInternedAttributeKey::RootstockId);
}

bool TScionProxy::GetBuiltinAttribute(TInternedAttributeKey key, IYsonConsumer* consumer)
{
    const auto* node = GetThisImpl();
    switch (key) {
        case EInternedAttributeKey::Type:
            // NB: This attribute is overrided in `TSequoiaMapNodeProxy`.
            BuildYsonFluently(consumer)
                .Value(EObjectType::Scion);
            return true;

        case EInternedAttributeKey::RootstockId:
            BuildYsonFluently(consumer)
                .Value(node->GetRootstockId());
            return true;

        case EInternedAttributeKey::Acl:
            BuildYsonFluently(consumer)
                .Value(node->DirectAcd().Acl());
            return true;

        case EInternedAttributeKey::AnnotationPath:
            BuildYsonFluently(consumer)
                .Value(node->EffectiveAnnotationPath());
            return true;

        default:
            break;
    }

    return TBase::GetBuiltinAttribute(key, consumer);
}

bool TScionProxy::SetBuiltinAttribute(TInternedAttributeKey key, const TYsonString& value, bool force)
{
    switch (key) {
        case EInternedAttributeKey::Acl:
        case EInternedAttributeKey::Annotation:
        case EInternedAttributeKey::InheritAcl:
        case EInternedAttributeKey::Owner:
            THROW_ERROR_EXCEPTION("Setting %Qv to scion is not allowed", key.Unintern());

        default:
            break;
    }

    return TBase::SetBuiltinAttribute(key, value, force);
}

void TScionProxy::RemoveSelf(
    TReqRemove* /*request*/,
    TRspRemove* /*response*/,
    const TCtxRemovePtr& /*context*/)
{
    THROW_ERROR_EXCEPTION("Scion can only be removed through the Cypress proxy")
        .With("node_id", VersionedId_.ObjectId)
        .With("transaction_id", VersionedId_.TransactionId);
}

////////////////////////////////////////////////////////////////////////////////

ICypressNodeProxyPtr CreateScionProxy(
    TBootstrap* bootstrap,
    TObjectTypeMetadata* metadata,
    TTransaction* transaction,
    TScionNode* trunkNode)
{
    return New<TScionProxy>(
        bootstrap,
        metadata,
        transaction,
        trunkNode);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
