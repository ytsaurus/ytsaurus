#include "link_node_proxy.h"
#include "link_node.h"
#include "node_proxy_detail.h"

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>

#include <yt/yt/server/master/object_server/object_manager.h>

#include <yt/yt/server/master/security_server/security_manager.h>

#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/core/ypath/tokenizer.h>

#include <yt/yt/core/ytree/ypath_proxy.h>

namespace NYT::NCypressServer {

using namespace NYTree;
using namespace NYPath;
using namespace NYson;
using namespace NObjectServer;
using namespace NTransactionServer;
using namespace NCellMaster;
using namespace NServer;

using NYPath::TTokenizer;
using NYPath::ETokenType;

////////////////////////////////////////////////////////////////////////////////

class TLinkNodeProxy
    : public TCypressNodeProxyBase<TNontemplateCypressNodeProxyBase, IEntityNode, TLinkNode>
{
public:
    YTREE_NODE_TYPE_OVERRIDES(Entity)

public:
    using TCypressNodeProxyBase::TCypressNodeProxyBase;

    TResolveResult Resolve(
        const TYPath& path,
        const IYPathServiceContextPtr& context) override
    {
        auto propagate = [&] {
            const auto& objectManager = Bootstrap_->GetObjectManager();
            const auto& cypressManager = Bootstrap_->GetCypressManager();
            const auto* linkNode = GetThisImpl();
            if (linkNode->IsSequoia()) {
                THROW_ERROR_EXCEPTION(NObjectClient::EErrorCode::RequestInvolvesSequoia,
                    "Cannot resolve Sequoia symlinks at master");
            }

            auto combinedPath = cypressManager->ComputeEffectiveLinkNodeTargetPath(linkNode) + path;
            return TResolveResultThere{objectManager->GetRootService(), std::move(combinedPath)};
        };

        const auto& method = context->GetMethod();
        TTokenizer tokenizer(path);
        switch (tokenizer.Advance()) {
            case ETokenType::Ampersand:
                return TBase::Resolve(TYPath(tokenizer.GetSuffix()), context);

            case ETokenType::EndOfStream: {
                // NB: Always handle mutating Cypress verbs locally.
                if (method == "Remove" ||
                    method == "Set" ||
                    method == "Create" ||
                    method == "Copy" ||
                    method == "LockCopyDestination" ||
                    method == "AssembleTreeCopy")
                {
                    return TResolveResultHere{path};
                } else if (method == "LockCopySource") {
                    /* NB: This branch is only accessed during externalization.
                     * How cross-cell copy works:
                     * 1. Attempt normal copy, get the special exception. During this process we
                     *    arrive here with "Copy" method and end up in the upper branch.
                     * 2. Resolve where the link leads by getting its @path.
                     * 3. Use canonical path for "LockCopySource", skipping link node proxy entirely.
                     *
                     * In case of externalization, however, step 2 is skipped, and we can end up in this branch.
                     */
                    THROW_ERROR_EXCEPTION("A link node cannot be externalized; consider externalizing its target instead");
                } else {
                    return propagate();
                }
            }

            default:
                return propagate();
        }
    }

private:
    using TBase = TCypressNodeProxyBase<TNontemplateCypressNodeProxyBase, IEntityNode, TLinkNode>;

    void ListSystemAttributes(std::vector<TAttributeDescriptor>* descriptors) override
    {
        TBase::ListSystemAttributes(descriptors);

        descriptors->push_back(EInternedAttributeKey::TargetPath);
        descriptors->push_back(EInternedAttributeKey::Broken);
        if (GetThisImpl()->GetType() == EObjectType::UserLink) {
            descriptors->push_back(EInternedAttributeKey::UserLinks);
        }
    }

    bool GetBuiltinAttribute(TInternedAttributeKey key, IYsonConsumer* consumer) override
    {
        switch (key) {
            case EInternedAttributeKey::UserLinks:
                if (GetThisImpl()->GetType() == EObjectType::UserLink) {
                    BuildYsonFluently(consumer)
                        .Value(GetThisImpl()->GetUserLinks());
                    return true;
                }
                break;

            case EInternedAttributeKey::TargetPath: {
                const auto* impl = GetThisImpl();
                BuildYsonFluently(consumer)
                    .Value(impl->GetTargetPath());
                return true;
            }

            case EInternedAttributeKey::Type:
                // NB: users don't know what is "sequoia_link" so it's better to
                // return just "link" here.
                BuildYsonFluently(consumer)
                    .Value(GetThisImpl()->GetType() == EObjectType::UserLink
                        ? EObjectType::UserLink
                        : EObjectType::Link);
                return true;

            default:
                break;
        }

        return TBase::GetBuiltinAttribute(key, consumer);
    }

    TFuture<TYsonString> GetBuiltinAttributeAsync(TInternedAttributeKey key) override
    {
        switch (key) {
            case EInternedAttributeKey::Broken:
                return IsBroken().Apply(BIND([] (bool result) {
                    return ConvertToYsonString(result);
                }));

            default:
                break;
        }

        return TBase::GetBuiltinAttributeAsync(key);
    }

    TFuture<bool> IsBroken() const
    {
        try {
            // TODO(danilalexeev): Resolve this attribute at Cypress Proxies for Sequoia Link Nodes.
            const auto& cypressManager = Bootstrap_->GetCypressManager();
            const auto* linkNode = GetThisImpl();
            const auto& connection = Bootstrap_->GetClusterConnection();

            auto request = TYPathProxy::Exists(cypressManager->ComputeEffectiveLinkNodeTargetPath(linkNode));
            if (auto* transaction = GetTransaction()) {
                NCypressClient::SetTransactionId(request, transaction->GetId());
            }

            // Preserve the caller's identity: even an ordinary link may lead
            // through a UserLink whose target is different for root.
            auto proxy = NObjectClient::CreateObjectServiceReadProxy(connection, NApi::EMasterChannelKind::Follower);
            auto rsp = proxy.ExecuteAs(
                Bootstrap_->GetSecurityManager()->GetAuthenticatedUserNameToForward(),
                request);
            return rsp.Apply(BIND([] (const TErrorOr<TYPathProxy::TRspExistsPtr>& rspOrError) {
                if (!rspOrError.IsOK()) {
                    return MakeFuture(true);
                }
                return MakeFuture(!rspOrError.Value()->value());
            }));
        } catch (const std::exception& ex) {
            return MakeFuture<bool>(ex);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

ICypressNodeProxyPtr CreateLinkNodeProxy(
    TBootstrap* bootstrap,
    TObjectTypeMetadata* metadata,
    TTransaction* transaction,
    TLinkNode* trunkNode)
{
    return New<TLinkNodeProxy>(
        bootstrap,
        metadata,
        transaction,
        trunkNode);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
