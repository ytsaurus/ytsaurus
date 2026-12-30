#include "plugin_node_proxy.h"

#include "config.h"
#include "helpers.h"
#include "plugin_manager.h"
#include "plugin_node.h"
#include "plugin_ypath_service.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>

#include <yt/yt/server/master/cypress_server/node_proxy_detail.h>

#include <yt/yt/server/master/security_server/helpers.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>

#include <yt/yt/library/plugin/plugin_ypath_proxy.h>

#include <yt/yt/core/rpc/balancing_channel.h>
#include <yt/yt/core/rpc/retrying_channel.h>

#include <yt/yt/core/ypath/token.h>
#include <yt/yt/core/ypath/tokenizer.h>

#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NPluginServer {

using namespace NCypressServer;
using namespace NCellMaster;
using namespace NObjectClient;
using namespace NYTree;
using namespace NRpc;
using namespace NNodeTrackerClient;
using namespace NObjectServer;
using namespace NServer;
using namespace NTransactionServer;
using namespace NYPath;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

struct TPluginManifest
    : public TRetryingChannelConfig
{
    TDuration Timeout;

    REGISTER_YSON_STRUCT(TPluginManifest);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("timeout", &TThis::Timeout)
            .Default(TDuration::Seconds(60));

        registrar.Postprocessor([] (TThis* config) {
            config->RetryAttempts = 1;
        });
    }
};

////////////////////////////////////////////////////////////////////////////////

TPluginTypeConfigPtr GetPluginTypeConfigOrThrow(TBootstrap* bootstrap, const std::string& pluginType)
{
    const auto& registeredTypes = bootstrap->GetConfigManager()->GetConfig()->PluginManager->RegisteredPluginTypes;
    auto it = registeredTypes.find(pluginType);
    if (it == registeredTypes.end()) {
        THROW_ERROR_EXCEPTION("Plugin type %Qv is not registered", pluginType);
    }
    return it->second;
}

////////////////////////////////////////////////////////////////////////////////

IYPathServicePtr CreateService(
    TBootstrap* bootstrap,
    NCypressClient::TNodeId nodeId,
    const std::string& pluginType,
    TGuid pluginId,
    const TYsonString& remoteAddressOverrideYson,
    const IAttributeDictionary& attributes)
{
    auto manifest = New<TPluginManifest>();

    auto manifestNode = ConvertToNode(attributes);

    try {
        manifest->Load(manifestNode);
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Error parsing plugin manifest")
            .With(ex);
    }

    auto pluginConfig = GetPluginTypeConfigOrThrow(bootstrap, pluginType);
    auto remoteAddressOverride = remoteAddressOverrideYson ? ConvertToNode(remoteAddressOverrideYson) : nullptr;
    auto endpointAttributes = ConvertToAttributes(BuildYsonStringFluently()
        .BeginMap()
            .Item("plugin").Value(true)
            .Item("plugin_type").Value(pluginType)
        .EndMap());
    auto channel = CreateRetryingChannel(
        manifest,
        CreateBalancingChannel(
            pluginConfig->GetChannelConfig(remoteAddressOverride),
            bootstrap->GetNodeChannelFactory(),
            Format("Plugin@%v", pluginType),
            std::move(endpointAttributes)));

    return CreatePluginYPathService(
        bootstrap,
        nodeId,
        TPluginYPathServiceOptions{
            .Channel = std::move(channel),
            .PluginId = pluginId,
            .Timeout = manifest->Timeout,
        });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

class TPluginNodeProxy
    : public TCypressNodeProxyBase<TNontemplateCypressNodeProxyBase, IEntityNode, TPluginNode>
{
public:
    using TCypressNodeProxyBase::TCypressNodeProxyBase;

    ENodeType GetType() const override
    {
        return ENodeType::Entity;
    }

    TIntrusivePtr<const IEntityNode> AsEntity() const override
    {
        return this;
    }

    TIntrusivePtr<IEntityNode> AsEntity() override
    {
        return this;
    }

private:
    using TBase = TCypressNodeProxyBase<TNontemplateCypressNodeProxyBase, IEntityNode, TPluginNode>;

    static EPermission GetRequiredPermission(const IYPathServiceContextPtr& context)
    {
        return IsRequestMutating(context->RequestHeader()) ? EPermission::Write : EPermission::Read;
    }

    void ValidateRemoteAccess(EPermission permission)
    {
        // Lifecycle events keep detached nodes alive. Cypress skips ACL checks
        // for parentless nodes, assuming they are still under construction.
        if (!GetThisImpl()->GetReachable()) {
            THROW_ERROR_EXCEPTION("Plugin node is not reachable")
                .With("node_id", GetId());
        }

        ValidatePermission(EPermissionCheckScope::This, permission);
    }

    void ValidateBrokenNodeAccess(const TYPath& path, const IYPathServiceContextPtr& context)
    {
        const auto& method = context->GetMethod();
        TStringBuf suffix(path);
        suffix.SkipPrefix("&");
        if (method == "Get" || method == "List" || method == "Exists") {
            if (suffix.SkipPrefix("/@")) {
                return;
            }
        }
        if (method == "Set" && suffix == "/@state") {
            // The builtin setter validates superuser access and the state transition.
            return;
        }

        ValidateNotBroken(GetThisImpl());
    }

    TResolveResult Resolve(const TYPath& path, const IYPathServiceContextPtr& context) override
    {
        if (Transaction_) {
            THROW_ERROR_EXCEPTION("Plugin nodes do not support transactions");
        }

        ValidateBrokenNodeAccess(path, context);

        if ((IsRequestMutating(context->RequestHeader()) || context->GetMethod() == "Locate") &&
            Bootstrap_->GetPluginManager()->IsNodeBeingCloned(GetId()))
        {
            THROW_ERROR_EXCEPTION("Plugin node is the source of a pending copy or move")
                .With("node_id", GetId());
        }

        if (context->GetMethod() == "Locate") {
            // Stop at the plugin boundary and keep its unresolved suffix on the master.
            return TResolveResultHere{path};
        }

        NYPath::TTokenizer tokenizer(path);
        tokenizer.Advance();

        if (tokenizer.GetType() == NYPath::ETokenType::Ampersand) {
            // We are explicitly asked not to redirect to the underlying service.
            return TBase::ResolveSelf(TYPath(tokenizer.GetSuffix()), context);
        }

        if (tokenizer.GetType() == NYPath::ETokenType::EndOfStream) {
            return ResolveSelf(TYPath(tokenizer.GetSuffix()), context);
        }

        tokenizer.Expect(NYPath::ETokenType::Slash);

        if (tokenizer.Advance() == NYPath::ETokenType::At) {
            return ResolveAttributes(TYPath(tokenizer.GetSuffix()), context);
        } else {
            return ResolveRecursive(TYPath(tokenizer.GetInput()), context);
        }
    }

    TResolveResult ResolveSelf(const TYPath& path, const IYPathServiceContextPtr& context) override
    {
        // TODO(aleksandra-zh): Maybe support ExecutePlugin on master as well.
        const auto& method = context->GetMethod();
        if (method == "Get" ||
            method == "List" ||
            method == "Exists" ||
            method == "Set")
        {
            ValidateRemoteAccess(GetRequiredPermission(context));
            return TResolveResultThere{GetService(), path};
        }

        return TBase::ResolveSelf(path, context);
    }

    TResolveResult ResolveRecursive(const TYPath& path, const IYPathServiceContextPtr& context) override
    {
        ValidateRemoteAccess(GetRequiredPermission(context));
        auto service = GetService();
        NYPath::TTokenizer tokenizer(path);
        switch (tokenizer.Advance()) {
            case NYPath::ETokenType::EndOfStream:
            case NYPath::ETokenType::Slash:
                return TResolveResultThere{std::move(service), path};
            default:
                return TResolveResultThere{std::move(service), "/" + path};
        }
    }

    void ListSystemAttributes(std::vector<TAttributeDescriptor>* descriptors) override
    {
        TBase::ListSystemAttributes(descriptors);

        descriptors->push_back(EInternedAttributeKey::PluginType);
        descriptors->push_back(EInternedAttributeKey::PluginId);
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::State)
            .SetWritable(true));
        descriptors->push_back(EInternedAttributeKey::OngoingEventId);
        descriptors->push_back(TAttributeDescriptor(EInternedAttributeKey::RemoteAddressOverride)
            .SetPresent(static_cast<bool>(GetThisImpl()->RemoteAddressOverride()))
            .SetWritable(true)
            .SetWritePermission(EPermission::Administer)
            .SetRemovable(true));
    }

    bool DoInvoke(const IYPathServiceContextPtr& context) override
    {
        if (Transaction_) {
            THROW_ERROR_EXCEPTION("Plugin nodes do not support transactions");
        }

        ValidateBrokenNodeAccess(GetRequestTargetYPath(context->RequestHeader()), context);

        DISPATCH_YPATH_SERVICE_METHOD(Locate);
        return TBase::DoInvoke(context);
    }

    DECLARE_YPATH_SERVICE_METHOD(NPlugin::NProto, Locate)
    {
        auto permission = FromProto<EPermission>(request->permission());

        const auto& targetPath = GetRequestTargetYPath(context->RequestHeader());
        TStringBuf suffix(targetPath);
        suffix.SkipPrefix("&");
        suffix.SkipPrefix("/");
        context->AnnotateRequest()
            .With("UnresolvedSuffix", suffix)
            .With("User", context->GetAuthenticationIdentity().User)
            .With("Permission", permission);

        ValidateRemoteAccess(permission);
        ValidateActive(GetThisImpl());

        auto pluginConfig = GetPluginTypeConfigOrThrow(Bootstrap_, GetThisImpl()->GetPluginType());
        auto remoteAddress = GetThisImpl()->RemoteAddressOverride();
        if (!remoteAddress) {
            remoteAddress = ConvertToYsonString(pluginConfig->RemoteAddress);
        }

        ToProto(response->mutable_node_id(), GetId());
        ToProto(response->mutable_plugin_id(), GetThisImpl()->GetPluginId());
        response->set_remote_address(remoteAddress.ToString());
        response->set_unresolved_suffix(std::string(suffix));
        context->Reply();
    }

    bool GetBuiltinAttribute(TInternedAttributeKey key, IYsonConsumer* consumer) override
    {
        switch (key) {
            case EInternedAttributeKey::PluginId:
                BuildYsonFluently(consumer)
                    .Value(GetThisImpl()->GetPluginId());
                return true;

            case EInternedAttributeKey::PluginType:
                BuildYsonFluently(consumer)
                    .Value(GetThisImpl()->GetPluginType());
                return true;

            case EInternedAttributeKey::State:
                BuildYsonFluently(consumer)
                    .Value(GetTrunkNode()->As<TPluginNode>()->GetPluginState());
                return true;

            case EInternedAttributeKey::OngoingEventId:
                BuildYsonFluently(consumer)
                    .Value(GetThisImpl()->GetOngoingEventId());
                return true;

            case EInternedAttributeKey::RemoteAddressOverride:
                if (const auto& remoteAddress = GetThisImpl()->RemoteAddressOverride()) {
                    BuildYsonFluently(consumer)
                        .Value(remoteAddress);
                    return true;
                }
                return false;

            default:
                break;
        }

        return TBase::GetBuiltinAttribute(key, consumer);
    }

    IYPathServicePtr GetService()
    {
        return CreateService(
            Bootstrap_,
            GetId(),
            GetThisImpl()->GetPluginType(),
            GetThisImpl()->GetPluginId(),
            GetThisImpl()->RemoteAddressOverride(),
            CustomAttributes());
    }

    bool SetBuiltinAttribute(TInternedAttributeKey key, const TYsonString& value, bool force) override
    {
        if (key == EInternedAttributeKey::ExpirationTime || key == EInternedAttributeKey::ExpirationTimeout) {
            THROW_ERROR_EXCEPTION("Attribute %Qv is not supported for plugin nodes", key.Unintern());
        }

        if (key == EInternedAttributeKey::State) {
            NSecurityServer::ValidateSuperuserOnAttributeModification(Bootstrap_->GetSecurityManager(), key.Unintern());
            ValidateNoTransaction();

            auto* node = GetThisImpl();
            auto newState = ConvertTo<EPluginState>(value);
            if (node->GetPluginState() != EPluginState::Broken || newState != EPluginState::Active) {
                THROW_ERROR_EXCEPTION("Plugin state can only be changed from \"broken\" to \"active\"")
                    .With("state", node->GetPluginState())
                    .With("new_state", newState);
            }

            // TODO(aleksandra-zh): Allow fixing broken nodes in a better way.
            // Plugins are nontransactional, and the normal lock path rejects broken nodes.
            node->SetPluginState(newState);
            SetModified(EModificationType::Attributes);
            return true;
        }

        if (key == EInternedAttributeKey::RemoteAddressOverride) {
            try {
                New<TPluginTypeConfig>()->GetChannelConfig(ConvertToNode(value));
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Invalid \"remote_address_override\" attribute")
                    .With(ex);
            }

            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            LockThisImpl(lockRequest)->RemoteAddressOverride() = value;
            SetModified(EModificationType::Attributes);
            return true;
        }

        return TBase::SetBuiltinAttribute(key, value, force);
    }

    bool RemoveBuiltinAttribute(TInternedAttributeKey key) override
    {
        if (key == EInternedAttributeKey::RemoteAddressOverride) {
            auto lockRequest = TLockRequest::MakeSharedAttribute(key.Unintern());
            LockThisImpl(lockRequest)->RemoteAddressOverride() = {};
            SetModified(EModificationType::Attributes);
            return true;
        }

        return TBase::RemoveBuiltinAttribute(key);
    }
};

////////////////////////////////////////////////////////////////////////////////

ICypressNodeProxyPtr CreatePluginNodeProxy(
    TBootstrap* bootstrap,
    TObjectTypeMetadata* metadata,
    TTransaction* transaction,
    TPluginNode* trunkNode)
{
    return New<TPluginNodeProxy>(bootstrap, metadata, transaction, trunkNode);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
