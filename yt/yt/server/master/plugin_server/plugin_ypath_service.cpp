#include "plugin_ypath_service.h"

#include "helpers.h"
#include "plugin_node.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>

#include <yt/yt/server/lib/hydra/hydra_manager.h>
#include <yt/yt/server/lib/hydra/mutation.h>
#include <yt/yt/server/lib/hydra/persistent_response_keeper.h>

#include <yt/yt/ytlib/object_client/proto/object_ypath.pb.h>

#include <yt/yt/library/plugin/plugin_service_proxy.h>

#include <yt/yt/core/rpc/authentication_identity.h>
#include <yt/yt/core/rpc/helpers.h>
#include <yt/yt/core/rpc/message.h>

#include <yt/yt/core/ytree/ypath_detail.h>

namespace NYT::NPluginServer {

using namespace NCellMaster;
using namespace NCypressClient;
using namespace NHydra;
using namespace NRpc;
using namespace NYPath;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

class TPluginYPathService
    : public IYPathService
{
public:
    TPluginYPathService(TBootstrap* bootstrap, TNodeId nodeId, TPluginYPathServiceOptions options)
        : Bootstrap_(bootstrap)
        , NodeId_(nodeId)
        , Options_(std::move(options))
    { }

    TResolveResult Resolve(const TYPath& path, const IYPathServiceContextPtr& /*context*/) override
    {
        return TResolveResultHere{path};
    }

    // There are a lot of things inside that look really dangerous (if we are in mutation),
    // but since this whole function is transient, we should be ok.

    // TODO(aleksandra-zh): Do not schedule mutation at all for plugin "mutating" requests.
    void Invoke(const IYPathServiceContextPtr& context) override
    {
        context->AnnotateRequest();
        auto* mutationContext = TryGetCurrentMutationContext();
        if (mutationContext) {
            // External writes are completed asynchronously and deduplicated by the plugin.
            mutationContext->SetResponseKeeperSuppressed(true);
        }
        // This especially looks wild.
        const auto& hydraFacade = Bootstrap_->GetHydraFacade();
        if (IsRequestMutating(context->RequestHeader()) &&
            !hydraFacade->GetHydraManager()->IsActiveLeader())
        {
            return;
        }

        auto mutationId = mutationContext ? mutationContext->Request().MutationId : NullMutationId;
        if (mutationId) {
            // Complete duplicate master requests when the typed YPath response is ready,
            // including failures during deserialization.
            context->GetAsyncResponseMessage().Subscribe(BIND(
                &TPluginYPathService::OnResponse,
                MakeStrong(this),
                mutationId).Via(hydraFacade->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ObjectService)));
        }

        try {
            auto* node = Bootstrap_->GetCypressManager()->GetNodeOrThrow(TVersionedNodeId(NodeId_))->As<TPluginNode>();
            ValidateNotBroken(node);
            if (IsRequestMutating(context->RequestHeader())) {
                ValidateActive(node);
            }

            if (mutationContext) {
                // TODO(aleksandra-zh): Races with move. Also account user time in this.
                hydraFacade->GetEpochAutomatonInvoker(EAutomatonThreadQueue::ObjectService)->Invoke(BIND(
                    &TPluginYPathService::InvokeRequest,
                    MakeStrong(this),
                    context));
            } else {
                InvokeRequest(context);
            }
        } catch (const std::exception& ex) {
            context->Reply(TError(ex));
        }
    }

    void DoWriteAttributesFragment(
        NYson::IAsyncYsonConsumer* /*consumer*/,
        const TAttributeFilter& /*filter*/,
        bool /*stable*/) override
    { }

    bool ShouldHideAttributes() override
    {
        return true;
    }

private:
    TBootstrap* const Bootstrap_;
    const TNodeId NodeId_;
    const TPluginYPathServiceOptions Options_;

    void InvokeRequest(const IYPathServiceContextPtr& context)
    {
        YT_VERIFY(!HasMutationContext());

        try {
            if (!DoInvoke(context)) {
                THROW_ERROR_EXCEPTION(NRpc::EErrorCode::NoSuchMethod,
                    "Plugin does not support content method %Qv",
                    context->GetMethod());
            }
        } catch (const std::exception& ex) {
            context->Reply(TError(ex));
        }
    }

    bool DoInvoke(const IYPathServiceContextPtr& context)
    {
        DISPATCH_YPATH_SERVICE_METHOD(Get);
        DISPATCH_YPATH_SERVICE_METHOD(List);
        DISPATCH_YPATH_SERVICE_METHOD(Exists);
        DISPATCH_YPATH_SERVICE_METHOD(Set);
        return false;
    }

    template <class TRequest, class TResponse, class TContext, class TSetResponse>
    void ForwardRequest(
        const TIntrusivePtr<TTypedClientRequest<TRequest, TResponse>>& request,
        const TIntrusivePtr<TContext>& context,
        TSetResponse setResponse)
    {
        const auto& header = context->RequestHeader();
        const auto& ypath = header.GetExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);
        if (!ypath.additional_paths().empty()) {
            THROW_ERROR_EXCEPTION("Additional paths are not supported by plugin content methods");
        }

        const auto& prerequisites = header.GetExtension(NObjectClient::NProto::TPrerequisitesExt::prerequisites_ext);
        if (!prerequisites.transactions().empty() || !prerequisites.revisions().empty()) {
            THROW_ERROR_EXCEPTION("Prerequisites are not supported by plugin content methods");
        }

        ToProto(request->mutable_plugin_id(), Options_.PluginId);
        request->set_path(GetRequestTargetYPath(context->RequestHeader()));
        SetAuthenticationIdentity(request, context->GetAuthenticationIdentity());
        request->SetTimeout(std::min(Options_.Timeout, context->GetTimeout().value_or(Options_.Timeout)));
        request->SetMultiplexingBand(EMultiplexingBand::Heavy);
        request->Attachments() = context->Request().Attachments();

        request->Invoke().Subscribe(BIND([
            context,
            setResponse = std::move(setResponse)
        ] (const TErrorOr<typename TResponse::TResult>& responseOrError) {
            if (!responseOrError.IsOK()) {
                context->Reply(TError("Error executing plugin request").With(responseOrError));
                return;
            }
            const auto& response = responseOrError.Value();
            setResponse(&context->Response(), response);
            context->Response().Attachments() = response->Attachments();
            context->Reply();
        }).Via(Bootstrap_->GetHydraFacade()->GetGuardedAutomatonInvoker(EAutomatonThreadQueue::ObjectService)));
    }

    DECLARE_YPATH_SERVICE_METHOD(NYTree::NProto, Get)
    {
        auto req = NPlugin::TPluginServiceProxy(Options_.Channel).Get();
        if (request->has_attributes()) {
            *req->mutable_attributes() = request->attributes();
        }
        if (request->has_limit()) {
            req->set_limit(request->limit());
        }
        if (request->has_options()) {
            *req->mutable_options() = request->options();
        }
        // TODO(aleksandra-zh): Maybe use user limits from master as well.
        const auto& ypath = context->RequestHeader().GetExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);
        if (ypath.has_read_complexity_limits()) {
            *req->mutable_read_complexity_limits() = ypath.read_complexity_limits();
        }
        ForwardRequest(req, context, [] (auto* response, const auto& pluginResponse) {
            response->set_value(pluginResponse->value());
        });
    }

    DECLARE_YPATH_SERVICE_METHOD(NYTree::NProto, List)
    {
        auto req = NPlugin::TPluginServiceProxy(Options_.Channel).List();
        if (request->has_attributes()) {
            *req->mutable_attributes() = request->attributes();
        }
        if (request->has_limit()) {
            req->set_limit(request->limit());
        }
        // TODO(aleksandra-zh): Maybe use user limits from master as well.
        const auto& ypath = context->RequestHeader().GetExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);
        if (ypath.has_read_complexity_limits()) {
            *req->mutable_read_complexity_limits() = ypath.read_complexity_limits();
        }
        ForwardRequest(req, context, [] (auto* response, const auto& pluginResponse) {
            response->set_value(pluginResponse->value());
        });
    }

    DECLARE_YPATH_SERVICE_METHOD(NYTree::NProto, Exists)
    {
        auto req = NPlugin::TPluginServiceProxy(Options_.Channel).Exists();
        ForwardRequest(req, context, [] (auto* response, const auto& pluginResponse) {
            response->set_value(pluginResponse->value());
        });
    }

    DECLARE_YPATH_SERVICE_METHOD(NYTree::NProto, Set)
    {
        if (!IsRequestMutating(context->RequestHeader())) {
            THROW_ERROR_EXCEPTION("Set requires a mutating request");
        }
        auto req = NPlugin::TPluginServiceProxy(Options_.Channel).Set();
        req->set_value(request->value());
        req->set_recursive(request->recursive());
        req->set_force(request->force());
        if (auto mutationId = context->GetMutationId()) {
            ToProto(req->mutable_mutation_id(), mutationId);
        }
        ForwardRequest(req, context, [] (auto* /*response*/, const auto& /*pluginResponse*/) { });
    }

    void OnResponse(TMutationId mutationId, const TErrorOr<TSharedRefArray>& responseOrError)
    {
        auto message = responseOrError.IsOK()
            ? responseOrError.Value()
            : CreateErrorResponseMessage(TError(responseOrError));
        const auto& responseKeeper = Bootstrap_->GetHydraFacade()->GetResponseKeeper();
        if (auto reply = responseKeeper->EndRequest(mutationId, message, /*remember*/ false)) {
            reply();
        }
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

IYPathServicePtr CreatePluginYPathService(
    TBootstrap* bootstrap,
    TNodeId nodeId,
    TPluginYPathServiceOptions options)
{
    return New<TPluginYPathService>(bootstrap, nodeId, std::move(options));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
