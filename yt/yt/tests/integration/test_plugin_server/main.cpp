#include <yt/yt/library/plugin/plugin_node_descriptor.h>
#include <yt/yt/library/plugin/plugin_service_proxy.h>

#include <yt/yt/library/server_program/config.h>
#include <yt/yt/library/server_program/server_program.h>

#include <yt/yt/core/bus/tcp/config.h>
#include <yt/yt/core/bus/tcp/server.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/rpc/bus/server.h>

#include <yt/yt/core/rpc/authentication_identity.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_client.h>
#include <yt/yt/core/ytree/ypath_detail.h>
#include <yt/yt/core/ytree/ypath_proxy.h>

namespace NYT::NTestPlugin {

////////////////////////////////////////////////////////////////////////////////

struct TConfig
    : public TServerProgramConfig
{
    int RpcPort;
    bool FailFirstCreate;
    bool FailFirstRemove;
    bool FailFirstCopy;
    bool FailFirstMove;

    REGISTER_YSON_STRUCT(TConfig);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("rpc_port", &TThis::RpcPort)
            .InRange(1, 65535);
        registrar.Parameter("fail_first_create", &TThis::FailFirstCreate)
            .Default(false);
        registrar.Parameter("fail_first_remove", &TThis::FailFirstRemove)
            .Default(false);
        registrar.Parameter("fail_first_copy", &TThis::FailFirstCopy)
            .Default(false);
        registrar.Parameter("fail_first_move", &TThis::FailFirstMove)
            .Default(false);
    }
};

////////////////////////////////////////////////////////////////////////////////

std::string GetPluginId(const NRpc::IServiceContextPtr& context, TGuid pluginId)
{
    context->AnnotateRequest(/*flush*/ false)
        .With("PluginId", pluginId);
    if (!pluginId) {
        THROW_ERROR_EXCEPTION("Missing plugin ID");
    }
    return ToString(pluginId);
}

////////////////////////////////////////////////////////////////////////////////

class TPluginService
    : public NRpc::TServiceBase
{
public:
    TPluginService(NYTree::IMapNodePtr root, IInvokerPtr invoker, TIntrusivePtr<TConfig> config)
        : TServiceBase(invoker, NPlugin::TPluginServiceProxy::GetDescriptor(), NLogging::TLogger("TestPlugin"))
        , Root_(std::move(root))
        , Config_(std::move(config))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Create));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Remove));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Copy));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Move));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Execute));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Get));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(List));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Exists));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Set));
    }

private:
    const NYTree::IMapNodePtr Root_;
    const TIntrusivePtr<TConfig> Config_;

    THashSet<std::pair<std::string, NRpc::TMutationId>> AppliedMutations_;
    THashMap<std::pair<std::string, NRpc::TMutationId>, TErrorOr<std::string>> ExecuteResults_;
    THashSet<std::string> CreatedIds_;
    THashSet<std::string> RemovedIds_;
    THashSet<std::string> CopiedIds_;
    THashSet<std::string> MovedIds_;
    // A move changes the Cypress binding, preserving the plugin instance.
    THashMap<std::string, std::string> PluginNodeIds_;
    THashMap<std::string, NYTree::IMapNodePtr> PluginData_;

    NYTree::IMapNodePtr GetOrCreatePluginData(const std::string& pluginId)
    {
        // Reads may arrive before the asynchronous Create event.
        auto [it, inserted] = PluginData_.try_emplace(pluginId);
        if (inserted) {
            it->second = NYTree::BuildYsonNodeFluently().BeginMap().EndMap()->AsMap();
        }
        return it->second;
    }

    NYTree::IYPathServicePtr GetPluginService(const NProto::TGuid& protoPluginId)
    {
        auto root = NYTree::CreateCompositeMapService()->SetOpaque(false);
        root->AddChild("data", GetOrCreatePluginData(ToString(FromProto<TGuid>(protoPluginId))));
        // Keep diagnostics shared so an observer plugin can inspect all requests and events.
        for (const auto& [key, child] : Root_->GetChildren()) {
            root->AddChild(key, child);
        }
        return root;
    }

    NYTree::INodePtr RecordRequest(
        const NRpc::IServiceContextPtr& context,
        const NProto::TGuid& protoPluginId,
        const NYPath::TYPath& path,
        NRpc::TMutationId mutationId = {})
    {
        auto pluginId = GetPluginId(context, FromProto<TGuid>(protoPluginId));
        context->AnnotateRequest()
            .With("Path", path);
        auto record = NYTree::BuildYsonNodeFluently()
            .BeginMap()
                .Item("method").Value(context->GetMethod())
                .Item("path").Value(path)
                .Item("plugin_id").Value(pluginId)
                .Item("user").Value(context->GetAuthenticationIdentity().User)
                .Item("mutation_id").Value(mutationId)
            .EndMap();
        Root_->GetChildOrThrow("requests")->AsList()->AddChild(record);
        auto service = Root_->GetChildOrThrow("service")->AsMap();
        service->RemoveChild("plugin_id");
        service->AddChild("plugin_id", NYTree::ConvertToNode(pluginId));
        return record;
    }

    DECLARE_RPC_SERVICE_METHOD(NPlugin::NProto, Get)
    {
        auto record = RecordRequest(context, request->plugin_id(), request->path());
        auto req = NYTree::TYPathProxy::Get(request->path());
        if (request->has_attributes()) {
            *req->mutable_attributes() = request->attributes();
        }
        if (request->has_limit()) {
            req->set_limit(request->limit());
            record->AsMap()->AddChild("limit", NYTree::ConvertToNode(request->limit()));
        }
        if (request->has_options()) {
            *req->mutable_options() = request->options();
        }
        if (request->has_read_complexity_limits()) {
            *req->Header().MutableExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext)
                ->mutable_read_complexity_limits() = request->read_complexity_limits();
        }
        auto rsp = NYTree::SyncExecuteVerb(GetPluginService(request->plugin_id()), req);
        response->set_value(rsp->value());
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NPlugin::NProto, List)
    {
        auto record = RecordRequest(context, request->plugin_id(), request->path());
        auto req = NYTree::TYPathProxy::List(request->path());
        if (request->has_attributes()) {
            *req->mutable_attributes() = request->attributes();
        }
        if (request->has_limit()) {
            req->set_limit(request->limit());
            record->AsMap()->AddChild("limit", NYTree::ConvertToNode(request->limit()));
        }
        if (request->has_read_complexity_limits()) {
            *req->Header().MutableExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext)
                ->mutable_read_complexity_limits() = request->read_complexity_limits();
        }
        auto rsp = NYTree::SyncExecuteVerb(GetPluginService(request->plugin_id()), req);
        response->set_value(rsp->value());
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NPlugin::NProto, Exists)
    {
        RecordRequest(context, request->plugin_id(), request->path());
        auto rsp = NYTree::SyncExecuteVerb(
            GetPluginService(request->plugin_id()),
            NYTree::TYPathProxy::Exists(request->path()));
        response->set_value(rsp->value());
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NPlugin::NProto, Set)
    {
        auto mutationId = FromProto<NRpc::TMutationId>(request->mutation_id());
        auto record = RecordRequest(context, request->plugin_id(), request->path(), mutationId);
        auto key = std::pair(ToString(FromProto<TGuid>(request->plugin_id())), mutationId);
        if (mutationId && AppliedMutations_.contains(key)) {
            context->Reply();
            return;
        }
        auto req = NYTree::TYPathProxy::Set(request->path());
        req->set_value(request->value());
        req->set_recursive(request->recursive());
        req->set_force(request->force());
        NYTree::SyncExecuteVerb(GetPluginService(request->plugin_id()), req);
        if (mutationId) {
            AppliedMutations_.insert(std::move(key));
        }
        Root_->GetChildOrThrow("mutations")->AsList()->AddChild(NYTree::ConvertToNode(record));
        if (request->path() == "/data/fail_after_apply") {
            context->Reply(TError("Injected write acknowledgment failure"));
            return;
        }
        context->Reply();
    }

    void Record(
        const std::string& list,
        const std::string& verb,
        const NPlugin::TPluginNodeDescriptor& descriptor,
        const NPlugin::TPluginNodeDescriptor* sourceDescriptor = nullptr)
    {
        Root_->GetChildOrThrow(list)->AsList()->AddChild(NYTree::BuildYsonNodeFluently()
            .BeginMap()
                .Item("verb").Value(verb)
                .Item("node_id").Value(descriptor.NodeId)
                .Item("plugin_id").Value(descriptor.PluginId)
                .Item("path_to_plugin").Value(descriptor.PathToPlugin)
                .DoIf(sourceDescriptor, [&] (NYTree::TFluentMap fluent) {
                    fluent
                        .Item("source_node_id").Value(sourceDescriptor->NodeId)
                        .Item("source_plugin_id").Value(sourceDescriptor->PluginId)
                        .Item("source_path").Value(sourceDescriptor->PathToPlugin)
                        .Item("destination_path").Value(descriptor.PathToPlugin);
                })
            .EndMap());
        Root_->RemoveChild("live_plugins");
        Root_->AddChild("live_plugins", NYTree::ConvertToNode(PluginNodeIds_));
    }

    DECLARE_RPC_SERVICE_METHOD(NPlugin::NProto, Execute)
    {
        auto attemptCount = Root_->GetChildOrThrow("execute_attempt_count")->AsInt64();
        attemptCount->SetValue(attemptCount->GetValue() + 1);
        auto pluginId = GetPluginId(context, FromProto<TGuid>(request->plugin_id()));
        auto id = ToString(FromProto<TGuid>(request->node_id()));
        auto mutationId = FromProto<NRpc::TMutationId>(request->mutation_id());
        auto it = PluginNodeIds_.find(pluginId);
        if (it == PluginNodeIds_.end()) {
            THROW_ERROR_EXCEPTION("Plugin does not exist");
        }
        context->AnnotateRequest()
            .With("NodeId", id)
            .With("Path", request->path())
            .With("MutationId", mutationId)
            .With("PayloadSize", request->payload().size());

        if (it->second != id) {
            THROW_ERROR_EXCEPTION("Plugin Cypress binding has changed")
                .With("node_id", id)
                .With("current_node_id", it->second);
        }

        auto reply = [&] (const TErrorOr<std::string>& result) {
            if (result.IsOK()) {
                response->set_payload(result.Value());
            }
            context->Reply(result);
        };
        auto key = std::pair(pluginId, mutationId);
        if (mutationId) {
            auto resultIt = ExecuteResults_.find(key);
            if (resultIt != ExecuteResults_.end()) {
                reply(resultIt->second);
                return;
            }
        }

        Root_->GetChildOrThrow("executions")->AsList()->AddChild(NYTree::BuildYsonNodeFluently()
            .BeginMap()
                .Item("node_id").Value(id)
                .Item("plugin_id").Value(pluginId)
                .Item("path").Value(request->path())
                .Item("user").Value(context->GetAuthenticationIdentity().User)
                .Item("payload").Value(request->payload())
                .Item("mutation_id").Value(mutationId)
            .EndMap());
        TErrorOr<std::string> result(request->payload());
        if (request->path() == "fail") {
            result = TError("Injected Execute failure");
        }
        if (mutationId) {
            ExecuteResults_.emplace(std::move(key), result);
        }
        reply(result);
    }

    DECLARE_RPC_SERVICE_METHOD(NPlugin::NProto, Create)
    {
        auto descriptor = FromProto<NPlugin::TPluginNodeDescriptor>(request->plugin_descriptor());
        auto pluginId = GetPluginId(context, descriptor.PluginId);
        auto id = ToString(descriptor.NodeId);
        context->AnnotateRequest()
            .With("NodeId", id);
        Record("attempts", "create", descriptor);
        auto first = CreatedIds_.insert(id).second;
        if (first) {
            YT_VERIFY(PluginNodeIds_.emplace(pluginId, id).second);
            GetOrCreatePluginData(pluginId);
            Record("events", "create", descriptor);
        }
        // Fail after applying the operation, to exercise idempotent redelivery.
        if (first && Config_->FailFirstCreate) {
            context->Reply(TError("Injected create acknowledgment failure"));
            return;
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NPlugin::NProto, Remove)
    {
        auto descriptor = FromProto<NPlugin::TPluginNodeDescriptor>(request->plugin_descriptor());
        auto pluginId = GetPluginId(context, descriptor.PluginId);
        auto id = ToString(descriptor.NodeId);
        context->AnnotateRequest()
            .With("NodeId", id);
        Record("attempts", "remove", descriptor);
        auto first = RemovedIds_.insert(id).second;
        if (first) {
            auto it = PluginNodeIds_.find(pluginId);
            if (it != PluginNodeIds_.end() && it->second == id) {
                PluginNodeIds_.erase(it);
                PluginData_.erase(pluginId);
            }
            Record("events", "remove", descriptor);
        }
        if (first && Config_->FailFirstRemove) {
            context->Reply(TError("Injected remove acknowledgment failure"));
            return;
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NPlugin::NProto, Copy)
    {
        auto source = FromProto<NPlugin::TPluginNodeDescriptor>(request->src_plugin_descriptor());
        auto destination = FromProto<NPlugin::TPluginNodeDescriptor>(request->dst_plugin_descriptor());
        auto pluginId = GetPluginId(context, destination.PluginId);
        auto sourcePluginId = ToString(source.PluginId);
        auto sourceId = ToString(source.NodeId);
        auto destinationId = ToString(destination.NodeId);
        context->AnnotateRequest()
            .With("SourceNodeId", sourceId)
            .With("DestinationNodeId", destinationId);
        Record("attempts", "copy", destination, &source);
        auto first = !CopiedIds_.contains(destinationId);
        if (first) {
            auto it = PluginNodeIds_.find(sourcePluginId);
            if (it == PluginNodeIds_.end() || it->second != sourceId) {
                context->Reply(TError("Copy source does not exist"));
                return;
            }
            CopiedIds_.insert(destinationId);
            YT_VERIFY(pluginId != sourcePluginId);
            YT_VERIFY(PluginNodeIds_.emplace(pluginId, destinationId).second);
            PluginData_[pluginId] = NYTree::ConvertToNode(GetOrCreatePluginData(sourcePluginId))->AsMap();
            Record("events", "copy", destination, &source);
        }
        if (first && Config_->FailFirstCopy) {
            context->Reply(TError("Injected copy acknowledgment failure"));
            return;
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NPlugin::NProto, Move)
    {
        auto source = FromProto<NPlugin::TPluginNodeDescriptor>(request->src_plugin_descriptor());
        auto destination = FromProto<NPlugin::TPluginNodeDescriptor>(request->dst_plugin_descriptor());
        auto pluginId = GetPluginId(context, destination.PluginId);
        auto sourcePluginId = ToString(source.PluginId);
        auto sourceId = ToString(source.NodeId);
        auto destinationId = ToString(destination.NodeId);
        context->AnnotateRequest()
            .With("SourceNodeId", sourceId)
            .With("DestinationNodeId", destinationId);
        Record("attempts", "move", destination, &source);
        auto first = !MovedIds_.contains(destinationId);
        if (first) {
            auto it = PluginNodeIds_.find(sourcePluginId);
            if (it == PluginNodeIds_.end() || it->second != sourceId) {
                context->Reply(TError("Move source does not exist"));
                return;
            }
            MovedIds_.insert(destinationId);
            YT_VERIFY(pluginId == sourcePluginId);
            it->second = destinationId;
            Record("events", "move", destination, &source);
        }
        if (first && Config_->FailFirstMove) {
            context->Reply(TError("Injected move acknowledgment failure"));
            return;
        }
        context->Reply();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TTestPluginProgram
    : public TServerProgram<TConfig>
{
protected:
    void DoStart() override
    {
        auto busServer = NBus::NTcp::CreateBusServer(
            NBus::NTcp::TBusServerConfig::CreateTcp(GetConfig()->RpcPort));
        auto rpcServer = NRpc::NBus::CreateBusServer(busServer);
        auto queue = New<NConcurrency::TActionQueue>("TestPlugin");
        auto root = NYTree::BuildYsonNodeFluently()
            .BeginMap()
                .Item("service").BeginMap()
                    .Item("name").Value("test_plugin")
                .EndMap()
                .Item("events").BeginList().EndList()
                .Item("attempts").BeginList().EndList()
                .Item("executions").BeginList().EndList()
                .Item("execute_attempt_count").Value(0)
                .Item("requests").BeginList().EndList()
                .Item("mutations").BeginList().EndList()
                .Item("live_plugins").BeginMap().EndMap()
            .EndMap()
            ->AsMap();

        rpcServer->RegisterService(New<TPluginService>(root, queue->GetInvoker(), GetConfig()));
        rpcServer->Start();

        SleepForever();
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTestPlugin

int main(int argc, const char** argv)
{
    return NYT::NTestPlugin::TTestPluginProgram().Run(argc, argv);
}
