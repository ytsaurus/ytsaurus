#include "plugin_manager.h"

#include "config.h"
#include "plugin_node.h"

#include <yt/yt/server/master/plugin_server/proto/plugin_manager.pb.h>

#include <yt/yt/server/master/cell_master/automaton.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>

#include <yt/yt/server/master/object_server/object_manager.h>

#include <yt/yt/server/lib/hydra/mutation.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>

#include <yt/yt/library/plugin/plugin_node_descriptor.h>
#include <yt/yt/library/plugin/plugin_service_proxy.h>

#include <yt/yt/library/profiling/producer.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/phoenix/type_def.h>

#include <yt/yt/core/rpc/balancing_channel.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_service.h>

#include <deque>
#include <ranges>

namespace NYT::NPluginServer {

using namespace NCellMaster;
using namespace NConcurrency;
using namespace NCypressServer;
using namespace NHydra;
using namespace NObjectClient;
using namespace NPlugin;
using namespace NProfiling;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

const auto Logger = NLogging::TLogger("PluginServer");

////////////////////////////////////////////////////////////////////////////////

class TPluginManager
    : public IPluginManager
    , public TMasterAutomatonPart
{
public:
    explicit TPluginManager(TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, EAutomatonThreadQueue::PluginManager)
    {
        RegisterLoader(
            "PluginManager",
            BIND_NO_PROPAGATE(&TPluginManager::Load, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "PluginManager",
            BIND_NO_PROPAGATE(&TPluginManager::Save, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TPluginManager::HydraRecordPluginEventResult, Unretained(this)));
    }

    void Initialize() override
    {
        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeValidateConfigChanged(
            BIND_NO_PROPAGATE(&TPluginManager::OnValidateConfigChanged, MakeWeak(this)));
        configManager->SubscribeConfigChanged(
            BIND_NO_PROPAGATE(&TPluginManager::OnDynamicConfigChanged, MakeWeak(this)));

        TProfiler("/plugin_server").AddProducer("", BufferedProducer_);

        ProfilingExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::Periodic),
            BIND(&TPluginManager::OnProfiling, MakeWeak(this)),
            TDynamicPluginManagerConfig::DefaultProfilingPeriod);
        ProfilingExecutor_->Start();
    }

    void EnqueueEvent(
        TPluginNode* node,
        EPluginEventType type,
        std::optional<TPluginNodeDescriptor> sourceDescriptor) override
    {
        YT_VERIFY(HasMutationContext());
        YT_VERIFY(node->IsTrunk());

        YT_VERIFY(sourceDescriptor.has_value() ==
            (type == EPluginEventType::Copy || type == EPluginEventType::Move));
        YT_VERIFY(node->GetPluginId());

        if (type == EPluginEventType::Remove && node->GetOngoingEventId()) {
            // Moving unlinks the old Cypress node after enqueueing Move.
            // That event owns both bindings; no separate Remove is needed.
            const auto& event = GetPendingEvent(node);
            YT_VERIFY(event.Type == EPluginEventType::Move);
            YT_VERIFY(event.SourceDescriptor && event.SourceDescriptor->NodeId == node->GetId());
            YT_VERIFY(event.EnqueueMutationSequenceNumber == GetCurrentMutationContext()->GetSequenceNumber());
            return;
        }

        YT_VERIFY(!node->GetOngoingEventId());
        if (type == EPluginEventType::Remove) {
            YT_VERIFY(node->GetPluginState() == EPluginState::Active);
        }

        auto sequenceNumber = NextSequenceNumber_++;
        const auto& objectManager = Bootstrap_->GetObjectManager();
        if (sourceDescriptor) {
            YT_VERIFY(sourceDescriptor->NodeId);
            YT_VERIFY(sourceDescriptor->PluginId);
            YT_VERIFY(!sourceDescriptor->PathToPlugin.empty());

            auto* sourceNode = Bootstrap_->GetCypressManager()->GetNodeOrThrow(TVersionedNodeId(sourceDescriptor->NodeId))->As<TPluginNode>();
            YT_VERIFY(sourceNode->GetPluginState() == EPluginState::Active);
            YT_VERIFY(!sourceNode->GetOngoingEventId());
            sourceNode->SetOngoingEventId(sequenceNumber);
            if (type == EPluginEventType::Move) {
                sourceNode->SetPluginState(EPluginState::BeingRemoved);
            }
            objectManager->RefObject(sourceNode);
        }

        node->SetOngoingEventId(sequenceNumber);
        node->SetPluginState(type == EPluginEventType::Remove
            ? EPluginState::BeingRemoved
            : EPluginState::BeingCreated);

        // Keep both participants alive until acknowledgment, including a moved
        // source that is no longer reachable in Cypress.
        objectManager->RefObject(node);
        EventQueue_.push_back(TPluginEvent{
            .SequenceNumber = sequenceNumber,
            .Type = type,
            .Descriptor = {
                .NodeId = node->GetId(),
                .PluginId = node->GetPluginId(),
                // Clone destinations are not attached yet; OnNodeReachable fills their path.
                // Capture removal paths before the node is unlinked, so retries keep the same descriptor.
                .PathToPlugin = sourceDescriptor
                    ? NYPath::TYPath{}
                    : Bootstrap_->GetCypressManager()->GetNodePath(node, /*transaction*/ nullptr),
            },
            .SourceDescriptor = std::move(sourceDescriptor),
            .EnqueueMutationSequenceNumber = GetCurrentMutationContext()->GetSequenceNumber(),
        });

        YT_TLOG_DEBUG("Plugin event enqueued")
            .With("NodeId", node->GetId())
            .With("Type", type)
            .With("SequenceNumber", sequenceNumber);
    }

    void OnNodeCreated(TPluginNode* node) override
    {
        YT_VERIFY(HasMutationContext());
        YT_VERIFY(node->IsTrunk());
        YT_VERIFY(!node->GetPluginType().empty());

        ++PluginTypeToNodeCount_[node->GetPluginType()];
    }

    void OnNodeDestroyed(TPluginNode* node) override
    {
        YT_VERIFY(HasMutationContext());
        YT_VERIFY(node->IsTrunk());

        auto it = PluginTypeToNodeCount_.find(node->GetPluginType());
        YT_VERIFY(it != PluginTypeToNodeCount_.end());
        YT_VERIFY(it->second > 0);
        if (--it->second == 0) {
            PluginTypeToNodeCount_.erase(it);
        }
    }

    void OnNodeReachable(TPluginNode* node) override
    {
        YT_VERIFY(HasMutationContext());
        YT_VERIFY(node->IsTrunk());
        YT_VERIFY(node->GetReachable());

        if (node->GetOngoingEventId()) {
            auto& event = EventQueue_[GetPendingEventIndex(node)];
            YT_VERIFY(event.Descriptor.NodeId == node->GetId());
            YT_VERIFY(event.Type == EPluginEventType::Copy || event.Type == EPluginEventType::Move);
            YT_VERIFY(event.EnqueueMutationSequenceNumber == GetCurrentMutationContext()->GetSequenceNumber());
            YT_VERIFY(event.Descriptor.PathToPlugin.empty());
            // TODO(aleksandra-zh): we do not know dst path in DoClone.
            event.Descriptor.PathToPlugin = Bootstrap_->GetCypressManager()->GetNodePath(node, /*transaction*/ nullptr);
        } else {
            EnqueueEvent(
                node,
                EPluginEventType::Create,
                /*sourceDescriptor*/ std::nullopt);
        }
    }

    void RollbackLastClone(TPluginNode* node) override
    {
        YT_VERIFY(HasMutationContext());
        YT_VERIFY(node->IsTrunk());
        YT_VERIFY(!node->GetReachable());

        if (!node->GetOngoingEventId()) {
            return;
        }

        const auto& event = GetPendingEvent(node);
        YT_VERIFY(&event == &EventQueue_.back());
        YT_VERIFY(event.Descriptor.NodeId == node->GetId());
        YT_VERIFY(event.Type == EPluginEventType::Copy || event.Type == EPluginEventType::Move);
        YT_VERIFY(event.EnqueueMutationSequenceNumber == GetCurrentMutationContext()->GetSequenceNumber());
        YT_VERIFY(event.SequenceNumber + 1 == NextSequenceNumber_);
        YT_VERIFY(event.Descriptor.PathToPlugin.empty());

        YT_VERIFY(event.SourceDescriptor);
        auto* sourceNode = Bootstrap_->GetCypressManager()->GetNodeOrThrow(TVersionedNodeId(event.SourceDescriptor->NodeId))->As<TPluginNode>();
        sourceNode->SetPluginState(EPluginState::Active);
        ReleaseEventReferences(event);
        EventQueue_.pop_back();
        --NextSequenceNumber_;
    }

    THashMap<TNodeId, int> GetNodeRefCounters() const override
    {
        THashMap<TNodeId, int> result;
        for (const auto& event : EventQueue_) {
            ++result[event.Descriptor.NodeId];
            if (event.SourceDescriptor) {
                ++result[event.SourceDescriptor->NodeId];
            }
        }
        return result;
    }

    bool IsNodeBeingCloned(TNodeId nodeId) const override
    {
        auto* node = Bootstrap_->GetCypressManager()->GetNodeOrThrow(TVersionedNodeId(nodeId))->As<TPluginNode>();
        if (!node->GetOngoingEventId()) {
            return false;
        }

        const auto& event = GetPendingEvent(node);
        if (!event.SourceDescriptor || event.SourceDescriptor->NodeId != nodeId) {
            return false;
        }

        // A forced copy may replace an ancestor of its source. Protect the source
        // from removal even in the mutation that enqueued Copy.
        if (event.Type != EPluginEventType::Move) {
            return true;
        }

        // Move enqueues its event before unlinking the source.
        // Allow that same mutation to finish.
        if (auto* context = TryGetCurrentMutationContext();
            context && context->GetSequenceNumber() == event.EnqueueMutationSequenceNumber)
        {
            return false;
        }

        return true;
    }

    IYPathServicePtr GetOrchidService() override
    {
        return IYPathService::FromProducer(BIND(&TPluginManager::BuildOrchid, MakeStrong(this)))
            ->Via(Bootstrap_->GetHydraFacade()->GetGuardedAutomatonInvoker(EAutomatonThreadQueue::PluginManager));
    }

private:
    struct TPluginEvent
    {
        i64 SequenceNumber = 0;
        EPluginEventType Type;
        TPluginNodeDescriptor Descriptor;
        std::optional<TPluginNodeDescriptor> SourceDescriptor;
        i64 EnqueueMutationSequenceNumber = 0;
        // Transient; tracked only by the leader.
        i64 ErrorCount = 0;

        using TSaveContext = NCellMaster::TSaveContext;
        using TLoadContext = NCellMaster::TLoadContext;

        PHOENIX_DECLARE_TYPE(TPluginEvent, 0x6c93b21e)
        {
            PHOENIX_REGISTER_FIELD(1, SequenceNumber);
            PHOENIX_REGISTER_FIELD(2, Type);
            PHOENIX_REGISTER_FIELD(3, Descriptor);
            PHOENIX_REGISTER_FIELD(4, SourceDescriptor);
            PHOENIX_REGISTER_FIELD(5, EnqueueMutationSequenceNumber);
        }
    };

    std::deque<TPluginEvent> EventQueue_;
    i64 NextSequenceNumber_ = 0;
    THashMap<std::string, i64> PluginTypeToNodeCount_;

    TPeriodicExecutorPtr EventDeliveryExecutor_;
    bool EventBeingDelivered_ = false;

    const TBufferedProducerPtr BufferedProducer_ = New<TBufferedProducer>();
    TPeriodicExecutorPtr ProfilingExecutor_;

    // TODO(aleksandra-zh): I don't like these helpers that much, but that'll do for now.
    i64 GetPendingEventIndex(const TPluginNode* node) const
    {
        auto sequenceNumber = node->GetOngoingEventId();
        YT_VERIFY(sequenceNumber && !EventQueue_.empty());

        auto index = *sequenceNumber - EventQueue_.front().SequenceNumber;
        YT_VERIFY(index >= 0 && index < std::ssize(EventQueue_));
        YT_VERIFY(EventQueue_[index].SequenceNumber == *sequenceNumber);
        return index;
    }

    const TPluginEvent& GetPendingEvent(const TPluginNode* node) const
    {
        return EventQueue_[GetPendingEventIndex(node)];
    }

    void ReleaseEventReferences(const TPluginEvent& event)
    {
        auto releaseNode = [&] (TNodeId nodeId) {
            auto* node = Bootstrap_->GetCypressManager()->GetNodeOrThrow(TVersionedNodeId(nodeId))->As<TPluginNode>();
            YT_VERIFY(node->GetOngoingEventId() == event.SequenceNumber);
            node->SetOngoingEventId(std::nullopt);
            Bootstrap_->GetObjectManager()->UnrefObject(node);
        };
        releaseNode(event.Descriptor.NodeId);
        if (event.SourceDescriptor) {
            releaseNode(event.SourceDescriptor->NodeId);
        }
    }

    void DequeueEvent()
    {
        ReleaseEventReferences(EventQueue_.front());
        EventQueue_.pop_front();
    }

    const TDynamicPluginManagerConfigPtr& GetDynamicConfig() const
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->PluginManager;
    }

    void BuildOrchid(IYsonConsumer* consumer) const
    {
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("pending_event_count").Value(EventQueue_.size())
                .Item("plugin_counts").Value(PluginTypeToNodeCount_)
                .Item("events").DoListFor(EventQueue_ | std::views::take(100), [] (TFluentList fluent, const TPluginEvent& event) {
                    fluent.Item().BeginMap()
                        .Item("sequence_number").Value(event.SequenceNumber)
                        .Item("node_id").Value(event.Descriptor.NodeId)
                        .Item("plugin_id").Value(event.Descriptor.PluginId)
                        .Item("type").Value(event.Type)
                        .Item("error_count").Value(event.ErrorCount)
                        .DoIf(event.SourceDescriptor.has_value(), [&] (TFluentMap fluent) {
                            fluent
                                .Item("source_node_id").Value(event.SourceDescriptor->NodeId)
                                .Item("source_plugin_id").Value(event.SourceDescriptor->PluginId)
                                .Item("source_path").Value(event.SourceDescriptor->PathToPlugin)
                                .Item("destination_path").Value(event.Descriptor.PathToPlugin);
                        })
                    .EndMap();
                })
            .EndMap();
    }

    void OnProfiling()
    {
        if (!IsLeader()) {
            BufferedProducer_->SetEnabled(false);
            return;
        }

        BufferedProducer_->SetEnabled(true);

        TSensorBuffer buffer;
        buffer.AddGauge("/event_queue_size", EventQueue_.size());

        auto pluginCounts = PluginTypeToNodeCount_;
        for (const auto& [pluginType, _] : GetDynamicConfig()->RegisteredPluginTypes) {
            pluginCounts.try_emplace(pluginType, 0);
        }
        for (const auto& [pluginType, count] : pluginCounts) {
            TWithTagGuard tagGuard(&buffer, "plugin_type", pluginType);
            buffer.AddGauge("/plugin_count", count);
        }

        BufferedProducer_->Update(std::move(buffer));
    }

    void OnLeaderActive() override
    {
        TMasterAutomatonPart::OnLeaderActive();

        EventBeingDelivered_ = false;

        for (auto& event : EventQueue_) {
            event.ErrorCount = 0;
        }

        EventDeliveryExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::PluginManager),
            BIND(&TPluginManager::OnDeliverEvent, MakeWeak(this)),
            GetDynamicConfig()->EventDeliveryPeriod);
        EventDeliveryExecutor_->Start();
    }

    void OnStopLeading() override
    {
        TMasterAutomatonPart::OnStopLeading();

        if (EventDeliveryExecutor_) {
            YT_UNUSED_FUTURE(EventDeliveryExecutor_->Stop());
            EventDeliveryExecutor_.Reset();
        }
    }

    void OnValidateConfigChanged(TDynamicClusterConfigPtr newConfig)
    {
        // TODO(aleksandra-zh): Validating only primary for now, but there is no portal support yet.
        if (Bootstrap_->GetMulticellManager()->IsSecondaryMaster()) {
            return;
        }

        const auto& registeredTypes = newConfig->PluginManager->RegisteredPluginTypes;
        for (const auto& [pluginType, count] : PluginTypeToNodeCount_) {
            if (count > 0 && !registeredTypes.contains(pluginType)) {
                THROW_ERROR_EXCEPTION("Cannot unregister plugin type %Qv while plugin nodes of this type exist", pluginType)
                    .With("plugin_type", pluginType)
                    .With("plugin_count", count);
            }
        }
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr /*oldConfig*/)
    {
        ProfilingExecutor_->SetPeriod(GetDynamicConfig()->ProfilingPeriod);

        if (EventDeliveryExecutor_) {
            EventDeliveryExecutor_->SetPeriod(GetDynamicConfig()->EventDeliveryPeriod);
        }
    }

    // TODO(aleksandra-zh): Batching.
    void OnDeliverEvent()
    {
        if (!GetDynamicConfig()->EnableEventDelivery || EventQueue_.empty() || EventBeingDelivered_) {
            return;
        }

        EventBeingDelivered_ = true;

        // TODO(aleksandra-zh): We can do better.
        auto event = EventQueue_.front();
        TFuture<void> response;
        try {
            auto* node = Bootstrap_->GetCypressManager()->GetNodeOrThrow(TVersionedNodeId(event.Descriptor.NodeId))->As<TPluginNode>();
            const auto& registeredTypes = GetDynamicConfig()->RegisteredPluginTypes;
            auto it = registeredTypes.find(node->GetPluginType());
            if (it == registeredTypes.end()) {
                THROW_ERROR_EXCEPTION("Plugin type %Qv is not registered", node->GetPluginType());
            }

            const auto& remoteAddressOverrideYson = node->RemoteAddressOverride();
            auto remoteAddressOverride = remoteAddressOverrideYson ? ConvertToNode(remoteAddressOverrideYson) : nullptr;
            auto channel = NRpc::CreateBalancingChannel(
                it->second->GetChannelConfig(remoteAddressOverride),
                Bootstrap_->GetNodeChannelFactory(),
                Format("Plugin@%v", node->GetPluginType()),
                ConvertToAttributes(BuildYsonStringFluently()
                    .BeginMap()
                        .Item("plugin").Value(true)
                        .Item("plugin_type").Value(node->GetPluginType())
                    .EndMap()));
            TPluginServiceProxy proxy(std::move(channel));
            proxy.SetDefaultTimeout(GetDynamicConfig()->EventDeliveryTimeout);

            switch (event.Type) {
                case EPluginEventType::Create: {
                    auto request = proxy.Create();
                    ToProto(request->mutable_plugin_descriptor(), event.Descriptor);
                    response = request->Invoke().AsVoid();
                    break;
                }
                case EPluginEventType::Remove: {
                    auto request = proxy.Remove();
                    ToProto(request->mutable_plugin_descriptor(), event.Descriptor);
                    response = request->Invoke().AsVoid();
                    break;
                }
                case EPluginEventType::Copy: {
                    YT_VERIFY(event.SourceDescriptor);
                    auto request = proxy.Copy();
                    ToProto(request->mutable_src_plugin_descriptor(), *event.SourceDescriptor);
                    ToProto(request->mutable_dst_plugin_descriptor(), event.Descriptor);
                    response = request->Invoke().AsVoid();
                    break;
                }
                case EPluginEventType::Move: {
                    YT_VERIFY(event.SourceDescriptor);
                    auto request = proxy.Move();
                    ToProto(request->mutable_src_plugin_descriptor(), *event.SourceDescriptor);
                    ToProto(request->mutable_dst_plugin_descriptor(), event.Descriptor);
                    response = request->Invoke().AsVoid();
                    break;
                }
                default:
                    YT_ABORT();
            }
        } catch (const std::exception& ex) {
            response = MakeFuture<void>(TError(ex));
        }

        response.Subscribe(
            BIND(&TPluginManager::OnEventDelivered, MakeWeak(this), std::move(event))
                .Via(Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::PluginManager)));
    }

    void OnEventDelivered(const TPluginEvent& event, const TError& error)
    {
        if (EventQueue_.empty() ||
            EventQueue_.front().SequenceNumber != event.SequenceNumber ||
            EventQueue_.front().Descriptor.NodeId != event.Descriptor.NodeId ||
            EventQueue_.front().Type != event.Type)
        {
            EventBeingDelivered_ = false;
            return;
        }

        auto& currentEvent = EventQueue_.front();
        if (!error.IsOK()) {
            ++currentEvent.ErrorCount;
            if (currentEvent.ErrorCount <= GetDynamicConfig()->MaxEventErrorCount) {
                YT_TLOG_DEBUG("Plugin event delivery failed; will retry")
                    .With("NodeId", event.Descriptor.NodeId)
                    .With("Type", event.Type)
                    .With("ErrorCount", currentEvent.ErrorCount)
                    .With(error);
                EventBeingDelivered_ = false;
                return;
            }
        }

        NProto::TReqRecordPluginEventResult request;
        request.set_sequence_number(event.SequenceNumber);
        ToProto(request.mutable_node_id(), event.Descriptor.NodeId);
        request.set_event_type(ToProto(event.Type));
        request.set_error_count(currentEvent.ErrorCount);
        ToProto(request.mutable_error(), error);

        // Keep delivery in progress until the result mutation finishes, so the
        // periodic callback cannot resend an event whose result is being committed.
        CreateMutation(Bootstrap_->GetHydraFacade()->GetHydraManager(), request)
            ->CommitAndLog(Logger())
            .Subscribe(BIND([this, this_ = MakeStrong(this)] (const TErrorOr<TMutationResponse>& result) {
                if (!result.IsOK()) {
                    // A rejected commit does not run the mutation handler; allow delivery to retry.
                    EventBeingDelivered_ = false;
                }
            }).Via(Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::PluginManager)));
    }

    void HydraRecordPluginEventResult(NProto::TReqRecordPluginEventResult* request)
    {
        EventBeingDelivered_ = false;

        if (EventQueue_.empty()) {
            return;
        }

        const auto& event = EventQueue_.front();
        if (event.SequenceNumber != request->sequence_number() ||
            event.Descriptor.NodeId != FromProto<TNodeId>(request->node_id()) ||
            event.Type != FromProto<EPluginEventType>(request->event_type()))
        {
            // A stale result must not consume another event.
            YT_TLOG_DEBUG("Ignoring stale plugin event result")
                .With("SequenceNumber", request->sequence_number())
                .With("NodeId", FromProto<TNodeId>(request->node_id()))
                .With("EventType", FromProto<EPluginEventType>(request->event_type()))
                .With("ExpectedSequenceNumber", event.SequenceNumber)
                .With("ExpectedNodeId", event.Descriptor.NodeId)
                .With("ExpectedEventType", event.Type);
            return;
        }

        auto error = FromProto<TError>(request->error());
        if (error.IsOK()) {
            auto* node = Bootstrap_->GetCypressManager()->GetNodeOrThrow(TVersionedNodeId(event.Descriptor.NodeId))->As<TPluginNode>();
            if (event.Type != EPluginEventType::Remove && node->GetPluginState() == EPluginState::BeingCreated) {
                node->SetPluginState(EPluginState::Active);
            }

            YT_TLOG_DEBUG("Plugin event acknowledged")
                .With("NodeId", event.Descriptor.NodeId)
                .With("EventType", event.Type);

            DequeueEvent();
            return;
        }

        // The limit may have increased while the mutation was being committed.
        if (request->error_count() <= GetDynamicConfig()->MaxEventErrorCount) {
            return;
        }

        auto markBroken = [&] (TNodeId nodeId) {
            auto* node = Bootstrap_->GetCypressManager()->GetNodeOrThrow(TVersionedNodeId(nodeId))->As<TPluginNode>();
            YT_VERIFY(node->GetPluginState() != EPluginState::Broken);
            node->SetPluginState(EPluginState::Broken);
        };
        markBroken(event.Descriptor.NodeId);
        if (event.Type == EPluginEventType::Move) {
            // Both Cypress bindings refer to the same plugin instance.
            YT_VERIFY(event.SourceDescriptor);
            markBroken(event.SourceDescriptor->NodeId);
        }

        YT_TLOG_ALERT("Plugin event error limit exceeded; marking plugin broken and dropping event")
            .With("SequenceNumber", event.SequenceNumber)
            .With("NodeId", event.Descriptor.NodeId)
            .With("PluginId", event.Descriptor.PluginId)
            .With("Type", event.Type)
            .With("ErrorCount", request->error_count())
            .With("MaxEventErrorCount", GetDynamicConfig()->MaxEventErrorCount)
            .With(error);

        // Releasing the event's references may destroy an unlinked broken node
        // after a failed removal or move; this is intentional.
        // TODO(aleksandra-zh): Maybe keep these failed events for later recovery.
        DequeueEvent();
    }

    void Clear() override
    {
        TMasterAutomatonPart::Clear();

        EventQueue_.clear();
        NextSequenceNumber_ = 0;
        PluginTypeToNodeCount_.clear();
    }

    void Save(NCellMaster::TSaveContext& context) const
    {
        using NYT::Save;
        Save(context, EventQueue_);
        Save(context, NextSequenceNumber_);
        Save(context, PluginTypeToNodeCount_);
    }

    void Load(NCellMaster::TLoadContext& context)
    {
        using NYT::Load;
        Load(context, EventQueue_);
        Load(context, NextSequenceNumber_);
        Load(context, PluginTypeToNodeCount_);
    }
};

PHOENIX_DEFINE_TYPE(TPluginManager::TPluginEvent);

////////////////////////////////////////////////////////////////////////////////

IPluginManagerPtr CreatePluginManager(TBootstrap* bootstrap)
{
    return New<TPluginManager>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
