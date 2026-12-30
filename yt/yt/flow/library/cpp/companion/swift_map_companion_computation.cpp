#include "swift_map_companion_computation.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

TSwiftMapCompanionComputation::TSwiftMapCompanionComputation(
    TComputationContextPtr context,
    TDynamicComputationContextPtr dynamicContext)
    : TCompanionComputationBaseAdapter<TSwiftMapComputation>(std::move(context), std::move(dynamicContext))
{ }

void TSwiftMapCompanionComputation::ValidateSpec(const TComputationSpec& spec, const TSpecValidationContext& /*context*/)
{
    THROW_ERROR_EXCEPTION_UNLESS(spec.TimerStreams.empty(),
        "TSwiftMapCompanionComputation does not support \"timer_streams\"");
    THROW_ERROR_EXCEPTION_UNLESS(spec.KeyVisitorStreams.empty(),
        "TSwiftMapCompanionComputation does not support \"key_visitor_streams\"");

    for (const auto& [name, joinerSpec] : spec.ExternalStateJoiners) {
        THROW_ERROR_EXCEPTION_UNLESS(joinerSpec->AutoPreload, "External state joiner %Qv must enable \"auto_preload\" for TSwiftMapCompanionComputation", name);

        auto visitorDriven = TRegistry::Get()->IsExternalStateJoinerVisitorDriven(joinerSpec->ExternalStateJoinerClassName);

        THROW_ERROR_EXCEPTION_IF(visitorDriven, "External state joiner %Qv uses visitor-driven class %Qv, which requires key visits. TSwiftMapCompanionComputation supports message-driven joiners", name, joinerSpec->ExternalStateJoinerClassName);
    }
}

void TSwiftMapCompanionComputation::DoInit(IJobInitContextPtr initContext)
{
    InitCompanionJob();
    JoinedStateAdapters_ = CreateJoinedStateAdapters(initContext);
}

void TSwiftMapCompanionComputation::AddWatermarks(
    const TCompanionProcessRequestPtr& request,
    const TComputationSpec& spec,
    const TWatermarkStatePtr& watermarkState)
{
    for (const auto& streamId : spec.InputStreamIds) {
        request->Watermarks.push_back(MakeStreamWatermark(watermarkState, streamId));
    }
}

void TSwiftMapCompanionComputation::DoProcess(IInputContextPtr input, IOutputCollectorPtr output)
{
    YT_TLOG_DEBUG("Starting DoProcess")
        .With("MessagesSize", input->GetMessages().size());
    if (input->GetMessages().size() == 0) {
        YT_TLOG_DEBUG("Empty inputs. Returning.");
        return;
    }
    auto request = CreateCompanionRequest<TCompanionProcessRequest>();
    // Messages.
    THashMap<TMessageId, TInputMessageConstPtr> messageMap;
    request->Messages.reserve(input->GetMessages().size());
    for (const auto& message : input->GetMessages()) {
        request->Messages.push_back(message);
        messageMap[message->MessageId] = message;
    }

    AddJoinedExternalStates(request, JoinedStateAdapters_, input);
    AddWatermarks(request, *GetSpec(), GetEpochWatermarkState());

    // Request to Companion.
    auto response = DoProcessWithCompanion(request);

    // Result processing.
    for (auto& group : response->Groups) {
        THROW_ERROR_EXCEPTION_UNLESS(group.Timers.empty(), "Timers are not supported in swift map computation");
        std::vector<TInputMessageConstPtr> groupParents;
        for (const auto& parentId : group.ParentIds) {
            auto it = messageMap.find(parentId);

            THROW_ERROR_EXCEPTION_UNLESS(it != messageMap.end(), "Parent message %v not found", parentId)
                .With("parent_id", parentId);

            groupParents.push_back(it->second);
        }
        auto groupOutput = output->SetParents(groupParents, {}, {});
        for (int index = 0; index < std::ssize(group.Messages); ++index) {
            groupOutput->AddMessage(
                std::move(group.Messages[index]),
                TAddMessageOptions{
                    .Distribute = group.Distribute[index],
                    .MessageIdSuffix = std::move(group.MessageIdSuffixes[index]),
                });
        }
    }

    YT_TLOG_DEBUG("DoProcess finished");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
