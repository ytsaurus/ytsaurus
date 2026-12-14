#include "state_joiner_functions.h"

#include <yt/yt/flow/library/cpp/common/runtime_context.h>
#include <yt/yt/flow/library/cpp/common/runtime_init_context.h>

#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

namespace NYT::NFlow::NStateJoinerTest {

using namespace NYT::NConcurrency;

////////////////////////////////////////////////////////////////////////////////

void TUserTotalState::Register(TRegistrar registrar)
{
    registrar.Parameter("total", &TThis::Total)
        .Default(0);
}

////////////////////////////////////////////////////////////////////////////////

void TAccumulatorFunction::Init(const IRuntimeInitContextPtr& initContext)
{
    initContext->InitClient(TotalClient_, "total");
}

void TAccumulatorFunction::ProcessMessage(
    const TInputMessageConstPtr& message,
    const IOutputCollectorPtr& output,
    const IRuntimeContextPtr& context)
{
    auto state = TotalClient_.GetState(message->Key);
    state->Total += GetColumnValue<i64>(message, "Amount");

    auto builder = context->MakeOutputMessageBuilder();
    builder.Payload().Set<TString>(GetColumnValue<TString>(message, "UserId"), "UserId");
    builder.Payload().Set<ui64>(0, "Bucket");
    output->AddMessage(builder.Finish());
}

////////////////////////////////////////////////////////////////////////////////

void TJoinerFunction::Init(const IRuntimeInitContextPtr& initContext)
{
    initContext->InitClient(TotalJoiner_, "user_total");
}

void TJoinerFunction::Process(
    const IInputContextPtr& input,
    const IOutputCollectorPtr& output,
    const IRuntimeContextPtr& context)
{
    if (!context->GetSpec()->StateJoiners.at("/user_total")->AutoPreload) {
        WaitFor(TotalJoiner_.PreloadKeyStates(input)).ThrowOnError();
    }

    for (const auto& message : input->GetMessages()) {
        auto state = TotalJoiner_.GetState(message);

        auto builder = context->MakeOutputMessageBuilder();
        builder.Payload().Set<TString>(GetColumnValue<TString>(message, "UserId"), "UserId");
        builder.Payload().Set<i64>(state->Total, "Total");
        output->AddMessage(builder.Finish());
    }
}

////////////////////////////////////////////////////////////////////////////////

void TProfileKeeperFunction::Init(const IRuntimeInitContextPtr& initContext)
{
    initContext->InitClient(Profile_, "profile");
}

void TProfileKeeperFunction::ProcessMessage(
    const TInputMessageConstPtr& message,
    const IOutputCollectorPtr& output,
    const IRuntimeContextPtr& context)
{
    *Profile_.GetState(message) = GetColumnValue<std::string>(message, "display_name");

    auto builder = context->MakeOutputMessageBuilder();
    builder.Payload().Set(GetColumnValue<i64>(message, "profile_id"), "profile_id");
    builder.Payload().Set(GetColumnValue<bool>(message, "is_active"), "is_active");
    output->AddMessage(builder.Finish());
}

////////////////////////////////////////////////////////////////////////////////

void TActiveProfileJoinerFunction::Init(const IRuntimeInitContextPtr& initContext)
{
    initContext->InitClient(Profile_, "profile");
    initContext->InitClient(ExportCount_, "export_count", {.AutoPreload = false});
}

void TActiveProfileJoinerFunction::Process(
    const IInputContextPtr& input,
    const IOutputCollectorPtr& output,
    const IRuntimeContextPtr& context)
{
    THashSet<TKey> activeKeys;
    for (const auto& message : input->GetMessages()) {
        if (GetColumnValue<bool>(message, "is_active")) {
            activeKeys.insert(message->Key);
        }
    }

    if (activeKeys.empty()) {
        return;
    }

    auto futurePreload = AllSucceeded<void>({
        Profile_.PreloadKeyStates(activeKeys),
        ExportCount_.PreloadKeyStates(activeKeys),
    });
    WaitFor(futurePreload)
        .ThrowOnError();

    for (const auto& message : input->GetMessages()) {
        if (!GetColumnValue<bool>(message, "is_active")) {
            continue;
        }

        auto builder = context->MakeOutputMessageBuilder();
        builder.Payload().Set(GetColumnValue<i64>(message, "profile_id"), "profile_id");
        builder.Payload().Set(*Profile_.GetState(message), "display_name");
        builder.Payload().Set(++*ExportCount_.GetState(message), "export_count");
        output->AddMessage(builder.Finish());
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NStateJoinerTest
