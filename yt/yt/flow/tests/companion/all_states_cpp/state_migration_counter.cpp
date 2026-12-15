#include "state_migration_counter.h"

#include <yt/yt/flow/library/cpp/common/runtime_context.h>
#include <yt/yt/flow/library/cpp/common/runtime_init_context.h>

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NFlow::NCompanionTest {

////////////////////////////////////////////////////////////////////////////////

struct TStateMigrationMapState
    : public NYTree::TYsonStruct
{
    i64 Count = 0;

    REGISTER_YSON_STRUCT(TStateMigrationMapState);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("count", &TThis::Count)
            .Default(0);
    }
};

////////////////////////////////////////////////////////////////////////////////

namespace {

void EmitCount(i64 count, const IOutputCollectorPtr& output, const IRuntimeContextPtr& context)
{
    auto builder = context->MakeOutputMessageBuilder();
    builder.Payload().Set<i64>(count, "count");
    output->AddMessage(builder.Finish());
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TStateMigrationCounter::Init(const IRuntimeInitContextPtr& context)
{
    context->InitClient(State_, "count");
}

void TStateMigrationCounter::ProcessMessage(
    const TInputMessageConstPtr& message,
    const IOutputCollectorPtr& output,
    const IRuntimeContextPtr& context)
{
    auto state = State_.GetState(message);
    EmitCount(++*state, output, context);
}

////////////////////////////////////////////////////////////////////////////////

void TStateMigrationMapCounter::Init(const IRuntimeInitContextPtr& context)
{
    context->InitClient(State_, "count");
}

void TStateMigrationMapCounter::ProcessMessage(
    const TInputMessageConstPtr& message,
    const IOutputCollectorPtr& output,
    const IRuntimeContextPtr& context)
{
    auto state = State_.GetState(message);
    EmitCount(++state->Count, output, context);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionTest
