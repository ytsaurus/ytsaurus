#include "message_tracing_process_function.h"

#include <yt/yt/flow/library/cpp/common/message_trace_context.h>
#include <yt/yt/flow/library/cpp/common/output_collector.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/runtime_context.h>

#include <util/string/strip.h>

namespace NYT::NFlow::NExample {

////////////////////////////////////////////////////////////////////////////////

void TNormalizedTextMessage::Register(TRegistrar registrar)
{
    registrar.Parameter("id", &TThis::Id)
        .Default();
    registrar.Parameter("text", &TThis::Text)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TMessageTracingProcessFunction::ProcessMessage(
    const TInputMessageConstPtr& message,
    const IOutputCollectorPtr& output,
    const IRuntimeContextPtr& context)
{
    const auto w3cTraceParent = GetColumnValue<TStringBuf>(message, "traceparent");
    auto guard = TryCreateMessageTraceContextGuard("NormalizeMessage", w3cTraceParent);

    auto normalized = New<TNormalizedTextMessage>();
    normalized->Id = GetColumnValue<i64>(message, "id");
    {
        NTracing::TChildTraceContextGuard trimGuard("TrimText");
        normalized->Text = std::string(StripString(GetColumnValue<TStringBuf>(message, "text")));
    }

    output->AddMessage(context->ConvertToMessage(normalized));
}

////////////////////////////////////////////////////////////////////////////////

YT_FLOW_DEFINE_YSON_MESSAGE(TNormalizedTextMessage);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TMessageTracingProcessFunction);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NExample
