#include <yt/yt/flow/library/cpp/common/output_collector.h>
#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/runtime_context.h>
#include <yt/yt/flow/library/cpp/common/runtime_init_context.h>

#include <yt/yt/flow/library/cpp/computation/transform_ordered_source_computation.h>

#include <yt/yt/flow/library/cpp/runner/init.h>
#include <yt/yt/flow/library/cpp/runner/simple_runner_program.h>

#include <fstream>

namespace NYT::NFlow::NFailedMessagesTest {

////////////////////////////////////////////////////////////////////////////////

class TCaptureFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& context) override
    {
        context->InitClient<i64>(SuccessCount_, "success_count");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        if (GetColumnValue<i64>(*message, "value") < 0) {
            auto error = TError("Invalid input value")
                .With("event_id", GetColumnValue<i64>(*message, "event_id"));
            output->AddFailedMessage(message, error);
            output->AddFailedMessage(message, TError("Duplicate capture"));
            return;
        }

        auto count = SuccessCount_.GetState(message->Key);
        ++*count;
        output->AddMessage(context->ConvertToOutputMessage(*message, TStreamId("output")));
    }

private:
    TMutableStateKeyClient<i64> SuccessCount_;
};

YT_FLOW_DEFINE_PROCESS_FUNCTION(TCaptureFunction);

struct TReadDelaySourceParameters
    : public TTransformOrderedSourceComputation::TParameters
{
    std::string ClockTimestampPath;

    REGISTER_YSON_STRUCT(TReadDelaySourceParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("clock_timestamp_path", &TThis::ClockTimestampPath).Default();
    }
};

class TReadDelaySource
    : public TTransformOrderedSourceComputation
{
public:
    using TTransformOrderedSourceComputation::TTransformOrderedSourceComputation;
    YT_FLOW_EXTEND_PARAMETERS(TReadDelaySourceParameters);

    void DoProcessMessage(const TInputMessageConstPtr& message, IOutputCollectorPtr output) override
    {
        auto builder = MakeOutputMessageBuilder(*GetSpec()->OutputStreamIds.begin());
        ui64 timestamp = 1;
        if (!GetParameters()->ClockTimestampPath.empty()) {
            std::ifstream(GetParameters()->ClockTimestampPath) >> timestamp;
            builder.Payload().Set(i64(0), "event_id");
            builder.Payload().Set(ui64(0), "key");
            builder.Payload().Set(i64(0), "value");
        } else {
            auto value = GetColumnValue<i64>(*message, "value");
            if (value < 0) {
                output->AddFailedMessage(message, TError("Delayed capture"));
            }
            timestamp = GetColumnValue<ui64>(*message, "event_timestamp");
            builder.Payload().Set(GetColumnValue<i64>(*message, "event_id"), "event_id");
            builder.Payload().Set(GetColumnValue<ui64>(*message, "key"), "key");
            builder.Payload().Set(value, "value");
        }
        builder.Payload().Set(timestamp, "event_timestamp");
        builder.SetEventTimestamp(TSystemTimestamp(timestamp));
        output->AddMessage(builder.Finish());
    }
};

YT_FLOW_DEFINE_COMPUTATION(TReadDelaySource);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NFailedMessagesTest

int main(int argc, const char** argv)
{
    NYT::NFlow::Initialize(argc, argv);
    return NYT::NFlow::TSimpleRunnerProgram().Run(argc, argv);
}
