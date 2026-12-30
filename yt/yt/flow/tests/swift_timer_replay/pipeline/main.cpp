#include <yt/yt/flow/library/cpp/computation/swift_map_computation.h>
#include <yt/yt/flow/library/cpp/computation/transform_computation.h>

#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/timer.h>

#include <yt/yt/flow/library/cpp/runner/init.h>
#include <yt/yt/flow/library/cpp/runner/simple_runner_program.h>

#include <yt/yt/core/concurrency/delayed_executor.h>

#include <util/string/hex.h>

#include <fstream>

#include <unistd.h>

namespace NYT::NFlow::NSwiftTimerReplayTest {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

bool IsMarkerPresent(const std::string& path)
{
    return ::access(path.c_str(), F_OK) == 0;
}

void AppendLine(const std::string& path, const std::string& line)
{
    std::ofstream output(path, std::ios::app);
    output << line << '\n';
    output.flush();

    if (!output.good()) {
        THROW_ERROR_EXCEPTION("Cannot write timer replay marker %v",
            path);
    }
}

void WaitForMarker(const std::string& path)
{
    while (!IsMarkerPresent(path)) {
        NConcurrency::TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(20));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

struct TTimerMapParameters
    : public virtual TSwiftMapComputation::TParameters
{
    std::string MarkerPath;

    REGISTER_YSON_STRUCT(TTimerMapParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("marker_path", &TThis::MarkerPath)
            .NonEmpty();
    }
};

class TTimerMap
    : public TSwiftMapComputation
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TTimerMapParameters);

    using TSwiftMapComputation::DoProcessMessage;
    using TSwiftMapComputation::DoProcessTimer;
    using TSwiftMapComputation::TSwiftMapComputation;

    void DoProcessMessage(const TInputMessageConstPtr& message, IOutputCollectorPtr output) override
    {
        const auto& path = GetParameters()->MarkerPath;
        bool replay = IsMarkerPresent(path + ".attempts");
        auto identity = Format("%v %v %v", HexEncode(message->MessageId.Underlying()), GetPartitionId(), GetJobId());
        AppendLine(path + ".attempts", identity);

        if (replay) {
            WaitForMarker(path + ".register");
        }

        output->AddTimer(TStreamId("timer"), /*triggerTimestamp*/ TSystemTimestamp(200));
        output->AddMessage(ConvertToOutputMessage(*message));
        SubscribeRunIterationFinish(BIND([path, identity] (const TError& error) {
            if (error.IsOK()) {
                AppendLine(path + ".committed", identity);
            }
        }));
    }

    void DoProcessTimer(const TInputTimerConstPtr& timer, IOutputCollectorPtr /*output*/) override
    {
        AppendLine(GetParameters()->MarkerPath + ".fired", std::string(HexEncode(timer->MessageId.Underlying())));
    }
};

YT_FLOW_DEFINE_COMPUTATION(TTimerMap);

////////////////////////////////////////////////////////////////////////////////

struct TWriterParameters
    : public virtual TTransformComputation::TParameters
{
    std::string MarkerPath;

    REGISTER_YSON_STRUCT(TWriterParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("marker_path", &TThis::MarkerPath)
            .NonEmpty();
    }
};

class TWriter
    : public TTransformComputation
{
public:
    YT_FLOW_EXTEND_PARAMETERS(TWriterParameters);

    using TTransformComputation::DoProcessMessage;
    using TTransformComputation::TTransformComputation;

    void DoProcessMessage(const TInputMessageConstPtr& message, IOutputCollectorPtr output) override
    {
        const auto& path = GetParameters()->MarkerPath;
        AppendLine(path + ".writer", std::string(HexEncode(message->MessageId.Underlying())));
        // The parent Swift input stays unacknowledged until this epoch commits.
        WaitForMarker(path + ".deliver");
        output->AddMessage(ConvertToOutputMessage(*message));
    }
};

YT_FLOW_DEFINE_COMPUTATION(TWriter);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NSwiftTimerReplayTest

////////////////////////////////////////////////////////////////////////////////

int main(int argc, const char** argv)
{
    NYT::NFlow::Initialize(argc, argv);
    return NYT::NFlow::TSimpleRunnerProgram().Run(argc, argv);
}
