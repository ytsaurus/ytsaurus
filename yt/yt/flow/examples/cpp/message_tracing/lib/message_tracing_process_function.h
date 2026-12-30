#pragma once

#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/yson_message.h>

#include <string>

namespace NYT::NFlow::NExample {

////////////////////////////////////////////////////////////////////////////////

struct TNormalizedTextMessage
    : public TYsonMessage
{
    i64 Id = 0;
    std::string Text;

    REGISTER_YSON_STRUCT(TNormalizedTextMessage);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

class TMessageTracingProcessFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NExample
