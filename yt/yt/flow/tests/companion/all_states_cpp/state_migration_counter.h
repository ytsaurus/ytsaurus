#pragma once

#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/state_client.h>

namespace NYT::NFlow::NCompanionTest {

////////////////////////////////////////////////////////////////////////////////

class TStateMigrationCounter
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& context) override;

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override;

private:
    TMutableStateKeyClient<i64> State_;
};

////////////////////////////////////////////////////////////////////////////////

struct TStateMigrationMapState;

class TStateMigrationMapCounter
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& context) override;

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override;

private:
    TMutableStateKeyClient<TStateMigrationMapState> State_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionTest
