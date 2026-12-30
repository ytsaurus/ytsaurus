#pragma once

#include <library/cpp/yt/system/notification_handle.h>

#include <util/datetime/base.h>

#include <util/stream/buffered.h>

#include <util/system/pipe.h>

#include <functional>
#include <mutex>

namespace NYql::NTaskRunnerProxy::NPrivate {

// Returns false if the wakeup was signalled, even if the pipe is also ready.
bool WaitForRunResponseData(PIPEHANDLE pipe, int wakeupFd);

class TChildOutput final
    : public IInputStream
{
public:
    explicit TChildOutput(PIPEHANDLE fd);

    void InterruptRun();
    IInputStream& GetRunResponseStream();

private:
    class TRunInput final
        : public IInputStream
    {
    public:
        explicit TRunInput(TChildOutput* output);

    private:
        TChildOutput* const Output_;

        size_t DoRead(void* buf, size_t len) override;
    };

    TPipeHandle Pipe_;
    NYT::TNotificationHandle Wakeup_;
    TBuffered<TRunInput> RunInput_;

    size_t DoRead(void* buf, size_t len) override;
};

using TKillFunction = std::function<int(int, int)>;
using TWaitPidFunction = std::function<int(int, int*, int)>;

class TChildProcessState
{
public:
    TChildProcessState();
    TChildProcessState(TKillFunction killFunction, TWaitPidFunction waitPidFunction);

    void SetPid(int pid);
    void Kill();
    bool IsAlive();
    int Wait(TDuration timeout = TDuration::Seconds(5));

private:
    const TKillFunction KillFunction_;
    const TWaitPidFunction WaitPidFunction_;

    std::mutex Mutex_;
    int Pid_ = -1;
    int ExitStatus_ = -1;

    int Poll(int options);
};

} // namespace NYql::NTaskRunnerProxy::NPrivate
