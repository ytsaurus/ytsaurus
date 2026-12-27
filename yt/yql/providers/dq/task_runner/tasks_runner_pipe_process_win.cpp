#include "tasks_runner_pipe_process.h"

#include <util/generic/yexception.h>

#include <utility>

namespace NYql::NTaskRunnerProxy::NPrivate {

bool WaitForRunResponseData(PIPEHANDLE /*pipe*/, int /*wakeupFd*/)
{
    ythrow yexception() << "Pipe task runner is not supported on Windows";
}

TChildProcessState::TChildProcessState() = default;

TChildProcessState::TChildProcessState(TKillFunction killFunction, TWaitPidFunction waitPidFunction)
    : KillFunction_(std::move(killFunction))
    , WaitPidFunction_(std::move(waitPidFunction))
{ }

void TChildProcessState::SetPid(int /*pid*/)
{ }

void TChildProcessState::Kill()
{ }

bool TChildProcessState::IsAlive()
{
    return true;
}

int TChildProcessState::Wait(TDuration /*timeout*/)
{
    return -1;
}

} // namespace NYql::NTaskRunnerProxy::NPrivate
