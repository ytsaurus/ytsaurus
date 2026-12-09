#include "companion_main.h"

#include "config.h"
#include "server.h"

#include "private.h"

#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/library/program/program.h>

#include <library/cpp/yt/system/exit.h>

#ifdef _unix_
    #include <unistd.h>
#endif

#include <util/system/thread.h>

namespace NYT::NFlow::NCompanionServer {

constinit const auto Logger = CompanionServerLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

class TCompanionProgram final
    : public TProgram
{
public:
    explicit TCompanionProgram(TPipeline pipeline)
        : Pipeline_(std::move(pipeline))
    { }

protected:
    void DoRun() override
    {
        ::TThread::SetCurrentThreadName("CompanionMain");

        ConfigureCrashHandler();
        // A hard exit on SIGTERM is deliberate (same as the flow node): the
        // worker replays in-flight batches, so exactly-once holds; the Python
        // companion's grace-period drain is a latency nicety, not required
        // for correctness.
        ConfigureExitZeroOnSigterm();

        auto config = LoadCompanionExecutionConfigFromEnv();
#ifdef _unix_
        NConcurrency::TPeriodicExecutorPtr parentWatcher;
        if (config->WorkerPid) {
            const auto parentPid = ::getppid();
            THROW_ERROR_EXCEPTION_UNLESS(parentPid == *config->WorkerPid,
                "Companion parent PID %v differs from worker PID %v. Use exec in shell entrypoints",
                parentPid,
                *config->WorkerPid);

            auto checkParent = BIND([workerPid = *config->WorkerPid] {
                if (::getppid() != workerPid) {
                    AbortProcessSilently(EProcessExitCode::OK);
                }
            });
            // A new worker may be waiting for our monitoring port during server startup.
            parentWatcher = New<NConcurrency::TPeriodicExecutor>(
                GetSyncInvoker(),
                std::move(checkParent),
                TDuration::MilliSeconds(100));
            parentWatcher->Start();
        }
#endif
        auto server = New<TCompanionServer>(std::move(config), std::move(Pipeline_));
        server->Start();

        YT_TLOG_INFO("Companion server started");
        Sleep(TDuration::Max());
    }

private:
    TPipeline Pipeline_;
};

} // namespace

int RunCompanionMain(int argc, const char** argv, TPipeline pipeline)
{
    return TCompanionProgram(std::move(pipeline)).Run(argc, argv);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
