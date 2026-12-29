#ifdef __linux__

#include "process.h"

#include <yt/yt/library/containers/instance.h>

#include <yt/yt/core/misc/proc.h>
#include <yt/yt/core/misc/fs.h>

namespace NYT::NContainers {

using namespace NPipeIO;
using namespace NNet;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

static YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, Logger, "Process");

static constexpr pid_t InvalidProcessId = -1;

////////////////////////////////////////////////////////////////////////////////

TPortoProcess::TPortoProcess(
    const std::string& path,
    IInstanceLauncherPtr containerLauncher,
    bool copyEnv)
    : TProcessBase(path)
    , ContainerLauncher_(std::move(containerLauncher))
{
    AddArgument(NFS::GetFileName(path));
    if (copyEnv) {
        for (char** envIt = environ; *envIt; ++envIt) {
            Env_.push_back(Capture(*envIt));
        }
    }
}

void TPortoProcess::Kill(int signal)
{
    if (Finished_ || FinishedPromise_.IsSet()) {
        return;
    }

    if (auto instance = GetInstance()) {
        instance->Kill(signal);
    }
}

void TPortoProcess::DoSpawn()
{
    YT_VERIFY(ProcessId_ == InvalidProcessId && !Finished_);
    YT_VERIFY(!GetInstance());
    YT_VERIFY(!Started_);
    YT_VERIFY(!Args_.empty());

    if (!WorkingDirectory_.empty()) {
        ContainerLauncher_->SetCwd(WorkingDirectory_);
    }

    Started_ = true;

    try {
        // TPortoProcess doesn't support running processes inside rootFS.
        YT_VERIFY(!ContainerLauncher_->HasRoot());

        std::vector<std::string> args(Args_.begin() + 1, Args_.end());
        auto instance = WaitFor(ContainerLauncher_->Launch(ResolvedPath_, args, DecomposeEnv()))
            .ValueOrThrow();
        ContainerInstance_.Store(instance);
        auto futureWait = instance->Wait();

        YT_TLOG_DEBUG("Process inside Porto spawned successfully")
            .With("Path", ResolvedPath_)
            .With("Container", instance->GetName());

        FinishedPromise_.ToFuture().Subscribe(BIND([
            instance = std::move(instance),
            this,
            this_ = MakeStrong(this)
        ] (const TError& exitStatus) {
            Finished_ = true;

            if (exitStatus.IsOK()) {
                YT_TLOG_DEBUG("Process inside Porto exited gracefully")
                    .With("Container", instance->GetName());
            } else {
                YT_TLOG_DEBUG("Process inside Porto exited with an error")
                    .With("Container", instance->GetName())
                    .With(exitStatus);
            }
        }));

        FinishedPromise_.SetFrom(std::move(futureWait));
    } catch (const std::exception& ex) {
        Finished_ = true;
        THROW_ERROR_EXCEPTION("Failed to start child process inside Porto")
            .With("path", ResolvedPath_)
            .With("container", ContainerLauncher_->GetName())
            .With(ex);
    }
}

IInstancePtr TPortoProcess::GetInstance()
{
    return ContainerInstance_.Acquire();
}

THashMap<std::string, std::string> TPortoProcess::DecomposeEnv() const
{
    THashMap<std::string, std::string> result;
    for (const auto& env : Env_) {
        TStringBuf name, value;
        TStringBuf(env).TrySplit('=', name, value);
        result[std::string(name)] = value;
    }
    return result;
}

static std::string CreateStdIONamedPipePath()
{
    const std::string name = ToString(TGuid::Create());
    return NFS::GetRealPath(NFS::CombinePaths("/tmp", name));
}

IConnectionWriterPtr TPortoProcess::GetStdInWriter()
{
    auto pipe = TNamedPipe::Create(CreateStdIONamedPipePath());
    ContainerLauncher_->SetStdIn(pipe->GetPath());
    NamedPipes_.push_back(pipe);
    return pipe->CreateAsyncWriter();
}

IConnectionReaderPtr TPortoProcess::GetStdOutReader()
{
    auto pipe = TNamedPipe::Create(CreateStdIONamedPipePath());
    ContainerLauncher_->SetStdOut(pipe->GetPath());
    NamedPipes_.push_back(pipe);
    return pipe->CreateAsyncReader();
}

IConnectionReaderPtr TPortoProcess::GetStdErrReader()
{
    auto pipe = TNamedPipe::Create(CreateStdIONamedPipePath());
    ContainerLauncher_->SetStdErr(pipe->GetPath());
    NamedPipes_.push_back(pipe);
    return pipe->CreateAsyncReader();
}

void TPortoProcess::CleanUpParent()
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NContainers

#endif
