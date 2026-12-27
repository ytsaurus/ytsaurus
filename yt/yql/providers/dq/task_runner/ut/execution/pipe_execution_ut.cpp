#include <yt/yql/providers/dq/task_runner/tasks_runner_pipe.h>
#include <yt/yql/providers/dq/task_runner/tasks_runner_pipe_process.h>

#include <yt/yql/providers/dq/task_runner_actor/task_runner_actor.h>

#include <yt/yql/providers/dq/runtime/file_cache.h>

#include <contrib/ydb/library/actors/testlib/test_runtime.h>

#include <contrib/ydb/library/yql/dq/runtime/dq_transport.h>

#include <contrib/ydb/library/yql/providers/dq/api/protos/service.pb.h>

#include <library/cpp/testing/common/env.h>

#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_program_builder.h>

#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>

#include <util/datetime/base.h>

#include <util/folder/tempdir.h>

#include <util/generic/scope.h>
#include <util/generic/size_literals.h>

#include <util/stream/file.h>

#include <util/string/cast.h>
#include <util/string/strip.h>

#include <util/system/event.h>
#include <util/system/fs.h>
#include <util/system/pipe.h>
#include <util/system/shellcommand.h>
#include <util/system/sysstat.h>
#include <util/system/thread.h>

#include <atomic>
#include <cerrno>
#include <csignal>
#include <iterator>
#include <stdexcept>
#include <sys/wait.h>

namespace NYql::NTaskRunnerProxy {
namespace {

using namespace NKikimr::NMiniKQL;

const TString AliasedFileId = "shared";
constexpr const char* FileAliases[] = {"first", "second"};

NDqProto::TDqTask BuildTask(bool fail, bool block)
{
    TScopedAlloc alloc(__LOCATION__);
    TTypeEnvironment env(alloc);
    const auto registry = CreateFunctionRegistry(CreateBuiltinRegistry());
    TProgramBuilder builder(env, *registry);
    const auto value = builder.NewDataLiteral<ui64>(42);
    auto stream = builder.Iterator(builder.NewList(value.GetStaticType(), {value}), /*dependentNodes*/ {});
    if (fail) {
        stream = builder.Ensure(
            stream,
            builder.NewDataLiteral(false),
            builder.NewDataLiteral<NUdf::EDataSlot::String>("pipe smoke failure"),
            "pipe_smoke",
            /*row*/ 1,
            /*column*/ 1);
    }
    if (block) {
        TCallableBuilder callable(env, "PipeSmokeBlock", stream.GetStaticType());
        stream = TRuntimeNode(callable.Build(), /*isImmediate*/ false);
    }
    const auto program = builder.NewStruct({
        {"Program", stream},
        {"Inputs", builder.NewTuple({})},
        {"Parameters", builder.Arg(builder.NewEmptyStruct().GetStaticType())},
    });

    NDqProto::TDqTask task;
    task.SetId(1);
    task.MutableProgram()->SetRaw(SerializeRuntimeNode(program, env));
    task.MutableProgram()->SetRuntimeVersion(NDqProto::RUNTIME_VERSION_YQL_1_0);
    auto* output = task.AddOutputs();
    output->MutableMap();
    output->AddChannels()->SetId(2);
    return task;
}

NDqProto::TDqTask BuildTaskWithFileAliases()
{
    auto task = BuildTask(/*fail*/ false, /*block*/ false);
    Yql::DqsProto::TTaskMeta meta;
    for (const auto* name : FileAliases) {
        auto* file = meta.AddFiles();
        file->SetObjectType(Yql::DqsProto::TFile::EUSER_FILE);
        file->SetObjectId(AliasedFileId);
        file->SetName(name);
    }
    task.MutableMeta()->PackFrom(meta);
    return task;
}

class TPipeExecutionTest
{
public:
    const TTempDir Directory;
    const TString PortoContainer;
    const TFsPath WorkDir = Directory.Path() / "cache/Slot-1";
    const TString PidFile = (WorkDir / "child.pid").GetPath();
    const TString RunningFile = (WorkDir / "running").GetPath();
    const IFileCache::TPtr FileCache;
    const IProxyFactory::TPtr Factory;
    const std::shared_ptr<TScopedAlloc> Alloc = std::make_shared<TScopedAlloc>(
        __LOCATION__,
        NKikimr::TAlignedPagePoolCounters(),
        /*initiallyAcquired*/ false);

    explicit TPipeExecutionTest(i64 cacheSize = 1_MB, TString portoContainer = GetTestParam("porto-container", ""))
        : PortoContainer(std::move(portoContainer))
        , FileCache(new TFileCache(Directory.Name() + "/cache", cacheSize))
        , Factory(CreatePipeFactory(TPipeFactoryOptions{
            .ExecPath = BinaryPath("yt/yql/providers/dq/task_runner/ut/execution/child/pipe_smoke_child"),
            .FileCache = FileCache,
            .Env = {
                {"DQ_PIPE_SMOKE_PID_FILE", PortoContainer.empty() ? PidFile : "/mnt/work/child.pid"},
                {"DQ_PIPE_SMOKE_RUNNING_FILE", PortoContainer.empty() ? RunningFile : "/mnt/work/running"},
            },
            .EnablePorto = !PortoContainer.empty(),
            .PortoLayer = GetTestParam("porto-layer", ""),
            .MaxProcesses = 0,
            .ContainerName = PortoContainer,
            .PortoCtlPath = GetTestParam("portoctl", "/usr/sbin/portoctl"),
        }))
    { }

    void ConfigureTask(NDqProto::TDqTask* task) const
    {
        if (!PortoContainer.empty()) {
            Yql::DqsProto::TTaskMeta meta;
            task->GetMeta().UnpackTo(&meta);
            auto* setting = meta.AddSettings();
            setting->SetName("_EnablePorto");
            setting->SetValue("true");
            task->MutableMeta()->PackFrom(meta);
        }
    }

    ITaskRunner::TPtr CreateRunner(NDqProto::TDqTask task)
    {
        ConfigureTask(&task);
        return Factory->GetOld(Alloc, NDq::TDqTaskSettings(&task));
    }

    ITaskRunner::TPtr CreateRunner(bool fail = false, bool block = false)
    {
        return CreateRunner(BuildTask(fail, block));
    }

    void AddCachedFile(const TString& id) const
    {
        const auto path = Directory.Path() / "download";
        TFileOutput(path).Write("x");
        FileCache->AddFile(path.GetPath(), id);
    }

    int ReadPid() const
    {
        return PortoContainer.empty()
            ? FromString<int>(TFileInput(PidFile).ReadAll())
            : 0;
    }

    void WaitForRunning() const
    {
        const auto deadline = TInstant::Now() + TDuration::Seconds(10);
        while (!TFsPath(RunningFile).Exists() && TInstant::Now() < deadline) {
            Sleep(TDuration::MilliSeconds(10));
        }
        UNIT_ASSERT(TFsPath(RunningFile).Exists());
    }

    void JoinRunThread(TThread* thread, TManualEvent* returned) const
    {
        if (!returned->WaitT(TDuration::Zero())) {
            // Release the blocked test child on failure without calling Kill concurrently.
            NFs::Remove(PidFile);
        }
        thread->Join();
    }

    void VerifyRunning(int pid) const
    {
        if (!PortoContainer.empty()) {
            TShellCommand command(GetTestParam("portoctl", "/usr/sbin/portoctl"), {
                "get", PortoContainer + "/Slot-1", "state",
            });
            command.Run().Wait();
            UNIT_ASSERT_C(command.GetExitCode().GetOrElse(-1) == 0, command.GetError());
            UNIT_ASSERT_VALUES_EQUAL(Strip(command.GetOutput()), "running");
            return;
        }
        siginfo_t info{};
        UNIT_ASSERT_VALUES_EQUAL(waitid(P_PID, pid, &info, WEXITED | WNOHANG | WNOWAIT), 0);
        UNIT_ASSERT_VALUES_EQUAL(info.si_pid, 0);
    }

    void VerifyReaped(int pid) const
    {
        if (!PortoContainer.empty()) {
            TShellCommand command(GetTestParam("portoctl", "/usr/sbin/portoctl"), {
                "list", "-1", PortoContainer + "/Slot-1",
            });
            command.Run().Wait();
            UNIT_ASSERT_C(command.GetExitCode().GetOrElse(-1) == 0, command.GetError());
            UNIT_ASSERT_VALUES_EQUAL(command.GetOutput(), "");
            return;
        }
        int status = 0;
        errno = 0;
        UNIT_ASSERT_VALUES_EQUAL(waitpid(pid, &status, WNOHANG), -1);
        UNIT_ASSERT_VALUES_EQUAL(errno, ECHILD);
        errno = 0;
        UNIT_ASSERT_VALUES_EQUAL(kill(pid, 0), -1);
        UNIT_ASSERT_VALUES_EQUAL(errno, ESRCH);
    }
};

void CheckRunnerReleasesAliasedFileReferences(bool keepExternalReference)
{
    TPipeExecutionTest test(/*cacheSize*/ 2);
    test.AddCachedFile(AliasedFileId);
    auto runner = test.CreateRunner(BuildTaskWithFileAliases());
    if (!test.PortoContainer.empty()) {
        runner->GetProtocolVersion();
    }

    if (keepExternalReference) {
        UNIT_ASSERT(test.FileCache->AcquireFile(AliasedFileId));
    }
    test.AddCachedFile("other");
    test.AddCachedFile("last");
    UNIT_ASSERT(!test.FileCache->Contains(AliasedFileId));
    UNIT_ASSERT_VALUES_EQUAL(test.FileCache->UsedDiskSize(), 3);
    for (const auto* name : FileAliases) {
        const auto path = test.WorkDir / name;
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(path.GetPath()).ReadAll(), "x");
    }
    runner.Reset();
    if (keepExternalReference) {
        UNIT_ASSERT_VALUES_EQUAL(test.FileCache->UsedDiskSize(), 3);
        test.FileCache->ReleaseFile(AliasedFileId);
    }
    UNIT_ASSERT_VALUES_EQUAL(test.FileCache->UsedDiskSize(), 2);
}

void CheckRetiredTaskFileCharge(bool missingSecondFile)
{
    const TTempDir directory = TTempDir::NewTempDir(NFs::CurrentWorkingDirectory());
    const auto previousDirectory = NFs::CurrentWorkingDirectory();
    Y_DEFER { NFs::SetCurrentWorkingDirectory(previousDirectory); };
    NFs::SetCurrentWorkingDirectory(directory.Name());

    const auto cache = MakeIntrusive<TFileCache>("cache", /*size*/ 4);
    TFileOutput("upload").Write("data", 4);
    cache->AddFile("upload", "payload");
    const TFsPath linkedFile("cache/Slot-1/data");

    const auto portoCtl = directory.Path() / "portoctl";
    TFileOutput(portoCtl).Write(
        "#!/bin/sh\n"
        "[ \"$1\" = destroy ] || exit 0\n"
        "i=0\n"
        "while [ -f hold-destroy ] && [ \"$i\" -lt 600 ]; do sleep 0.1; i=$((i + 1)); done\n");
    UNIT_ASSERT_VALUES_EQUAL(Chmod(portoCtl.c_str(), 0755), 0);
    {
        auto factory = CreatePipeFactory({
            .ExecPath = "/bin/true",
            .FileCache = cache,
            .EnablePorto = true,
            .MaxProcesses = 0,
            .PortoCtlPath = portoCtl.GetPath(),
            .Revision = "builtin",
            .EnableProportionalRunnerPool = true,
        });
        TFileOutput("hold-destroy").Finish();
        Y_DEFER { NFs::Remove("hold-destroy"); };

        auto task = BuildTask(/*fail*/ false, /*block*/ false);
        Yql::DqsProto::TTaskMeta meta;
        auto* setting = meta.AddSettings();
        setting->SetName("_EnablePorto");
        setting->SetValue("true");
        auto* file = meta.AddFiles();
        file->SetObjectType(Yql::DqsProto::TFile::EUSER_FILE);
        file->SetName("data");
        file->SetObjectId("payload");
        if (missingSecondFile) {
            auto* missing = meta.AddFiles();
            missing->SetObjectType(Yql::DqsProto::TFile::EUSER_FILE);
            missing->SetObjectId("missing");
        } else {
            // The program returns a single stream. InitTaskMeta requires one output.
            task.ClearOutputs();
        }
        task.MutableMeta()->PackFrom(meta);
        const auto alloc = std::make_shared<TScopedAlloc>(__LOCATION__, NKikimr::TAlignedPagePoolCounters(), false);
        if (missingSecondFile) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(factory->GetOld(alloc, NDq::TDqTaskSettings(&task)),
                std::runtime_error, "Cannot find object `missing`");
        } else {
            UNIT_ASSERT_EXCEPTION_CONTAINS(factory->Get(alloc, NDq::TDqTaskSettings(&task), NDqProto::DQ_STATS_MODE_NONE),
                yexception, "Task.OutputsSize() == 1");
        }

        // Two newer files evict the canonical name; Slot-1 still owns the data.
        for (const TString id : {"aa", "bb"}) {
            TFileOutput("upload").Write("x", 1);
            cache->AddFile("upload", id);
        }
        UNIT_ASSERT(!cache->FindFile("payload"));
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(linkedFile).ReadAll(), "data");
        UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 4 + 2);
    }
    // Factory destruction joins the pool after the destroy gate opens.
    UNIT_ASSERT(!linkedFile.Exists());
    UNIT_ASSERT_VALUES_EQUAL(cache->UsedDiskSize(), 2);
}

} // namespace

Y_UNIT_TEST_SUITE(PipeExecution)
{
    Y_UNIT_TEST(PartialPrepareKeepsTaskFileChargedUntilRetiredSlotIsRemoved)
    {
        CheckRetiredTaskFileCharge(/*missingSecondFile*/ true);
    }

    Y_UNIT_TEST(ConstructorFailureKeepsTaskFileChargedUntilRetiredSlotIsRemoved)
    {
        CheckRetiredTaskFileCharge(/*missingSecondFile*/ false);
    }

    Y_UNIT_TEST(ProportionalPortoBindsCachedExecutableWithoutLeavingASlotLink)
    {
        for (const bool useJobRoot : {false, true}) {
            TTempDir directory;
            const auto cacheDir = directory.Path() / "cache";
            const auto portoCtl = directory.Path() / "portoctl";
            const auto argsPath = directory.Path() / "args";
            TFileOutput(portoCtl).Write("#!/bin/sh\nprintf '%s\\n' \"$@\" > args\n");
            UNIT_ASSERT_VALUES_EQUAL(Chmod(portoCtl.c_str(), 0755), 0);

            const int worker = fork();
            UNIT_ASSERT(worker >= 0);
            if (worker == 0) {
                alarm(10);
                // The fake may exit before GetStatus writes its stop request.
                signal(SIGPIPE, SIG_IGN);
                try {
                    NFs::SetCurrentWorkingDirectory(directory.Name());
                    auto cache = MakeIntrusive<TFileCache>(cacheDir.GetPath(), 1024);
                    TFileOutput("upload").Write("data", 4);
                    cache->AddFile("upload", "1234exec");
                    auto factory = CreatePipeFactory({
                        .FileCache = cache,
                        .EnablePorto = true,
                        .UseJobRoot = useJobRoot,
                        .MaxProcesses = 0,
                        .PortoCtlPath = portoCtl.GetPath(),
                        .Revision = "builtin",
                        .EnableProportionalRunnerPool = true,
                    });
                    auto task = BuildTask(/*fail*/ false, /*block*/ false);
                    Yql::DqsProto::TTaskMeta meta;
                    auto* file = meta.AddFiles();
                    file->SetObjectType(Yql::DqsProto::TFile::EEXE_FILE);
                    file->SetObjectId("1234exec");
                    auto* setting = meta.AddSettings();
                    setting->SetName("_EnablePorto");
                    setting->SetValue("true");
                    task.MutableMeta()->PackFrom(meta);
                    auto alloc = std::make_shared<TScopedAlloc>(__LOCATION__, NKikimr::TAlignedPagePoolCounters(), false);
                    auto runner = factory->GetOld(alloc, NDq::TDqTaskSettings(&task));

                    // Reap fake portoctl, then crash with the issued lease still held.
                    if (runner->GetStatus().ExitCode == 0) {
                        raise(SIGKILL);
                    }
                } catch (...) {
                    Cerr << CurrentExceptionMessage() << Endl;
                }
                _exit(1);
            }

            int status;
            while (waitpid(worker, &status, 0) < 0) {
                UNIT_ASSERT_VALUES_EQUAL(errno, EINTR);
            }
            UNIT_ASSERT(WIFSIGNALED(status));
            UNIT_ASSERT_VALUES_EQUAL(WTERMSIG(status), SIGKILL);
            TVector<TFsPath> dirs;
            (cacheDir / ".runner-pool-leases-locked").List(dirs);
            UNIT_ASSERT_VALUES_EQUAL(dirs.size(), 1);
            const auto executable = dirs.front() / "exec";
            UNIT_ASSERT_VALUES_EQUAL(TFileInput(executable).ReadAll(), "data");
            const auto args = TFileInput(argsPath).ReadAll();
            const auto expectedBind = useJobRoot ? executable.GetPath() + " usr/local/bin/exec ro;"
                : dirs.front().GetPath() + " usr/local/bin ro;";
            UNIT_ASSERT_STRING_CONTAINS(args, expectedBind);
            UNIT_ASSERT(!(cacheDir / "Slot-1/exec").Exists());

            TFileCache reopened(cacheDir.GetPath(), 1_MB);
            UNIT_ASSERT(!executable.Exists());
            UNIT_ASSERT(reopened.Contains("1234exec"));
            UNIT_ASSERT(!reopened.Contains("Slot-1exec"));
            UNIT_ASSERT_VALUES_EQUAL(reopened.UsedDiskSize(), 4);
        }
    }

    Y_UNIT_TEST(ProportionalWarmHitAndRefillSurviveCacheEviction)
    {
        TTempDir directory;
        IFileCache::TPtr cache = new TFileCache(directory.Name() + "/cache", /*size*/ 1);
        const auto upload = directory.Path() / "upload";
        const TString objectId = "cached-executor";
        {
            TFileOutput script(upload);
            script << "#!/bin/sh\nexec \"$SMOKE_CHILD\"\n";
        }
        cache->AddFile(upload.GetPath(), objectId);
        const auto child = BinaryPath("yt/yql/providers/dq/task_runner/ut/execution/child/pipe_smoke_child");
        const auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto factory = CreatePipeFactory({
            .ExecPath = child,
            .FileCache = cache,
            .Env = {
                {"SMOKE_CHILD", child},
                {"DQ_PIPE_SMOKE_PID_FILE", "/dev/null"},
            },
            .MaxProcesses = 1,
            .Revision = "builtin",
            .Counters = counters,
            .EnableProportionalRunnerPool = true,
            .ProportionalRunnerPoolWindowSize = 3,
        });
        auto task = BuildTask(/*fail*/ false, /*block*/ false);
        Yql::DqsProto::TTaskMeta meta;
        auto* executable = meta.AddFiles();
        executable->SetObjectType(Yql::DqsProto::TFile::EEXE_FILE);
        executable->SetObjectId(objectId);
        task.MutableMeta()->PackFrom(meta);
        const auto alloc = std::make_shared<TScopedAlloc>(__LOCATION__, NKikimr::TAlignedPagePoolCounters(), false);
        const NDq::TDqTaskSettings settings(&task);
        const auto acquire = [&] { return factory->GetOld(alloc, settings); };
        const auto waitForRefill = [&] {
            const auto deadline = TInstant::Now() + TDuration::Seconds(10);
            while (counters->FindCounter("ProcessesInPool")->Val() != 1) {
                UNIT_ASSERT_C(TInstant::Now() < deadline, "Cached executable was not replenished");
                Sleep(TDuration::MilliSeconds(10));
            }
        };

        // Three observations replace the builtin bootstrap target with the cached executable.
        for (int i = 0; i < 3; ++i) {
            auto runner = acquire();
            UNIT_ASSERT_VALUES_EQUAL(runner->GetProtocolVersion(), 6);
            runner->Kill();
        }
        waitForRefill();
        for (const TString id : {"aa", "bb"}) {
            TFileOutput(upload).Write("x", 1);
            cache->AddFile(upload.GetPath(), id);
        }
        UNIT_ASSERT(!cache->FindFile(objectId));

        const auto hits = counters->FindCounter("PoolAcquireHits")->Val();
        auto first = acquire();
        waitForRefill();
        auto second = acquire();
        UNIT_ASSERT_VALUES_EQUAL(counters->FindCounter("PoolAcquireHits")->Val(), hits + 2);
        first->Kill();
        factory.Reset();
        UNIT_ASSERT(second->Prepare().GetResult());
        UNIT_ASSERT_VALUES_EQUAL(second->Run().GetResult(), static_cast<int>(NDq::ERunStatus::Finished));
        second->Kill();
    }

    Y_UNIT_TEST(ExecutesTaskAndTransfersOutput)
    {
        TPipeExecutionTest test;
        auto runner = test.CreateRunner();
        Y_DEFER {
            if (runner) {
                runner->Kill();
            }
        };
        UNIT_ASSERT_VALUES_EQUAL(runner->GetProtocolVersion(), 6);
        UNIT_ASSERT(runner->Prepare().GetResult());
        UNIT_ASSERT_VALUES_EQUAL(runner->Run().GetResult(), static_cast<int>(NDq::ERunStatus::Finished));

        const auto output = runner->GetOutputChannel(2);
        NDq::TDqSerializedBatch data;
        UNIT_ASSERT(output->Pop(data).GetResult());
        UNIT_ASSERT_VALUES_EQUAL(data.RowCount(), 1);
        {
            const auto guard = runner->BindAllocator({});
            const auto registry = CreateFunctionRegistry(CreateBuiltinRegistry());
            TProgramBuilder builder(runner->GetTypeEnv(), *registry);
            const auto* type = builder.NewDataLiteral<ui64>(0).GetStaticType();
            NDq::TDqDataSerializer serializer(
                runner->GetTypeEnv(),
                runner->GetHolderFactory(),
                static_cast<NDqProto::EDataTransportVersion>(data.Proto.GetTransportVersion()),
                NDq::FromProto(data.Proto.GetValuePackerVersion()),
                MakeRuntimeSettings()->DatumValidation.Get());
            TUnboxedValueBatch rows(type);
            serializer.Deserialize(std::move(data), type, rows);
            int rowCount = 0;
            rows.ForEachRow([&] (const NUdf::TUnboxedValue& row) {
                UNIT_ASSERT_VALUES_EQUAL(row.Get<ui64>(), 42);
                ++rowCount;
            });
            UNIT_ASSERT_VALUES_EQUAL(rowCount, 1);
        }
        UNIT_ASSERT(output->IsFinished());
        const auto status = runner->GetStatus();
        UNIT_ASSERT_C(WIFEXITED(status.ExitCode), status.Stderr);
        UNIT_ASSERT_C(WEXITSTATUS(status.ExitCode) == 0, status.Stderr);
        const int pid = test.ReadPid();
        runner.Reset();
        test.VerifyReaped(pid);
    }

    Y_UNIT_TEST(ReleasesCacheEntriesSharedByFileAliases)
    {
        CheckRunnerReleasesAliasedFileReferences(/*keepExternalReference*/ false);
    }

    Y_UNIT_TEST(ReleasesOnlyRunnerReferencesToAliasedFile)
    {
        CheckRunnerReleasesAliasedFileReferences(/*keepExternalReference*/ true);
    }

    Y_UNIT_TEST(ReleasesAliasedFileReferencesOnConstructorFailure)
    {
        TPipeExecutionTest test(/*cacheSize*/ 2, /*portoContainer*/ {});
        test.AddCachedFile(AliasedFileId);

        auto task = BuildTaskWithFileAliases();
        task.ClearOutputs();
        UNIT_ASSERT_EXCEPTION_CONTAINS(test.CreateRunner(std::move(task)), yexception, "Task.OutputsSize() == 1");

        test.AddCachedFile("other");
        test.AddCachedFile("last");
        UNIT_ASSERT(!test.FileCache->Contains(AliasedFileId));
        UNIT_ASSERT_VALUES_EQUAL(test.FileCache->UsedDiskSize(), 2);
    }

    Y_UNIT_TEST(ReportsChildComputationFailure)
    {
        TPipeExecutionTest test;
        const auto previousHandler = signal(SIGPIPE, SIG_IGN);
        Y_DEFER {
            signal(SIGPIPE, previousHandler);
        };
        auto runner = test.CreateRunner(/*fail*/ true);
        Y_DEFER {
            if (runner) {
                runner->Kill();
            }
        };
        UNIT_ASSERT(runner->Prepare().GetResult());
        UNIT_ASSERT_EXCEPTION(runner->Run(), std::exception);
        const auto status = runner->GetStatus();
        UNIT_ASSERT(WIFEXITED(status.ExitCode));
        UNIT_ASSERT_VALUES_EQUAL(WEXITSTATUS(status.ExitCode), 127);
        UNIT_ASSERT_STRING_CONTAINS(status.Stderr, "pipe smoke failure");
        const int pid = test.ReadPid();
        runner.Reset();
        test.VerifyReaped(pid);
    }

    Y_UNIT_TEST(KillsAndReapsRunningChild)
    {
        TPipeExecutionTest test;
        auto runner = test.CreateRunner(/*fail*/ false, /*block*/ true);
        Y_DEFER {
            if (runner) {
                runner->Kill();
            }
        };
        UNIT_ASSERT(runner->Prepare().GetResult());
        std::atomic<bool> runFailed = false;
        TThread thread([&] {
            try {
                runner->Run();
            } catch (const std::exception&) {
                runFailed = true;
            }
        });
        thread.Start();
        bool joined = false;
        Y_DEFER {
            if (!joined) {
                runner->Kill();
                thread.Join();
            }
        };
        test.WaitForRunning();
        runner->Kill();
        thread.Join();
        joined = true;
        UNIT_ASSERT(runFailed);
        const int pid = test.ReadPid();
        runner.Reset();
        test.VerifyReaped(pid);
    }

    Y_UNIT_TEST(InterruptsRunBeforeSerializedCleanup)
    {
        TPipeExecutionTest test;
        auto runner = test.CreateRunner(/*fail*/ false, /*block*/ true);
        Y_DEFER { runner->Kill(); };
        UNIT_ASSERT(runner->Prepare().GetResult());
        const int pid = test.ReadPid();
        TManualEvent runReturned;
        std::atomic<bool> runFailed = false;
        TThread thread([&] {
            try {
                runner->Run();
            } catch (const std::exception&) {
                runFailed = true;
            }
            runReturned.Signal();
        });
        thread.Start();
        Y_DEFER { test.JoinRunThread(&thread, &runReturned); };

        test.WaitForRunning();

        // Mailbox teardown must unblock Run without running the queued Kill.
        UNIT_ASSERT(!runReturned.WaitT(TDuration::Zero()));
        InterruptPipeRun(runner.Get());
        UNIT_ASSERT(runReturned.WaitT(TDuration::Seconds(5)));
        UNIT_ASSERT(runFailed);
        UNIT_ASSERT(IsPipeRunCancelled(runner.Get()));
        UNIT_ASSERT_EXCEPTION_CONTAINS(runner->Run(), yexception, "Pipe Run cancelled");

        test.VerifyRunning(pid);
        runner->Kill();
        test.VerifyReaped(pid);
    }

    Y_UNIT_TEST(InterruptsPartialRunReply)
    {
        TPipeHandle reader, writer;
        TPipeHandle::Pipe(reader, writer);
        NPrivate::TChildOutput output(reader.Release());
        auto& input = output.GetRunResponseStream();

        UNIT_ASSERT_VALUES_EQUAL(writer.Write("\x08", 1), 1);
        char length = 0;
        UNIT_ASSERT(input.ReadChar(length));
        UNIT_ASSERT_VALUES_EQUAL(length, '\x08');

        // Cancellation must win even if the body is ready by the next read.
        output.InterruptRun();
        UNIT_ASSERT_VALUES_EQUAL(writer.Write("12345678", 8), 8);
        char body[8];
        UNIT_ASSERT_EXCEPTION_CONTAINS(input.Load(body, sizeof(body)), yexception, "Pipe Run cancelled");
    }

    void CheckActorCancellation(bool beforePrepare)
    {
        using namespace NDq::NTaskRunnerActor;

        struct TQueue
            : NDqs::ITaskRunnerInvoker
        {
            TVector<std::function<void()>> Commands;

            void Invoke(const std::function<void()>& command) override
            {
                Commands.push_back(command);
            }
        };

        struct TFactory
            : NDqs::ITaskRunnerInvokerFactory
        {
            const TIntrusivePtr<TQueue> Queue = MakeIntrusive<TQueue>();

            NDqs::ITaskRunnerInvoker::TPtr Create() override
            {
                return Queue;
            }
        };

        TPipeExecutionTest test;
        NActors::TTestActorRuntimeBase runtime;
        runtime.Initialize();
        const auto parent = runtime.AllocateEdgeActor();
        auto invokers = MakeIntrusive<TFactory>();
        auto factory = CreateTaskRunnerActorFactory(test.Factory, invokers);
        auto task = BuildTask(/*fail*/ false, /*block*/ !beforePrepare);
        test.ConfigureTask(&task);
        auto id = runtime.Register(std::get<1>(factory->Create(/*parent*/ nullptr, test.Alloc, /*txId*/ {}, task.GetId())));
        auto create = MakeHolder<TEvTaskRunnerCreate>();
        create->Task = std::move(task);

        auto& commands = invokers->Queue->Commands;
        auto dispatchUntil = [&] (int count) {
            NActors::TDispatchOptions options;
            options.CustomFinalCondition = [&] { return std::ssize(commands) == count; };
            runtime.DispatchEvents(options, TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(std::ssize(commands), count);
        };
        runtime.Send(id, parent, create.Release());
        if (beforePrepare) {
            runtime.Send(id, parent, new NActors::TEvents::TEvPoison());
        }
        dispatchUntil(beforePrepare ? 2 : 1);
        commands[0]();
        auto replies = runtime.CaptureMailboxEvents(parent.Hint(), parent.NodeId());
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
        UNIT_ASSERT(replies.front()->GetTypeRewrite() == TEvTaskRunnerCreateFinished::EventType);
        const int pid = test.ReadPid();

        if (!beforePrepare) {
            runtime.Send(id, parent, new TEvContinueRun(TVector<ui32>{}, /*memLimit*/ 0));
            runtime.Send(id, parent, new TEvOutputChannelDataRequest(/*channelId*/ 2));
            dispatchUntil(3);

            TManualEvent returned;
            TThread thread([&returned, run = std::move(commands[1]), pop = std::move(commands[2])] {
                run();
                pop();
                returned.Signal();
            });
            thread.Start();
            Y_DEFER { test.JoinRunThread(&thread, &returned); };
            test.WaitForRunning();
            runtime.Send(id, parent, new NActors::TEvents::TEvPoison());
            dispatchUntil(4);

            // Both callbacks must return without sending replies or running the queued Kill.
            UNIT_ASSERT(returned.WaitT(TDuration::Seconds(5)));
            UNIT_ASSERT(runtime.CaptureMailboxEvents(parent.Hint(), parent.NodeId()).empty());
            test.VerifyRunning(pid);
        }
        commands.back()();
        test.VerifyReaped(pid);
    }

    Y_UNIT_TEST(CancellationBeforePrepareKeepsStartupHandshake)
    {
        CheckActorCancellation(/*beforePrepare*/ true);
    }

    Y_UNIT_TEST(PoisonInterruptsRunAndSkipsQueuedPopBeforeKill)
    {
        CheckActorCancellation(/*beforePrepare*/ false);
    }

    Y_UNIT_TEST(CancelledPipeDoesNotStartQueuedRun)
    {
        TPipeExecutionTest test;
        auto runner = test.CreateRunner(/*fail*/ false, /*block*/ true);
        Y_DEFER { runner->Kill(); };
        UNIT_ASSERT(runner->Prepare().GetResult());
        const int pid = test.ReadPid();

        InterruptPipeRun(runner.Get());
        UNIT_ASSERT(IsPipeRunCancelled(runner.Get()));
        UNIT_ASSERT_EXCEPTION_CONTAINS(runner->Run(), yexception, "Pipe Run cancelled before initialization");
        runner->Kill();
        UNIT_ASSERT(!TFsPath(test.RunningFile).Exists());
        test.VerifyReaped(pid);
    }

    Y_UNIT_TEST(KillsAndReapsChild)
    {
        TPipeExecutionTest test;
        auto runner = test.CreateRunner();
        Y_DEFER {
            if (runner) {
                runner->Kill();
            }
        };
        UNIT_ASSERT_VALUES_EQUAL(runner->GetProtocolVersion(), 6);
        runner->Kill();
        const int pid = test.ReadPid();
        runner.Reset();
        test.VerifyReaped(pid);
    }
}

} // namespace NYql::NTaskRunnerProxy
