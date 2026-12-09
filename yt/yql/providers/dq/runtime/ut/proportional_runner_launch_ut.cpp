#include <yt/yql/providers/dq/runtime/file_cache.h>
#include <yt/yql/providers/dq/task_runner/tasks_runner_pipe.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/tempdir.h>

#include <util/generic/scope.h>

#include <util/stream/file.h>

#include <util/system/file.h>
#include <util/system/fs.h>

#include <algorithm>
#include <cerrno>
#include <iterator>
#include <sys/resource.h>
#include <unistd.h>

namespace NYql::NTaskRunnerProxy {
namespace {

TVector<TFileHandle> OccupyFreeDescriptors()
{
    TVector<TFileHandle> result;
    for (;;) {
        int fd = dup(STDERR_FILENO);
        if (fd < 0) {
            UNIT_ASSERT_VALUES_EQUAL(errno, EMFILE);
            return result;
        }
        result.emplace_back(fd);
    }
}

} // namespace

Y_UNIT_TEST_SUITE(TProportionalRunnerLaunchTest) {
    Y_UNIT_TEST(PortoMemoryLimitsSplitOnlyPortoDemand) {
        TTempDir root;
        const auto previousDirectory = NFs::CurrentWorkingDirectory();
        Y_DEFER { NFs::SetCurrentWorkingDirectory(previousDirectory); };
        NFs::SetCurrentWorkingDirectory(root.Name());

        TPipeFactoryOptions options;
        options.FileCache = MakeIntrusive<TFileCache>("cache", 1024);
        TFileOutput("staged").Write("#!/bin/sh\n[ \"$1\" = destroy ] && exit 0\nexec /bin/cat\n");
        options.FileCache->AddFile("staged", "cached");
        options.ExecPath = *options.FileCache->FindFile("cached");
        options.PortoCtlPath = options.ExecPath;
        options.PortoLayer = "layer";
        options.EnablePortoAnonLimitRaiseBeforeDestroy = false;
        options.Revision = "builtin";
        options.EnableProportionalRunnerPool = true;

        for (bool enablePorto : {false, true}) {
            options.EnablePorto = enablePorto;
            options.Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            auto factory = CreatePipeFactory(options);
            const auto missesWithoutTarget = options.Counters->FindCounter("PoolAcquireMissesWithoutTarget");
            auto request = [&] (const char* executable, const char* limit) {
                Yql::DqsProto::TTaskMeta meta;
                auto* file = meta.AddFiles();
                file->SetObjectType(Yql::DqsProto::TFile::EEXE_FILE);
                file->SetObjectId(executable);
                file = meta.AddFiles();
                file->SetObjectType(Yql::DqsProto::TFile::EUSER_FILE);
                file->SetObjectId("missing");
                auto* setting = meta.AddSettings();
                setting->SetName("_EnablePorto");
                setting->SetValue("true");
                setting = meta.AddSettings();
                setting->SetName("_PortoMemoryLimit");
                setting->SetValue(limit);
                NDqProto::TDqTask task;
                task.MutableMeta()->PackFrom(meta);
                UNIT_ASSERT_EXCEPTION_CONTAINS(factory->GetOld(nullptr, NDq::TDqTaskSettings(&task)),
                    std::runtime_error, "Cannot find object");
            };

            request("builtin", "1024");
            UNIT_ASSERT_VALUES_EQUAL(options.Counters->FindCounter("PoolAcquireHits")->Val(), enablePorto ? 0 : 1);
            for (const char* limit : {"1024", "2048", "4096", "8192"}) {
                request("cached", limit);
            }
            // The fourth plain request already has a target after the first three.
            UNIT_ASSERT_VALUES_EQUAL(missesWithoutTarget->Val(), enablePorto ? 5 : 3);
        }
    }

    SIMPLE_UNIT_FORKED_TEST(PartialPipeOpenFailurePreservesDescriptors) {
        TTempDir root;
        TPipeFactoryOptions options;
        options.ExecPath = "/bin/true";
        options.FileCache = MakeIntrusive<TFileCache>((root.Path() / "cache").GetPath(), 1024);
        options.Revision = "test";
        options.EnableProportionalRunnerPool = true;
        // The first warm launch is synchronous.
        options.MaxProcesses = 1;

        struct rlimit original;
        UNIT_ASSERT_VALUES_EQUAL(getrlimit(RLIMIT_NOFILE, &original), 0);
        auto limit = original;
        limit.rlim_cur = std::min<rlim_t>(limit.rlim_cur, 64);
        UNIT_ASSERT_VALUES_EQUAL(setrlimit(RLIMIT_NOFILE, &limit), 0);
        Y_DEFER { setrlimit(RLIMIT_NOFILE, &original); };

        for (int available : {2, 4}) {
            auto occupied = OccupyFreeDescriptors();
            UNIT_ASSERT(std::ssize(occupied) >= available);
            occupied.resize(std::ssize(occupied) - available);
            // One or two pipe pairs fit, then the next pipe() fails with EMFILE.
            UNIT_ASSERT_EXCEPTION_CONTAINS(CreatePipeFactory(options), TSystemError, "pipe");
            UNIT_ASSERT_VALUES_EQUAL(std::ssize(OccupyFreeDescriptors()), available);
        }
    }
}

} // namespace NYql::NTaskRunnerProxy
