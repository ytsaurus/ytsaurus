#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/client/config.h>
#include <yt/yt/flow/library/cpp/companion/manager/companion_entrypoint.h>
#include <yt/yt/flow/library/cpp/companion/manager/companion_process_manager.h>
#include <yt/yt/flow/library/cpp/companion/manager/process_manager_base.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/context_switch.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/library/process/process.h>

#include <library/cpp/testing/common/network.h>

#include <util/folder/path.h>
#include <util/folder/tempdir.h>
#include <util/stream/file.h>

#include <util/system/fs.h>
#include <util/system/getpid.h>

#include <stdexcept>

namespace NYT::NFlow::NCompanion {
namespace {

////////////////////////////////////////////////////////////////////////////////

//! Process manager that spawns a long-living dummy process and reports
//! health check results scripted by the test.
class TFakeProcessManager
    : public TProcessManagerBase
{
public:
    TFakeProcessManager(
        const IInvokerPtr& invoker,
        TCompanionExecutionConfigPtr companionConfig,
        TDuration startupGracePeriod,
        std::function<TError(int healthCheckIndex)> healthCheckScript,
        bool spawnFailingProcess = false,
        bool invalidParameters = false,
        IStatusProfilerPtr statusProfiler = CreateSyncStatusProfiler())
        : TProcessManagerBase(
            invoker,
            /*companionClient*/ nullptr,
            TExponentialBackoffOptions{
                .InvocationCount = 10000,
                .MinBackoff = TDuration::MilliSeconds(20),
                .MaxBackoff = TDuration::MilliSeconds(20),
            },
            /*restartDelay*/ TDuration::MilliSeconds(10),
            /*healthCheckInterval*/ TDuration::MilliSeconds(50),
            startupGracePeriod,
            /*metricsCollectionInterval*/ TDuration::Hours(1),
            NLogging::TLogger("FakeProcessManager"),
            NProfiling::TProfiler(),
            statusProfiler,
            std::move(companionConfig))
        , StatusProfiler_(std::move(statusProfiler))
        , HealthCheckScript_(std::move(healthCheckScript))
        , SpawnFailingProcess_(spawnFailingProcess)
        , InvalidParameters_(invalidParameters)
    { }

    int GetIncarnationCount() const
    {
        return IncarnationCount_.load();
    }

    int GetHealthCheckCount() const
    {
        return HealthCheckCount_.load();
    }

    const IStatusProfilerPtr& GetStatusProfiler() const
    {
        return StatusProfiler_;
    }

    //! Returns the session passed to each incarnation in its execution config.
    std::vector<std::string> GetIncarnationSessionIds() const
    {
        auto guard = Guard(SessionLock_);
        return IncarnationSessionIds_;
    }

    //! Makes every health check hang on |future| instead of consulting the script.
    //! Must be called before Start().
    void SetHealthCheckFuture(TFuture<void> future)
    {
        HealthCheckFuture_ = std::move(future);
    }

protected:
    void ValidateParameters() const override
    {
        if (InvalidParameters_) {
            THROW_ERROR_EXCEPTION("Companion parameters are invalid");
        }
    }

    TIntrusivePtr<TProcessBase> CreateProcessIncarnation(const TCompanionExecutionConfigPtr& config) override
    {
        ++IncarnationCount_;
        {
            auto guard = Guard(SessionLock_);
            IncarnationSessionIds_.push_back(config->SessionId);
        }
        if (SpawnFailingProcess_) {
            // A process that exits immediately, emulating a companion that fails right after start.
            auto process = New<TSimpleProcess>("/bin/false", /*copyEnv*/ true);
            return process;
        }
        auto process = New<TSimpleProcess>("/bin/sleep", /*copyEnv*/ true);
        process->AddArgument("30");
        return process;
    }

    TFuture<void> HealthCheck() override
    {
        auto healthCheckIndex = ++HealthCheckCount_;
        if (HealthCheckFuture_) {
            return HealthCheckFuture_;
        }
        auto error = HealthCheckScript_(healthCheckIndex);
        return error.IsOK() ? OKFuture : MakeFuture<void>(error);
    }

private:
    const IStatusProfilerPtr StatusProfiler_;
    const std::function<TError(int healthCheckIndex)> HealthCheckScript_;
    TFuture<void> HealthCheckFuture_;
    const bool SpawnFailingProcess_ = false;
    const bool InvalidParameters_ = false;
    std::atomic<int> IncarnationCount_ = 0;
    std::atomic<int> HealthCheckCount_ = 0;
    YT_DECLARE_SPIN_LOCK(TSpinLock, SessionLock_);
    std::vector<std::string> IncarnationSessionIds_;
};

DEFINE_REFCOUNTED_TYPE(TFakeProcessManager);

////////////////////////////////////////////////////////////////////////////////

//! Companion process manager whose health checks always pass.
class THealthyCompanionProcessManager
    : public TCompanionProcessManager
{
public:
    using TCompanionProcessManager::TCompanionProcessManager;

protected:
    TFuture<void> HealthCheck() override
    {
        return OKFuture;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TProcessManagerBaseTest
    : public ::testing::Test
{
protected:
    NConcurrency::TActionQueuePtr ActionQueue_ = New<NConcurrency::TActionQueue>("Test");

    TCompanionExecutionConfigPtr CompanionConfig_ = New<TCompanionExecutionConfig>();

    //! Reserve a port so Start() only looks for stale processes on a test-owned port.
    void SetUp() override
    {
        Port_ = NTesting::GetFreePort();
        CompanionConfig_->Port = Port_;
    }

private:
    NTesting::TPortHolder Port_;
};

TEST_F(TProcessManagerBaseTest, NoRestartsOnHealthCheckFailuresWithinStartupGracePeriod)
{
    auto manager = New<TFakeProcessManager>(
        ActionQueue_->GetInvoker(),
        CompanionConfig_,
        /*startupGracePeriod*/ TDuration::Minutes(1),
        [] (int /*healthCheckIndex*/) {
            return TError("Companion is not ready yet");
        });
    manager->Start();

    WaitForPredicate([&] {
        return manager->GetHealthCheckCount() >= 5;
    });
    EXPECT_EQ(1, manager->GetIncarnationCount());

    manager->Shutdown();
}

TEST_F(TProcessManagerBaseTest, SlowStartingCompanionRecoversWithinStartupGracePeriod)
{
    auto manager = New<TFakeProcessManager>(
        ActionQueue_->GetInvoker(),
        CompanionConfig_,
        /*startupGracePeriod*/ TDuration::Minutes(1),
        [] (int healthCheckIndex) {
            // The companion answers only after a few failed checks, emulating a slow start.
            return healthCheckIndex >= 3 ? TError() : TError("Companion is not ready yet");
        });
    manager->Start();

    // The early failures happen within the grace period, so the companion recovers
    // without being restarted.
    WaitForPredicate([&] {
        return manager->GetHealthCheckCount() >= 6;
    });
    EXPECT_EQ(1, manager->GetIncarnationCount());

    manager->Shutdown();
}

TEST_F(TProcessManagerBaseTest, RestartsOnHealthCheckFailuresAfterStartupGracePeriod)
{
    auto manager = New<TFakeProcessManager>(
        ActionQueue_->GetInvoker(),
        CompanionConfig_,
        /*startupGracePeriod*/ TDuration::Zero(),
        [] (int /*healthCheckIndex*/) {
            return TError("Companion is broken");
        });
    manager->Start();

    WaitForPredicate([&] {
        return manager->GetIncarnationCount() >= 3;
    });

    manager->Shutdown();
}

TEST_F(TProcessManagerBaseTest, ReportsRetryableErrorAfterStartFailure)
{
    // When the companion keeps failing to start, the manager surfaces a retryable error on the component status.
    auto manager = New<TFakeProcessManager>(
        ActionQueue_->GetInvoker(),
        CompanionConfig_,
        /*startupGracePeriod*/ TDuration::Minutes(1),
        // Health checks never matter here: the process exits on its own immediately.
        [] (int /*healthCheckIndex*/) {
            return TError("Companion is not ready yet");
        },
        /*spawnFailingProcess*/ true);
    manager->Start();

    // The failure is published on the component status.
    WaitForPredicate([&] {
        const auto& errors = manager->GetStatusProfiler()->GetStatus().Errors;
        for (const auto& [name, error] : errors) {
            if (error.GetMessage().find("Companion process was stopped") != std::string::npos) {
                return true;
            }
        }
        return false;
    });

    manager->Shutdown();
}

TEST_F(TProcessManagerBaseTest, EachIncarnationGetsANewSessionThatFinishesOnExit)
{
    // The process exits right away, so the manager keeps spawning new incarnations.
    auto manager = New<TFakeProcessManager>(
        ActionQueue_->GetInvoker(),
        CompanionConfig_,
        /*startupGracePeriod*/ TDuration::Minutes(1),
        [] (int /*healthCheckIndex*/) {
            return TError();
        },
        /*spawnFailingProcess*/ true);
    EXPECT_TRUE(manager->GetSessionId().empty());

    // Shared with the callback, which may still run after the test body while a killed process exits.
    struct TFinishedSessions
    {
        YT_DECLARE_SPIN_LOCK(TSpinLock, Lock);
        std::vector<std::string> SessionIds;

        std::vector<std::string> Get()
        {
            auto guard = Guard(Lock);
            return SessionIds;
        }
    };

    auto finishedSessions = std::make_shared<TFinishedSessions>();
    manager->SubscribeSessionFinished(BIND([finishedSessions] (const std::string& sessionId) {
        auto guard = Guard(finishedSessions->Lock);
        finishedSessions->SessionIds.push_back(sessionId);
    }));
    manager->Start();

    WaitForPredicate([&] {
        return finishedSessions->Get().size() >= 3;
    });
    manager->Shutdown();

    // An incarnation spawned during shutdown may still be running, so compare prefixes.
    auto incarnationSessionIds = manager->GetIncarnationSessionIds();
    auto finished = finishedSessions->Get();
    ASSERT_LE(finished.size(), incarnationSessionIds.size());
    for (int index = 0; index < std::ssize(finished); ++index) {
        EXPECT_EQ(incarnationSessionIds[index], finished[index]);
    }
    EXPECT_EQ(incarnationSessionIds.back(), manager->GetSessionId());
    THashSet<std::string> uniqueSessionIds(incarnationSessionIds.begin(), incarnationSessionIds.end());
    EXPECT_EQ(incarnationSessionIds.size(), uniqueSessionIds.size());
    EXPECT_FALSE(uniqueSessionIds.contains(""));
}

TEST_F(TProcessManagerBaseTest, RestartsPortlessCompanionAtTheSameSocket)
{
    TTempDir directory;
    auto configPath = (directory.Path() / "config").GetPath();
    auto socketDirectory = std::make_shared<TTempDir>();
    auto socketPath = (socketDirectory->Path() / "rpc.sock").GetPath();
    auto entrypoint = New<TCompanionEntrypoint>();
    entrypoint->Executable = "/bin/sh";
    // Leave a filesystem entry behind on SIGKILL and check that it is gone
    // before publishing the new incarnation's config.
    entrypoint->Args = {
        "-c",
        R"(test ! -e "$1" && touch "$1" && printenv YT_FLOW_COMPANION_CONFIG > "$2.tmp" && mv "$2.tmp" "$2" && exec sleep 30)",
        "companion",
        socketPath,
        configPath,
    };
    CompanionConfig_->Port = 0;
    CompanionConfig_->Transport = ECompanionTransport::YTRpc;
    CompanionConfig_->UnixDomainSocketPath = socketPath;
    auto statusProfiler = CreateSyncStatusProfiler();
    auto manager = New<THealthyCompanionProcessManager>(
        ActionQueue_->GetInvoker(),
        /*companionClient*/ nullptr,
        TExponentialBackoffOptions{
            .MinBackoff = TDuration::MilliSeconds(20),
            .MaxBackoff = TDuration::MilliSeconds(40),
        },
        /*restartDelay*/ TDuration::MilliSeconds(10),
        /*healthCheckInterval*/ TDuration::Hours(1),
        /*startupGracePeriod*/ TDuration::Minutes(1),
        /*metricsCollectionInterval*/ TDuration::Hours(1),
        NLogging::TLogger("CompanionProcessManager"),
        NProfiling::TProfiler(),
        statusProfiler,
        entrypoint,
        CompanionConfig_,
        socketDirectory);
    manager->Start();

    auto readConfig = [&] {
        return NYTree::ConvertTo<TCompanionExecutionConfigPtr>(
            NYson::TYsonString(TUnbufferedFileInput(configPath).ReadAll()));
    };
    WaitForPredicate([&] {
        return TFsPath(configPath).Exists();
    });
    auto config = readConfig();
    EXPECT_FALSE(config->SessionId.empty());
    EXPECT_EQ(manager->GetSessionId(), config->SessionId);
    EXPECT_EQ(ECompanionTransport::YTRpc, config->Transport);
    EXPECT_EQ(config->UnixDomainSocketPath, socketPath);
    EXPECT_EQ(0, config->Port);
    EXPECT_EQ(config->WorkerPid, GetPID());

    ASSERT_TRUE(NFs::Remove(socketPath));
    TFsPath(socketPath).MkDir();
    auto blocker = TFsPath(socketPath) / "blocker";
    TFileOutput(blocker.GetPath()).Finish();

    manager->Restart();
    WaitForPredicate([&] {
        const auto& errors = statusProfiler->GetStatus().Errors;
        for (const auto& [name, error] : errors) {
            if (ToString(error).find("Cannot remove") != std::string::npos) {
                return true;
            }
        }
        return false;
    });
    ASSERT_TRUE(NFs::Remove(blocker.GetPath()));
    WaitForPredicate([&] {
        return config->SessionId != readConfig()->SessionId;
    });
    auto restarted = readConfig();
    EXPECT_EQ(manager->GetSessionId(), restarted->SessionId);
    EXPECT_EQ(restarted->UnixDomainSocketPath, socketPath);

    manager->Shutdown();
    manager.Reset();
    socketDirectory.reset();
    WaitForPredicate([&] {
        return !TFsPath(socketPath).Parent().Exists();
    });
}

TEST_F(TProcessManagerBaseTest, ThrowsOnInvalidParameters)
{
    auto manager = New<TFakeProcessManager>(
        ActionQueue_->GetInvoker(),
        CompanionConfig_,
        /*startupGracePeriod*/ TDuration::Minutes(1),
        [] (int /*healthCheckIndex*/) {
            return TError("Companion is not ready yet");
        },
        /*spawnFailingProcess*/ false,
        /*invalidParameters*/ true);

    EXPECT_THROW(manager->Start(), std::exception);

    bool reported = false;
    const auto& errors = manager->GetStatusProfiler()->GetStatus().Errors;
    for (const auto& [name, error] : errors) {
        if (error.GetMessage().find("Companion process parameters are invalid") != std::string::npos) {
            reported = true;
            break;
        }
    }
    EXPECT_TRUE(reported);

    // The process is never spawned while the parameters are invalid.
    EXPECT_EQ(0, manager->GetIncarnationCount());

    manager->Shutdown();
}

TEST_F(TProcessManagerBaseTest, ThrowsWhenCompanionPortIsNotConfigured)
{
    CompanionConfig_->Port = 0;
    auto manager = New<TFakeProcessManager>(
        ActionQueue_->GetInvoker(),
        CompanionConfig_,
        /*startupGracePeriod*/ TDuration::Minutes(1),
        [] (int /*healthCheckIndex*/) {
            return TError();
        });

    EXPECT_THROW_WITH_SUBSTRING(manager->Start(), "at least three ports");
    EXPECT_EQ(0, manager->GetIncarnationCount());

    manager->Shutdown();
}

TEST_F(TProcessManagerBaseTest, ShutdownDoesNotContextSwitch)
{
    auto healthCheckPromise = NewPromise<void>();
    auto manager = New<TFakeProcessManager>(
        ActionQueue_->GetInvoker(),
        CompanionConfig_,
        /*startupGracePeriod*/ TDuration::Minutes(1),
        [] (int /*healthCheckIndex*/) {
            return TError();
        });
    // The health check never answers, so the health check callback stays in flight
    // and its Stop() future stays unset.
    manager->SetHealthCheckFuture(healthCheckPromise.ToFuture());
    manager->Start();

    WaitForPredicate([&] {
        return manager->GetHealthCheckCount() >= 1;
    });

    {
        // A companion manager is released from #TJobTracker::Reconfigure(), which forbids
        // context switches; waiting here would trip the fiber scheduler's verify.
        NConcurrency::TForbidContextSwitchGuard contextSwitchGuard;
        manager->Shutdown();
    }

    healthCheckPromise.Set();
}

////////////////////////////////////////////////////////////////////////////////

TEST(TSumProcessFamilyRssTest, SumsParentAndAllChildren)
{
    auto getRss = [] (int pid) -> i64 {
        switch (pid) {
            case 100:
                return 10;
            case 101:
                return 20;
            case 102:
                return 30;
            case 103:
                return 40;
            default:
                return 0;
        }
    };

    EXPECT_EQ(100, SumProcessFamilyRss(100, {101, 102, 103}, getRss));
}

TEST(TSumProcessFamilyRssTest, NoDescendantsReturnsParentOnly)
{
    auto getRss = [] (int /*pid*/) -> i64 {
        return 7;
    };

    EXPECT_EQ(7, SumProcessFamilyRss(42, {}, getRss));
}

TEST(TSumProcessFamilyRssTest, ParentPidInDescendantsListIsCountedOnce)
{
    auto getRss = [] (int pid) -> i64 {
        return pid == 42 ? 5 : 11;
    };

    // GetPidsUnderParent sometimes includes the parent itself.
    // Parent (5) + descendant 43 (11), parent must not double-count.
    EXPECT_EQ(16, SumProcessFamilyRss(42, {42, 43}, getRss));
}

TEST(TSumProcessFamilyRssTest, DeadChildIsSkipped)
{
    auto getRss = [] (int pid) -> i64 {
        if (pid == 101) {
            throw std::runtime_error("vanished");
        }
        return 10;
    };

    // Parent (10) + 102 (10); 101 throws and is skipped.
    EXPECT_EQ(20, SumProcessFamilyRss(100, {101, 102}, getRss));
}

TEST(TSumProcessFamilyRssTest, DeadParentStillSumsChildren)
{
    auto getRss = [] (int pid) -> i64 {
        if (pid == 100) {
            throw std::runtime_error("parent vanished");
        }
        return 7;
    };

    EXPECT_EQ(14, SumProcessFamilyRss(100, {101, 102}, getRss));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanion
