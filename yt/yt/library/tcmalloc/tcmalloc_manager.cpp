#include "tcmalloc_manager.h"

#include "config.h"
#include "memory_profile_retention.h"

#include <yt/yt/library/profiling/solomon/registry.h>
#include <yt/yt/library/profiling/resource_tracker/resource_tracker.h>

#include <yt/yt/library/ytprof/external_pprof.h>
#include <yt/yt/library/ytprof/heap_profiler.h>
#include <yt/yt/library/ytprof/profile.h>

#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/proc.h>

#include <library/cpp/yt/memory/leaky_singleton.h>
#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <library/cpp/yt/system/exit.h>

#include <util/system/shellcommand.h>
#include <util/system/thread.h>

#include <tcmalloc/malloc_extension.h>
#include <tcmalloc/parameters.h>

#include <sys/socket.h>

#include <unistd.h>

#include <thread>
#include <mutex>
#include <condition_variable>

namespace NYT::NTCMalloc {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, Logger, "TCMalloc");

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TOomProfileManifest)

struct TOomProfileManifest
    : public NYTree::TYsonStruct
{
    std::string CurrentProfilePath;
    std::string PeakProfilePath;

    REGISTER_YSON_STRUCT(TOomProfileManifest);

    static void Register(TRegistrar registrar)
    {
        // TODO(babenko): fix names, see ytserver_mail_profile_link.py
        registrar.Parameter("heap_profile_path", &TThis::CurrentProfilePath)
            .Default();
        registrar.Parameter("peak_profile_path", &TThis::PeakProfilePath)
            .Default();
    }
};

DEFINE_REFCOUNTED_TYPE(TOomProfileManifest)

////////////////////////////////////////////////////////////////////////////////

std::string MakeIncompletePath(const std::string& path)
{
    return NYT::Format("%v%v", path, IncompleteMemoryProfileFileSuffix);
}

void CollectAndDumpMemoryProfile(const std::string& memoryProfilePath, tcmalloc::ProfileType profileType)
{
    auto profile = NYTProf::CaptureHeapProfile(profileType);
    SymbolizeByExternalPProf(&profile, NYTProf::TSymbolizationOptions{
        .RunTool = [] (const std::vector<std::string>& args) {
            TShellCommand command{args[0], TList<TString>{args.begin() + 1, args.end()}};
            command.Run();
        },
    });

    auto incompletePath = MakeIncompletePath(memoryProfilePath);

    // TODO(babenko): migrate to std::string
    TFileOutput output{TString(incompletePath)};
    NYTProf::WriteCompressedProfile(&output, profile);
    output.Finish();
    NFS::Rename(incompletePath, memoryProfilePath);
}

void MemoryProfileTimeoutHandler(int /*signal*/)
{
    AbortProcessDramatically(
        EProcessExitCode::GenericError,
        "Process hung while dumping heap profile");
}

void SetupMemoryProfileTimeout(int timeout)
{
    ::signal(SIGALRM, &MemoryProfileTimeoutHandler);
    ::alarm(timeout);
}

bool IsInternetSocket(int descriptor) noexcept
{
    sockaddr_storage address;
    socklen_t addressSize = sizeof(address);
    return ::getsockname(descriptor, reinterpret_cast<sockaddr*>(&address), &addressSize) == 0 &&
        (address.ss_family == AF_INET || address.ss_family == AF_INET6);
}

void DumpManifest(const TOomProfileManifestPtr& manifest, const std::string& fileName)
{
    auto incompleteFileName = MakeIncompletePath(fileName);

    // TODO(babenko): migrate to std::string
    TFileOutput output{TString(incompleteFileName)};
    NYson::TBufferedYsonWriter writer(&output, NYson::EYsonFormat::Pretty);
    Serialize(manifest, &writer);
    writer.Flush();
    output.Finish();
    NFS::Rename(incompleteFileName, fileName);
}

TErrorOr<TMemoryProfileCleanupResult> TryApplyMemoryProfileRetention(const THeapSizeLimitConfigPtr& config)
{
    if (!config->MemoryProfileRetention) {
        return TMemoryProfileCleanupResult{};
    }

    try {
        return CleanupMemoryProfiles(
            *config->MemoryProfileDumpPath,
            config->MemoryProfileDumpFilenameSuffix,
            config->MemoryProfileRetention);
    } catch (const std::exception& ex) {
        return TError(ex);
    }
}

////////////////////////////////////////////////////////////////////////////////

class TMemoryLimitHandler
    : public TRefCounted
{
public:
    explicit TMemoryLimitHandler(THeapSizeLimitConfigPtr config)
        : Config_(std::move(config))
    {
        Thread_ = std::thread([this] {
            Handle();
        });
    }

    ~TMemoryLimitHandler()
    {
        {
            std::unique_lock<std::mutex> lock(Mutex_);
            Fired_ = true;
            CV_.notify_all();
        }

        Thread_.join();
    }

    void Fire()
    {
        std::unique_lock<std::mutex> lock(Mutex_);
        Fired_ = true;
        NeedToHandle_ = true;
        CV_.notify_all();
    }

private:
    const THeapSizeLimitConfigPtr Config_;

    bool Fired_ = false;
    bool NeedToHandle_ = false;
    std::mutex Mutex_;
    std::condition_variable CV_;
    std::thread Thread_;

    void Handle()
    {
        std::unique_lock<std::mutex> lock(Mutex_);
        CV_.wait(lock, [&] {
            return Fired_;
        });

        if (!NeedToHandle_) {
            return;
        }

        auto timestamp = TInstant::Now().FormatLocalTime("%Y%m%dT%H%M%S");
        auto manifest = New<TOomProfileManifest>();
        auto manifestPath = GetManifestPath(timestamp);
        manifest->CurrentProfilePath = GetCurrentDumpPath(timestamp);
        manifest->PeakProfilePath = GetPeakDumpPath(timestamp);

        auto tags = NProfiling::TSolomonRegistry::Get()->GetDynamicTags();
        auto now = TInstant::Now();
        Cerr << now.FormatLocalTime("%Y-%m-%d %H:%M:%S,")
            << Sprintf("%06d", now.MicroSecondsOfSecond())
            << "\tMemory limit reached ("
            << JoinToString(
                tags.begin(),
                tags.end(),
                [] (TStringBuilderBase* builder, const NProfiling::TTag& tag) {
                    builder->AppendFormat("%v: %v", tag.first, tag.second);
                })
            << ')' << Endl;

        Cerr << "*** Forking process to write heap profiles" << Endl
            << "  current:  " << manifest->CurrentProfilePath << Endl
            << "  peak:     " << manifest->PeakProfilePath << Endl
            << "  manifest: " << manifestPath << Endl;

        SetupMemoryProfileTimeout(Config_->MemoryProfileDumpTimeout.Seconds());

        auto childPid = fork();
        if (childPid == 0) {
            SetupMemoryProfileTimeout(Config_->MemoryProfileDumpTimeout.Seconds());
            TryCloseDescriptors([] (int descriptor) noexcept {
                return descriptor > STDERR_FILENO && IsInternetSocket(descriptor);
            });
            try {
                NFS::MakeDirRecursive(*Config_->MemoryProfileDumpPath);
                CollectAndDumpMemoryProfile(manifest->CurrentProfilePath, tcmalloc::ProfileType::kHeap);
                CollectAndDumpMemoryProfile(manifest->PeakProfilePath, tcmalloc::ProfileType::kPeakHeap);
                DumpManifest(manifest, manifestPath);

                Cerr << "*** Heap profiles are written" << Endl;
            } catch (const std::exception& ex) {
                Cerr << "*** Failed to dump memory profiles: " << ex.what() << Endl;
            }

            auto resultOrError = TryApplyMemoryProfileRetention(Config_);
            if (resultOrError.IsOK()) {
                const auto& result = resultOrError.Value();
                if (result.RemovedDumpCount != 0 ||
                    result.RemovedOrphanFileCount != 0 ||
                    result.FailedRemovalCount != 0)
                {
                    Cerr << "*** Memory profile retention applied"
                        << " (RemovedDumpCount: " << result.RemovedDumpCount
                        << ", RemovedOrphanFileCount: " << result.RemovedOrphanFileCount
                        << ", FailedRemovalCount: " << result.FailedRemovalCount
                        << ", RemovedByteCount: " << result.RemovedByteCount << ')' << Endl;
                }
            } else {
                Cerr << "*** Failed to apply memory profile retention: "
                    << ToString(static_cast<const TError&>(resultOrError)) << Endl;
            }

            AbortProcessSilently(EProcessExitCode::OK);
        }

        if (childPid < 0) {
            Cerr << "*** Fork failed: " << LastSystemErrorText() << Endl;
            AbortProcessSilently(EProcessExitCode::GenericError);
        }

        ExecWaitForChild(childPid);
        AbortProcessSilently(EProcessExitCode::OK);
    }

    auto MakeSuffixFormatter(const std::string& timestamp) const
    {
        return NYT::MakeFormatterWrapper([this, &timestamp] (TStringBuilderBase* builder) {
            if (Config_->MemoryProfileDumpFilenameSuffix) {
                builder->AppendFormat("%v_", *Config_->MemoryProfileDumpFilenameSuffix);
            }
            FormatValue(builder, timestamp, "v");
        });
    }

    std::string GetCurrentDumpPath(const std::string& timestamp) const
    {
        return Format(
            "%v/%v%v%v",
            Config_->MemoryProfileDumpPath,
            CurrentMemoryProfileFilePrefix,
            MakeSuffixFormatter(timestamp),
            MemoryProfileFileExtension);
    }

    std::string GetPeakDumpPath(const std::string& timestamp) const
    {
        return Format(
            "%v/%v%v%v",
            Config_->MemoryProfileDumpPath,
            PeakMemoryProfileFilePrefix,
            MakeSuffixFormatter(timestamp),
            MemoryProfileFileExtension);
    }

    std::string GetManifestPath(const std::string& timestamp) const
    {
        return Format(
            "%v/%v%v%v",
            Config_->MemoryProfileDumpPath,
            OomMemoryProfileManifestFilePrefix,
            MakeSuffixFormatter(timestamp),
            OomMemoryProfileManifestFileExtension);
    }

    void ExecWaitForChild(int pid)
    {
        Cerr << "*** Start waiting for the child" << Endl;

        auto command = Format("while [ -e /proc/%v ]; do sleep 1; done;", pid);
        execl("/bin/bash", "/bin/bash", "-c",  command.c_str(), (void*)nullptr);

        Cerr << "*** Failed to switch main process to dummy child waiter: "
            << LastSystemErrorText() << Endl;
    }
};

DEFINE_REFCOUNTED_TYPE(TMemoryLimitHandler);

////////////////////////////////////////////////////////////////////////////////

template <class TMallocExtension>
concept CSupportsLimitHandler = requires (TMallocExtension extension)
{
    { extension.GetSoftMemoryLimitHandler() };
};

template <typename TMallocExtension, typename THandler>
void SetSoftMemoryLimitHandler(THandler)
{
    Cerr << "TCMalloc does not support memory limit handler" << Endl;
}

template <CSupportsLimitHandler TMallocExtension, typename THandler>
void SetSoftMemoryLimitHandler(THandler handler)
{
    TMallocExtension::SetSoftMemoryLimitHandler(handler);
}

////////////////////////////////////////////////////////////////////////////////

class TMemoryLimitHandlerInstaller
{
public:
    static TMemoryLimitHandlerInstaller* Get()
    {
        return LeakySingleton<TMemoryLimitHandlerInstaller>();
    }

    void Reconfigure(const THeapSizeLimitConfigPtr& config)
    {
        if (config->DumpMemoryProfileOnViolation) {
            Enable(config);
        } else {
            Disable();
        }
    }

private:
    DECLARE_LEAKY_SINGLETON_FRIEND();

    TAtomicIntrusivePtr<TMemoryLimitHandler> LimitHandler_;

    TMemoryLimitHandlerInstaller()
    {
        SetSoftMemoryLimitHandler<tcmalloc::MallocExtension>(&HandleTCMallocLimit);
    }

    static void HandleTCMallocLimit()
    {
        if (auto handler = Get()->LimitHandler_.Acquire()) {
            handler->Fire();
        }
    }

    void Enable(const THeapSizeLimitConfigPtr& config)
    {
        if (LimitHandler_.Acquire()) {
            return;
        }

        TAtomicIntrusivePtr<TMemoryLimitHandler>::TRawPtr expected = nullptr;
        LimitHandler_.CompareAndSwap(expected, New<TMemoryLimitHandler>(config));
    }

    void Disable()
    {
        LimitHandler_.Reset();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TLimitsAdjuster
{
public:
    static TLimitsAdjuster* Get()
    {
        return LeakySingleton<TLimitsAdjuster>();
    }

    void Reconfigure(const TTCMallocConfigPtr& config)
    {
        i64 totalMemory = GetAnonymousMemoryLimit();
        AdjustPageHeapLimit(totalMemory, config);
        AdjustAggressiveReleaseThreshold(totalMemory, config);
    }

    i64 GetAggressiveReleaseThreshold()
    {
        return AggressiveReleaseThreshold_;
    }

private:
    DECLARE_LEAKY_SINGLETON_FRIEND();

    TLimitsAdjuster() = default;

    struct TAllocatorMemoryLimit
    {
        size_t Limit;
        bool Hard;
    };

    TAllocatorMemoryLimit AppliedLimit_;
    i64 AggressiveReleaseThreshold_ = 0;


    void AdjustPageHeapLimit(i64 totalMemory, const TTCMallocConfigPtr& config)
    {
        auto proposed = ProposeHeapMemoryLimit(totalMemory, config);

        if (proposed.Limit == AppliedLimit_.Limit && proposed.Hard == AppliedLimit_.Hard) {
            // Already applied.
            return;
        }

        YT_TLOG_INFO("Changing TCMalloc memory limit")
            .With("Limit", proposed.Limit)
            .With("Hard", proposed.Hard);

        if (proposed.Hard) {
            tcmalloc::MallocExtension::SetMemoryLimit(proposed.Limit, tcmalloc::MallocExtension::LimitKind::kHard);
        } else {
            tcmalloc::MallocExtension::SetMemoryLimit(proposed.Limit, tcmalloc::MallocExtension::LimitKind::kSoft);
        }

        AppliedLimit_ = proposed;
    }

    void AdjustAggressiveReleaseThreshold(i64 totalMemory, const TTCMallocConfigPtr& config)
    {
        if (totalMemory && config->AggressiveReleaseThresholdRatio) {
            AggressiveReleaseThreshold_ = *config->AggressiveReleaseThresholdRatio * totalMemory;
        } else {
            AggressiveReleaseThreshold_ = config->AggressiveReleaseThreshold;
        }
    }

    i64 GetAnonymousMemoryLimit() const
    {
        return NProfiling::TResourceTracker::GetAnonymousMemoryLimit();
    }

    TAllocatorMemoryLimit ProposeHeapMemoryLimit(i64 totalMemory, const TTCMallocConfigPtr& config) const
    {
        const auto& heapSizeConfig = config->HeapSizeLimit;

        if (totalMemory == 0 || !heapSizeConfig->ContainerMemoryRatio && !heapSizeConfig->ContainerMemoryMargin) {
            return {};
        }

        TAllocatorMemoryLimit proposed;
        proposed.Hard = heapSizeConfig->Hard;

        i64 marginLimit = heapSizeConfig->ContainerMemoryMargin
            ? totalMemory - *heapSizeConfig->ContainerMemoryMargin
            : 0L;

        i64 ratioLimit = heapSizeConfig->ContainerMemoryRatio
            ? *heapSizeConfig->ContainerMemoryRatio * totalMemory
            : 0L;

        // It is guaranteed that the maximum is non-negative.
        proposed.Limit = std::max(marginLimit, ratioLimit);

        return proposed;
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TTCMallocManagerImpl
{
public:
    static TTCMallocManagerImpl* Get()
    {
        return LeakySingleton<TTCMallocManagerImpl>();
    }

    void Configure(const TTCMallocConfigPtr& config)
    {
        if (config->MadvisePreference) {
            using MadvisePreference = tcmalloc::tcmalloc_internal::MadvisePreference;
            auto convert = [](EMadvisePreference opt) {
                switch (opt) {
                    case EMadvisePreference::Never:
                        return MadvisePreference::kNever;
                    case EMadvisePreference::DontNeed:
                        return MadvisePreference::kDontNeed;
                    case EMadvisePreference::Free:
                        return MadvisePreference::kFreeOnly;
                    case EMadvisePreference::FreeAndDontNeed:
                        return MadvisePreference::kFreeAndDontNeed;
                }
            };
            TCMalloc_Internal_SetMadvise(convert(*config->MadvisePreference));
        }

        tcmalloc::MallocExtension::SetProfileSamplingInterval(config->ProfileSamplingRate);
        tcmalloc::MallocExtension::SetMaxPerCpuCacheSize(config->MaxPerCpuCacheSize);
        tcmalloc::MallocExtension::SetMaxTotalThreadCacheBytes(config->MaxTotalThreadCacheBytes);
        tcmalloc::MallocExtension::SetBackgroundReleaseRate(
            tcmalloc::MallocExtension::BytesPerSecond{static_cast<size_t>(config->BackgroundReleaseRate)});

        tcmalloc::MallocExtension::EnableForkSupport();

        if (config->GuardedSamplingRate) {
            tcmalloc::MallocExtension::SetGuardedSamplingInterval(*config->GuardedSamplingRate);
            tcmalloc::MallocExtension::ActivateGuardedSampling();
        }

        auto oldConfig = Config_.Acquire();
        Config_.Store(config);

        // NB: Fail-fast is static: it is applied at the initial configuration only.
        if (!oldConfig && config->FailFastOnOom) {
            tcmalloc::MallocExtension::SetFailFastOnOomExitCode(
                ToUnderlying(EProcessExitCode::OutOfMemory));
        }

        // NB: Retention is static: it is applied at the initial configuration only.
        if (!oldConfig) {
            const auto& heapSizeLimitConfig = config->HeapSizeLimit;
            auto resultOrError = TryApplyMemoryProfileRetention(heapSizeLimitConfig);
            if (resultOrError.IsOK()) {
                const auto& result = resultOrError.Value();
                if (result.RemovedDumpCount != 0 ||
                    result.RemovedOrphanFileCount != 0 ||
                    result.FailedRemovalCount != 0)
                {
                    YT_TLOG_INFO("Memory profile retention applied")
                        .With("Path", *heapSizeLimitConfig->MemoryProfileDumpPath)
                        .With("RemovedDumpCount", result.RemovedDumpCount)
                        .With("RemovedOrphanFileCount", result.RemovedOrphanFileCount)
                        .With("FailedRemovalCount", result.FailedRemovalCount)
                        .With("RemovedByteCount", result.RemovedByteCount);
                }
            } else {
                YT_TLOG_WARNING("Failed to apply memory profile retention")
                    .With("Path", *heapSizeLimitConfig->MemoryProfileDumpPath)
                    .With(resultOrError);
            }
        }

        if (tcmalloc::MallocExtension::NeedsProcessBackgroundActions()) {
            std::call_once(InitAggressiveReleaseThread_, [&] {
                std::thread([&] {
                    ::TThread::SetCurrentThreadName("TCMallocHelper");

                    while (true) {
                        auto config = Config_.Acquire();
                        TLimitsAdjuster::Get()->Reconfigure(config);
                        TMemoryLimitHandlerInstaller::Get()->Reconfigure(config->HeapSizeLimit);

                        auto freeBytes = tcmalloc::MallocExtension::GetNumericProperty("tcmalloc.page_heap_free");
                        YT_VERIFY(freeBytes);

                        if (static_cast<i64>(*freeBytes) > TLimitsAdjuster::Get()->GetAggressiveReleaseThreshold()) {

                            YT_TLOG_DEBUG("Aggressively releasing memory")
                                .With("FreeBytes", static_cast<i64>(*freeBytes))
                                .With("Threshold", TLimitsAdjuster::Get()->GetAggressiveReleaseThreshold());

                            tcmalloc::MallocExtension::ReleaseMemoryToSystem(config->AggressiveReleaseSize);
                        }

                        Sleep(config->AggressiveReleasePeriod);
                    }
                }).detach();

#ifdef NDEBUG
                // NB: When compiled with assertions enabled, tcmalloc runs heavy background
                // sanity checks which may cause a severe performance degradation.
                std::thread([] {
                    ::TThread::SetCurrentThreadName("TCMallocBack");
                    tcmalloc::MallocExtension::ProcessBackgroundActions();
                    YT_ABORT();
                }).detach();
#endif
            });
        }
    }

private:
    DECLARE_LEAKY_SINGLETON_FRIEND();

    TTCMallocManagerImpl() = default;

    TAtomicIntrusivePtr<TTCMallocConfig> Config_;
    std::once_flag InitAggressiveReleaseThread_;
};

////////////////////////////////////////////////////////////////////////////////

void TTCMallocManager::Configure(const TTCMallocConfigPtr& config)
{
    TTCMallocManagerImpl::Get()->Configure(config);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTCMalloc
