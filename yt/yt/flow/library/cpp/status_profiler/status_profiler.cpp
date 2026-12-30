#include "status_profiler.h"

#include <yt/yt/core/actions/invoker.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/misc/collection_helpers.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <deque>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

using TStatusProfilerUnregistrator = std::function<void()>;

DEFINE_REFCOUNTED_TYPE(IStatusErrorState);
DEFINE_REFCOUNTED_TYPE(IStatusProfiler);

struct TStatusLoggingContext
    : public TRefCounted
{
    NLogging::TLogger Logger;
    TStatusProfilerLoggingOptions Options;
    NProfiling::TProfiler Profiler;
};

using TStatusLoggingContextPtr = TIntrusivePtr<TStatusLoggingContext>;

// Older flips are dropped, undercounting a component that flaps for the whole window.
constexpr int MaxTrackedTransitions = 256;

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TMuteState);

//! Every node owns one and links it to its parent's, so muting a node covers the subtree that existed
//! when it was muted as well as everything created under it afterwards.
class TMuteState
    : public TRefCounted
{
public:
    explicit TMuteState(TMuteStatePtr parent)
        : Parent_(std::move(parent))
    { }

    bool IsMuted() const
    {
        return Muted_.load(std::memory_order::relaxed) || (Parent_ && Parent_->IsMuted());
    }

    void SetMuted(bool muted)
    {
        Muted_.store(muted, std::memory_order::relaxed);
    }

private:
    const TMuteStatePtr Parent_;
    std::atomic<bool> Muted_ = false;
};

DEFINE_REFCOUNTED_TYPE(TMuteState);

////////////////////////////////////////////////////////////////////////////////

class TStatusErrorStateImpl
    : public IStatusErrorState
{
public:
    // #unregistrator holds parent alive, so the root can reach this node. Also it used to unlink from parent when object is destroyed.
    TStatusErrorStateImpl(
        TStatusProfilerUnregistrator unregistrator,
        std::string prefix,
        TStatusLoggingContextPtr loggingContext,
        TMuteStatePtr muteState)
        : Unregistrator_(std::move(unregistrator))
        , Prefix_(std::move(prefix))
        , LoggingContext_(std::move(loggingContext))
        , MuteState_(std::move(muteState))
        , BrokenGauge_(LoggingContext_->Profiler.WithTag("path", Prefix_).Gauge("/status_profiler/broken"))
    {
        BrokenGauge_.Update(0.0);
    }

    ~TStatusErrorStateImpl() override
    {
        if (Unregistrator_) {
            Unregistrator_();
        }
    }

    void SetError(TError error) override
    {
        const TInstant now = TInstant::Now();

        TPendingLog pending;
        {
            auto guard = Guard(Lock_);

            const bool wasBroken = Status_.IsOK.has_value() && !Status_.IsOK.value();
            const bool nowBroken = !error.IsOK();

            Status_.IsOK = error.IsOK();
            if (!nowBroken) {
                Status_.LastOKTime = now;
            } else if (!wasBroken) {
                LastBreakTime_ = now;
            }
            if (Error_.IsOK() != error.IsOK()) {
                Status_.LastStateChangeTime = now;
            }
            std::swap(Error_, error);

            UpdateBrokenGauge(nowBroken);
            pending = UpdateLoggingState(now, wasBroken, nowBroken);
        }

        EmitLog(pending);
    }

    void ClearError() override
    {
        SetError(TError());
    }

    TStatus GetStatus() const override
    {
        auto guard = Guard(Lock_);
        return Status_;
    }

    void CollectErrors(THashMap<std::string, TError>& result) const
    {
        if (MuteState_->IsMuted()) {
            return;
        }
        auto guard = Guard(Lock_);
        if (!Error_.IsOK()) {
            result[Prefix_] = Error_;
        }
    }

    void ReportStatus(TInstant now)
    {
        TPendingReport report;
        {
            auto guard = Guard(Lock_);
            // Mute can be flipped at any moment; this periodic pass is what makes the gauge follow it.
            UpdateBrokenGauge(Status_.IsOK.has_value() && !Status_.IsOK.value());
            report = BuildReport(now);
        }
        EmitReport(report);
    }

private:
    const TStatusProfilerUnregistrator Unregistrator_;
    const std::string Prefix_;
    const TStatusLoggingContextPtr LoggingContext_;
    const TMuteStatePtr MuteState_;
    NProfiling::TGauge BrokenGauge_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    TError Error_;
    TStatus Status_;

    struct TTransition
    {
        TInstant Time;
        bool ToError;
    };

    std::deque<TTransition> Transitions_;
    TInstant LastBreakTime_;
    TInstant LastErrorLogTime_;
    TInstant LastRecoverLogTime_;

    struct TPendingLog
    {
        enum class EKind
        {
            None,
            Break,
            StillBroken,
            Recover,
        };
        EKind Kind = EKind::None;
        TError Error;
        TDuration BrokenFor;
    };

    struct TPendingReport
    {
        bool ShouldReport = false;
        bool Broken = false;
        TError Error;
        std::optional<TDuration> TimeSinceLastOK;
        TDuration ErrorTimeInWindow;
        int BreakCountInWindow = 0;
        TDuration Window;
    };

    //! A muted component keeps logging one level down: the lines stay for debugging, but stop alerting.
    NLogging::ELogLevel GetBrokenLogLevel() const
    {
        return MuteState_->IsMuted() ? NLogging::ELogLevel::Info : NLogging::ELogLevel::Warning;
    }

    void UpdateBrokenGauge(bool nowBroken)
    {
        BrokenGauge_.Update(nowBroken && !MuteState_->IsMuted() ? 1.0 : 0.0);
    }

    TPendingLog UpdateLoggingState(TInstant now, bool wasBroken, bool nowBroken)
    {
        const auto throttle = LoggingContext_->Options.LogThrottle;

        const bool flipped = wasBroken != nowBroken;
        if (flipped) {
            RecordTransition(now, nowBroken);
        }

        TPendingLog pending;
        if (nowBroken) {
            if (now >= LastErrorLogTime_ + throttle) {
                LastErrorLogTime_ = now;
                pending.Kind = flipped ? TPendingLog::EKind::Break : TPendingLog::EKind::StillBroken;
                pending.Error = Error_;
                pending.BrokenFor = now - LastBreakTime_;
            }
        } else if (flipped) {
            // A separate throttle so a break/recover pair always logs both.
            if (now >= LastRecoverLogTime_ + throttle) {
                LastRecoverLogTime_ = now;
                pending.Kind = TPendingLog::EKind::Recover;
                pending.BrokenFor = now - LastBreakTime_;
            }
        }
        return pending;
    }

    void RecordTransition(TInstant now, bool toError)
    {
        Transitions_.push_back({.Time = now, .ToError = toError});
        while (std::ssize(Transitions_) > MaxTrackedTransitions) {
            Transitions_.pop_front();
        }
    }

    TPendingReport BuildReport(TInstant now)
    {
        const auto window = LoggingContext_->Options.StatusWindow;
        const auto windowStart = now - window;

        while (!Transitions_.empty() && Transitions_.front().Time < windowStart) {
            Transitions_.pop_front();
        }

        const bool broken = Status_.IsOK.has_value() && !Status_.IsOK.value();
        if (!broken && Transitions_.empty()) {
            return {};
        }

        // The earliest in-window flip's polarity gives the state entering the window.
        bool entryBroken = Transitions_.empty() ? broken : !Transitions_.front().ToError;
        TDuration errorTime;
        int breakCount = 0;
        TInstant cursor = windowStart;
        bool currentlyBroken = entryBroken;
        for (const auto& transition : Transitions_) {
            if (currentlyBroken) {
                errorTime += transition.Time - cursor;
            }
            cursor = transition.Time;
            currentlyBroken = transition.ToError;
            if (transition.ToError) {
                ++breakCount;
            }
        }
        if (currentlyBroken) {
            errorTime += now - cursor;
        }

        TPendingReport report;
        report.ShouldReport = true;
        report.Broken = broken;
        report.ErrorTimeInWindow = errorTime;
        report.BreakCountInWindow = breakCount;
        report.Window = window;
        if (broken) {
            report.Error = Error_;
            if (Status_.LastOKTime != TInstant::Zero()) {
                report.TimeSinceLastOK = now - Status_.LastOKTime;
            }
        }
        return report;
    }

    void EmitLog(const TPendingLog& pending)
    {
        if (pending.Kind == TPendingLog::EKind::None) {
            return;
        }
        const auto& Logger = LoggingContext_->Logger;
        const auto brokenLevel = GetBrokenLogLevel();
        switch (pending.Kind) {
            case TPendingLog::EKind::Break:
                YT_TLOG_EVENT(Logger, brokenLevel, "Component became broken")
                    .With("Component", Prefix_)
                    .With(pending.Error);
                break;
            case TPendingLog::EKind::StillBroken:
                YT_TLOG_EVENT(Logger, brokenLevel, "Component is still broken")
                    .With("Component", Prefix_)
                    .With("BrokenFor", pending.BrokenFor)
                    .With(pending.Error);
                break;
            case TPendingLog::EKind::Recover:
                YT_TLOG_INFO("Component recovered")
                    .With("Component", Prefix_)
                    .With("WasBrokenFor", pending.BrokenFor);
                break;
            case TPendingLog::EKind::None:
                break;
        }
    }

    void EmitReport(const TPendingReport& report)
    {
        if (!report.ShouldReport) {
            return;
        }
        const auto& Logger = LoggingContext_->Logger;
        if (report.Broken) {
            YT_TLOG_EVENT(Logger, GetBrokenLogLevel(), "Component status report")
                .With("Component", Prefix_)
                .With("Status", "Broken")
                .With("TimeSinceLastOK", report.TimeSinceLastOK)
                .With("ErrorTimeInWindow", report.ErrorTimeInWindow)
                .With("BreakCountInWindow", report.BreakCountInWindow)
                .With("Window", report.Window)
                .With(report.Error);
        } else {
            YT_TLOG_INFO("Component status report")
                .With("Component", Prefix_)
                .With("Status", "Recovered")
                .With("ErrorTimeInWindow", report.ErrorTimeInWindow)
                .With("BreakCountInWindow", report.BreakCountInWindow)
                .With("Window", report.Window);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TStatusProfilerImpl
    : public NYT::NFlow::IStatusProfiler
{
    using TRegistrationCookie = ui64;

    struct TChildHooks
    {
        std::function<void(THashMap<std::string, TError>&)> CollectErrors;
        std::function<void(TInstant)> ReportStatus;
    };

public:
    // #unregistrator holds parent alive, so the root can reach this node. Also it used to unlink from parent when object is destroyed.
    TStatusProfilerImpl(
        TStatusProfilerUnregistrator unregistrator,
        std::string prefix,
        TStatusLoggingContextPtr loggingContext,
        TMuteStatePtr muteState)
        : Unregistrator_(std::move(unregistrator))
        , Prefix_(std::move(prefix))
        , LoggingContext_(std::move(loggingContext))
        , MuteState_(std::move(muteState))
    { }

    ~TStatusProfilerImpl() override
    {
        if (ReportExecutor_) {
            YT_UNUSED_FUTURE(ReportExecutor_->Stop());
        }
        if (Unregistrator_) {
            Unregistrator_();
        }
    }

    void SetReportExecutor(NConcurrency::TPeriodicExecutorPtr executor)
    {
        ReportExecutor_ = std::move(executor);
    }

    template <typename TNode>
    TIntrusivePtr<TNode> CreateChild(TStringBuf nodePrefix)
    {
        THROW_ERROR_EXCEPTION_IF(nodePrefix.empty(), "Status profiler path component must not be empty");

        std::string childPrefix;
        childPrefix.reserve(Prefix_.size() + nodePrefix.size() + 1);
        childPrefix += Prefix_;
        if (!Prefix_.empty() && !Prefix_.ends_with('/') && !nodePrefix.starts_with('/')) {
            childPrefix += '/';
        }
        childPrefix += nodePrefix;

        auto guard = Guard(Lock_);
        auto cookie = RegistrationCookieCounter_++;
        auto node = New<TNode>(
            [this, this_ = MakeStrong(this), cookie] {
                auto guard = Guard(Lock_);
                Children_.erase(cookie);
            },
            std::move(childPrefix),
            LoggingContext_,
            New<TMuteState>(MuteState_));
        Children_[cookie] = TChildHooks{
            .CollectErrors = [weakNode = MakeWeak(node)] (THashMap<std::string, TError>& result) {
                if (auto node = weakNode.Lock()) {
                    node->CollectErrors(result);
                }
            },
            .ReportStatus = [weakNode = MakeWeak(node)] (TInstant now) {
                if (auto node = weakNode.Lock()) {
                    node->ReportStatus(now);
                }
            },
        };
        return node;
    }

    NYT::NFlow::IStatusErrorStatePtr ErrorState(TStringBuf name) override
    {
        return CreateChild<TStatusErrorStateImpl>(name);
    }

    NYT::NFlow::IStatusProfilerPtr WithPrefix(TStringBuf prefix) override
    {
        return CreateChild<TStatusProfilerImpl>(prefix);
    }

    void Mute(bool muted) override
    {
        MuteState_->SetMuted(muted);
    }

    bool IsMuted() const override
    {
        return MuteState_->IsMuted();
    }

    NYT::NFlow::IStatusProfiler::TUnitedProfilerStatus GetStatus() const override
    {
        NYT::NFlow::IStatusProfiler::TUnitedProfilerStatus status;
        CollectErrors(status.Errors);
        return status;
    }

    void CollectErrors(THashMap<std::string, TError>& result) const
    {
        auto collectors = SnapshotHooks(&TChildHooks::CollectErrors);
        for (const auto& collect : collectors) {
            collect(result);
        }
    }

    void ReportStatus(TInstant now)
    {
        auto reporters = SnapshotHooks(&TChildHooks::ReportStatus);
        for (const auto& report : reporters) {
            report(now);
        }
    }

private:
    const TStatusProfilerUnregistrator Unregistrator_;
    const std::string Prefix_;
    const TStatusLoggingContextPtr LoggingContext_;
    const TMuteStatePtr MuteState_;
    NConcurrency::TPeriodicExecutorPtr ReportExecutor_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    TRegistrationCookie RegistrationCookieCounter_ = 0;
    THashMap<TRegistrationCookie, TChildHooks> Children_;

    template <typename THook>
    std::vector<THook> SnapshotHooks(THook TChildHooks::*member) const
    {
        std::vector<THook> hooks;
        auto guard = Guard(Lock_);
        hooks.reserve(Children_.size());
        for (const auto& [cookie, childHooks] : Children_) {
            hooks.push_back(childHooks.*member);
        }
        return hooks;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TNullStatusErrorState
    : public IStatusErrorState
{
public:
    void SetError(TError /*error*/) override
    { }

    void ClearError() override
    { }

    IStatusErrorState::TStatus GetStatus() const override
    {
        return {};
    }
};

class TNullStatusProfiler
    : public IStatusProfiler
{
public:
    IStatusErrorStatePtr ErrorState(TStringBuf /*name*/) override
    {
        static const IStatusErrorStatePtr state = New<TNullStatusErrorState>();
        return state;
    }

    IStatusProfilerPtr WithPrefix(TStringBuf /*prefix*/) override
    {
        return this;
    }

    void Mute(bool /*muted*/) override
    { }

    bool IsMuted() const override
    {
        return false;
    }

    IStatusProfiler::TUnitedProfilerStatus GetStatus() const override
    {
        return {};
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

DEFINE_REFCOUNTED_TYPE(IStatusErrorState);
DEFINE_REFCOUNTED_TYPE(IStatusProfiler);

////////////////////////////////////////////////////////////////////////////////

IStatusProfilerPtr CreateStatusProfiler(
    const IInvokerPtr& invoker,
    const NLogging::TLogger& logger,
    const TStatusProfilerLoggingOptions& options,
    const NProfiling::TProfiler& profiler)
{
    auto loggingContext = New<TStatusLoggingContext>();
    loggingContext->Logger = logger;
    loggingContext->Options = options;
    loggingContext->Profiler = profiler;

    auto statusProfiler = New<TStatusProfilerImpl>(
        TStatusProfilerUnregistrator(),
        std::string(),
        loggingContext,
        New<TMuteState>(/*parent*/ nullptr));
    if (options.ReportPeriod != TDuration::Zero()) {
        auto executor = New<NConcurrency::TPeriodicExecutor>(
            invoker,
            BIND([weakProfiler = MakeWeak(statusProfiler)] {
                if (auto profiler = weakProfiler.Lock()) {
                    profiler->ReportStatus(TInstant::Now());
                }
            }),
            options.ReportPeriod);
        // Weak ref: the tree's destructor stops the executor.
        statusProfiler->SetReportExecutor(executor);
        executor->Start();
    }
    return statusProfiler;
}

IStatusProfilerPtr CreateSyncStatusProfiler(const NLogging::TLogger& logger)
{
    return CreateStatusProfiler(
        GetSyncInvoker(),
        logger,
        TStatusProfilerLoggingOptions{
            .LogThrottle = TDuration::Zero(),
            .ReportPeriod = TDuration::Zero(),
        });
}

IStatusProfilerPtr GetNullStatusProfiler()
{
    static const IStatusProfilerPtr profiler = New<TNullStatusProfiler>();
    return profiler;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
