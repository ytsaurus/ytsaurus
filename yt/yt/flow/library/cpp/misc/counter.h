#pragma once

#include <util/datetime/base.h>

#include <optional>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Common observation history for counters updated at the same timestamps.
class TEmaWindow
{
public:
    //! Advance once before updating all values. Returns the time since the previous observation.
    TDuration Advance(TInstant now, TDuration window);

    TDuration GetObservedTime() const;
    TInstant GetLastUpdate() const;

private:
    friend class TEmaCounterValue;

    std::optional<TInstant> LastUpdate_;
    TDuration ObservedTime_;
    TDuration LastInterval_;
    double ObservedWindows_ = 0;
    double ObservedWeight_ = 0;
    double Decay_ = 1;
    double IntervalWeight_ = 0;
};

//! A new value has zero increments throughout the window's previous history.
class TEmaCounterValue
{
public:
    void Update(double total, const TEmaWindow& window);
    void Inc(double delta, const TEmaWindow& window);

    double GetTotal() const;
    double GetRate(const TEmaWindow& window) const;

private:
    double Total_ = 0;
    double Rate_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

//! Rates are normalized over the observed history and become available after one full window.
class TSimpleEmaCounter
{
public:
    explicit TSimpleEmaCounter(TDuration window = TDuration::Seconds(30));

    void Update(double total, TInstant now = TInstant::Now());

    void Inc(double count = 1, TInstant now = TInstant::Now());

    // Restarts rate observation at |now|, preserving the total and smoothing window.
    void ResetRate(TInstant now = TInstant::Now());

    // Returns the smoothed rate at the last observation timestamp, without read-time decay.
    std::optional<double> GetLastRate() const;

    // Returns the smoothed rate decayed to |now|, assuming no increments since the last update.
    std::optional<double> GetDecayedRate(TInstant now = TInstant::Now()) const;

    double GetTotal() const;

    void SetWindow(TDuration window);

private:
    TDuration WindowDuration_;
    TEmaWindow Window_;
    TEmaCounterValue Value_;
    double Total_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
