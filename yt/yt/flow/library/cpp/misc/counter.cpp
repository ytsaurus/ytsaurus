#include "counter.h"

#include <algorithm>
#include <cmath>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

TDuration TEmaWindow::Advance(TInstant now, TDuration window)
{
    const auto elapsed = now - LastUpdate_.value_or(now);
    LastUpdate_ = now;
    if (elapsed) {
        LastInterval_ = elapsed;
        ObservedTime_ += elapsed;
        ObservedWindows_ += elapsed / window;
        ObservedWeight_ = -std::expm1(-2 * ObservedWindows_);
    }

    // Updates at the same timestamp add to the last interval without decaying it again.
    if (LastInterval_) {
        const auto decay = std::exp(-2 * LastInterval_.SecondsFloat() / window.SecondsFloat());
        Decay_ = elapsed ? decay : 1.0;
        IntervalWeight_ = 1 - decay;
    }
    return elapsed;
}

TDuration TEmaWindow::GetObservedTime() const
{
    return ObservedTime_;
}

TInstant TEmaWindow::GetLastUpdate() const
{
    return LastUpdate_.value_or(TInstant::Zero());
}

////////////////////////////////////////////////////////////////////////////////

void TEmaCounterValue::Update(double total, const TEmaWindow& window)
{
    const auto delta = std::max(total - Total_, 0.0);
    Total_ = total;
    if (window.LastInterval_) {
        Rate_ *= window.Decay_;
        Rate_ += delta / window.LastInterval_.SecondsFloat() * window.IntervalWeight_;
    }
}

void TEmaCounterValue::Inc(double delta, const TEmaWindow& window)
{
    Update(Total_ + delta, window);
}

double TEmaCounterValue::GetTotal() const
{
    return Total_;
}

double TEmaCounterValue::GetRate(const TEmaWindow& window) const
{
    return window.ObservedWeight_ > 0 ? Rate_ / window.ObservedWeight_ : 0.0;
}

////////////////////////////////////////////////////////////////////////////////

TSimpleEmaCounter::TSimpleEmaCounter(TDuration window)
    : WindowDuration_(window)
{ }

void TSimpleEmaCounter::Update(double total, TInstant now)
{
    // An obsolete observation changes the reported total but not the rate baseline.
    Total_ = total;
    if (now >= Window_.GetLastUpdate()) {
        Window_.Advance(now, WindowDuration_);
        Value_.Update(total, Window_);
    }
}

void TSimpleEmaCounter::Inc(double count, TInstant now)
{
    Update(Total_ + count, now);
}

void TSimpleEmaCounter::ResetRate(TInstant now)
{
    Window_ = {};
    Value_ = {};
    Update(Total_, now);
}

std::optional<double> TSimpleEmaCounter::GetLastRate() const
{
    if (Window_.GetObservedTime() < WindowDuration_) {
        return std::nullopt;
    }
    return Value_.GetRate(Window_);
}

std::optional<double> TSimpleEmaCounter::GetDecayedRate(TInstant now) const
{
    if (now <= Window_.GetLastUpdate()) {
        return GetLastRate();
    }

    auto copy = *this;
    copy.Update(Value_.GetTotal(), now);
    return copy.GetLastRate();
}

double TSimpleEmaCounter::GetTotal() const
{
    return Total_;
}

void TSimpleEmaCounter::SetWindow(TDuration window)
{
    WindowDuration_ = window;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
