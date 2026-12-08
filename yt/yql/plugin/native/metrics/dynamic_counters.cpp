#include "dynamic_counters.h"

#include <library/cpp/yt/memory/new.h>

#include <util/string/cast.h>

#include <algorithm>
#include <limits>

namespace NYql {
namespace {

class TCounterVisitor final
    : public NMonitoring::ICountableConsumer
{
public:
    explicit TCounterVisitor(NYT::NProfiling::ISensorWriter* writer)
        : Writer_(writer)
    { }

    void OnGroupBegin(const TString& name, const TString& value, const NMonitoring::TDynamicCounters*) override
    {
        if (GroupDepth_ > 0) {
            Writer_->PushTag({
                std::string("group_" + ToString(GroupDepth_ - 1) + "_" + name),
                std::string(value)});
        }
        ++GroupDepth_;
    }

    void OnGroupEnd(const TString&, const TString&, const NMonitoring::TDynamicCounters*) override
    {
        --GroupDepth_;
        if (GroupDepth_ > 0) {
            Writer_->PopTag();
        }
    }

    void OnCounter(const TString& label, const TString& name, const NMonitoring::TCounterForPtr* counter) override
    {
        const bool named = label != "sensor";
        if (named) {
            Writer_->PushTag({"counter_label", std::string(label)});
        }
        WriteValue("/" + name, counter->Val(), counter->ForDerivative());
        if (named) {
            Writer_->PopTag();
        }
    }

    void OnHistogram(const TString& label, const TString& name,
        NMonitoring::IHistogramSnapshotPtr snapshot, bool derivative) override
    {
        const bool named = label != "sensor";
        if (named) {
            Writer_->PushTag({"counter_label", std::string(label)});
        }
        const auto bucketName = "/" + name + "/bucket";
        for (int i = 0; i < static_cast<int>(snapshot->Count()); ++i) {
            const auto bound = snapshot->UpperBound(i);
            Writer_->PushTag({
                "upper_bound",
                bound == NMonitoring::HISTOGRAM_INF_BOUND ? "+Inf" : std::string(ToString(bound))});
            WriteHistogramValue(bucketName, snapshot->Value(i), derivative);
            Writer_->PopTag();
        }
        if (named) {
            Writer_->PopTag();
        }
    }

private:
    void WriteValue(TStringBuf name, i64 value, bool derivative)
    {
        if (derivative) {
            Writer_->AddCounter(name, value);
        } else {
            Writer_->AddGauge(name, value);
        }
    }

    void WriteHistogramValue(TStringBuf name, ui64 value, bool derivative)
    {
        if (derivative) {
            constexpr auto maxCounterValue = static_cast<ui64>(std::numeric_limits<i64>::max());
            Writer_->AddCounter(name, static_cast<i64>(std::min(value, maxCounterValue)));
        } else {
            Writer_->AddGauge(name, static_cast<double>(value));
        }
    }

    NYT::NProfiling::ISensorWriter* const Writer_;
    int GroupDepth_ = 0;
};

class TDynamicCountersProducer
    : public NYT::NProfiling::ISensorProducer
{
public:
    explicit TDynamicCountersProducer(NMonitoring::TDynamicCounterPtr counters)
        : Counters_(std::move(counters))
    { }

    void CollectSensors(NYT::NProfiling::ISensorWriter* writer) override
    {
        TCounterVisitor visitor(writer);
        Counters_->Accept(/*labelName*/ {}, /*labelValue*/ {}, visitor);
    }

private:
    const NMonitoring::TDynamicCounterPtr Counters_;
};

} // namespace

NYT::NProfiling::ISensorProducerPtr CreateDynamicCountersProducer(NMonitoring::TDynamicCounterPtr counters)
{
    return NYT::New<TDynamicCountersProducer>(std::move(counters));
}

} // namespace NYql
