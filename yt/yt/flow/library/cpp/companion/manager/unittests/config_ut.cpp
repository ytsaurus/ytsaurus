#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/manager/companion_manager.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow::NCompanion {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TCompanionManagerParametersTest, IndependentRequestTimeoutsRoundTrip)
{
    auto check = [] (TStringBuf yson, TDuration control, TDuration batch) {
        SCOPED_TRACE(std::string(yson));
        auto params = NYTree::ConvertTo<TCompanionManagerParametersPtr>(NYson::TYsonString(yson));
        EXPECT_EQ(control, params->Timeout);
        EXPECT_EQ(batch, params->ProcessBatchTimeout);
        auto saved = NYTree::ConvertTo<TCompanionManagerParametersPtr>(NYson::ConvertToYsonString(params));
        EXPECT_EQ(control, saved->Timeout);
        EXPECT_EQ(batch, saved->ProcessBatchTimeout);
    };

    check("{}", TDuration::Seconds(10), TDuration::Minutes(10));
    check("{timeout=10000}", TDuration::Seconds(10), TDuration::Minutes(10));
    check("{timeout=250}", TDuration::MilliSeconds(250), TDuration::Minutes(10));
    check("{process_batch_timeout=250}", TDuration::Seconds(10), TDuration::MilliSeconds(250));
    check("{timeout=500;process_batch_timeout=250}", TDuration::MilliSeconds(500), TDuration::MilliSeconds(250));
    EXPECT_ANY_THROW(NYTree::ConvertTo<TCompanionManagerParametersPtr>(NYson::TYsonString(TStringBuf("{process_batch_timeout=0}"))));
}

TEST(TCompanionManagerParametersTest, JobReconciliationPeriodDefaultsAndRejectsNonPositive)
{
    auto params = New<TCompanionManagerParameters>();
    EXPECT_EQ(params->JobReconciliationPeriod, TDuration::Seconds(15));

    for (const auto* yson : {R"({"job_reconciliation_period" = 0;})", R"({"job_reconciliation_period" = -1;})"}) {
        EXPECT_ANY_THROW(NYTree::ConvertTo<TCompanionManagerParametersPtr>(NYson::TYsonString(TStringBuf(yson))));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanion
