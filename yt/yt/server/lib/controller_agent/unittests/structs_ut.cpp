#include <yt/yt/server/lib/controller_agent/structs.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/yt/string/enum.h>

#include <utility>

namespace NYT::NControllerAgent {
namespace {

using NYT::ToProto;
using NScheduler::EAbortReason;

////////////////////////////////////////////////////////////////////////////////

EAbortReason GetReportedAbortReason(const TError& error)
{
    NProto::TJobStatus status;
    status.set_state(ToProto(EJobState::Aborted));
    ToProto(status.mutable_result()->mutable_error(), error);
    return TAbortedJobSummary(&status, NLogging::TLogger()).AbortReason;
}

TEST(TAbortedJobSummaryTest, MalformedAbortReason)
{
    auto error = TError("Job aborted").With("abort_reason", true);

    EXPECT_EQ("unrecognized_abort_reason", FormatEnum(GetReportedAbortReason(error)));
}

TEST(TAbortedJobSummaryTest, StringAbortReason)
{
    const std::pair<const char*, const char*> cases[] = {
        {"future_abort_reason", "unrecognized_abort_reason"},
        {"other", "other"},
        {"unknown", "unknown"},
        {"job_not_known", "job_not_known"},
    };

    for (const auto& [reason, expectedReason] : cases) {
        SCOPED_TRACE(reason);

        auto error = TError("Job aborted").With("abort_reason", reason);
        EXPECT_EQ(expectedReason, FormatEnum(GetReportedAbortReason(error)));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NControllerAgent
