#include "repair_reader.h"

#include <yt/yt/flow/library/cpp/common/message.h>

#include <yt/yt/flow/library/cpp/tables/repaired_messages.h>

#include <yt/yt/core/actions/current_invoker.h>

namespace NYT::NFlow {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

TRepairReader::TRepairReader(
    NTables::TRepairedMessagesStorePtr store,
    THashSet<TStreamId> inputStreamIds)
    : Store_(std::move(store))
    , InputStreamIds_(std::move(inputStreamIds))
{ }

TFuture<std::vector<TInputMessageConstPtr>> TRepairReader::GetNextBatch(
    const THashSet<TStreamId>& allowedStreams,
    TDuration pollPeriod,
    i64 rowLimit,
    i64 byteLimit)
{
    if (LastEmptyReadAt_ && TInstant::Now() - *LastEmptyReadAt_ < pollPeriod) {
        return std::nullopt;
    }

    // TODO(timoninmaxim): Support repairs for finite streams, including completion and recovery (YTFLOW-1045).
    std::vector<TStreamId> streams;
    for (const auto& streamId : InputStreamIds_) {
        if (allowedStreams.contains(streamId)) {
            streams.push_back(streamId);
        }
    }
    if (streams.empty()) {
        return std::nullopt;
    }

    return BIND([this, this_ = MakeStrong(this), streams = std::move(streams), rowLimit, byteLimit] {
        std::vector<TInputMessageConstPtr> messages;
        i64 remainingBytes = byteLimit;
        for (const auto& streamId : streams) {
            auto batch = WaitFor(Store_->Read(streamId, rowLimit - std::ssize(messages), remainingBytes))
                .ValueOrThrow();
            for (auto& message : batch) {
                remainingBytes -= message->ByteSize;
                messages.push_back(std::move(message));
            }
            if (!messages.empty() && (std::ssize(messages) >= rowLimit || remainingBytes <= 0)) {
                break;
            }
        }
        if (messages.empty()) {
            LastEmptyReadAt_ = TInstant::Now();
        } else {
            LastEmptyReadAt_.reset();
        }
        return messages;
    })
        .AsyncVia(GetCurrentInvoker())
        .Run();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
