#include "repair_reader.h"

#include <yt/yt/flow/library/cpp/common/message.h>

#include <yt/yt/flow/library/cpp/tables/repaired_messages.h>

#include <yt/yt/core/actions/current_invoker.h>

#include <iterator>
#include <utility>

namespace NYT::NFlow {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

TRepairReader::TRepairReader(
    NTables::TRepairedMessagesStorePtr store,
    THashSet<TStreamId> inputStreamIds)
    : Store_(std::move(store))
    , InputStreamIds_(std::move(inputStreamIds))
{ }

TRepairReader::~TRepairReader()
{
    if (ReadFuture_) {
        ReadFuture_.Cancel(TError(NYT::EErrorCode::Canceled, "Repair reader destroyed"));
    }
}

std::vector<TInputMessageConstPtr> TRepairReader::GetNextBatch(
    const THashSet<TStreamId>& allowedStreams,
    TDuration pollPeriod,
    i64 rowLimit,
    i64 byteLimit)
{
    THashSet<TStreamId> inputs;
    for (const auto& streamId : InputStreamIds_) {
        if (allowedStreams.contains(streamId)) {
            inputs.insert(streamId);
        }
    }

    if (ReadFuture_) {
        if (!ReadFuture_.IsSet()) {
            return {};
        }

        auto messagesOrError = ReadFuture_.GetOrCrash();
        ReadFuture_.Reset();
        auto messages = std::move(messagesOrError.ValueOrThrow());
        if (ReadStreams_ != inputs) {
            return {};
        }

        if (messages.empty()) {
            LastEmptyReadAt_ = TInstant::Now();
        } else {
            LastEmptyReadAt_.reset();
            return messages;
        }
    }

    if (inputs.empty() ||
        (LastEmptyReadAt_ && TInstant::Now() - *LastEmptyReadAt_ < pollPeriod))
    {
        return {};
    }

    // TODO(timoninmaxim): Support repairs for finite streams, including completion and recovery (YTFLOW-1045).
    ReadStreams_ = std::move(inputs);
    ReadFuture_ = BIND([store = Store_, streams = ReadStreams_, rowLimit, byteLimit] {
        std::vector<TInputMessageConstPtr> messages;
        i64 remainingBytes = byteLimit;
        for (const auto& streamId : streams) {
            auto batch = WaitFor(store->Read(streamId, rowLimit - std::ssize(messages), remainingBytes))
                .ValueOrThrow();
            for (auto& message : batch) {
                remainingBytes -= message->ByteSize;
                messages.push_back(std::move(message));
            }
            if (!messages.empty() && (std::ssize(messages) >= rowLimit || remainingBytes <= 0)) {
                break;
            }
        }
        return messages;
    })
        .AsyncVia(GetCurrentInvoker())
        .Run();
    return {};
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
