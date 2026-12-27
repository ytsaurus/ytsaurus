#pragma once

#include "public.h"

#include "async_processor.h"
#include "message.h"
#include "timer.h"

#include <yt/yt/core/misc/error.h>

#include <library/cpp/yt/memory/ref_counted.h>

#include <optional>
#include <string>
#include <type_traits>
#include <vector>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Selects how a Swift computation identifies sibling output messages.
class TOutputMessageIdSuffix
{
public:
    enum class EMode
    {
        SequenceNumber,
        PayloadHash,
        UserDefined,
    };

    static TOutputMessageIdSuffix FromSequenceNumber();
    static TOutputMessageIdSuffix FromPayloadHash();
    static TOutputMessageIdSuffix FromUserDefined(std::string suffix);

    EMode GetMode() const;
    const std::string& GetValue() const;
    std::string Resolve(const TMessage& message, i64 sequenceNumber) const;

    bool operator==(const TOutputMessageIdSuffix&) const = default;

private:
    EMode Mode_;
    std::string Value_;

    explicit TOutputMessageIdSuffix(EMode mode, std::string value = {});
};

////////////////////////////////////////////////////////////////////////////////

struct TAddMessageOptions
{
    bool Distribute = true;
    TOutputMessageIdSuffix MessageIdSuffix = TOutputMessageIdSuffix::FromSequenceNumber();
};

////////////////////////////////////////////////////////////////////////////////

struct TFailedMessage
{
    TInputMessageConstPtr Message;
    TError Reason;
};

////////////////////////////////////////////////////////////////////////////////

//! Sink for messages and timers produced by a computation's (or process function's)
//! processing logic. The worker backs it with TRootOutputCollector / TOutputCollector
//! (see library/cpp/computation); tests back it with a recording implementation.
struct IOutputCollector
    : public TRefCounted
{
    // TODO(YTFLOW-500): drop the default and migrate downstream 2-arg callers.
    [[nodiscard]] virtual IOutputCollectorPtr SetParents(
        const std::vector<TInputMessageConstPtr>& messages,
        const std::vector<TInputTimerConstPtr>& timers,
        const std::vector<TInputVisitConstPtr>& visits = {}) = 0;
    //! Adds an output message.
    void AddMessage(TMessage&& message, TAddMessageOptions options = {});
    void AddMessage(TMessage&& message, bool distribute);

    //! Saves the selected input message and its failure in the current epoch.
    //! Requires an enabled failure handler and a native transform or materialized source host.
    //! Does not undo previously emitted output, timers, or state changes.
    void AddFailedMessage(const TInputMessageConstPtr& message, const TError& reason);

    virtual void AddTimer(TSystemTimestamp triggerTimestamp, std::optional<TSystemTimestamp> eventTimestamp = {}) = 0;
    virtual void AddTimer(const TStreamId& streamId, TSystemTimestamp triggerTimestamp, std::optional<TSystemTimestamp> eventTimestamp = {}) = 0;
    virtual void AddTimer(TTimer&& timer) = 0;

    //! Sends |task| to the async processor of |handle|; the result comes to its result handler in a later epoch.
    //! The parent must be a single swift timer, the root timer of the task. Only a step that adds no task may
    //! add outputs: a job restart fires the root timer again, so a task runs at least once.
    //! |task| converts to the task type of |handle|.
    template <CYsonMessage TTask, CYsonMessage TResult>
    void Add(const TAsyncProcessorHandle<TTask, TResult>& handle, std::type_identity_t<TIntrusivePtr<TTask>> task);

private:
    //! For a source computation, |options.Distribute| = false keeps the message out of the
    //! downstream output while still letting it advance the watermark. Other computations drop it.
    virtual void DoAddMessage(TMessage&& message, TAddMessageOptions options) = 0;
    virtual void DoAddFailedMessage(const TInputMessageConstPtr& message, const TError& reason);

    //! Throws by default: only a computation with async processors takes tasks.
    virtual void DoAddTask(const TAsyncProcessorDescriptorPtr& processor, TYsonMessagePtr task);
};

DEFINE_REFCOUNTED_TYPE(IOutputCollector);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow

#define OUTPUT_COLLECTOR_INL_H_
#include "output_collector-inl.h"
#undef OUTPUT_COLLECTOR_INL_H_
