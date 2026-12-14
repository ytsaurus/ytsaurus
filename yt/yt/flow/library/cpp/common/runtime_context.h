#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/common/timer.h>
#include <yt/yt/flow/library/cpp/common/yson_message.h>

#include <yt/yt/flow/library/cpp/serializer/serializer.h>

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/public.h>

#include <optional>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Read-only, per-call context handed to every process-function hook. Exposes watermark,
//! spec and stream-metadata accessors and message/timer construction helpers.
struct IRuntimeContext
    : public TRefCounted
{
    //! The owning computation's tracer, or null when the host provides none.
    //! Create epoch parts only on the computation's serialized invoker during an active epoch.
    virtual IComputationTracerPtr GetComputationTracer() const = 0;

    //! Event-time watermark of |streamId|.
    virtual TSystemTimestamp GetWatermark(const TStreamId& streamId) const = 0;
    //! Minimal event-time watermark across all input streams.
    virtual TSystemTimestamp GetInputEventWatermark() const = 0;
    //! Watermark state of the epoch being processed.
    virtual TWatermarkStatePtr GetEpochWatermarkState() const = 0;
    //! YT timestamp the controller acquired for the current epoch; trails real time by controller/heartbeat lag.
    virtual TSystemTimestamp GetCurrentTimestamp() const = 0;
    //! System timestamp assigned by the computation to outputs of the current Process call. Throws when unavailable.
    virtual TSystemTimestamp GetOutputSystemTimestamp() const;
    //! Globally unique, strictly increasing number minted from the cluster clock for the current
    //! epoch — physically a YT timestamp. Throws where none is published: in Swift computations,
    //! in process or in a companion.
    virtual TUniqueSeqNo GetEpochUniqueSeqNo() const = 0;

    virtual const TComputationSpecPtr& GetSpec() const = 0;
    virtual const TComputationStreamSpecStoragePtr& GetStreamSpecs() const = 0;
    //! Schema of the message key (equal to GetSpec()->GroupBySchema).
    virtual const NTableClient::TTableSchemaPtr& GetKeySchema() const = 0;

    //! Builds a message builder targeting an output stream. If |streamId| is omitted,
    //! uses the single output stream (throws if there is not exactly one).
    virtual TMessageBuilder MakeOutputMessageBuilder(std::optional<TStreamId> streamId = {}) const = 0;
    //! Converts a message to the output stream schema and sets its StreamId.
    virtual TMessage ConvertToOutputMessage(const TMessage& message, std::optional<TStreamId> streamId = {}) const = 0;
    //! Converts a typed YSON message into a wire message, guessing/validating the stream.
    virtual TMessage ConvertToMessage(const TYsonMessagePtr& ysonMessage) const = 0;
    virtual TTimer MakeTimer(
        const TKey& key,
        const TStreamId& streamId,
        TSystemTimestamp triggerTimestamp,
        TSystemTimestamp eventTimestamp) const = 0;

    //! Returns the distributed throttler client for |throttlerId|. Throws if it is not in
    //! the dynamic pipeline spec's ``throttlers`` (a configuration error).
    virtual NConcurrency::IThroughputThrottlerPtr GetThrottlerOrThrow(const TThrottlerId& throttlerId) = 0;
    virtual NConcurrency::IThroughputThrottlerPtr TryGetThrottler(const TThrottlerId& throttlerId) = 0;

    //! Raw static ``function_parameters`` map (never null; empty when absent).
    virtual NYTree::IMapNodePtr GetParametersNode() const = 0;

    //! Static function parameters parsed into the registered YSON struct, with defaults applied.
    //! Null if the spec names no processing function (possible only under the test builder).
    virtual NYTree::TYsonStructPtr GetParametersObject() const = 0;

    //! Static function parameters as the registered type |T|. Throws on a type mismatch.
    template <class T>
    TIntrusivePtr<T> GetParameters() const;

    //! Raw ``function_parameters`` map from the dynamic computation spec (never null; an empty
    //! map when the block is absent), reflecting the latest reconfiguration. Prefer the typed
    //! GetDynamicParameters<T>() helper.
    virtual NYTree::IMapNodePtr GetDynamicParametersNode() const = 0;

    //! The dynamic ``function_parameters`` block parsed into the registered YSON struct (defaults
    //! applied), reparsed only on reconfiguration. Null if the spec names no processing function
    //! (possible only under the test builder).
    virtual NYTree::TYsonStructPtr GetDynamicParametersObject() const = 0;

    //! The dynamic ``function_parameters`` as the YSON struct |T| the function registered (defaults
    //! applied if absent). |T| must match the registered dynamic-parameters type (throws otherwise).
    template <class T>
    TIntrusivePtr<T> GetDynamicParameters() const;

    //! Typed deserialization of an input message into a YSON struct. Context-free
    //! convenience over the free ::NYT::NFlow::ConvertToYsonMessage<T> helper.
    template <class T>
    TIntrusivePtr<T> ConvertToYsonMessage(const TInputMessageConstPtr& message) const;

    //! Typed deserialization of a message/timer key into a YSON struct, using GetKeySchema().
    template <class T>
    TIntrusivePtr<T> ConvertToYsonKey(const TKey& key) const;
};

DEFINE_REFCOUNTED_TYPE(IRuntimeContext)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow

#define RUNTIME_CONTEXT_INL_H_
#include "runtime_context-inl.h"
#undef RUNTIME_CONTEXT_INL_H_
