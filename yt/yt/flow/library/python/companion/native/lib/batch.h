#pragma once

#include <yt/yt/flow/library/cpp/companion/server/batch_processor.h>

#include <CXX/Objects.hxx>

namespace NYT::NFlow::NPythonCompanion {

////////////////////////////////////////////////////////////////////////////////

void InitOutputType(Py::Dict module);

template <class T>
using TStateRows = std::vector<std::vector<NCompanion::TStateItem<T>>>;

struct TDecodedBatch
{
    struct TMessage
    {
        TKey Key;
        std::variant<TPayload, TRef> Payload;
    };

    const NProto::NCompanion::TReqProcessBatch& Request;
    std::string RequestId;
    std::vector<TMessage> Messages;
    std::vector<TKey> TimerKeys;
    std::vector<TKey> VisitKeys;
    TStateRows<TRef> InternalStates;
    TStateRows<TPayload> ExternalStates;
    TStateRows<TPayload> JoinedExternalStates;
};

// Borrow raw bytes only for internal state and custom stream codecs.
TDecodedBatch DecodeBatch(
    const NCompanionServer::TJobBatchInput& input,
    const THashSet<TStreamId>& customStreams);

Py::Object WrapBatch(const TDecodedBatch& batch);

void UnwrapBatch(
    const Py::Object& result,
    const THashSet<TStreamId>& customStreams,
    NCompanionServer::TJobBatchOutput* output);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NPythonCompanion
