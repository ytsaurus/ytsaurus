#include "batch.h"
#include "row.h"

#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>
#include <yt/yt/flow/library/cpp/companion/client/batch_codec.h>

#include <yt/yt/python/common/helpers.h>

#include <library/cpp/yt/compact_containers/compact_vector.h>

#include <util/string/cast.h>

#include <CXX/Extensions.hxx>

#include <utility>

namespace NYT::NFlow::NPythonCompanion {

using namespace NCompanionServer;

////////////////////////////////////////////////////////////////////////////////

namespace {

template <class TPayloadType>
TStateRows<TPayloadType> DecodeStates(
    const google::protobuf::RepeatedPtrField<NProto::NCompanion::TState>& states,
    const std::vector<TSharedRef>& attachments)
{
    TStateRows<TPayloadType> result;
    result.reserve(states.size());
    for (const auto& state : states) {
        THROW_ERROR_EXCEPTION_UNLESS(state.format() == 0 && state.proto_type().empty(),
            "C++ Python companion prototype supports only simple-row external states");
        auto& rows = result.emplace_back();
        rows.reserve(state.stateitems_size());
        for (const auto& item : state.stateitems()) {
            auto& entry = rows.emplace_back();
            entry.Key = TKey(DecodeRow(TRef::FromString(item.key())));
            entry.Reset = item.reset();
            auto bytes = TRef::FromString(item.state());
            if (item.has_state_attachment()) {
                THROW_ERROR_EXCEPTION_IF(item.reset() || item.has_state(), "Invalid attached companion state value");
                bytes = NCompanion::GetBatchAttachment(attachments, item.state_attachment());
            }
            if constexpr (std::is_same_v<TPayloadType, TRef>) {
                entry.State = bytes;
            } else if (!entry.Reset) {
                entry.State = TPayload(DecodeRow(bytes));
            }
        }
    }
    return result;
}

Py::Object WrapValue(TRef bytes)
{
    return Py::Bytes(bytes.Begin(), bytes.Size());
}

Py::Object WrapValue(const TPayload& payload)
{
    return payload.Underlying() ? WrapRow(payload.Underlying()) : Py::None();
}

Py::List WrapStates(const auto& states, const auto& rows)
{
    Py::List result;
    for (int index = 0; index < states.size(); ++index) {
        const auto& state = states[index];
        Py::List items;
        for (const auto& item : rows[index]) {
            items.append(Py::TupleN(
                WrapRow(item.Key.Underlying()),
                Py::Boolean(item.Reset),
                item.Reset ? Py::None() : WrapValue(item.State)));
        }
        Py::Object timestamp = Py::None();
        if (state.has_timestamp()) {
            const auto& binding = state.timestamp();
            timestamp = Py::TupleN(
                Py::String(binding.column()),
                Py::LongLong(binding.units_per_second()),
                Py::LongLong(binding.proto_field_number()),
                Py::Boolean(binding.read_only()));
        }
        result.append(Py::TupleN(Py::String(state.name()), WrapValue(TRef::FromString(state.schema())), timestamp, items));
    }
    return result;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TDecodedBatch DecodeBatch(const TJobBatchInput& input, const THashSet<TStreamId>& customStreams)
{
    const auto& request = input.Request;
    TDecodedBatch batch{
        .Request = request,
        .RequestId = ToString(NYT::FromProto<TGuid>(request.request_id())),
    };
    batch.Messages.reserve(request.messages_size());
    for (const auto& entry : request.messages()) {
        const auto& message = entry.message();
        const auto& stream = input.StreamSpecs->GetStreamId(TStreamSpecId(message.stream_spec_id()));
        TRef bytes = TRef::FromString(message.payload());
        if (entry.has_payload_attachment()) {
            THROW_ERROR_EXCEPTION_UNLESS(bytes.Empty(), "Both inline and attached companion payloads are present");
            bytes = NCompanion::GetBatchAttachment(input.Attachments, entry.payload_attachment());
        }
        auto& row = batch.Messages.emplace_back();
        row.Key = TKey(DecodeRow(TRef::FromString(entry.key())));
        if (customStreams.contains(stream)) {
            row.Payload = bytes;
        } else {
            row.Payload = TPayload(DecodeRow(bytes));
        }
    }
    batch.TimerKeys.reserve(request.timers_size());
    for (const auto& timer : request.timers()) {
        batch.TimerKeys.emplace_back(DecodeRow(TRef::FromString(timer.key())));
    }
    batch.VisitKeys.reserve(request.visits_size());
    for (const auto& visit : request.visits()) {
        batch.VisitKeys.emplace_back(DecodeRow(TRef::FromString(visit.key())));
    }
    batch.InternalStates = DecodeStates<TRef>(request.internal_states(), input.Attachments);
    batch.ExternalStates = DecodeStates<TPayload>(request.external_states(), input.Attachments);
    batch.JoinedExternalStates = DecodeStates<TPayload>(request.joined_external_states(), input.Attachments);
    return batch;
}

Py::Object WrapBatch(const TDecodedBatch& batch)
{
    const auto& request = batch.Request;
    Py::Dict result;
    result.setItem("request_id", Py::String(batch.RequestId));
    Py::List streams;
    for (const auto& stream : request.streams()) {
        streams.append(Py::TupleN(
            Py::String(stream.stream_id()),
            Py::LongLong(stream.stream_spec_id()),
            WrapValue(TRef::FromString(stream.schema()))));
    }
    result.setItem("streams", streams);
    Py::List messages;
    for (int index = 0; index < request.messages_size(); ++index) {
        const auto& message = request.messages(index).message();
        const auto& row = batch.Messages[index];
        messages.append(Py::TupleN(
            Py::String(message.message_id()),
            Py::LongLong(message.event_timestamp()),
            Py::LongLong(message.system_timestamp()),
            Py::LongLong(message.stream_spec_id()),
            std::visit([] (const auto& payload) {
                return WrapValue(payload);
            },
                row.Payload),
            WrapRow(row.Key.Underlying())));
    }
    result.setItem("messages", messages);
    Py::List timers;
    for (int index = 0; index < request.timers_size(); ++index) {
        const auto& timer = request.timers(index);
        timers.append(Py::TupleN(
            Py::String(timer.message_id()),
            Py::LongLong(timer.event_timestamp()),
            Py::LongLong(timer.system_timestamp()),
            Py::String(timer.stream_id()),
            Py::LongLong(timer.trigger_timestamp()),
            WrapRow(batch.TimerKeys[index].Underlying())));
    }
    result.setItem("timers", timers);
    Py::List visits;
    for (int index = 0; index < request.visits_size(); ++index) {
        const auto& visit = request.visits(index);
        visits.append(Py::TupleN(
            Py::String(visit.message_id()),
            Py::LongLong(visit.event_timestamp()),
            Py::LongLong(visit.system_timestamp()),
            Py::String(visit.stream_id()),
            WrapRow(batch.VisitKeys[index].Underlying()),
            visit.has_timestamp_upper_bound() ? Py::Object(Py::LongLong(visit.timestamp_upper_bound())) : Py::None()));
    }
    result.setItem("visits", visits);
    Py::List watermarks;
    for (const auto& watermark : request.watermarks()) {
        watermarks.append(Py::TupleN(
            Py::String(watermark.stream_id()),
            Py::LongLong(watermark.watermark()),
            Py::LongLong(watermark.system_watermark())));
    }
    result.setItem("watermarks", watermarks);
    result.setItem("internal_states", WrapStates(request.internal_states(), batch.InternalStates));
    result.setItem("external_states", WrapStates(request.external_states(), batch.ExternalStates));
    result.setItem("joined_external_states", WrapStates(request.joined_external_states(), batch.JoinedExternalStates));
    return result;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

Py::Tuple AsTuple(const Py::Object& object, Py_ssize_t size)
{
    if (!PyTuple_Check(object.ptr()) || PyTuple_Size(object.ptr()) != size) {
        throw Py::TypeError("Malformed companion batch result");
    }
    return Py::Tuple(object);
}

TSystemTimestamp Timestamp(const Py::Object& value)
{
    auto timestamp = PyLong_AsUnsignedLongLong(value.ptr());
    if (PyErr_Occurred()) {
        throw Py::Exception();
    }
    return TSystemTimestamp(timestamp);
}

TOutputMessageIdSuffix UnwrapSuffix(const Py::Object& value)
{
    if (value.isNone()) {
        return TOutputMessageIdSuffix::FromSequenceNumber();
    }
    auto suffix = Py::ConvertStringObjectToString(value);
    return suffix.empty()
        ? TOutputMessageIdSuffix::FromPayloadHash()
        : TOutputMessageIdSuffix::FromUserDefined(std::move(suffix));
}

TSystemTimestamp MessageTimestamp(const Py::Object& value)
{
    const auto positive = PyObject_RichCompareBool(value.ptr(), Py::Long(0).ptr(), Py_GT);
    if (positive < 0) {
        throw Py::Exception();
    }
    return positive ? Timestamp(value) : TSystemTimestamp(0);
}

// Record groups at set_parent_ids time, even if a later group emits first.
// Only message objects stay mutable until the Python callback returns.
class TOutput
    : public Py::PythonClass<TOutput>
{
public:
    TOutput(Py::PythonClassInstance* self, Py::Tuple& args, Py::Dict& kwargs)
        : Py::PythonClass<TOutput>(self, args, kwargs)
    {
        args.verify_length(0);
    }

    Py::Object AddGroup(const Py::Tuple& args)
    {
        args.verify_length(1);
        TPendingGroup group;
        if (PyUnicode_Check(args[0].ptr())) {
            group.Output.ParentIds.emplace_back(Py::ConvertStringObjectToString(args[0]));
        } else {
            for (const auto& parent : Py::List(args[0])) {
                group.Output.ParentIds.emplace_back(Py::ConvertStringObjectToString(parent));
            }
        }
        Groups_.push_back(std::move(group));
        return Py::LongLong(Groups_.size() - 1);
    }

    PYCXX_VARARGS_METHOD_DECL(TOutput, AddGroup)

    Py::Object AddMessage(const Py::Tuple& args)
    {
        args.verify_length(5);
        auto distribute = Py::ConvertToBoolean(args[1]);
        auto suffix = UnwrapSuffix(args[2]);
        auto& group = Groups_[GroupIndex(args[0])];
        // The list is owned by Python so even a message referring back to its
        // collector is visible to the garbage collector.
        auto messages = Py::List(args[3]);
        messages.append(args[4]);
        group.MessageIndices.push_back(messages.length() - 1);
        group.Output.Distribute.push_back(distribute);
        group.Output.MessageIdSuffixes.push_back(std::move(suffix));
        return Py::None();
    }

    PYCXX_VARARGS_METHOD_DECL(TOutput, AddMessage)

    Py::Object AddTimer(const Py::Tuple& args)
    {
        args.verify_length(4);
        NCompanion::TNewTimer timer;
        timer.TriggerTimestamp = Timestamp(args[1]);
        auto event = MessageTimestamp(args[2]);
        if (event != TSystemTimestamp(0)) {
            timer.EventTimestamp = event;
        }
        if (!args[3].isNone()) {
            timer.StreamId = TStreamId(Py::ConvertStringObjectToString(args[3]));
        }
        Groups_[GroupIndex(args[0])].Output.Timers.push_back(std::move(timer));
        return Py::None();
    }

    PYCXX_VARARGS_METHOD_DECL(TOutput, AddTimer)

    std::vector<TOutputGroup> Finish(
        const Py::List& messages,
        const Py::Callable& fallback,
        const THashSet<TStreamId>& customStreams)
    {
        // Detach before invoking any user-defined stream codec.
        auto pending = std::exchange(Groups_, {});
        std::vector<TOutputGroup> groups;
        groups.reserve(pending.size());
        for (auto& [group, indices] : pending) {
            if (indices.empty() && group.Timers.empty()) {
                continue;
            }
            if (group.ParentIds.empty()) {
                throw Py::ValueError("Parent ids are empty");
            }
            group.Messages.reserve(indices.size());
            for (auto index : indices) {
                if (index >= messages.length()) {
                    throw Py::ValueError("Missing output message");
                }
                const auto item = messages[index];
                auto& message = group.Messages.emplace_back();
                message.StreamId = TStreamId(Py::ConvertStringObjectToString(item.getAttr("stream_id")));
                message.SystemTimestamp = MessageTimestamp(item.getAttr("system_timestamp"));
                message.EventTimestamp = MessageTimestamp(item.getAttr("event_timestamp"));
                if (!customStreams.contains(message.StreamId)) {
                    auto row = Py::FindAttr(item.getAttr("payload"), "_native");
                    if (row && !row->isNone()) {
                        message.Payload = TPayload(UnwrapRow(*row));
                        continue;
                    }
                }
                auto row = fallback.apply(Py::TupleN(item));
                if (PyBytes_Check(row.ptr())) {
                    group.EncodedPayloads.resize(group.Messages.size());
                    group.EncodedPayloads.back() = Py::ConvertStringObjectToString(row);
                } else {
                    message.Payload = TPayload(UnwrapRow(row));
                }
            }
            groups.push_back(std::move(group));
        }
        return groups;
    }

    static void InitType()
    {
        behaviors().name("_flow_companion_native._Output");
        behaviors().supportGetattro();
        PYCXX_ADD_VARARGS_METHOD(add_group, AddGroup, "Open a group for the given parents.");
        PYCXX_ADD_VARARGS_METHOD(add_message, AddMessage, "Record an output message position and options.");
        PYCXX_ADD_VARARGS_METHOD(add_timer, AddTimer, "Record a timer.");
        behaviors().readyType();
    }

private:
    struct TPendingGroup
    {
        TOutputGroup Output;
        TCompactVector<Py_ssize_t, 1> MessageIndices;
    };

    std::vector<TPendingGroup> Groups_;

    size_t GroupIndex(const Py::Object& value) const
    {
        auto index = Py::ConvertToLongLong(value);
        if (index < 0 || index >= std::ssize(Groups_)) {
            throw Py::IndexError("Invalid output group");
        }
        return index;
    }
};

template <class TPayloadType>
void UnwrapStates(const Py::List& states, std::vector<NCompanion::TStateHolder<TPayloadType>>* holders)
{
    for (const auto& state : states) {
        auto fields = AsTuple(state, 2);
        auto& holder = holders->emplace_back();
        holder.StateName = TStateName(Py::ConvertStringObjectToString(fields[0]));
        for (const auto& item : Py::List(fields[1])) {
            const auto parts = AsTuple(item, 2);
            auto& entry = holder.StateItems.emplace_back();
            entry.Key = TKey(UnwrapRow(parts[0]));
            entry.Reset = parts[1].isNone();
            if (!entry.Reset) {
                if constexpr (std::is_same_v<TPayloadType, std::string>) {
                    entry.State = Py::ConvertStringObjectToString(parts[1]);
                } else {
                    entry.State = TPayload(UnwrapRow(parts[1]));
                }
            }
        }
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void InitOutputType(Py::Dict module)
{
    TOutput::InitType();
    module.setItem("_Output", TOutput::type());
}

void UnwrapBatch(const Py::Object& result, const THashSet<TStreamId>& customStreams, TJobBatchOutput* output)
{
    const auto fields = AsTuple(result, 3);
    if (!fields[0].isNone()) {
        const auto parts = AsTuple(fields[0], 3);
        if (Py_TYPE(parts[0].ptr()) != TOutput::type_object()) {
            throw Py::TypeError("Malformed companion output collector");
        }
        auto collector = Py::PythonClassObject<TOutput>(parts[0]);
        output->Groups = collector.getCxxObject()->Finish(Py::List(parts[1]), Py::Callable(parts[2]), customStreams);
    }
    UnwrapStates(Py::List(fields[1]), &output->InternalStates);
    UnwrapStates(Py::List(fields[2]), &output->ExternalStates);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NPythonCompanion
