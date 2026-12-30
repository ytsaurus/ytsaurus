#include "row.h"

#include <yt/yt/python/common/helpers.h>

#include <library/cpp/yt/coding/varint.h>
#include <library/cpp/yt/compact_containers/compact_vector.h>

#include <CXX/Extensions.hxx>

#include <algorithm>
#include <limits>
#include <utility>

namespace NYT::NFlow::NPythonCompanion {

using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

// Match the limits enforced by the Python SDK's WireProtocolReader.
constexpr int MaxRowValues = 32768;
constexpr size_t MaxValueLength = 128_MB;

Py::Object ToPython(const TUnversionedValue& value)
{
    switch (value.Type) {
        case EValueType::Int64:
            return Py::LongLong(value.Data.Int64);
        case EValueType::Uint64:
            return Py::LongLong(value.Data.Uint64);
        case EValueType::Double:
            return Py::Float(value.Data.Double);
        case EValueType::Boolean:
            return Py::Boolean(value.Data.Boolean);
        case EValueType::String:
        case EValueType::Any:
        case EValueType::Composite:
            return Py::ConvertToPythonString(value.AsStringBuf());
        default:
            return Py::None();
    }
}

class TRow
    : public Py::PythonClass<TRow>
{
public:
    // One owning reference per row, independent of the batch and the RPC buffers.
    TCompactUnversionedOwningRow Row;

    using Py::PythonClass<TRow>::PythonClass;

    Py::Object Get(const Py::Tuple& args)
    {
        auto* value = Find(args);
        return value ? ToPython(*value) : Py::None();
    }

    PYCXX_VARARGS_METHOD_DECL(TRow, Get)

    Py::Object Has(const Py::Tuple& args)
    {
        auto* value = Find(args);
        return Py::Boolean(value && value->Type != EValueType::Null);
    }

    PYCXX_VARARGS_METHOD_DECL(TRow, Has)

    Py::Object Values()
    {
        Py::List values;
        for (const auto& value : Row) {
            values.append(Py::TupleN(Py::Long(value.Id), Py::Long(ToUnderlying(value.Type)), ToPython(value)));
        }
        return values;
    }

    PYCXX_NOARGS_METHOD_DECL(TRow, Values)

    static void InitType()
    {
        behaviors().name("_flow_companion_native._Row");
        behaviors().supportGetattro();
        PYCXX_ADD_VARARGS_METHOD(get, Get, "Read one value by position.");
        PYCXX_ADD_VARARGS_METHOD(has, Has, "Check a position without copying its value.");
        PYCXX_ADD_NOARGS_METHOD(values, Values, "Materialize all column ids, types and values.");
        behaviors().readyType();
    }

private:
    const TUnversionedValue* Find(const Py::Tuple& args) const
    {
        args.verify_length(1);
        auto index = Py::ConvertToLongLong(args[0]);
        if (index < 0) {
            index += Row.GetCount();
            if (index < 0) {
                throw Py::IndexError("Row index out of range");
            }
        }
        return index < Row.GetCount() ? &Row[index] : nullptr;
    }
};

// String-like values borrow the bytes owned by |value| until the row is captured.
TUnversionedValue FromPython(int id, EValueType valueType, Py::Object* value)
{
    switch (valueType) {
        case EValueType::Int64: {
            auto number = PyLong_AsLongLong(value->ptr());
            if (PyErr_Occurred()) {
                throw Py::Exception();
            }
            return MakeUnversionedInt64Value(number, id);
        }
        case EValueType::Uint64: {
            auto number = PyLong_AsUnsignedLongLong(value->ptr());
            if (PyErr_Occurred()) {
                throw Py::Exception();
            }
            return MakeUnversionedUint64Value(number, id);
        }
        case EValueType::Double: {
            auto number = PyFloat_AsDouble(value->ptr());
            if (PyErr_Occurred()) {
                throw Py::Exception();
            }
            return MakeUnversionedDoubleValue(number, id);
        }
        case EValueType::Boolean: {
            auto flag = PyObject_IsTrue(value->ptr());
            if (flag < 0) {
                throw Py::Exception();
            }
            return MakeUnversionedBooleanValue(flag, id);
        }
        case EValueType::String:
        case EValueType::Any:
        case EValueType::Composite: {
            if (PyUnicode_Check(value->ptr())) {
                *value = Py::Object(PyUnicode_AsUTF8String(value->ptr()), /*owned*/ true);
            } else if (PyBytes_Check(value->ptr()) && !PyBytes_CheckExact(value->ptr())) {
                // Do not retain arbitrary Python subclass instances in a native builder.
                *value = Py::ConvertToPythonString(Py::ConvertToStringBuf(value->ptr()));
            }
            if (!PyBytes_Check(value->ptr())) {
                throw Py::TypeError("Expected a string or bytes");
            }
            auto bytes = Py::ConvertToStringBuf(value->ptr());
            if (bytes.size() > MaxValueLength) {
                throw Py::ValueError("String value is too large");
            }
            return MakeUnversionedStringLikeValue(valueType, bytes, id);
        }
        case EValueType::Null:
        case EValueType::Min:
        case EValueType::Max:
        case EValueType::TheBottom:
            return MakeUnversionedSentinelValue(valueType, id);
        default:
            throw Py::ValueError("Unsupported column value type");
    }
}

// The Python SDK permits overwrites, unlike Flow's write-once TPayloadBuilder.
// Borrow unmodified values from the original row and capture them only on finish.
class TBuilder
    : public Py::PythonClass<TBuilder>
{
public:
    TBuilder(Py::PythonClassInstance* self, Py::Tuple& args, Py::Dict& kwargs)
        : Py::PythonClass<TBuilder>(self, args, kwargs)
    {
        args.verify_length(3);
        Columns_ = Py::Dict(args[0]);
        auto count = Py::ConvertToLongLong(args[1]);
        if (count < 0 || count > MaxRowValues) {
            throw Py::ValueError("Invalid column count");
        }
        Values_.resize(count);
        ResetValues();
        Py::Object source = args[2];
        if (!source.isNone()) {
            Source_ = UnwrapRow(source);
            for (int i = 0; i < std::min<int>(count, Source_.GetCount()); ++i) {
                Values_[i] = Source_[i];
            }
        }
    }

    Py::Object Set(const Py::Tuple& args)
    {
        args.verify_length(2);
        auto* column = PyDict_GetItemWithError(Columns_.ptr(), args[0].ptr());
        if (!column) {
            if (PyErr_Occurred()) {
                throw Py::Exception();
            }
            throw Py::ValueError("Column not found: " + Py::Str(args[0]));
        }
        const auto info = Py::Tuple(column);
        info.verify_length(2);
        auto id = Py::ConvertToLongLong(info[0]);
        auto type = Py::ConvertToLongLong(info[1]);
        if (id < 0 || id >= std::ssize(Values_) || !std::in_range<ui8>(type)) {
            throw Py::ValueError("Invalid builder column");
        }
        Py::Object value = args[1];
        auto item = value.isNone()
            ? MakeUnversionedNullValue(id)
            : FromPython(id, static_cast<EValueType>(type), &value);
        if (IsStringLikeType(item.Type)) {
            if (Strings_.empty()) {
                Strings_.resize(Values_.size());
            }
            Strings_[id] = value;
        } else if (!Strings_.empty()) {
            Strings_[id] = Py::None();
        }
        Values_[id] = item;
        return Py::None();
    }

    PYCXX_VARARGS_METHOD_DECL(TBuilder, Set)

    Py::Object Finish()
    {
        auto result = WrapRow(TCompactUnversionedOwningRow(TUnversionedValueRange(Values_)));
        ResetValues();
        return result;
    }

    PYCXX_NOARGS_METHOD_DECL(TBuilder, Finish)

    Py::Object SetEventTimestamp(const Py::Tuple& args)
    {
        args.verify_length(1);
        EventTimestamp_ = args[0];
        return Py::None();
    }

    PYCXX_VARARGS_METHOD_DECL(TBuilder, SetEventTimestamp)

    Py::Object SetSystemTimestamp(const Py::Tuple& args)
    {
        args.verify_length(1);
        SystemTimestamp_ = args[0];
        return Py::None();
    }

    PYCXX_VARARGS_METHOD_DECL(TBuilder, SetSystemTimestamp)

    Py::Object FinishMessage(const Py::Tuple& args)
    {
        args.verify_length(4);
        auto event = std::exchange(EventTimestamp_, Py::Long(0));
        auto system = std::exchange(SystemTimestamp_, Py::Long(0));
        auto row = Finish();
        // Keep the public Message dataclass mutable until collection.
        auto payload = Py::Callable(args[0]).apply(Py::TupleN(row, args[1]));
        return Py::Callable(args[2]).apply(Py::TupleN(
            Py::String("1"),
            event,
            system,
            args[3],
            Py::Long(0),
            payload));
    }

    PYCXX_VARARGS_METHOD_DECL(TBuilder, FinishMessage)

    Py::Object Reset()
    {
        ResetValues();
        return Py::None();
    }

    PYCXX_NOARGS_METHOD_DECL(TBuilder, Reset)

    static void InitType()
    {
        behaviors().name("_flow_companion_native._Builder");
        behaviors().supportGetattro();
        PYCXX_ADD_VARARGS_METHOD(set, Set, "Replace one column.");
        PYCXX_ADD_NOARGS_METHOD(finish, Finish, "Capture the row and reset the builder.");
        PYCXX_ADD_VARARGS_METHOD(set_event_timestamp, SetEventTimestamp, "Set the event timestamp.");
        PYCXX_ADD_VARARGS_METHOD(set_system_timestamp, SetSystemTimestamp, "Set the system timestamp.");
        PYCXX_ADD_VARARGS_METHOD(finish_message, FinishMessage, "Build a mutable SDK message and reset the builder.");
        PYCXX_ADD_NOARGS_METHOD(reset, Reset, "Clear all columns.");
        behaviors().readyType();
    }

private:
    Py::Object EventTimestamp_ = Py::Long(0);
    Py::Object SystemTimestamp_ = Py::Long(0);
    Py::Dict Columns_;
    TCompactVector<TUnversionedValue, 4> Values_;
    TCompactVector<Py::Object, 4> Strings_;
    TCompactUnversionedOwningRow Source_;

    void ResetValues()
    {
        for (int i = 0; i < std::ssize(Values_); ++i) {
            Values_[i] = MakeUnversionedNullValue(i);
        }
        Source_ = {};
        Strings_.clear();
    }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

void InitRowTypes(Py::Dict module)
{
    TRow::InitType();
    TBuilder::InitType();
    module.setItem("_Builder", TBuilder::type());
}

TCompactUnversionedOwningRow DecodeRow(TRef data)
{
    // The fast decoder assumes well-formed input. Check bounds before it reads
    // any varints or allocates storage, including for columns never read by Python.
    const auto* begin = data.Begin();
    const auto* end = data.End();
    ui64 version;
    ui64 count;
    auto headerSize = ReadVarUint64(begin, end, &version);
    headerSize += ReadVarUint64(begin + headerSize, end, &count);
    // WireProtocolReader accepts a uint32(-1) value count for a null row.
    if (version == 0 && count == std::numeric_limits<ui32>::max() && begin + headerSize == end) {
        return {};
    }
    THROW_ERROR_EXCEPTION_UNLESS(version == 0 && count <= MaxRowValues, "Invalid companion row header");
    ValidateSerializedRow(begin, end, count);
    TCompactUnversionedOwningRow row;
    DeserializeFromBuffer(begin, end, &row);
    for (const auto& value : row) {
        THROW_ERROR_EXCEPTION_IF(IsStringLikeType(value.Type) && value.Length > MaxValueLength,
            "String value is too large");
    }
    return row;
}

Py::Object WrapRow(const TCompactUnversionedOwningRow& row)
{
    Py::PythonClassObject<TRow> result(Py::Callable(TRow::type()).apply(Py::Tuple()));
    result.getCxxObject()->Row = row;
    return result;
}

TCompactUnversionedOwningRow UnwrapRow(const Py::Object& row)
{
    if (Py_TYPE(row.ptr()) == TRow::type_object()) {
        return Py::PythonClassObject<TRow>(row).getCxxObject()->Row;
    }
    const auto items = Py::List(row);
    if (items.length() > MaxRowValues) {
        throw Py::ValueError("Too many values in row");
    }
    TCompactVector<TUnversionedValue, 8> values;
    TCompactVector<Py::Object, 4> strings;
    for (const auto& item : items) {
        auto id = Py::ConvertToLongLong(item.getAttr("column_id"));
        auto type = Py::ConvertToLongLong(item.getAttr("type"));
        if (!std::in_range<ui16>(id) || !std::in_range<ui8>(type)) {
            throw Py::ValueError("Invalid column id or value type");
        }
        auto value = item.getAttr("value");
        auto converted = FromPython(id, static_cast<EValueType>(type), &value);
        if (IsStringLikeType(converted.Type)) {
            strings.push_back(value);
        }
        values.push_back(converted);
    }
    return TCompactUnversionedOwningRow(TUnversionedValueRange(values));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NPythonCompanion
