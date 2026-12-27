#include "schema.h"

#include "error.h"
#include "record.h"
#include "../serialize.h"

#include <yt/yt/python/common/helpers.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NPython {

using namespace NYTree;
using namespace NSkiffExt;

////////////////////////////////////////////////////////////////////////////////

bool IsSupportedWireType(NSkiff::EWireType wireType)
{
    using NSkiff::EWireType;

    switch (wireType) {
        case EWireType::Boolean:
        case EWireType::Int64:
        case EWireType::Uint64:
        case EWireType::Double:
        case EWireType::String32:
        case EWireType::Yson32:
            return true;
        default:
            return false;
    }
}

NSkiff::EWireType GetSupportedWireTypeOrThrow(const NSkiff::TSkiffSchemaPtr& skiffSchema)
{
    auto wireType = skiffSchema->GetWireType();
    if (!IsSupportedWireType(wireType)) {
        THROW_ERROR_EXCEPTION("Wire type %Qlv is not supported by the Python Skiff bindings",
            wireType);
    }
    return wireType;
}

TStripOptionalResult StripSupportedOptionalOrThrow(const NSkiff::TSkiffSchemaPtr& skiffSchema)
{
    auto result = StripOptional(skiffSchema);
    if (result.OptionalKind == EOptionalKind::VariantVar) {
        THROW_ERROR_EXCEPTION("Wire type %Qlv is not supported by the Python Skiff bindings",
            skiffSchema->GetWireType());
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

TSkiffSchema::TSkiffSchema(
    const std::shared_ptr<NSkiff::TSkiffSchema>& skiffSchema,
    const std::string& rangeIndexColumnName,
    const std::string& rowIndexColumnName)
    : SkiffSchema_(skiffSchema)
{
    TableDescription_ = CreateTableDescriptionList({skiffSchema}, rangeIndexColumnName, rowIndexColumnName)[0];

    ui16 index = 0;
    for (const auto& denseField : TableDescription_.DenseFieldDescriptionList)
    {
        FieldIndices_[denseField.Name()] = index;
        index += 1;
    }

    for (const auto& sparseField : TableDescription_.SparseFieldDescriptionList)
    {
        FieldIndices_[sparseField.Name()] = index;
        index += 1;
    }
}

TSkiffSchema::~TSkiffSchema() = default;

size_t TSkiffSchema::GetDenseFieldsCount()
{
    return TableDescription_.DenseFieldDescriptionList.size();
}

size_t TSkiffSchema::GetSparseFieldsCount()
{
    return TableDescription_.SparseFieldDescriptionList.size();
}

bool TSkiffSchema::HasOtherColumns()
{
    return TableDescription_.HasOtherColumns;
}

size_t TSkiffSchema::Size()
{
    return GetDenseFieldsCount() + GetSparseFieldsCount();
}

TFieldDescription TSkiffSchema::GetDenseField(ui16 index)
{
    return TableDescription_.DenseFieldDescriptionList[index];
}

TFieldDescription TSkiffSchema::GetSparseField(ui16 index)
{
    return TableDescription_.SparseFieldDescriptionList[index];
}

ui16 TSkiffSchema::GetFieldIndex(const std::string& name)
{
    return FieldIndices_[name];
}

bool TSkiffSchema::HasField(const std::string& name)
{
    return FieldIndices_.find(name) != FieldIndices_.end();
}

std::shared_ptr<NSkiff::TSkiffSchema> TSkiffSchema::GetSkiffSchema()
{
    return SkiffSchema_;
}

TIntrusivePtr<TSkiffRecord> TSkiffSchema::CreateNewRecord()
{
    return New<TSkiffRecord>(this);
}

////////////////////////////////////////////////////////////////////////////////

TSkiffSchemaPython::TSkiffSchemaPython(Py::PythonClassInstance* self, Py::Tuple& args, Py::Dict& kwargs)
    : Py::PythonClass<TSkiffSchemaPython>::PythonClass(self, args, kwargs)
{
    try {
        // Copy constructor.
        if (args.length() >= 1 && TSkiffSchemaPython::check(args.front())) {
            Py::PythonClassObject<TSkiffSchemaPython> skiffSchemaPythonObject(args.front());
            Schema_ = skiffSchemaPythonObject.getCxxObject()->GetSchemaObject();
            args = args.getSlice(1, args.length());
            ValidateArgumentsEmpty(args, kwargs);
            return;
        }

        auto schemaNode = ConvertToNode(ExtractArgument(args, kwargs, "table_skiff_schema"))->AsList();

        IMapNodePtr skiffSchemaRegistryNode;
        if (HasArgument(args, kwargs, "skiff_schema_registry")) {
            auto skiffSchemaRegistryArg = ExtractArgument(args, kwargs, "skiff_schema_registry");
            skiffSchemaRegistryNode = ConvertToNode(skiffSchemaRegistryArg)->AsMap();
        }

        IMapNodePtr avroSchemaRegistryNode;
        if (kwargs.hasKey("avro_schema_registry")) {
            auto avroSchemaRegistryArg = ExtractArgument(args, kwargs, "avro_schema_registry");
            avroSchemaRegistryNode = ConvertToNode(avroSchemaRegistryArg)->AsMap();
        }

        auto skiffSchemas = ParseSkiffSchemas(
            skiffSchemaRegistryNode,
            avroSchemaRegistryNode,
            schemaNode);
        if (skiffSchemas.size() != 1) {
            throw Py::ValueError("\"table_skiff_schema\" list should contain exactly one element");
        }

        std::string rangeIndexColumnName = "@range_index";
        if (HasArgument(args, kwargs, "range_index_column_name")) {
            rangeIndexColumnName = Py::ConvertStringObjectToString(ExtractArgument(args, kwargs, "range_index_column_name"));
        }
        std::string rowIndexColumnName = "@row_index";
        if (HasArgument(args, kwargs, "row_index_column_name")) {
            rowIndexColumnName = Py::ConvertStringObjectToString(ExtractArgument(args, kwargs, "row_index_column_name"));
        }

        ValidateArgumentsEmpty(args, kwargs);

        Schema_ = New<TSkiffSchema>(skiffSchemas[0], rangeIndexColumnName, rowIndexColumnName);
    } catch (const TErrorException& ex) {
        throw CreateSkiffError("Cannot create SkiffFormat", ex.Error());
    }
}

TSkiffSchemaPython::~TSkiffSchemaPython() = default;

int TSkiffSchemaPython::sequence_length()
{
    return Schema_->Size();
}

void TSkiffSchemaPython::InitType()
{
    behaviors().name("yt_yson_bindings.yson_lib.SkiffSchema");
    behaviors().doc("Skiff schema");

    behaviors().supportGetattro();
    behaviors().supportSetattro();

    PYCXX_ADD_NOARGS_METHOD(create_record, CreateRecord, "Create new record from schema");
    PYCXX_ADD_NOARGS_METHOD(has_other_columns, HasOtherColumns, "Check other columns presence");
    PYCXX_ADD_NOARGS_METHOD(__copy__, CopySchema, "Copy");
    PYCXX_ADD_NOARGS_METHOD(get_field_names, GetFieldNames, "Return field names");

    PYCXX_ADD_VARARGS_METHOD(__deepcopy__, DeepCopySchema, "Deepcopy");

    behaviors().readyType();
}

Py::Object TSkiffSchemaPython::CreateRecord()
{
    auto record = Schema_->CreateNewRecord();

    Py::Callable classType(TSkiffRecordPython::type());
    Py::PythonClassObject<TSkiffRecordPython> pythonObject(classType.apply(Py::TupleN(self()), Py::Dict()));

    auto cxxObject = pythonObject.getCxxObject();
    cxxObject->SetSkiffRecordObject(record);
    return pythonObject;
}

Py::Object TSkiffSchemaPython::HasOtherColumns()
{
    return Py::Boolean(Schema_->HasOtherColumns());
}

TIntrusivePtr<TSkiffSchema> TSkiffSchemaPython::GetSchemaObject()
{
    return Schema_;
}

Py::Object TSkiffSchemaPython::CopySchema()
{
    Py::Callable classType(TSkiffSchemaPython::type());
    Py::PythonClassObject<TSkiffSchemaPython> result(classType.apply(Py::TupleN(self()), Py::Dict()));
    return result;
}

Py::Object TSkiffSchemaPython::DeepCopySchema(const Py::Tuple& /*args*/)
{
    return CopySchema();
}

Py::Object TSkiffSchemaPython::GetFieldNames()
{
    Py::List result;

    for (ui16 index = 0; index < Schema_->GetDenseFieldsCount(); ++index) {
        auto field = Schema_->GetDenseField(index);
        result.append(Py::String(field.Name()));
    }

    for (ui16 index = Schema_->GetDenseFieldsCount(); index < Schema_->Size(); ++index) {
        auto field = Schema_->GetSparseField(index);
        result.append(Py::String(field.Name()));
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPython
