#include <yt/yt/tests/cpp/library/row_helpers.h>

#include <yt/yt/client/formats/config.h>
#include <yt/yt/client/formats/parser.h>

#include <yt/yt/client/table_client/comparator.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/table_client/validate_logical_type.h>
#include <yt/yt/client/table_client/value_consumer.h>

#include <yt/yt/library/arrow_metadata/constants.h>

#include <yt/yt/library/formats/arrow_columnar_converter.h>
#include <yt/yt/library/formats/arrow_parser.h>
#include <yt/yt/library/formats/format.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/yt/string/stream.h>

#include <util/generic/size_literals.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/api.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/io/memory.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/ipc/api.h>

#include <contrib/libs/apache/arrow_next/cpp/src/parquet/arrow/writer.h>

#include <bit>

namespace NYT::NFormats {
namespace {

using namespace NArrow;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;

using namespace std::string_literals;

////////////////////////////////////////////////////////////////////////////////

std::string GetEos()
{
    std::string eos;
    eos.assign(4, 0);
    return eos;
}

void Verify(const arrow20::Status& status)
{
    YT_VERIFY(status.ok());
}

////////////////////////////////////////////////////////////////////////////////

std::string MakeOutputFromRecordBatch(const std::shared_ptr<arrow20::RecordBatch>& recordBatch)
{
    auto outputStream = arrow20::io::BufferOutputStream::Create().ValueOrDie();
    auto arrowWriter = arrow20::ipc::MakeStreamWriter(outputStream, recordBatch->schema()).ValueOrDie();
    Verify(arrowWriter->WriteRecordBatch(*recordBatch));
    auto buffer = outputStream->Finish().ValueOrDie();
    return buffer->ToString();
}

std::string MakeIntegerArrow(const std::vector<int8_t>& data)
{
    arrow20::Int8Builder builder;

    for (const auto& value : data) {
        Verify(builder.Append(value));
    }

    auto intArray = builder.Finish();

    auto arrowSchema = arrow20::schema({arrow20::field("integer", arrow20::int8())});
    std::vector<std::shared_ptr<arrow20::Array>> columns = {*intArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);
    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeOptionalIntegerArrow()
{
    arrow20::Int8Builder builder;

    Verify(builder.Append(1));
    Verify(builder.AppendNull());
    Verify(builder.AppendNull());

    auto data = builder.Finish();

    auto arrowSchema = arrow20::schema({arrow20::field("opt", arrow20::int8())});
    std::vector<std::shared_ptr<arrow20::Array>> columns = {*data};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);
    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeBooleanArrow(const std::vector<bool>& data)
{
    arrow20::BooleanBuilder builder;

    for (const auto& value : data) {
        Verify(builder.Append(value));
    }

    auto boolArray = builder.Finish();

    auto arrowSchema = arrow20::schema({arrow20::field("bool", arrow20::boolean())});
    std::vector<std::shared_ptr<arrow20::Array>> columns = {*boolArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);
    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeIntAndStringArrow(const std::vector<int8_t>& data, const std::vector<std::string>& stringData)
{
    arrow20::Int8Builder builder;

    for (const auto& value : data) {
        Verify(builder.Append(value));
    }
    auto intArray = builder.Finish();

    arrow20::StringBuilder stringBuilder;

    for (const auto& value : stringData) {
        Verify(stringBuilder.Append(value));
    }

    auto stringArray = stringBuilder.Finish();

    auto arrowSchema = arrow20::schema({
        arrow20::field("integer", arrow20::int8()),
        arrow20::field("string", arrow20::binary()),
    });

    std::vector<std::shared_ptr<arrow20::Array>> columns = {*intArray, *stringArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeLargeStringArrow(const std::vector<std::optional<std::string>>& data)
{
    arrow20::LargeStringBuilder builder;

    for (const auto& value : data) {
        if (value) {
            Verify(builder.Append(*value));
        } else {
            Verify(builder.AppendNull());
        }
    }

    auto stringArray = builder.Finish();
    auto arrowSchema = arrow20::schema({arrow20::field("large_string", arrow20::large_utf8())});
    std::vector<std::shared_ptr<arrow20::Array>> columns = {*stringArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeLargeBinaryArrow(const std::vector<std::optional<std::string>>& data)
{
    arrow20::LargeBinaryBuilder builder;

    for (const auto& value : data) {
        if (value) {
            Verify(builder.Append(*value));
        } else {
            Verify(builder.AppendNull());
        }
    }

    auto binaryArray = builder.Finish();
    auto arrowSchema = arrow20::schema({arrow20::field("large_binary", arrow20::large_binary())});
    std::vector<std::shared_ptr<arrow20::Array>> columns = {*binaryArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeYsonArrow(const std::vector<std::string>& data)
{
    arrow20::BinaryBuilder builder;

    for (const auto& value : data) {
        Verify(builder.Append(value));
    }

    auto binaryArray = builder.Finish();
    auto metadata = std::make_shared<arrow20::KeyValueMetadata>(
        std::vector{YTTypeMetadataKey},
        std::vector{YTTypeMetadataValueYson});
    auto arrowSchema = arrow20::schema({arrow20::field("any", arrow20::binary(), /*nullable*/ true, metadata)});
    std::vector<std::shared_ptr<arrow20::Array>> columns = {*binaryArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeFixedSizeBinaryArrow(const std::vector<std::optional<std::string>>& data)
{
    auto type = arrow20::fixed_size_binary(3);
    arrow20::FixedSizeBinaryBuilder builder(type);

    for (const auto& value : data) {
        if (value) {
            Verify(builder.Append(*value));
        } else {
            Verify(builder.AppendNull());
        }
    }

    auto binaryArray = builder.Finish();
    auto arrowSchema = arrow20::schema({arrow20::field("fixed_size_binary", type)});
    std::vector<std::shared_ptr<arrow20::Array>> columns = {*binaryArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeIntListArrow(const std::vector<std::optional<std::vector<i32>>>& data)
{
    auto* pool = arrow20::default_memory_pool();
    auto valueBuilder = std::make_shared<arrow20::Int32Builder>(pool);
    auto listBuilder = std::make_unique<arrow20::ListBuilder>(pool, valueBuilder);

    for (const auto& list : data) {
        if (list) {
            Verify(listBuilder->Append());
            for (const auto& value : *list) {
                Verify(valueBuilder->Append(value));
            }
        } else {
            Verify(listBuilder->AppendNull());
        }
    }

    auto arrowSchema = arrow20::schema({arrow20::field("list", listBuilder->type())});

    std::shared_ptr<arrow20::Array> listArray;
    Verify(listBuilder->Finish(&listArray));
    std::vector<std::shared_ptr<arrow20::Array>> columns = {listArray};

    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeIntListDictionaryArrow(
    const std::vector<i32>& listValues,
    i64 numRows)
{
    auto* pool = arrow20::default_memory_pool();

    auto valueBuilder = std::make_shared<arrow20::Int32Builder>(pool);
    auto listBuilder = std::make_unique<arrow20::ListBuilder>(pool, valueBuilder);

    Verify(listBuilder->Append());
    for (i32 value : listValues) {
        Verify(valueBuilder->Append(value));
    }
    std::shared_ptr<arrow20::Array> dictArray;
    Verify(listBuilder->Finish(&dictArray));

    arrow20::Int8Builder indicesBuilder(pool);
    Verify(indicesBuilder.AppendValues(std::vector<int8_t>(numRows, 0)));
    std::shared_ptr<arrow20::Array> indicesArray;
    Verify(indicesBuilder.Finish(&indicesArray));

    auto dictType = arrow20::dictionary(arrow20::int8(), dictArray->type());
    auto dictColumn = std::make_shared<arrow20::DictionaryArray>(dictType, indicesArray, dictArray);

    std::vector<std::shared_ptr<arrow20::Array>> columns = {dictColumn};

    auto arrowSchema = arrow20::schema({arrow20::field("list", dictColumn->type())});
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

template <class TBuilder>
std::string MakeStringLikeListArrow(
    const std::vector<std::vector<std::string>>& data,
    std::shared_ptr<TBuilder> valueBuilder)
{
    auto* pool = arrow20::default_memory_pool();

    auto listBuilder = std::make_unique<arrow20::ListBuilder>(pool, valueBuilder);

    for (const auto& list : data) {
        Verify(listBuilder->Append());
        for (const auto& value : list) {
            Verify(valueBuilder->Append(value));
        }
    }

    auto arrowSchema = arrow20::schema({arrow20::field("list", listBuilder->type())});

    std::shared_ptr<arrow20::Array> listArray;
    Verify(listBuilder->Finish(&listArray));
    std::vector<std::shared_ptr<arrow20::Array>> columns = {listArray};

    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeStringListArrow(const std::vector<std::vector<std::string>>& data)
{
    return MakeStringLikeListArrow(
        data,
        std::make_shared<arrow20::StringBuilder>());
}

std::string MakeLargeStringListArrow(const std::vector<std::vector<std::string>>& data)
{
    return MakeStringLikeListArrow(
        data,
        std::make_shared<arrow20::LargeStringBuilder>());
}

std::string MakeLargeBinaryListArrow(const std::vector<std::vector<std::string>>& data)
{
    return MakeStringLikeListArrow(
        data,
        std::make_shared<arrow20::LargeBinaryBuilder>());
}

std::string MakeFixedSizeBinaryListArrow(const std::vector<std::vector<std::string>>& data)
{
    return MakeStringLikeListArrow(
        data,
        std::make_shared<arrow20::FixedSizeBinaryBuilder>(arrow20::fixed_size_binary(3)));
}

std::string MakeMapArrow(const std::vector<std::vector<i32>>& key, const std::vector<std::vector<i32>>& value)
{
    auto* pool = arrow20::default_memory_pool();

    auto keyBuilder = std::make_shared<arrow20::Int32Builder>(pool);
    auto valueBuilder = std::make_shared<arrow20::UInt32Builder>(pool);
    auto mapBuilder = std::make_unique<arrow20::MapBuilder>(pool, keyBuilder, valueBuilder);

    for (ssize_t mapIndex = 0; mapIndex < std::ssize(key); mapIndex++) {
        Verify(mapBuilder->Append());
        for (int valueNumber = 0; valueNumber < std::ssize(key[mapIndex]); valueNumber++) {
            Verify(keyBuilder->Append(key[mapIndex][valueNumber]));
            Verify(valueBuilder->Append(value[mapIndex][valueNumber]));
        }
    }

    auto arrowSchema = arrow20::schema({arrow20::field("map", mapBuilder->type())});

    std::shared_ptr<arrow20::Array> mapArray;
    Verify(mapBuilder->Finish(&mapArray));
    std::vector<std::shared_ptr<arrow20::Array>> columns = {mapArray};

    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeDictionaryArrow(bool addExtraValues = false)
{
    auto* pool = arrow20::default_memory_pool();

    arrow20::DictionaryBuilder<arrow20::Int32Type> dictionaryBuilder(pool);

    std::vector<i32> values = {1, 2, 1};

    for (auto value : values) {
        Verify(dictionaryBuilder.Append(value));
    }

    if (addExtraValues) {
        arrow20::Int32Builder builder;
        Verify(builder.Append(3));
        Verify(builder.Append(4));
        Verify(builder.Append(5));
        auto intArray = *builder.Finish();
        Verify(dictionaryBuilder.InsertMemoValues(*intArray));
    }

    auto arrowSchema = arrow20::schema({arrow20::field("integer", dictionaryBuilder.type())});

    std::shared_ptr<arrow20::Array> array;
    Verify(dictionaryBuilder.Finish(&array));

    std::vector<std::shared_ptr<arrow20::Array>> columns = {array};

    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeStructArrow(const std::vector<std::string>& stringData, const std::vector<i64>& intData)
{
    auto* pool = arrow20::default_memory_pool();

    auto stringBuilder = std::make_shared<arrow20::StringBuilder>(pool);
    auto intBuilder = std::make_shared<arrow20::Int64Builder>(pool);

    std::vector<std::shared_ptr<arrow20::Field>> fields = {
        std::make_shared<arrow20::Field>("bar", std::make_shared<arrow20::StringType>()),
        std::make_shared<arrow20::Field>("foo", std::make_shared<arrow20::Int64Type>())
    };

    arrow20::StructBuilder structBuilder(
        std::make_shared<arrow20::StructType>(fields),
        pool,
        {stringBuilder, intBuilder});

    for (int index = 0; index < std::ssize(stringData); index++) {
        Verify(structBuilder.Append());
        Verify(stringBuilder->Append(stringData[index]));
        Verify(intBuilder->Append(intData[index]));
    }

    std::shared_ptr<arrow20::Schema> arrowSchema = arrow20::schema({arrow20::field("struct", structBuilder.type())});

    std::shared_ptr<arrow20::Array> structArray;
    Verify(structBuilder.Finish(&structArray));
    std::vector<std::shared_ptr<arrow20::Array>> columns = {structArray};

    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeEmptyStructArrow(int rowCount, bool addMetadata)
{
    auto nullBuilder = std::make_shared<arrow20::NullBuilder>();

    std::shared_ptr<arrow20::KeyValueMetadata> metadata;
    if (addMetadata) {
        metadata = std::make_shared<arrow20::KeyValueMetadata>(
            std::vector{YTTypeMetadataKey},
            std::vector{YTTypeMetadataValueEmptyStruct});
    }

    arrow20::FieldVector fieldVector = {arrow20::field(/*name*/ "", arrow20::null())};
    auto structType = arrow20::struct_(fieldVector);

    auto structBuilder = std::make_shared<arrow20::StructBuilder>(
        structType,
        arrow20::default_memory_pool(),
        std::vector<std::shared_ptr<arrow20::ArrayBuilder>>{nullBuilder});

    for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
        Verify(nullBuilder->AppendNull());
        Verify(structBuilder->Append(true));
    }

    auto structArray = structBuilder->Finish().ValueOrDie();

    auto arrowSchema = arrow20::schema({
        arrow20::field("struct", structType, /*nullable*/ false, metadata),
    });

    std::vector<std::shared_ptr<arrow20::Array>> columns = {structArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);
    return MakeOutputFromRecordBatch(recordBatch);
}

struct TTzRow
{
    ui16 DateValue = 0;
    ui32 DatetimeValue = 0;
    ui64 TimestampValue = 0;
    i32 Date32Value = 0;
    i64 Datetime64Value = 0;
    i64 Timestamp64Value = 0;
    ui16 TzIndex = 0;
};

std::string MakeTzTypeArrow(const std::vector<TTzRow>& dateValue)
{
    auto* pool = arrow20::default_memory_pool();

    auto dateBuilder = std::make_shared<arrow20::UInt16Builder>(pool);
    auto dateTzIndexBuilder = std::make_shared<arrow20::UInt16Builder>(pool);
    std::vector<std::shared_ptr<arrow20::Field>> dateFields = {
        std::make_shared<arrow20::Field>("Timestamp", std::make_shared<arrow20::UInt16Type>()),
        std::make_shared<arrow20::Field>("TzIndex", std::make_shared<arrow20::UInt16Type>()),
    };
    arrow20::StructBuilder tzDateBuilder(
        std::make_shared<arrow20::StructType>(dateFields),
        pool,
        {dateBuilder, dateTzIndexBuilder});

    auto datetimeBuilder = std::make_shared<arrow20::UInt32Builder>(pool);
    auto datetimeTzIndexBuilder = std::make_shared<arrow20::UInt16Builder>(pool);
    std::vector<std::shared_ptr<arrow20::Field>> datetimeFields = {
        std::make_shared<arrow20::Field>("Timestamp", std::make_shared<arrow20::UInt32Type>()),
        std::make_shared<arrow20::Field>("TzIndex", std::make_shared<arrow20::UInt16Type>()),
    };
    arrow20::StructBuilder tzDatetimeBuilder(
        std::make_shared<arrow20::StructType>(datetimeFields),
        pool,
        {datetimeBuilder, datetimeTzIndexBuilder});

    auto timestampBuilder = std::make_shared<arrow20::UInt64Builder>(pool);
    auto timestampTzIndexBuilder = std::make_shared<arrow20::UInt16Builder>(pool);
    std::vector<std::shared_ptr<arrow20::Field>> timestampFields = {
        std::make_shared<arrow20::Field>("Timestamp", std::make_shared<arrow20::UInt64Type>()),
        std::make_shared<arrow20::Field>("TzIndex", std::make_shared<arrow20::UInt16Type>()),
    };
    arrow20::StructBuilder tzTimestampBuilder(
        std::make_shared<arrow20::StructType>(timestampFields),
        pool,
        {timestampBuilder, timestampTzIndexBuilder});

    auto date32Builder = std::make_shared<arrow20::Int32Builder>(pool);
    auto date32TzIndexBuilder = std::make_shared<arrow20::UInt16Builder>(pool);
    std::vector<std::shared_ptr<arrow20::Field>> date32Fields = {
        std::make_shared<arrow20::Field>("Timestamp", std::make_shared<arrow20::Int32Type>()),
        std::make_shared<arrow20::Field>("TzIndex", std::make_shared<arrow20::UInt16Type>()),
    };
    arrow20::StructBuilder tzDate32Builder(
        std::make_shared<arrow20::StructType>(date32Fields),
        pool,
        {date32Builder, date32TzIndexBuilder});

    auto datetime64Builder = std::make_shared<arrow20::Int64Builder>(pool);
    auto datetime64TzIndexBuilder = std::make_shared<arrow20::UInt16Builder>(pool);
    std::vector<std::shared_ptr<arrow20::Field>> datetime64Fields = {
        std::make_shared<arrow20::Field>("Timestamp", std::make_shared<arrow20::Int64Type>()),
        std::make_shared<arrow20::Field>("TzIndex", std::make_shared<arrow20::UInt16Type>()),
    };
    arrow20::StructBuilder tzDatetime64Builder(
        std::make_shared<arrow20::StructType>(datetime64Fields),
        pool,
        {datetime64Builder, datetime64TzIndexBuilder});

    auto timestamp64Builder = std::make_shared<arrow20::Int64Builder>(pool);
    auto timestamp64TzIndexBuilder = std::make_shared<arrow20::UInt16Builder>(pool);
    std::vector<std::shared_ptr<arrow20::Field>> timestamp64Fields = {
        std::make_shared<arrow20::Field>("Timestamp", std::make_shared<arrow20::Int64Type>()),
        std::make_shared<arrow20::Field>("TzIndex", std::make_shared<arrow20::UInt16Type>()),
    };
    arrow20::StructBuilder tzTimestamp64Builder(
        std::make_shared<arrow20::StructType>(timestamp64Fields),
        pool,
        {timestamp64Builder, timestamp64TzIndexBuilder});

    for (int index = 0; index < std::ssize(dateValue); index++) {
        Verify(tzDateBuilder.Append());
        Verify(dateBuilder->Append(dateValue[index].DateValue));
        Verify(dateTzIndexBuilder->Append(dateValue[index].TzIndex));

        Verify(tzDatetimeBuilder.Append());
        Verify(datetimeBuilder->Append(dateValue[index].DatetimeValue));
        Verify(datetimeTzIndexBuilder->Append(dateValue[index].TzIndex));

        Verify(tzTimestampBuilder.Append());
        Verify(timestampBuilder->Append(dateValue[index].TimestampValue));
        Verify(timestampTzIndexBuilder->Append(dateValue[index].TzIndex));

        Verify(tzDate32Builder.Append());
        Verify(date32Builder->Append(dateValue[index].Date32Value));
        Verify(date32TzIndexBuilder->Append(dateValue[index].TzIndex));

        Verify(tzDatetime64Builder.Append());
        Verify(datetime64Builder->Append(dateValue[index].Datetime64Value));
        Verify(datetime64TzIndexBuilder->Append(dateValue[index].TzIndex));

        Verify(tzTimestamp64Builder.Append());
        Verify(timestamp64Builder->Append(dateValue[index].Timestamp64Value));
        Verify(timestamp64TzIndexBuilder->Append(dateValue[index].TzIndex));
    }

    std::shared_ptr<arrow20::Schema> arrowSchema = arrow20::schema({
        arrow20::field("tzDateColumn", tzDateBuilder.type()),
        arrow20::field("tzDatetimeColumn", tzDatetimeBuilder.type()),
        arrow20::field("tzTimestampColumn", tzTimestampBuilder.type()),
        arrow20::field("tzDate32Column", tzDate32Builder.type()),
        arrow20::field("tzDatetime64Column", tzDatetime64Builder.type()),
        arrow20::field("tzTimestamp64Column", tzTimestamp64Builder.type()),
    });

    std::shared_ptr<arrow20::Array> dateArray;
    Verify(tzDateBuilder.Finish(&dateArray));

    std::shared_ptr<arrow20::Array> datetimeArray;
    Verify(tzDatetimeBuilder.Finish(&datetimeArray));

    std::shared_ptr<arrow20::Array> timestampArray;
    Verify(tzTimestampBuilder.Finish(&timestampArray));

    std::shared_ptr<arrow20::Array> date32Array;
    Verify(tzDate32Builder.Finish(&date32Array));

    std::shared_ptr<arrow20::Array> datetime64Array;
    Verify(tzDatetime64Builder.Finish(&datetime64Array));

    std::shared_ptr<arrow20::Array> timestamp64Array;
    Verify(tzTimestamp64Builder.Finish(&timestamp64Array));

    auto columns = std::vector{
        dateArray,
        datetimeArray,
        timestampArray,
        date32Array,
        datetime64Array,
        timestamp64Array
    };

    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeTzTypesListArrow(const std::vector<std::vector<i64>>& dateColumn)
{
    auto* pool = arrow20::default_memory_pool();

    auto dateBuilder = std::make_shared<arrow20::UInt16Builder>(pool);
    auto dateTzIndexBuilder = std::make_shared<arrow20::UInt16Builder>(pool);
    std::vector<std::shared_ptr<arrow20::Field>> dateFields = {
        std::make_shared<arrow20::Field>("Timestamp", std::make_shared<arrow20::UInt16Type>()),
        std::make_shared<arrow20::Field>("TzIndex", std::make_shared<arrow20::UInt16Type>()),
    };
    arrow20::StructBuilder tzDateBuilder(
        std::make_shared<arrow20::StructType>(dateFields),
        pool,
        {dateBuilder, dateTzIndexBuilder});

    auto aa = std::make_shared<arrow20::StructBuilder>(std::move(tzDateBuilder));

    auto listBuilder = std::make_unique<arrow20::ListBuilder>(pool, aa);

    for (const auto& list : dateColumn) {
        Verify(listBuilder->Append());
        for (const auto& value : list) {
            Verify(aa->Append());
            Verify(dateBuilder->Append(value));
            Verify(dateTzIndexBuilder->Append(1));
        }
    }

    auto arrowSchema = arrow20::schema({arrow20::field("listOfTzTypes", listBuilder->type())});

    std::shared_ptr<arrow20::Array> listArray;
    Verify(listBuilder->Finish(&listArray));
    std::vector<std::shared_ptr<arrow20::Array>> columns = {listArray};

    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeDateArrow(
    const std::vector<i32>& date32Column,
    const std::vector<i64>& date64Column,
    const std::vector<i64>& timestampColumn)
{
    arrow20::Date32Builder date32Builder;

    for (const auto& value : date32Column) {
        Verify(date32Builder.Append(value));
    }

    auto date32Array = date32Builder.Finish();

    arrow20::TimestampBuilder date64Builder(arrow20::timestamp(arrow20::TimeUnit::TimeUnit::SECOND), arrow20::default_memory_pool());

    for (const auto& value : date64Column) {
        Verify(date64Builder.Append(value));
    }

    auto date64Array = date64Builder.Finish();

    arrow20::TimestampBuilder timestampBuilder(arrow20::timestamp(arrow20::TimeUnit::TimeUnit::MICRO), arrow20::default_memory_pool());

    for (const auto& value : timestampColumn) {
        Verify(timestampBuilder.Append(value));
    }

    auto timestampArray = timestampBuilder.Finish();

    auto arrowSchema = arrow20::schema({
        arrow20::field("date", arrow20::date32()),
        arrow20::field("datetime", arrow20::timestamp(arrow20::TimeUnit::SECOND)),
        arrow20::field("timestamp", arrow20::timestamp(arrow20::TimeUnit::MICRO)),
    });
    std::vector<std::shared_ptr<arrow20::Array>> columns = {*date32Array, *date64Array, *timestampArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);
    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeDatetimeListArrow(const std::vector<std::vector<i64>>& date64Column)
{
    auto* pool = arrow20::default_memory_pool();

    auto valueBuilder = std::make_shared<arrow20::TimestampBuilder>(arrow20::timestamp(arrow20::TimeUnit::TimeUnit::SECOND), arrow20::default_memory_pool());
    auto listBuilder = std::make_unique<arrow20::ListBuilder>(pool, valueBuilder);

    for (const auto& list : date64Column) {
        Verify(listBuilder->Append());
        for (const auto& value : list) {
            Verify(valueBuilder->Append(value));
        }
    }

    auto arrowSchema = arrow20::schema({arrow20::field("list", listBuilder->type())});

    std::shared_ptr<arrow20::Array> listArray;
    Verify(listBuilder->Finish(&listArray));
    std::vector<std::shared_ptr<arrow20::Array>> columns = {listArray};

    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeDecimalArrows(std::vector<std::string> values, std::vector<std::tuple<int, int, int>> columnParameters)
{
    auto* pool = arrow20::default_memory_pool();

    auto makeColumn = [&]<class TBuilder, class TType, class TValue>(int precision, int scale) {
        auto builder = std::make_shared<TBuilder>(std::make_shared<TType>(precision, scale), pool);
        for (const auto& value : values) {
            Verify(builder->Append(TValue(std::string(value))));
        }
        return builder->Finish().ValueOrDie();
    };

    std::vector<std::shared_ptr<arrow20::Array>> columns;
    for (const auto& [bitness, precision, scale] : columnParameters) {
        if (bitness == 128) {
            columns.push_back(makeColumn.template operator()<arrow20::Decimal128Builder, arrow20::Decimal128Type, arrow20::Decimal128>(precision, scale));
        } else if (bitness == 256) {
            columns.push_back(makeColumn.template operator()<arrow20::Decimal256Builder, arrow20::Decimal256Type, arrow20::Decimal256>(precision, scale));
        } else {
            YT_ABORT();
        }
    }

    arrow20::FieldVector fields;
    for (const auto& [bitness, precision, scale] : columnParameters) {
        std::shared_ptr<arrow20::DataType> type;
        if (bitness == 128) {
            type = std::make_shared<arrow20::Decimal128Type>(precision, scale);
        } else if (bitness == 256) {
            type = std::make_shared<arrow20::Decimal256Type>(precision, scale);
        } else {
            YT_ABORT();
        }
        fields.push_back(std::make_shared<arrow20::Field>(Format("decimal%v_%v_%v", bitness, precision, scale), type));
    }

    auto recordBatch = arrow20::RecordBatch::Make(arrow20::schema(std::move(fields)), columns[0]->length(), columns);

    return MakeOutputFromRecordBatch(recordBatch);
}

std::string MakeDecimalListArrow(std::vector<std::string> values)
{
    // Create a single column with one value, which is a list containing all the #values.
    // Type of the list is Decimal128(10, 3).
    auto* pool = arrow20::default_memory_pool();
    auto decimalBuilder = std::make_shared<arrow20::Decimal128Builder>(std::make_shared<arrow20::Decimal128Type>(10, 3), pool);
    auto listBuilder = std::make_unique<arrow20::ListBuilder>(pool, decimalBuilder);

    Verify(listBuilder->Append());
    for (const auto& value : values) {
        Verify(decimalBuilder->Append(arrow20::Decimal128(std::string(value))));
    }
    std::shared_ptr<arrow20::Array> listArray;
    Verify(listBuilder->Finish(&listArray));
    auto arrowSchema = arrow20::schema({arrow20::field("list", listArray->type())});
    std::vector<std::shared_ptr<arrow20::Array>> columns = {listArray};
    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, columns[0]->length(), columns);
    return MakeOutputFromRecordBatch(recordBatch);
}

void TestArrowParserWithDictionary(bool addExtraValues = false)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::Int64)
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeDictionaryArrow(addExtraValues);
    parser->Read(data);
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "integer")), 1);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(1, "integer")), 2);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(2, "integer")), 1);
}

////////////////////////////////////////////////////////////////////////////////

std::string MakeDictionarySelectionArrow(
    const std::shared_ptr<arrow20::Array>& values,
    const std::vector<std::optional<i64>>& indexes)
{
    arrow20::Int64Builder builder;
    for (auto index : indexes) {
        Verify(index ? builder.Append(*index) : builder.AppendNull());
    }
    auto dictionary = arrow20::DictionaryArray::FromArrays(
        builder.Finish().ValueOrDie(),
        values).ValueOrDie();
    auto schema = arrow20::schema({arrow20::field("value", dictionary->type())});
    return MakeOutputFromRecordBatch(
        arrow20::RecordBatch::Make(schema, indexes.size(), {dictionary}));
}

////////////////////////////////////////////////////////////////////////////////

class TArrowColumnarBatchCollector
    : public IColumnarValueConsumer
{
public:
    std::vector<IUnversionedColumnarRowBatchPtr> Batches;

    explicit TArrowColumnarBatchCollector(TTableSchemaPtr schema)
        : Schema_(std::move(schema))
        , NameTable_(New<TNameTable>())
    { }

    const TTableSchemaPtr& GetSchema() const override
    {
        return Schema_;
    }

    const TNameTablePtr& GetNameTable() const override
    {
        return NameTable_;
    }

    bool GetAllowUnknownColumns() const override
    {
        return false;
    }

    void OnValue(const TUnversionedValue& /*value*/) override
    {
        ADD_FAILURE() << "Columnar parser must not emit values";
    }

    void OnEndRow() override
    {
        ADD_FAILURE() << "Columnar parser must not emit rows";
    }

    void OnBeginRow() override
    {
        ADD_FAILURE() << "Columnar parser must not emit rows";
    }

    void Write(IUnversionedColumnarRowBatchPtr batch) override
    {
        Batches.push_back(std::move(batch));
    }

private:
    const TTableSchemaPtr Schema_;
    const TNameTablePtr NameTable_;
};

////////////////////////////////////////////////////////////////////////////////

void CheckColumnarParsing(
    const TTableSchemaPtr& schema,
    const std::string& data,
    bool expectDictionary = false)
{
    TCollectingValueConsumer expected(schema);
    auto rowParser = CreateParserForArrow(&expected);
    rowParser->Read(data);
    rowParser->Finish();

    TArrowColumnarBatchCollector actual(schema);
    // Name-table ids must not be confused with schema positions.
    actual.GetNameTable()->GetIdOrRegisterName("unrelated");
    auto parser = CreateParserForFormat(
        ConvertTo<TFormat>(TYsonStringBuf("<use_columnar_batch=%true>arrow")),
        &actual);
    for (char byte : data) {
        parser->Read(TStringBuf(&byte, 1));
    }
    parser->Finish();
    parser.reset();

    ASSERT_EQ(actual.Batches.size(), 1u);
    const auto& batch = actual.Batches.front();
    ASSERT_EQ(batch->GetRowCount(), expected.Size());
    auto columns = batch->MaterializeColumns();
    ASSERT_EQ(std::ssize(columns), schema->GetColumnCount());
    const auto* metadata = batch->FindDataWeights();
    ASSERT_NE(metadata, nullptr);
    ASSERT_EQ(metadata->RowWeights.Size(), batch->GetRowCount());
    std::vector<i64> weights(batch->GetRowCount(), 1);
    i64 maxValueWeight = 0;
    for (int columnIndex = 0; columnIndex < std::ssize(columns); ++columnIndex) {
        const auto& name = schema->Columns()[columnIndex].Name();
        ASSERT_EQ(columns[columnIndex]->Dictionary.has_value(), expectDictionary);
        if (expectDictionary) {
            EXPECT_TRUE(columns[columnIndex]->Dictionary->ZeroMeansNull);
            EXPECT_EQ(columns[columnIndex]->Values->BitWidth, 32);
            EXPECT_FALSE(columns[columnIndex]->NullBitmap);
        }
        EXPECT_EQ(columns[columnIndex]->Id, actual.GetNameTable()->GetIdOrThrow(name));
        for (int rowIndex = 0; rowIndex < batch->GetRowCount(); ++rowIndex) {
            auto actualValue = ReadColumnarValue(*columns[columnIndex], rowIndex);
            auto weight = GetDataWeight(actualValue);
            weights[rowIndex] += weight;
            maxValueWeight = std::max(maxValueWeight, weight);
            auto expectedValue = expected.GetRowValue(rowIndex, name);
            ASSERT_EQ(actualValue.Type, expectedValue.Type);
            if (IsStringLikeType(actualValue.Type)) {
                EXPECT_EQ(actualValue.AsStringBuf(), expectedValue.AsStringBuf());
            } else if (actualValue.Type == EValueType::Double) {
                EXPECT_EQ(
                    std::bit_cast<ui64>(actualValue.Data.Double),
                    std::bit_cast<ui64>(expectedValue.Data.Double));
            } else {
                EXPECT_EQ(actualValue, expectedValue);
            }
        }
    }
    EXPECT_EQ(std::vector<i64>(metadata->RowWeights.Begin(), metadata->RowWeights.End()), weights);
    EXPECT_EQ(metadata->MaxValueWeight, maxValueWeight);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TArrowColumnarParserTest, DenseAndDictionary)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("integer", EValueType::Int64)});
    CheckColumnarParsing(schema, MakeIntegerArrow({-128, 0, 127}));
    CheckColumnarParsing(schema, MakeDictionaryArrow(), /*expectDictionary*/ true);
    CheckColumnarParsing(
        schema,
        MakeDictionaryArrow(/*addExtraValues*/ true),
        /*expectDictionary*/ true);
}

TEST(TArrowColumnarParserTest, NullableDictionary)
{
    arrow20::Int8Builder indexBuilder;
    Verify(indexBuilder.Append(0));
    Verify(indexBuilder.Append(1));
    Verify(indexBuilder.AppendNull());
    arrow20::StringBuilder valueBuilder;
    Verify(valueBuilder.Append("text"));
    Verify(valueBuilder.AppendNull());
    auto dictionary = arrow20::DictionaryArray::FromArrays(
        indexBuilder.Finish().ValueOrDie(),
        valueBuilder.Finish().ValueOrDie()).ValueOrDie();
    auto arrowSchema = arrow20::schema({arrow20::field("string", dictionary->type())});
    auto batch = arrow20::RecordBatch::Make(arrowSchema, 3, {dictionary});
    CheckColumnarParsing(
        New<TTableSchema>(std::vector{TColumnSchema("string", EValueType::String)}),
        MakeOutputFromRecordBatch(batch),
        /*expectDictionary*/ true);
}

std::string MakeNullableStringDictionaryArrow(
    const std::vector<std::optional<i64>>& indexes,
    const std::vector<std::optional<std::string>>& values,
    std::shared_ptr<arrow20::KeyValueMetadata> metadata = nullptr)
{
    arrow20::Int64Builder indexBuilder;
    for (auto index : indexes) {
        Verify(index ? indexBuilder.Append(*index) : indexBuilder.AppendNull());
    }
    arrow20::BinaryBuilder valueBuilder;
    for (const auto& value : values) {
        Verify(value ? valueBuilder.Append(*value) : valueBuilder.AppendNull());
    }
    auto dictionary = arrow20::DictionaryArray::FromArrays(
        indexBuilder.Finish().ValueOrDie(),
        valueBuilder.Finish().ValueOrDie()).ValueOrDie();
    auto schema = arrow20::schema({
        arrow20::field("string", dictionary->type(), /*nullable*/ true, std::move(metadata)),
    });
    return MakeOutputFromRecordBatch(
        arrow20::RecordBatch::Make(schema, indexes.size(), {dictionary}));
}

TEST(TArrowColumnarParserTest, DictionaryLayoutAndLifetime)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("string", EValueType::String)});
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    auto data = MakeNullableStringDictionaryArrow(
        {3, 1, std::nullopt, 2, 3},
        {"unused first", std::nullopt, "last", "first", "unused last"});
    parser->Read(data);
    parser->Finish();
    parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    parser->Read(data);
    parser->Finish();
    parser.reset();

    ASSERT_EQ(consumer.Batches.size(), 2u);
    auto column = consumer.Batches[0]->MaterializeColumns()[0];
    ASSERT_TRUE(column->Dictionary);
    EXPECT_EQ(column->ValueCount, 5);
    EXPECT_EQ(column->Dictionary->ValueColumn->ValueCount, 2);
    EXPECT_EQ(column->Dictionary->ValueColumn->Id, -1);
    auto indexes = column->GetTypedValues<ui32>();
    EXPECT_EQ(std::vector<ui32>(indexes.Begin(), indexes.End()), (std::vector<ui32>{1, 0, 0, 2, 1}));
    EXPECT_EQ(ReadColumnarValue(*column, 3).AsStringBuf(), "last");
    auto retiringIds = consumer.Batches[0]->GetRetiringDictionaryIds();
    ASSERT_EQ(retiringIds.Size(), 1u);
    EXPECT_EQ(retiringIds[0], column->Dictionary->DictionaryId);
    auto otherColumn = consumer.Batches[1]->MaterializeColumns()[0];
    EXPECT_NE(column->Dictionary->DictionaryId, otherColumn->Dictionary->DictionaryId);
}

TEST(TArrowColumnarParserTest, DictionarySkipsUnusedValuesBeforeConversion)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("date", SimpleLogicalType(ESimpleLogicalValueType::Date)),
    });
    for (i64 selectedIndex : {0, 1}) {
        arrow20::Date32Builder valueBuilder;
        Verify(valueBuilder.Append(0));
        Verify(valueBuilder.Append(std::numeric_limits<i32>::max()));
        arrow20::Int64Builder indexBuilder;
        Verify(indexBuilder.Append(selectedIndex));
        auto dictionary = arrow20::DictionaryArray::FromArrays(
            indexBuilder.Finish().ValueOrDie(),
            valueBuilder.Finish().ValueOrDie()).ValueOrDie();
        auto arrowSchema = arrow20::schema({arrow20::field("date", dictionary->type())});
        auto data = MakeOutputFromRecordBatch(
            arrow20::RecordBatch::Make(arrowSchema, 1, {dictionary}));
        TArrowColumnarBatchCollector consumer(schema);
        auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
        if (selectedIndex == 1) {
            EXPECT_THROW_WITH_SUBSTRING(parser->Read(data), "Arrow date32 value");
        } else {
            parser->Read(data);
            parser->Finish();
            ASSERT_EQ(consumer.Batches.size(), 1u);
            auto rows = consumer.Batches.front()->MaterializeRows();
            EXPECT_EQ(rows[0][0].Type, EValueType::Uint64);
            EXPECT_EQ(rows[0][0].Data.Uint64, 0u);
        }
    }
}

TEST(TArrowColumnarParserTest, DictionaryValidatesOnlyReferencedYson)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("string", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    });
    auto metadata = std::make_shared<arrow20::KeyValueMetadata>(
        std::vector{YTTypeMetadataKey},
        std::vector{YTTypeMetadataValueYson});
    for (i64 selectedIndex : {0, 1, 2}) {
        auto data = MakeNullableStringDictionaryArrow(
            {selectedIndex, selectedIndex},
            {"[1;2]", "{", "\"not a list\""},
            metadata);
        TArrowColumnarBatchCollector consumer(schema);
        auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
        if (selectedIndex == 1) {
            EXPECT_THROW_WITH_SUBSTRING(parser->Read(data), "is not a valid YSON");
            EXPECT_TRUE(consumer.Batches.empty());
            continue;
        }

        parser->Read(data);
        parser->Finish();
        ASSERT_EQ(consumer.Batches.size(), 1u);
        auto columns = consumer.Batches.front()->MaterializeColumns();
        EXPECT_EQ(1, columns[0]->Dictionary->ValueColumn->ValueCount);
    }
}

TEST(TArrowColumnarParserTest, DictionaryRequiredValidationIsDeferred)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("string", SimpleLogicalType(ESimpleLogicalValueType::String)),
    });
    CheckColumnarParsing(
        schema,
        MakeNullableStringDictionaryArrow({0, 0}, {"present", std::nullopt}),
        /*expectDictionary*/ true);
    for (auto index : {std::make_optional<i64>(1), std::optional<i64>()}) {
        TArrowColumnarBatchCollector consumer(schema);
        auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
        parser->Read(MakeNullableStringDictionaryArrow({index}, {"present", std::nullopt}));
        parser->Finish();
        ASSERT_EQ(1u, consumer.Batches.size());
        auto rows = consumer.Batches.front()->MaterializeRows();
        EXPECT_EQ(EValueType::Null, rows[0][0].Type);
    }
}

TEST(TArrowColumnarParserTest, EmptyDictionaryAndRowMaterialization)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("string", EValueType::String)});
    CheckColumnarParsing(
        schema,
        MakeNullableStringDictionaryArrow({std::nullopt, std::nullopt}, {}),
        /*expectDictionary*/ true);
    CheckColumnarParsing(
        schema,
        MakeNullableStringDictionaryArrow({1, std::nullopt}, {"unused", std::nullopt}),
        /*expectDictionary*/ true);
    TSharedRange<TUnversionedRow> rows;
    {
        TArrowColumnarBatchCollector consumer(schema);
        auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
        parser->Read(MakeNullableStringDictionaryArrow(
            {0, 1, std::nullopt, 0},
            {"owned", std::nullopt}));
        parser->Finish();
        ASSERT_EQ(1u, consumer.Batches.size());
        rows = consumer.Batches.front()->MaterializeRows();
    }
    EXPECT_EQ(rows[0][0].AsStringBuf(), "owned");
    EXPECT_EQ(rows[1][0].Type, EValueType::Null);
    EXPECT_EQ(rows[2][0].Type, EValueType::Null);
    EXPECT_EQ(rows[3][0].AsStringBuf(), "owned");
}

TEST(TArrowColumnarParserTest, OpaqueYsonDictionary)
{
    arrow20::BinaryBuilder valueBuilder;
    Verify(valueBuilder.Append("{key=[1;2]}"));
    Verify(valueBuilder.Append("#"));
    arrow20::Int16Builder indexBuilder;
    Verify(indexBuilder.Append(0));
    Verify(indexBuilder.Append(1));
    Verify(indexBuilder.AppendNull());
    auto dictionary = arrow20::DictionaryArray::FromArrays(
        indexBuilder.Finish().ValueOrDie(),
        valueBuilder.Finish().ValueOrDie()).ValueOrDie();
    auto metadata = std::make_shared<arrow20::KeyValueMetadata>(
        std::vector{YTTypeMetadataKey},
        std::vector{YTTypeMetadataValueYson});
    auto arrowSchema = arrow20::schema({
        arrow20::field("any", dictionary->type(), /*nullable*/ true, metadata),
    });
    auto batch = arrow20::RecordBatch::Make(arrowSchema, 3, {dictionary});
    CheckColumnarParsing(
        New<TTableSchema>(std::vector{TColumnSchema("any", EValueType::Any)}),
        MakeOutputFromRecordBatch(batch),
        /*expectDictionary*/ true);
}

TEST(TArrowColumnarParserTest, BitmapWordBoundaries)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("boolean", EValueType::Boolean)});
    arrow20::BooleanBuilder builder;
    for (int index = 0; index < 129; ++index) {
        Verify(index % 3 == 0 ? builder.AppendNull() : builder.Append(index % 2 == 0));
    }
    auto array = builder.Finish().ValueOrDie();
    auto arrowSchema = arrow20::schema({arrow20::field("boolean", array->type())});
    auto data = MakeOutputFromRecordBatch(
        arrow20::RecordBatch::Make(arrowSchema, 129, {array}));
    CheckColumnarParsing(schema, data);
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    parser->Read(data);
    parser->Finish();
    ASSERT_EQ(1u, consumer.Batches.size());
    auto rows = consumer.Batches.front()->MaterializeRows();
    ASSERT_EQ(rows.Size(), 129u);
    for (int index = 0; index < 129; ++index) {
        if (index % 3 == 0) {
            EXPECT_EQ(rows[index][0].Type, EValueType::Null);
        } else {
            EXPECT_EQ(rows[index][0].Type, EValueType::Boolean);
            EXPECT_EQ(rows[index][0].Data.Boolean, index % 2 == 0);
        }
    }
}

TEST(TArrowColumnarParserTest, NullsAndBooleans)
{
    CheckColumnarParsing(
        New<TTableSchema>(std::vector{TColumnSchema("opt", EValueType::Int64)}),
        MakeOptionalIntegerArrow());
    CheckColumnarParsing(
        New<TTableSchema>(std::vector{TColumnSchema("bool", EValueType::Boolean)}),
        MakeBooleanArrow({true, false, true}));
}

TEST(TArrowColumnarParserTest, ReorderedStrings)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("string", EValueType::String),
        TColumnSchema("integer", EValueType::Int64),
    });
    CheckColumnarParsing(schema, MakeIntAndStringArrow({-1, 0, 1}, {"", "ab", "cd"}));
    CheckColumnarParsing(
        New<TTableSchema>(std::vector{TColumnSchema("large_string", EValueType::String)}),
        MakeLargeStringArrow({"", std::nullopt, "hello"}));
}

TEST(TArrowColumnarParserTest, DirectNullArrays)
{
    for (auto type : {EValueType::Any, EValueType::Null}) {
        for (int rowCount : {0, 1, 65}) {
            auto array = std::make_shared<arrow20::NullArray>(rowCount);
            auto arrowSchema = arrow20::schema({arrow20::field("value", array->type())});
            CheckColumnarParsing(
                New<TTableSchema>(std::vector{TColumnSchema("value", type)}),
                MakeOutputFromRecordBatch(arrow20::RecordBatch::Make(arrowSchema, rowCount, {array})));
        }
    }
}

TEST(TArrowColumnarParserTest, DirectBooleanDictionaryAndSlices)
{
    arrow20::BooleanBuilder builder;
    for (int index = 0; index < 140; ++index) {
        Verify(index % 3 == 0 ? builder.AppendNull() : builder.Append(index % 2 == 0));
    }
    auto values = builder.Finish().ValueOrDie();
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Boolean)});
    for (int offset : {1, 7, 63, 64, 65}) {
        auto array = values->Slice(offset, 65);
        auto arrowSchema = arrow20::schema({arrow20::field("value", array->type())});
        CheckColumnarParsing(
            schema,
            MakeOutputFromRecordBatch(arrow20::RecordBatch::Make(arrowSchema, 65, {array})));
        arrow20::Int16Builder indexes;
        for (int index = 0; index < 130; ++index) {
            Verify(indexes.Append(index % 65));
        }
        auto dictionary = arrow20::DictionaryArray::FromArrays(
            indexes.Finish().ValueOrDie(),
            array).ValueOrDie();
        arrowSchema = arrow20::schema({arrow20::field("value", dictionary->type())});
        CheckColumnarParsing(
            schema,
            MakeOutputFromRecordBatch(arrow20::RecordBatch::Make(arrowSchema, 130, {dictionary})),
            /*expectDictionary*/ true);
    }
}

TEST(TArrowColumnarParserTest, DirectBuffersOutliveInput)
{
    for (bool dictionary : {false, true}) {
        IUnversionedColumnarRowBatchPtr batch;
        std::string largeValue(10_KB, 'x');
        auto name = dictionary ? "string" : "large_string";
        {
            auto schema = New<TTableSchema>(std::vector{TColumnSchema(name, EValueType::String)});
            TArrowColumnarBatchCollector consumer(schema);
            auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
            auto data = dictionary
                ? MakeNullableStringDictionaryArrow({0, 1, 2, 0}, {"short", std::nullopt, largeValue})
                : MakeLargeStringArrow({"short", std::nullopt, largeValue, "short"});
            parser->Read(data);
            parser->Finish();
            ASSERT_EQ(consumer.Batches.size(), 1u);
            batch = consumer.Batches.front();
            std::fill(data.begin(), data.end(), '\0');
        }
        auto columns = batch->MaterializeColumns();
        EXPECT_EQ(ReadColumnarValue(*columns[0], 0).AsStringBuf(), "short");
        EXPECT_EQ(ReadColumnarValue(*columns[0], 1).Type, EValueType::Null);
        EXPECT_EQ(ReadColumnarValue(*columns[0], 2).AsStringBuf(), largeValue);
        EXPECT_EQ(ReadColumnarValue(*columns[0], 3).AsStringBuf(), "short");
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TArrowColumnarParserTest, SelectedDictionaryDates)
{
    arrow20::Date32Builder builder;
    for (int value : {-1, 3, 17, std::numeric_limits<i32>::max()}) {
        Verify(builder.Append(value));
    }
    auto values = builder.Finish().ValueOrDie();
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("value", ESimpleLogicalValueType::Date),
    });
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    parser->Read(MakeDictionarySelectionArrow(values, {2, 1, 2, std::nullopt}));
    parser->Finish();
    ASSERT_EQ(1u, consumer.Batches.size());
    auto columns = consumer.Batches.front()->MaterializeColumns();
    EXPECT_EQ(columns[0]->Dictionary->ValueColumn->ValueCount, 2);
    EXPECT_EQ(ReadColumnarValue(*columns[0], 0).Data.Uint64, 17u);
    EXPECT_EQ(ReadColumnarValue(*columns[0], 1).Data.Uint64, 3u);
    EXPECT_EQ(ReadColumnarValue(*columns[0], 2).Data.Uint64, 17u);
    EXPECT_EQ(ReadColumnarValue(*columns[0], 3).Type, EValueType::Null);

    TArrowColumnarBatchCollector invalidConsumer(schema);
    auto invalidParser = CreateParserForArrow(&invalidConsumer, {.UseColumnarBatch = true});
    EXPECT_THROW_WITH_SUBSTRING(
        invalidParser->Read(MakeDictionarySelectionArrow(values, {0})),
        "is incompatible with the YT date type");
    TArrowColumnarBatchCollector emptyConsumer(schema);
    auto emptyParser = CreateParserForArrow(&emptyConsumer, {.UseColumnarBatch = true});
    emptyParser->Read(MakeDictionarySelectionArrow(values, {std::nullopt}));
    emptyParser->Finish();
    ASSERT_EQ(1u, emptyConsumer.Batches.size());
    auto emptyColumns = emptyConsumer.Batches.front()->MaterializeColumns();
    EXPECT_EQ(emptyColumns[0]->Dictionary->ValueColumn->ValueCount, 0);
    EXPECT_EQ(ReadColumnarValue(*emptyColumns[0], 0).Type, EValueType::Null);
}

TEST(TArrowColumnarParserTest, SelectedDictionaryDecimalFallback)
{
    arrow20::Decimal128Builder builder(arrow20::decimal128(10, 3));
    Verify(builder.Append(arrow20::Decimal128(100)));
    Verify(builder.AppendNull());
    Verify(builder.Append(arrow20::Decimal128(-42)));
    Verify(builder.Append(arrow20::Decimal128(500)));
    auto values = builder.Finish().ValueOrDie();
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("value", OptionalLogicalType(DecimalLogicalType(10, 3))),
    });
    CheckColumnarParsing(
        schema,
        MakeDictionarySelectionArrow(values, {2, 0, 2, 1, std::nullopt}),
        /*expectDictionary*/ true);
    CheckColumnarParsing(
        schema,
        MakeDictionarySelectionArrow(values, {1, std::nullopt}),
        /*expectDictionary*/ true);
}

TEST(TArrowColumnarParserTest, SelectedDictionaryAnyFallback)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Any)});
    arrow20::Int64Builder builder;
    Verify(builder.Append(999));
    Verify(builder.Append(7));
    Verify(builder.AppendNull());
    Verify(builder.Append(42));
    auto values = builder.Finish().ValueOrDie();
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    parser->Read(MakeDictionarySelectionArrow(values, {3, 1, 3, 2, std::nullopt}));
    parser->Finish();
    ASSERT_EQ(1u, consumer.Batches.size());
    auto columns = consumer.Batches.front()->MaterializeColumns();
    EXPECT_EQ(columns[0]->Dictionary->ValueColumn->ValueCount, 2);
    EXPECT_EQ(ConvertTo<i64>(GetAny(ReadColumnarValue(*columns[0], 0))), 42);
    EXPECT_EQ(ConvertTo<i64>(GetAny(ReadColumnarValue(*columns[0], 1))), 7);
    EXPECT_EQ(ConvertTo<i64>(GetAny(ReadColumnarValue(*columns[0], 2))), 42);
    EXPECT_EQ(ReadColumnarValue(*columns[0], 3).Type, EValueType::Null);
    EXPECT_EQ(ReadColumnarValue(*columns[0], 4).Type, EValueType::Null);
}

TEST(TArrowColumnarParserTest, SelectedDictionaryStringAnyFallback)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("string", EValueType::Any)});
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    parser->Read(MakeNullableStringDictionaryArrow(
        {3, 1, 3, std::nullopt, 2},
        {"unused", "foo", std::nullopt, "bar"}));
    parser->Finish();
    ASSERT_EQ(1u, consumer.Batches.size());
    auto columns = consumer.Batches.front()->MaterializeColumns();
    EXPECT_EQ(columns[0]->Dictionary->ValueColumn->ValueCount, 2);
    EXPECT_EQ(ConvertTo<std::string>(GetAny(ReadColumnarValue(*columns[0], 0))), "bar");
    EXPECT_EQ(ConvertTo<std::string>(GetAny(ReadColumnarValue(*columns[0], 1))), "foo");
    EXPECT_EQ(ConvertTo<std::string>(GetAny(ReadColumnarValue(*columns[0], 2))), "bar");
    EXPECT_EQ(ReadColumnarValue(*columns[0], 3).Type, EValueType::Null);
    EXPECT_EQ(ReadColumnarValue(*columns[0], 4).Type, EValueType::Null);
}

TEST(TArrowColumnarParserTest, SelectedDictionaryBooleanAnyFallback)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Any)});
    arrow20::BooleanBuilder builder;
    Verify(builder.Append(false));
    Verify(builder.AppendNull());
    Verify(builder.Append(true));
    auto values = builder.Finish().ValueOrDie();
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    parser->Read(MakeDictionarySelectionArrow(values, {2, 0, 2, 1}));
    parser->Finish();
    ASSERT_EQ(1u, consumer.Batches.size());
    auto columns = consumer.Batches.front()->MaterializeColumns();
    EXPECT_EQ(columns[0]->Dictionary->ValueColumn->ValueCount, 2);
    EXPECT_TRUE(ConvertTo<bool>(GetAny(ReadColumnarValue(*columns[0], 0))));
    EXPECT_FALSE(ConvertTo<bool>(GetAny(ReadColumnarValue(*columns[0], 1))));
    EXPECT_TRUE(ConvertTo<bool>(GetAny(ReadColumnarValue(*columns[0], 2))));
    EXPECT_EQ(ReadColumnarValue(*columns[0], 3).Type, EValueType::Null);
}

TEST(TArrowColumnarParserTest, DecimalFallback)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("decimal128_10_3", DecimalLogicalType(10, 3)),
        TColumnSchema("decimal256_35_3", DecimalLogicalType(35, 3)),
    });
    auto data = MakeDecimalArrows({"0", "42", "-12345"}, {{128, 10, 3}, {256, 35, 3}});
    CheckColumnarParsing(schema, data);
}

TEST(TArrowColumnarParserTest, DirectFloatWidening)
{
    arrow20::FloatBuilder builder;
    Verify(builder.Append(-0.0f));
    Verify(builder.Append(1.25f));
    Verify(builder.AppendNull());
    Verify(builder.Append(std::numeric_limits<float>::infinity()));
    auto array = builder.Finish().ValueOrDie();
    auto arrowSchema = arrow20::schema({arrow20::field("value", array->type())});
    CheckColumnarParsing(
        New<TTableSchema>(std::vector{TColumnSchema("value", ESimpleLogicalValueType::Float)}),
        MakeOutputFromRecordBatch(arrow20::RecordBatch::Make(arrowSchema, 4, {array})));
}

TEST(TArrowColumnarParserTest, DirectBinaryVariants)
{
    CheckColumnarParsing(
        New<TTableSchema>(std::vector{TColumnSchema("large_binary", EValueType::String)}),
        MakeLargeBinaryArrow({"", std::nullopt, "bytes"}));
    CheckColumnarParsing(
        New<TTableSchema>(std::vector{TColumnSchema("large_binary", EValueType::String)}),
        MakeLargeBinaryArrow({"", std::nullopt, ""}));
    CheckColumnarParsing(
        New<TTableSchema>(std::vector{TColumnSchema("fixed_size_binary", EValueType::String)}),
        MakeFixedSizeBinaryArrow({"one", std::nullopt, "two"}));
}

TEST(TArrowColumnarParserTest, TemporalConversions)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("date", SimpleLogicalType(ESimpleLogicalValueType::Date)),
        TColumnSchema("datetime", SimpleLogicalType(ESimpleLogicalValueType::Datetime)),
        TColumnSchema("timestamp", SimpleLogicalType(ESimpleLogicalValueType::Timestamp)),
    });
    CheckColumnarParsing(schema, MakeDateArrow({0, 1}, {0, 1'000}, {0, 1'000'001}));
}

TEST(TArrowColumnarParserTest, XFAIL_OutOfRangeMillisecondDatetime)
{
    i64 invalidDatetime = DatetimeUpperBound + 1;
    arrow20::TimestampBuilder builder(
        arrow20::timestamp(arrow20::TimeUnit::MILLI),
        arrow20::default_memory_pool());
    Verify(builder.Append(invalidDatetime * 1'000));
    auto array = builder.Finish().ValueOrDie();
    auto arrowSchema = arrow20::schema({arrow20::field("value", array->type())});
    auto data = MakeOutputFromRecordBatch(
        arrow20::RecordBatch::Make(arrowSchema, /*num_rows*/ 1, {array}));
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("value", ESimpleLogicalValueType::Datetime),
    });

    // Known bug: both parsers accept this out-of-range datetime instead of rejecting it.
    TCollectingValueConsumer scalarConsumer(schema);
    auto scalarParser = CreateParserForArrow(&scalarConsumer);
    scalarParser->Read(data);
    scalarParser->Finish();
    ASSERT_EQ(scalarConsumer.Size(), 1);
    EXPECT_EQ(GetUint64(scalarConsumer.GetRowValue(0, "value")), invalidDatetime);

    TArrowColumnarBatchCollector columnarConsumer(schema);
    auto columnarParser = CreateParserForArrow(&columnarConsumer, {.UseColumnarBatch = true});
    columnarParser->Read(data);
    columnarParser->Finish();
    ASSERT_EQ(columnarConsumer.Batches.size(), 1u);
    const auto& batch = columnarConsumer.Batches.front();
    ASSERT_EQ(batch->GetRowCount(), 1);
    auto columns = batch->MaterializeColumns();
    ASSERT_EQ(columns.Size(), 1u);
    EXPECT_EQ(GetUint64(ReadColumnarValue(*columns[0], /*index*/ 0)), invalidDatetime);
}

TEST(TArrowColumnarParserTest, FullWidthNumbers)
{
    arrow20::Int64Builder signedBuilder;
    Verify(signedBuilder.Append(std::numeric_limits<i64>::min()));
    Verify(signedBuilder.Append(std::numeric_limits<i64>::max()));
    arrow20::UInt64Builder unsignedBuilder;
    Verify(unsignedBuilder.Append(0));
    Verify(unsignedBuilder.Append(std::numeric_limits<ui64>::max()));
    arrow20::DoubleBuilder doubleBuilder;
    Verify(doubleBuilder.Append(-0.0));
    Verify(doubleBuilder.Append(std::numeric_limits<double>::infinity()));
    auto arrowSchema = arrow20::schema({
        arrow20::field("signed", arrow20::int64()),
        arrow20::field("unsigned", arrow20::uint64()),
        arrow20::field("double", arrow20::float64()),
    });
    auto batch = arrow20::RecordBatch::Make(arrowSchema, 2, {
        signedBuilder.Finish().ValueOrDie(),
        unsignedBuilder.Finish().ValueOrDie(),
        doubleBuilder.Finish().ValueOrDie(),
    });
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("signed", EValueType::Int64),
        TColumnSchema("unsigned", EValueType::Uint64),
        TColumnSchema("double", EValueType::Double),
    });
    CheckColumnarParsing(schema, MakeOutputFromRecordBatch(batch));
}

TEST(TArrowColumnarParserTest, MaterializedRowsOwnStrings)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::Int64),
        TColumnSchema("string", EValueType::String),
    });
    TSharedRange<TUnversionedRow> rows;
    {
        TArrowColumnarBatchCollector consumer(schema);
        auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
        parser->Read(MakeIntAndStringArrow({1, 2}, {"foo", "bar"}));
        parser->Finish();
        ASSERT_EQ(1u, consumer.Batches.size());
        rows = consumer.Batches.front()->MaterializeRows();
    }
    EXPECT_EQ(rows[0][1].AsStringBuf(), "foo");
    EXPECT_EQ(rows[1][1].AsStringBuf(), "bar");
}

TEST(TArrowColumnarParserTest, AnyScalarConversion)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::Any),
        TColumnSchema("string", EValueType::Any),
    });
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    parser->Read(MakeIntAndStringArrow({42}, {"foo"}));
    parser->Finish();
    ASSERT_EQ(1u, consumer.Batches.size());
    auto rows = consumer.Batches.front()->MaterializeRows();
    EXPECT_EQ(ConvertTo<i64>(GetAny(rows[0][0])), 42);
    EXPECT_EQ(ConvertTo<std::string>(GetAny(rows[0][1])), "foo");
    const auto* weights = consumer.Batches.front()->FindDataWeights();
    ASSERT_NE(weights, nullptr);
    EXPECT_EQ(weights->RowWeights[0], GetDataWeight(rows[0]));
}

TEST(TArrowColumnarParserTest, BatchRowCountLimit)
{
    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{});
    auto arrowSchema = arrow20::schema({});
    auto rowCount = static_cast<i64>(std::numeric_limits<int>::max()) + 1;
    auto data = MakeOutputFromRecordBatch(
        arrow20::RecordBatch::Make(arrowSchema, rowCount, arrow20::ArrayVector{}));
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    EXPECT_THROW_WITH_SUBSTRING(parser->Read(data), "row count exceeds the supported limit");
    EXPECT_TRUE(consumer.Batches.empty());
}

TEST(TArrowColumnarParserTest, BatchAllocationLimit)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("first", EValueType::String),
        TColumnSchema("second", EValueType::String),
    });
    auto arrowSchema = arrow20::schema({});
    auto data = MakeOutputFromRecordBatch(
        arrow20::RecordBatch::Make(arrowSchema, /*num_rows*/ 3'000, arrow20::ArrayVector{}));
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {
        .MaxAllocationBytes = 64_KB,
        .UseColumnarBatch = true,
    });
    EXPECT_THROW_WITH_SUBSTRING(parser->Read(data), "batch exceeds the allocation limit");
    EXPECT_TRUE(consumer.Batches.empty());
}

TEST(TArrowColumnarParserTest, EmptyBatch)
{
    TArrowColumnarBatchCollector consumer(
        New<TTableSchema>(std::vector{TColumnSchema("integer", EValueType::Int64)}));
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    parser->Read(MakeIntegerArrow({}));
    parser->Finish();
    ASSERT_EQ(consumer.Batches.size(), 1u);
    EXPECT_EQ(consumer.Batches.front()->GetRowCount(), 0);
    EXPECT_TRUE(consumer.Batches.front()->MaterializeRows().Empty());
}

TEST(TArrowColumnarParserTest, OpaqueYson)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("any", EValueType::Any)});
    CheckColumnarParsing(schema, MakeYsonArrow({"{a=1}", "[1;2]", "#", "\"str\""}));
    auto compositeSchema = New<TTableSchema>(std::vector{
        TColumnSchema("any", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    });
    CheckColumnarParsing(compositeSchema, MakeYsonArrow({"[1;2]", "[]"}));
}

TEST(TArrowColumnarParserTest, StringTargetsPreserveBytesWithYsonMetadata)
{
    auto metadata = std::make_shared<arrow20::KeyValueMetadata>(
        std::vector{YTTypeMetadataKey},
        std::vector{YTTypeMetadataValueYson});
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("string", EValueType::String)});
    auto check = [&] (auto& builder) {
        Verify(builder.Append("[1]"));
        Verify(builder.Append("{!!"));
        Verify(builder.Append("a\0b"s));
        Verify(builder.AppendNull());
        auto values = builder.Finish().ValueOrDie();
        SCOPED_TRACE(values->type()->ToString());

        for (bool dictionary : {false, true}) {
            SCOPED_TRACE(dictionary);
            auto array = values;
            if (dictionary) {
                arrow20::Int64Builder indexBuilder;
                Verify(indexBuilder.AppendValues({0, 1, 2, 3}));
                Verify(indexBuilder.AppendNull());
                Verify(indexBuilder.Append(0));
                array = arrow20::DictionaryArray::FromArrays(
                    indexBuilder.Finish().ValueOrDie(),
                    values).ValueOrDie();
            }
            auto arrowSchema = arrow20::schema({
                arrow20::field("string", array->type(), /*nullable*/ true, metadata),
            });
            auto data = MakeOutputFromRecordBatch(arrow20::RecordBatch::Make(
                arrowSchema,
                array->length(),
                {array}));
            CheckColumnarParsing(schema, data, /*expectDictionary*/ dictionary);
        }
    };

    arrow20::BinaryBuilder binaryBuilder;
    check(binaryBuilder);
    arrow20::LargeBinaryBuilder largeBinaryBuilder;
    check(largeBinaryBuilder);
    arrow20::StringBuilder stringBuilder;
    check(stringBuilder);
    arrow20::LargeStringBuilder largeStringBuilder;
    check(largeStringBuilder);
    arrow20::FixedSizeBinaryBuilder fixedSizeBinaryBuilder(arrow20::fixed_size_binary(3));
    check(fixedSizeBinaryBuilder);
}

TEST(TArrowColumnarParserTest, CompositeValidationIsDeferred)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("any", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    });
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    parser->Read(MakeYsonArrow({"\"not a list\""}));
    parser->Finish();
    ASSERT_EQ(1u, consumer.Batches.size());
    auto rows = consumer.Batches.front()->MaterializeRows();
    EXPECT_EQ("\"not a list\"", rows[0][0].AsStringBuf());
}

TEST(TArrowColumnarParserTest, PreservesTypeCompatibilityRules)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::String),
    });
    TArrowColumnarBatchCollector consumer(schema);
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    EXPECT_THROW_WITH_SUBSTRING(
        parser->Read(MakeIntegerArrow({1})),
        "Unexpected Arrow type");
}

TEST(TArrowColumnarParserTest, RejectsInvalidYsonBeforePublishingBatch)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("any", EValueType::Any)});
    for (const auto& value : {""s, "{"s, "<a=1>1"s}) {
        TArrowColumnarBatchCollector consumer(schema);
        auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
        auto data = MakeYsonArrow({"{a=1}", value});
        EXPECT_THROW_WITH_SUBSTRING(parser->Read(data), "is not a valid YSON");
        EXPECT_TRUE(consumer.Batches.empty());
    }
}

TEST(TArrowColumnarParserTest, MissingAndRequiredColumns)
{
    for (bool required : {false, true}) {
        auto schema = New<TTableSchema>(std::vector{
            TColumnSchema("missing", EValueType::String).SetRequired(required),
            TColumnSchema("integer", EValueType::Int64),
        });
        for (bool materializeRows : {false, true}) {
            TArrowColumnarBatchCollector consumer(schema);
            consumer.GetNameTable()->GetIdOrRegisterName("unrelated");
            TCollectingValueConsumer scalarConsumer(consumer.GetNameTable(), schema);
            auto data = MakeIntegerArrow({1, 2});
            auto scalarParser = CreateParserForArrow(&scalarConsumer);
            scalarParser->Read(data);
            scalarParser->Finish();
            auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
            parser->Read(data);
            parser->Finish();
            ASSERT_EQ(1u, consumer.Batches.size());
            const auto& batch = consumer.Batches.front();
            auto columnId = consumer.GetNameTable()->GetIdOrThrow("integer");
            if (materializeRows) {
                auto rows = batch->MaterializeRows();
                ASSERT_EQ(2u, rows.Size());
                for (int rowIndex = 0; rowIndex < std::ssize(rows); ++rowIndex) {
                    ASSERT_EQ(1, rows[rowIndex].GetCount());
                    EXPECT_EQ(columnId, rows[rowIndex][0].Id);
                    EXPECT_EQ(scalarConsumer.GetRow(rowIndex), rows[rowIndex]);
                }
            } else {
                auto columns = batch->MaterializeColumns();
                ASSERT_EQ(1u, columns.Size());
                EXPECT_EQ(columnId, columns[0]->Id);
                EXPECT_EQ(1, ReadColumnarValue(*columns[0], 0).Data.Int64);
                EXPECT_EQ(2, ReadColumnarValue(*columns[0], 1).Data.Int64);
            }
        }
    }
}

TEST(TArrowColumnarParserTest, AcceptsSortedSchema)
{
    auto sorted = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
    });
    TArrowColumnarBatchCollector sortedConsumer(sorted);
    auto sortedParser = CreateParserForArrow(&sortedConsumer, {.UseColumnarBatch = true});
    sortedParser->Read(MakeIntegerArrow({1, 2}));
    sortedParser->Finish();
    ASSERT_EQ(1u, sortedConsumer.Batches.size());
}

TEST(TArrowColumnarParserTest, RejectsUnsupportedSchemasAtCreation)
{
    auto computed = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::Int64).SetExpression("1"),
    });
    TArrowColumnarBatchCollector computedConsumer(computed);
    EXPECT_THROW_WITH_SUBSTRING(
        CreateParserForArrow(&computedConsumer, {.UseColumnarBatch = true}),
        "computed columns");

    TArrowColumnarBatchCollector nonStrictConsumer(
        New<TTableSchema>(std::vector<TColumnSchema>{}, /*strict*/ false));
    EXPECT_THROW_WITH_SUBSTRING(
        CreateParserForArrow(&nonStrictConsumer, {.UseColumnarBatch = true}),
        "strict schema");
}

TEST(TArrowColumnarParserTest, RejectsHunkSchema)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::String).SetMaxInlineHunkSize(10),
    });
    TArrowColumnarBatchCollector consumer(schema);
    EXPECT_THROW_WITH_SUBSTRING(
        CreateParserForArrow(&consumer, {.UseColumnarBatch = true}),
        "does not support hunk columns");
}

TEST(TArrowColumnarParserTest, RejectsComplexModeAndNativeArrays)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("integer", EValueType::Int64)});
    TArrowColumnarBatchCollector consumer(schema);
    EXPECT_THROW_WITH_SUBSTRING(
        CreateParserForFormat(
            ConvertTo<TFormat>(TYsonStringBuf(
                "<use_columnar_batch=%true;enable_complex_types=%true>arrow")),
            &consumer),
        "cannot be combined");

    auto listSchema = New<TTableSchema>(std::vector{
        TColumnSchema("list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    });
    TArrowColumnarBatchCollector listConsumer(listSchema);
    auto parser = CreateParserForArrow(&listConsumer, {.UseColumnarBatch = true});
    EXPECT_THROW_WITH_SUBSTRING(
        parser->Read(MakeIntListDictionaryArrow({1, 2}, 3)),
        "Native nested Arrow arrays");
}

TEST(TArrowColumnarParserTest, DuplicateColumns)
{
    arrow20::Int8Builder builder;
    Verify(builder.Append(1));
    auto array = builder.Finish().ValueOrDie();
    auto arrowSchema = arrow20::schema({
        arrow20::field("integer", arrow20::int8()),
        arrow20::field("integer", arrow20::int8()),
    });
    auto batch = arrow20::RecordBatch::Make(arrowSchema, 1, {array, array});
    TArrowColumnarBatchCollector consumer(
        New<TTableSchema>(std::vector{TColumnSchema("integer", EValueType::Int64)}));
    auto parser = CreateParserForArrow(&consumer, {.UseColumnarBatch = true});
    EXPECT_THROW_WITH_SUBSTRING(
        parser->Read(MakeOutputFromRecordBatch(batch)),
        "Duplicate column");
}

////////////////////////////////////////////////////////////////////////////////

void CheckDirectColumnarArray(
    const std::shared_ptr<arrow20::Array>& array,
    const TLogicalTypePtr& type)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", type)});
    auto batch = arrow20::RecordBatch::Make(
        arrow20::schema({arrow20::field("value", array->type())}),
        array->length(),
        {array});
    auto nameTable = New<TNameTable>();
    nameTable->GetIdOrRegisterName("unrelated");
    auto converted = ConvertArrowColumnarBatch(batch, schema, nameTable, {});
    const auto* weights = converted->FindDataWeights();
    ASSERT_NE(weights, nullptr);
    TCollectingValueConsumer expected(schema);
    auto parser = CreateParserForArrow(&expected);
    parser->Read(MakeOutputFromRecordBatch(batch));
    parser->Finish();
    auto columns = converted->MaterializeColumns();
    ASSERT_EQ(converted->GetRowCount(), expected.Size());
    ASSERT_EQ(std::ssize(columns), 1);
    ASSERT_EQ(std::ssize(weights->RowWeights), converted->GetRowCount());
    i64 maxWeight = 0;
    for (int index = 0; index < converted->GetRowCount(); ++index) {
        auto value = ReadColumnarValue(*columns[0], index);
        auto reference = expected.GetRowValue(index, "value");
        ASSERT_EQ(value.Type, reference.Type);
        if (IsStringLikeType(value.Type)) {
            EXPECT_EQ(value.AsStringBuf(), reference.AsStringBuf());
        } else if (value.Type == EValueType::Double) {
            EXPECT_EQ(
                std::bit_cast<ui64>(value.Data.Double),
                std::bit_cast<ui64>(reference.Data.Double));
        } else {
            EXPECT_EQ(value, reference);
        }
        EXPECT_EQ(value.Id, nameTable->GetIdOrThrow("value"));
        auto weight = GetDataWeight(value);
        EXPECT_EQ(weights->RowWeights[index], 1 + weight);
        maxWeight = std::max(maxWeight, weight);
    }
    EXPECT_EQ(weights->MaxValueWeight, maxWeight);
}

TEST(TArrowColumnarParserTest, DirectSourceOffsetsAndDictionaryWeights)
{
    arrow20::Int64Builder integers;
    arrow20::StringBuilder strings;
    arrow20::BooleanBuilder booleans;
    for (int index = 0; index < 150; ++index) {
        Verify(index % 5 == 0 ? integers.AppendNull() : integers.Append(index - 75));
        Verify(index % 5 == 0 ? strings.AppendNull() : strings.Append(std::string(index, 'x')));
        Verify(index % 5 == 0 ? booleans.AppendNull() : booleans.Append(index % 2 != 0));
    }
    std::vector<std::pair<std::shared_ptr<arrow20::Array>, TLogicalTypePtr>> sources{
        {integers.Finish().ValueOrDie(), SimpleLogicalType(ESimpleLogicalValueType::Int64)},
        {strings.Finish().ValueOrDie(), SimpleLogicalType(ESimpleLogicalValueType::String)},
        {booleans.Finish().ValueOrDie(), SimpleLogicalType(ESimpleLogicalValueType::Boolean)},
    };
    for (const auto& [values, type] : sources) {
        for (int offset : {0, 1, 7, 63, 64, 65}) {
            auto slice = values->Slice(offset, 65);
            CheckDirectColumnarArray(slice, type);
            arrow20::Int16Builder indexes;
            for (int index = 0; index < 130; ++index) {
                Verify(index % 7 == 0 ? indexes.AppendNull() : indexes.Append(index % 65));
            }
            auto dictionary = arrow20::DictionaryArray::FromArrays(
                indexes.Finish().ValueOrDie()->Slice(3, 65),
                slice).ValueOrDie();
            CheckDirectColumnarArray(dictionary, type);
        }
    }
}

TEST(TArrowColumnarParserTest, ZeroColumnsAndMissingWeights)
{
    auto arrowSchema = arrow20::schema({});
    for (const auto& schema : {
        New<TTableSchema>(std::vector<TColumnSchema>{}),
        New<TTableSchema>(std::vector{TColumnSchema("missing", EValueType::String)}),
    })
    {
        for (int rowCount : {0, 3}) {
            auto batch = arrow20::RecordBatch::Make(arrowSchema, rowCount, arrow20::ArrayVector{});
            for (bool materializeRows : {false, true}) {
                auto converted = ConvertArrowColumnarBatch(batch, schema, New<TNameTable>(), {});
                const auto* weights = converted->FindDataWeights();
                ASSERT_NE(weights, nullptr);
                ASSERT_EQ(weights->RowWeights.Size(), rowCount);
                for (auto weight : weights->RowWeights) {
                    EXPECT_EQ(weight, 1);
                }
                EXPECT_EQ(weights->MaxValueWeight, 0);
                if (materializeRows) {
                    auto rows = converted->MaterializeRows();
                    EXPECT_EQ(rows.Size(), rowCount);
                    for (auto row : rows) {
                        EXPECT_EQ(0, row.GetCount());
                    }
                } else {
                    EXPECT_TRUE(converted->MaterializeColumns().Empty());
                }
                EXPECT_EQ(converted->FindDataWeights(), weights);
            }
        }
    }
}

template <class TArrowType>
void CheckNumericColumnarTraits(ESimpleLogicalValueType type)
{
    using TBuilder = typename arrow20::TypeTraits<TArrowType>::BuilderType;
    using TValue = typename TArrowType::c_type;
    TBuilder builder;
    Verify(builder.Append(TValue{0}));
    Verify(builder.Append(std::numeric_limits<TValue>::lowest()));
    Verify(builder.Append(std::numeric_limits<TValue>::max()));
    Verify(builder.AppendNull());
    CheckDirectColumnarArray(builder.Finish().ValueOrDie(), SimpleLogicalType(type));
}

TEST(TArrowColumnarParserTest, NumericSourceTraitsParity)
{
    CheckNumericColumnarTraits<arrow20::Int8Type>(ESimpleLogicalValueType::Int64);
    CheckNumericColumnarTraits<arrow20::Int16Type>(ESimpleLogicalValueType::Int64);
    CheckNumericColumnarTraits<arrow20::Int32Type>(ESimpleLogicalValueType::Int64);
    CheckNumericColumnarTraits<arrow20::Int64Type>(ESimpleLogicalValueType::Int64);
    CheckNumericColumnarTraits<arrow20::UInt8Type>(ESimpleLogicalValueType::Uint64);
    CheckNumericColumnarTraits<arrow20::UInt16Type>(ESimpleLogicalValueType::Uint64);
    CheckNumericColumnarTraits<arrow20::UInt32Type>(ESimpleLogicalValueType::Uint64);
    CheckNumericColumnarTraits<arrow20::UInt64Type>(ESimpleLogicalValueType::Uint64);
    CheckNumericColumnarTraits<arrow20::HalfFloatType>(ESimpleLogicalValueType::Double);
    CheckNumericColumnarTraits<arrow20::FloatType>(ESimpleLogicalValueType::Double);
    CheckNumericColumnarTraits<arrow20::DoubleType>(ESimpleLogicalValueType::Double);
}

TEST(TArrowColumnarParserTest, TemporalUnitParity)
{
    for (auto unit : {
        arrow20::TimeUnit::SECOND,
        arrow20::TimeUnit::MILLI,
        arrow20::TimeUnit::MICRO,
        arrow20::TimeUnit::NANO,
    })
    {
        arrow20::TimestampBuilder builder(arrow20::timestamp(unit), arrow20::default_memory_pool());
        Verify(builder.Append(0));
        Verify(builder.Append(1));
        Verify(builder.AppendNull());
        auto array = builder.Finish().ValueOrDie();
        for (auto type : {
            ESimpleLogicalValueType::Int64,
            ESimpleLogicalValueType::Timestamp,
            ESimpleLogicalValueType::Timestamp64,
            ESimpleLogicalValueType::Datetime,
            ESimpleLogicalValueType::Datetime64,
        })
        {
            CheckDirectColumnarArray(array, SimpleLogicalType(type));
        }
    }
}

TEST(TArrowColumnarParserTest, UnsupportedConsumer)
{
    TCollectingValueConsumer consumer(
        New<TTableSchema>(std::vector{TColumnSchema("integer", EValueType::Int64)}));
    EXPECT_THROW_WITH_SUBSTRING(
        CreateParserForArrow(&consumer, {.UseColumnarBatch = true}),
        "Consumer does not support columnar Arrow batches");
}

TEST(TArrowColumnarParserTest, InvalidRecordBatchLengths)
{
    arrow20::Int64Builder builder;
    Verify(builder.Append(42));
    auto array = builder.Finish().ValueOrDie();
    auto batch = arrow20::RecordBatch::Make(
        arrow20::schema({arrow20::field("value", array->type())}),
        /*num_rows*/ 2,
        {array});
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertArrowColumnarBatch(
            batch,
            New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Int64)}),
            New<TNameTable>(),
            {}),
        "did not match batch");
}

TEST(TArrowParserTest, Simple)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::Int64)
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeIntegerArrow({1, 2, 3});
    parser->Read(data);
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "integer")), 1);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(1, "integer")), 2);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(2, "integer")), 3);
}

TEST(TArrowParserTest, Optional)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("opt", OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeOptionalIntegerArrow();
    parser->Read(data);
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "opt")), 1);
    ASSERT_TRUE(IsNull(collectedRows.GetRowValue(1, "opt")));
    ASSERT_TRUE(IsNull(collectedRows.GetRowValue(2, "opt")));
}

TEST(TArrowParserTest, Dictionary)
{
    TestArrowParserWithDictionary(false);
    TestArrowParserWithDictionary(true);
}

TEST(TArrowParserTest, Bool)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("bool", EValueType::Boolean),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeBooleanArrow({true, false, true});
    parser->Read(data);
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);

    ASSERT_EQ(GetBoolean(collectedRows.GetRowValue(0, "bool")), true);
    ASSERT_EQ(GetBoolean(collectedRows.GetRowValue(1, "bool")), false);
    ASSERT_EQ(GetBoolean(collectedRows.GetRowValue(2, "bool")), true);
}

TEST(TArrowParserTest, String)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::Any),
        TColumnSchema("string", EValueType::String),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeIntAndStringArrow({1, 2, 3}, {"foo", "bar", "yt"});
    parser->Read(data);
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "integer")), 1);
    ASSERT_EQ(GetString(collectedRows.GetRowValue(0, "string")), "foo");

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(1, "integer")), 2);
    ASSERT_EQ(GetString(collectedRows.GetRowValue(1, "string")), "bar");

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(2, "integer")), 3);
    ASSERT_EQ(GetString(collectedRows.GetRowValue(2, "string")), "yt");
}

TEST(TArrowParserTest, LargeString)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("large_string", EValueType::String),
    });

    TCollectingValueConsumer collectedRows(tableSchema);
    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeLargeStringArrow({"foo", std::nullopt, "bar"}));
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);
    ASSERT_EQ(GetString(collectedRows.GetRowValue(0, "large_string")), "foo");
    ASSERT_TRUE(IsNull(collectedRows.GetRowValue(1, "large_string")));
    ASSERT_EQ(GetString(collectedRows.GetRowValue(2, "large_string")), "bar");
}

TEST(TArrowParserTest, LargeBinary)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("large_binary", EValueType::String),
    });

    TCollectingValueConsumer collectedRows(tableSchema);
    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeLargeBinaryArrow({"foo", std::nullopt, "bar"}));
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);
    ASSERT_EQ(GetString(collectedRows.GetRowValue(0, "large_binary")), "foo");
    ASSERT_TRUE(IsNull(collectedRows.GetRowValue(1, "large_binary")));
    ASSERT_EQ(GetString(collectedRows.GetRowValue(2, "large_binary")), "bar");
}

TEST(TArrowParserTest, FixedSizeBinary)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("fixed_size_binary", EValueType::String),
    });

    TCollectingValueConsumer collectedRows(tableSchema);
    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeFixedSizeBinaryArrow({"foo", std::nullopt, "bar"}));
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);
    ASSERT_EQ(GetString(collectedRows.GetRowValue(0, "fixed_size_binary")), "foo");
    ASSERT_TRUE(IsNull(collectedRows.GetRowValue(1, "fixed_size_binary")));
    ASSERT_EQ(GetString(collectedRows.GetRowValue(2, "fixed_size_binary")), "bar");
}

std::string ConvertToYsonTextStringStable(const INodePtr& node, bool binary = false)
{
    TStdStringStream out;
    auto format = binary ? EYsonFormat::Binary : EYsonFormat::Text;
    TBufferedYsonWriter writer(&out, format);
    VisitTree(node, &writer, true, TAttributeFilter());
    writer.Flush();
    return out.Str();
}

TEST(TArrowParserTest, ListOfIntegers)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeIntListArrow({std::vector{1, 2, 3}, std::nullopt, std::vector{4, 5}});
    parser->Read(data);
    parser->Finish();

    auto firstNode = GetComposite(collectedRows.GetRowValue(0, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(firstNode), "[1;2;3;]");

    ASSERT_EQ(EValueType::Null, collectedRows.GetRowValue(1, "list").Type);

    auto thirdNode = GetComposite(collectedRows.GetRowValue(2, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(thirdNode), "[4;5;]");
}

TEST(TArrowParserTest, DictionaryList)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeIntListDictionaryArrow(std::vector{1, 2, 3}, 3);

    parser->Read(data);
    parser->Finish();

    ASSERT_EQ(ConvertToYsonTextStringStable(GetComposite(collectedRows.GetRowValue(0, "list"))), "[1;2;3;]");
    ASSERT_EQ(ConvertToYsonTextStringStable(GetComposite(collectedRows.GetRowValue(1, "list"))), "[1;2;3;]");
    ASSERT_EQ(ConvertToYsonTextStringStable(GetComposite(collectedRows.GetRowValue(2, "list"))), "[1;2;3;]");
}

TEST(TArrowParserTest, ListOfStrings)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeStringListArrow({{"foo", "bar"}, {"42", "universe"}});
    parser->Read(data);
    parser->Finish();

    auto firstNode =  GetComposite(collectedRows.GetRowValue(0, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(firstNode), "[\"foo\";\"bar\";]");

    auto secondNode = GetComposite(collectedRows.GetRowValue(1, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(secondNode), "[\"42\";\"universe\";]");
}

TEST(TArrowParserTest, ListOfLargeStrings)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);
    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeLargeStringListArrow({{"foo", "bar"}, {"42", "universe"}}));
    parser->Finish();

    auto firstNode = GetComposite(collectedRows.GetRowValue(0, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(firstNode), "[\"foo\";\"bar\";]");

    auto secondNode = GetComposite(collectedRows.GetRowValue(1, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(secondNode), "[\"42\";\"universe\";]");
}

TEST(TArrowParserTest, ListOfLargeBinaries)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);
    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeLargeBinaryListArrow({{"foo", "bar"}, {"baz", "qux"}}));
    parser->Finish();

    auto firstNode = GetComposite(collectedRows.GetRowValue(0, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(firstNode), "[\"foo\";\"bar\";]");

    auto secondNode = GetComposite(collectedRows.GetRowValue(1, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(secondNode), "[\"baz\";\"qux\";]");
}

TEST(TArrowParserTest, ListOfFixedSizeBinaries)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);
    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeFixedSizeBinaryListArrow({{"foo", "bar"}, {"baz", "qux"}}));
    parser->Finish();

    auto firstNode = GetComposite(collectedRows.GetRowValue(0, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(firstNode), "[\"foo\";\"bar\";]");

    auto secondNode = GetComposite(collectedRows.GetRowValue(1, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(secondNode), "[\"baz\";\"qux\";]");
}

TEST(TArrowParserTest, Map)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema(
            "map",
            DictLogicalType(
                SimpleLogicalType(ESimpleLogicalValueType::Int64),
                SimpleLogicalType(ESimpleLogicalValueType::Uint64))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeMapArrow({{1, 3}, {3}}, {{2, 2}, {2}});
    parser->Read(data);
    parser->Finish();

    auto firstNode = GetComposite(collectedRows.GetRowValue(0, "map"));
    ASSERT_EQ(ConvertToYsonTextStringStable(firstNode), "[[1;2u;];[3;2u;];]");

    auto secondNode = GetComposite(collectedRows.GetRowValue(1, "map"));
    ASSERT_EQ(ConvertToYsonTextStringStable(secondNode), "[[3;2u;];]");
}

TEST(TArrowParserTest, SeveralIntArrays)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::Int64),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);
    auto data = Format("%v%v%v", MakeIntegerArrow({1, 2, 3}), GetEos(), MakeIntegerArrow({5, 6}));

    parser->Read(data);
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 5);

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "integer")), 1);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(1, "integer")), 2);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(2, "integer")), 3);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(3, "integer")), 5);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(4, "integer")), 6);
}

TEST(TArrowParserTest, Struct)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("struct", StructLogicalType({
            {"bar", "bar", SimpleLogicalType(ESimpleLogicalValueType::String)},
            {"foo", "foo", SimpleLogicalType(ESimpleLogicalValueType::Int64)},
        }, /*removedFieldStableNames*/ {})),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeStructArrow({"one", "two"}, {1, 2}));
    parser->Finish();

    auto firstNode = GetComposite(collectedRows.GetRowValue(0, "struct"));
    ASSERT_EQ(ConvertToYsonTextStringStable(firstNode), "[\"one\";1;]");

    auto secondNode = GetComposite(collectedRows.GetRowValue(1, "struct"));
    ASSERT_EQ(ConvertToYsonTextStringStable(secondNode), "[\"two\";2;]");
}

TEST(TArrowParserTest, StructError)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("struct", StructLogicalType({
            {"bar", "bar", SimpleLogicalType(ESimpleLogicalValueType::String)},
        }, /*removedFieldStableNames*/ {})),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);
    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        parser->Read(MakeStructArrow({"one", "two"}, {1, 2})),
        std::exception,
        "The number of fields in the Arrow \"struct\" type does not match the number of fields in the YT \"struct\" type");
}

TEST(TArrowParserTest, DecimalVariousPrecisions)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("decimal128_10_3", DecimalLogicalType(10, 3)),
        TColumnSchema("decimal128_35_3", DecimalLogicalType(35, 3)),
        TColumnSchema("decimal128_38_3", DecimalLogicalType(38, 3)),
        TColumnSchema("decimal256_10_3", DecimalLogicalType(10, 3)),
        TColumnSchema("decimal256_35_3", DecimalLogicalType(35, 3)),
        TColumnSchema("decimal256_38_3", DecimalLogicalType(38, 3)),
        TColumnSchema("decimal256_76_3", DecimalLogicalType(76, 3)),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    std::vector<std::string> values = {"3.141", "0.000", "-2.718", "9999999.999"};

    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeDecimalArrows(values, {{128, 10, 3}, {128, 35, 3}, {128, 38, 3}, {256, 10, 3}, {256, 35, 3}, {256, 38, 3}, {256, 76, 3}}));
    parser->Finish();

    auto collectStrings = [&] (TStringBuf columnName) {
        std::vector<std::string> result;
        for (size_t index = 0; index < values.size(); ++index) {
            result.push_back(collectedRows.GetRowValue(index, columnName).AsString());
        }
        return result;
    };

    std::vector<std::string> expectedValues_10_3 =
        {"\x80\x00\x00\x00\x00\x00\x0c\x45"s, "\x80\x00\x00\x00\x00\x00\x00\x00"s, "\x7f\xff\xff\xff\xff\xff\xf5\x62"s, "\x80\x00\x00\x02\x54\x0b\xe3\xff"s};
    std::vector<std::string> expectedValues_35_3 =
        {
            "\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x0c\x45"s, "\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"s,
            "\x7f\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xf5\x62"s, "\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x54\x0b\xe3\xff"s,
        };
    std::vector<std::string> expectedValues_38_3 =
        {
            "\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x0c\x45"s, "\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"s,
            "\x7f\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xf5\x62"s, "\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x54\x0b\xe3\xff"s
        };
    std::vector<std::string> expectedValues_76_3 =
        {
            "\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x0c\x45"s,
            "\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"s,
            "\x7f\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xf5\x62"s,
            "\x80\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x54\x0b\xe3\xff"s,
        };
    ASSERT_EQ(expectedValues_10_3, collectStrings("decimal128_10_3"));
    ASSERT_EQ(expectedValues_35_3, collectStrings("decimal128_35_3"));
    ASSERT_EQ(expectedValues_38_3, collectStrings("decimal128_38_3"));
    ASSERT_EQ(expectedValues_10_3, collectStrings("decimal256_10_3"));
    ASSERT_EQ(expectedValues_35_3, collectStrings("decimal256_35_3"));
    ASSERT_EQ(expectedValues_38_3, collectStrings("decimal256_38_3"));
    ASSERT_EQ(expectedValues_76_3, collectStrings("decimal256_76_3"));
}

TEST(TArrowParserTest, Datetime)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("date", ESimpleLogicalValueType::Date),
        TColumnSchema("datetime", ESimpleLogicalValueType::Datetime),
        TColumnSchema("timestamp", ESimpleLogicalValueType::Timestamp),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeDateArrow({18367}, {1586966302}, {1586966302504185}));
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 1);

    ASSERT_EQ(GetUint64(collectedRows.GetRowValue(0, "date")), 18367u);
    ASSERT_EQ(GetUint64(collectedRows.GetRowValue(0, "datetime")), 1586966302u);
    ASSERT_EQ(GetUint64(collectedRows.GetRowValue(0, "timestamp")), 1586966302504185u);
}

TEST(TArrowParserTest, Datetime64)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("date", ESimpleLogicalValueType::Date32),
        TColumnSchema("datetime", ESimpleLogicalValueType::Datetime64),
        TColumnSchema("timestamp", ESimpleLogicalValueType::Timestamp64),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeDateArrow({-18367}, {-1586966302}, {-1586966302504185}));
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 1);

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "date")), -18367);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "datetime")), -1586966302);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "timestamp")), -1586966302504185);
}

TEST(TArrowParserTest, TzType)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("tzDateColumn", ESimpleLogicalValueType::TzDate),
        TColumnSchema("tzDatetimeColumn", ESimpleLogicalValueType::TzDatetime),
        TColumnSchema("tzTimestampColumn", ESimpleLogicalValueType::TzTimestamp),
        TColumnSchema("tzDate32Column", ESimpleLogicalValueType::TzDate32),
        TColumnSchema("tzDatetime64Column", ESimpleLogicalValueType::TzDatetime64),
        TColumnSchema("tzTimestamp64Column", ESimpleLogicalValueType::TzTimestamp64),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    TTzRow row = {42, 100, 1, 2, 3, 4, 1};
    parser->Read(MakeTzTypeArrow({row}));
    parser->Finish();

    std::string stringValue;

    stringValue = GetString(collectedRows.GetRowValue(0, "tzDateColumn"));
    auto dateValue = NTzTypes::ParseTzValue<ui16>(stringValue);
    ASSERT_EQ(dateValue.first, row.DateValue);
    ASSERT_EQ(dateValue.second, 1);

    stringValue = GetString(collectedRows.GetRowValue(0, "tzDatetimeColumn"));
    auto datetimeValue = NTzTypes::ParseTzValue<ui32>(stringValue);
    ASSERT_EQ(datetimeValue.first, row.DatetimeValue);
    ASSERT_EQ(datetimeValue.second, 1);

    stringValue = GetString(collectedRows.GetRowValue(0, "tzTimestampColumn"));
    auto timestampValue = NTzTypes::ParseTzValue<ui64>(stringValue);
    ASSERT_EQ(timestampValue.first, row.TimestampValue);
    ASSERT_EQ(timestampValue.second, 1);

    stringValue = GetString(collectedRows.GetRowValue(0, "tzDate32Column"));
    auto date32Value = NTzTypes::ParseTzValue<i32>(stringValue);
    ASSERT_EQ(date32Value.first, row.Date32Value);
    ASSERT_EQ(date32Value.second, 1);

    stringValue = GetString(collectedRows.GetRowValue(0, "tzDatetime64Column"));
    auto datetime64Value = NTzTypes::ParseTzValue<i64>(stringValue);
    ASSERT_EQ(datetime64Value.first, row.Datetime64Value);
    ASSERT_EQ(datetime64Value.second, 1);

    stringValue = GetString(collectedRows.GetRowValue(0, "tzTimestamp64Column"));
    auto timestamp64Value = NTzTypes::ParseTzValue<i64>(stringValue);
    ASSERT_EQ(timestamp64Value.first, row.Timestamp64Value);
    ASSERT_EQ(timestamp64Value.second, 1);
}

TEST(TArrowParserTest, WrongTzType)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("tzDateColumn", ESimpleLogicalValueType::TzDatetime),
        TColumnSchema("tzDatetimeColumn", ESimpleLogicalValueType::TzDatetime),
        TColumnSchema("tzTimestampColumn", ESimpleLogicalValueType::TzTimestamp),
        TColumnSchema("tzDate32Column", ESimpleLogicalValueType::TzDate32),
        TColumnSchema("tzDatetime64Column", ESimpleLogicalValueType::TzDatetime64),
        TColumnSchema("tzTimestamp64Column", ESimpleLogicalValueType::TzTimestamp64),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    TTzRow row = {42, 100, 1, 2, 3, 4, 10};
    EXPECT_THROW_WITH_SUBSTRING(parser->Read(MakeTzTypeArrow({row})), "Failed to parse column");
}

TEST(TArrowParserTest, ListOfTzTypes)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("listOfTzTypes", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzDate))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeTzTypesListArrow({{42}});
    parser->Read(data);
    parser->Finish();

    auto firstNode = GetComposite(collectedRows.GetRowValue(0, "listOfTzTypes"));
    auto result = ConvertToYsonTextStringStable(firstNode, true);

    auto tzString = std::string_view(result.begin() + 3, result.end() - 2);

    ASSERT_EQ(tzString, NTzTypes::MakeTzString<ui16>(42, 1));
}

TEST(TArrowParserTest, ListOfDatetimes)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("list", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Datetime64))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeDatetimeListArrow({{18367, 1586966302}, {}});
    parser->Read(data);
    parser->Finish();

    auto firstNode = GetComposite(collectedRows.GetRowValue(0, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(firstNode), "[18367;1586966302;]");

    auto secondNode = GetComposite(collectedRows.GetRowValue(1, "list"));
    ASSERT_EQ(ConvertToYsonTextStringStable(secondNode), "[]");
}

TEST(TArrowParserTest, ListOfDecimals)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("list", ListLogicalType(DecimalLogicalType(10, 3))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    std::vector<std::string> values = {"3.141", "0.000", "-2.718", "9999999.999"};

    auto parser = CreateParserForArrow(&collectedRows);

    parser->Read(MakeDecimalListArrow(values));
    parser->Finish();

    auto firstList = ConvertTo<std::vector<std::string>>(GetComposite(collectedRows.GetRowValue(0, "list")));
    std::vector<std::string> secondList = {
        "\x80\x00\x00\x00\x00\x00\x0c\x45"s, "\x80\x00\x00\x00\x00\x00\x00\x00"s,
        "\x7f\xff\xff\xff\xff\xff\xf5\x62"s, "\x80\x00\x00\x02\x54\x0b\xe3\xff"s
    };
    ASSERT_EQ(firstList, secondList);
}

TEST(TArrowParserTest, BlockingInput)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("integer", EValueType::Int64)
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeIntegerArrow({1, 2, 3});
    for (auto i : data) {
        std::string s(1, i);
        parser->Read(s);
    }
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "integer")), 1);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(1, "integer")), 2);
    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(2, "integer")), 3);
}

TEST(TArrowParserTest, AnyColumn)
{
    auto tableSchema = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("integer", EValueType::Any),
        TColumnSchema("string", EValueType::Any),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeIntAndStringArrow({1, 2, 3}, {"foo", "bar", "yt"});
    parser->Read(data);
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 3);

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(0, "integer")), 1);
    ASSERT_EQ(GetString(collectedRows.GetRowValue(0, "string")), "foo");

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(1, "integer")), 2);
    ASSERT_EQ(GetString(collectedRows.GetRowValue(1, "string")), "bar");

    ASSERT_EQ(GetInt64(collectedRows.GetRowValue(2, "integer")), 3);
    ASSERT_EQ(GetString(collectedRows.GetRowValue(2, "string")), "yt");
}

TEST(TArrowParserTest, YsonMetadata)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("any", EValueType::Any),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    std::vector<std::string> values = {"{a=1}", "[1;2]", "#", "\"str\""};
    parser->Read(MakeYsonArrow(values));
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), std::ssize(values));
    for (int rowIndex = 0; rowIndex < std::ssize(values); ++rowIndex) {
        auto value = collectedRows.GetRowValue(rowIndex, "any");
        EXPECT_EQ(value.Type, EValueType::Any);
        EXPECT_EQ(std::string(value.AsStringBuf()), values[rowIndex]);
    }
}

TEST(TArrowParserTest, InvalidYsonMetadata)
{
    for (const auto& value : {""s, "{"s, "<a=1>1"s}) {
        auto tableSchema = New<TTableSchema>(std::vector{
            TColumnSchema("any", EValueType::Any),
        });

        TCollectingValueConsumer collectedRows(tableSchema);

        auto parser = CreateParserForArrow(&collectedRows);

        EXPECT_THROW_WITH_SUBSTRING(parser->Read(MakeYsonArrow({value})), "is not a valid YSON");
    }
}

class TArrowYsonMetadataTest
    : public ::testing::TestWithParam<bool>
{
protected:
    TTableSchemaPtr MakeSchema(TLogicalTypePtr type = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Any)))
    {
        if (GetParam()) {
            type = StructLogicalType({{"value", "value", type}}, /*removedFieldStableNames*/ {});
        }
        return New<TTableSchema>(std::vector{TColumnSchema("value", type)});
    }

    std::string MakeInput(std::shared_ptr<arrow20::Array> array)
    {
        auto metadata = std::make_shared<arrow20::KeyValueMetadata>(
            std::vector{YTTypeMetadataKey},
            std::vector{YTTypeMetadataValueYson});
        auto field = arrow20::field("value", array->type(), /*nullable*/ true, metadata);
        if (GetParam()) {
            auto type = arrow20::struct_({field});
            array = std::make_shared<arrow20::StructArray>(type, array->length(), arrow20::ArrayVector{array});
            field = arrow20::field("value", type);
        }
        return MakeOutputFromRecordBatch(arrow20::RecordBatch::Make(
            arrow20::schema({field}),
            array->length(),
            {array}));
    }
};

TEST_P(TArrowYsonMetadataTest, StringLikeYsonAndDictionaryValues)
{
    auto check = [&] (const std::shared_ptr<arrow20::Array>& array) {
        TCollectingValueConsumer collectedRows(MakeSchema());
        auto parser = CreateParserForArrow(&collectedRows);
        parser->Read(MakeInput(array));
        parser->Finish();

        ASSERT_EQ(collectedRows.Size(), 1);
        auto value = collectedRows.GetRowValue(0, "value");
        if (GetParam()) {
            EXPECT_EQ(ConvertToYsonTextStringStable(GetComposite(value)), "[42;]");
        } else {
            EXPECT_EQ(ConvertTo<i64>(GetAny(value)), 42);
        }
    };
    auto checkBuilder = [&] (auto& builder, std::string_view value = "42") {
        Verify(builder.Append(value));
        auto array = builder.Finish().ValueOrDie();
        check(array);

        arrow20::Int32Builder indicesBuilder;
        Verify(indicesBuilder.Append(0));
        auto indices = indicesBuilder.Finish().ValueOrDie();
        check(std::make_shared<arrow20::DictionaryArray>(
            arrow20::dictionary(arrow20::int32(), array->type()),
            indices,
            array));
    };

    arrow20::BinaryBuilder binaryBuilder;
    checkBuilder(binaryBuilder);
    arrow20::LargeBinaryBuilder largeBinaryBuilder;
    checkBuilder(largeBinaryBuilder);
    arrow20::StringBuilder stringBuilder;
    checkBuilder(stringBuilder);
    arrow20::LargeStringBuilder largeStringBuilder;
    checkBuilder(largeStringBuilder);
    arrow20::FixedSizeBinaryBuilder fixedSizeBinaryBuilder(arrow20::fixed_size_binary(3));
    checkBuilder(fixedSizeBinaryBuilder, "42\0"s);
}

TEST_P(TArrowYsonMetadataTest, MalformedYsonIsRejected)
{
    arrow20::BinaryBuilder builder;
    Verify(builder.Append("{"));
    TCollectingValueConsumer collectedRows(MakeSchema());
    auto parser = CreateParserForArrow(&collectedRows);
    EXPECT_THROW_WITH_SUBSTRING(parser->Read(MakeInput(builder.Finish().ValueOrDie())), "is not a valid YSON");
}

TEST_P(TArrowYsonMetadataTest, StringTargetPreservesBytes)
{
    arrow20::BinaryBuilder builder;
    Verify(builder.Append("{"));
    TCollectingValueConsumer collectedRows(MakeSchema(SimpleLogicalType(ESimpleLogicalValueType::String)));
    auto parser = CreateParserForArrow(&collectedRows);
    parser->Read(MakeInput(builder.Finish().ValueOrDie()));
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), 1);
    auto value = collectedRows.GetRowValue(0, "value");
    if (GetParam()) {
        EXPECT_EQ(ConvertTo<std::vector<std::string>>(GetComposite(value)), std::vector<std::string>{"{"});
    } else {
        EXPECT_EQ(GetString(value), "{");
    }
}

INSTANTIATE_TEST_SUITE_P(TopLevelAndNested, TArrowYsonMetadataTest, ::testing::Bool());

TEST(TArrowParserTest, BinaryListRejectsMalformedYson)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("any", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    });
    TCollectingValueConsumer collectedRows(schema);
    auto parser = CreateParserForArrow(&collectedRows);
    EXPECT_THROW_WITH_SUBSTRING(parser->Read(MakeYsonArrow({"["})), "is not a valid YSON");
}

TEST(TArrowParserTest, WrongListInput)
{
    auto tableSchema = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("integer", EValueType::Any),
        TColumnSchema("string", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String))),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    auto data = MakeIntAndStringArrow({1, 2, 3}, {"foo", "bar", "yt"});

    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        parser->Read(data),
        std::exception,
        "Unexpected arrow type in complex type \"binary\", there was no metadata found with the key \"YtType\" and the value \"yson\"");
}

TEST(TArrowParserTest, EmptyStruct)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("struct", StructLogicalType({}, /*removedFieldStableNames*/ {})),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    int rowCount = 5;
    auto data = MakeEmptyStructArrow(rowCount, true);

    parser->Read(data);
    parser->Finish();

    ASSERT_EQ(collectedRows.Size(), rowCount);

    for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
        ASSERT_EQ(collectedRows.GetRowValue(rowIndex, "struct").AsString(), "[]");
    }
}

TEST(TArrowParserTest, InvalidEmptyStruct)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("struct", StructLogicalType({}, /*removedFieldStableNames*/ {})),
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    int rowCount = 5;
    auto data = MakeEmptyStructArrow(rowCount, false);

    EXPECT_THROW_MESSAGE_HAS_SUBSTR(
        parser->Read(data),
        std::exception,
        "YT \"struct\" type has no fields, but no metadata found with the key");
}

TEST(TArrowParserTest, IncorrectInput)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("string", EValueType::String)
    });

    TCollectingValueConsumer collectedRows(tableSchema);

    auto parser = CreateParserForArrow(&collectedRows);

    arrow20::StringBuilder stringBuilder;

    int rowCount = 5;
    for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
        Verify(stringBuilder.Append("hello"));
    }

    // NB: Unsafe offsets manipulation.
    auto offsets = const_cast<int*>(stringBuilder.offsets_data());
    offsets[2] = 1000;

    auto stringArray = stringBuilder.Finish();

    auto arrowSchema = arrow20::schema({
        arrow20::field("string", arrow20::binary()),
    });

    std::vector<std::shared_ptr<arrow20::Array>> columns = {*stringArray};

    auto recordBatch = arrow20::RecordBatch::Make(arrowSchema, rowCount, columns);

    auto data = MakeOutputFromRecordBatch(recordBatch);

    ASSERT_ANY_THROW(parser->Read(data));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFormats
