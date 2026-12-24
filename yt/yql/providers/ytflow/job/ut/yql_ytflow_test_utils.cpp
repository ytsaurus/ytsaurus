#include "yql_ytflow_test_utils.h"

#include <util/generic/string.h>

#include <utility>
#include <vector>


namespace NYql::NYtflow::NTest {

NYT::NTableClient::TTableSchemaPtr MakeSchema(TStringBuf name, NYT::NTableClient::EValueType type)
{
    NYT::NTableClient::TColumnSchema column(TString(name), type);
    column.SetRequired(true);

    return NYT::New<NYT::NTableClient::TTableSchema>(
        std::vector<NYT::NTableClient::TColumnSchema>{std::move(column)});
}

} // namespace NYql::NYtflow::NTest
