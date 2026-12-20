#pragma once

#include <yt/yt/client/table_client/schema.h>

#include <util/generic/strbuf.h>


namespace NYql::NYtflow::NTest {

NYT::NTableClient::TTableSchemaPtr MakeSchema(TStringBuf name, NYT::NTableClient::EValueType type);

} // namespace NYql::NYtflow::NTest
