#include "custom_data_types.h"

#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

void RegisterDataTypeBoolean()
{
    auto& factory = DB::DataTypeFactory::instance();
    // Register YtBoolean as alias for backward compatibility.
    factory.registerAlias("YtBoolean", "Bool");
}

DB::DataTypePtr GetDataTypeBoolean()
{
    auto& factory = DB::DataTypeFactory::instance();
    return factory.get("Bool");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
