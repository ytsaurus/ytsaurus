#include "table_functions.h"

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

void RegisterTableFunctions()
{
    RegisterTableFunctionBrokerTopicRange();
    RegisterTableFunctionsConcat();
    RegisterTableFunctionsListDir();
    RegisterTableFunctionYtListLogTables();
    RegisterTableFunctionYtNodeAttributes();
    RegisterTableFunctionYtQueueExports();
    RegisterTableFunctionYtSecondaryQuery();
    RegisterTableFunctionYtTables();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
