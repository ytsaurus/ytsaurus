#pragma once

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

void RegisterTableFunctionBrokerTopicRange();
void RegisterTableFunctionsConcat();
void RegisterTableFunctionsListDir();
void RegisterTableFunctionYtListLogTables();
void RegisterTableFunctionYtNodeAttributes();
void RegisterTableFunctionYtQueueExports();
void RegisterTableFunctionYtSecondaryQuery();
void RegisterTableFunctionYtTables();

////////////////////////////////////////////////////////////////////////////////

void RegisterTableFunctions();

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
