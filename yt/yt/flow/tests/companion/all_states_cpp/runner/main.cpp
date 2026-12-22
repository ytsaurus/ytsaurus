#include <yt/yt/flow/tests/companion/all_states_cpp/state_migration_counter.h>

#include <yt/yt/flow/library/cpp/common/registry.h>

#include <yt/yt/flow/library/cpp/runner/init.h>
#include <yt/yt/flow/library/cpp/runner/simple_runner_program.h>

using namespace NYT::NFlow;
using namespace NYT::NFlow::NCompanionTest;

YT_FLOW_DEFINE_PROCESS_FUNCTION(TStateMigrationCounter);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TStateMigrationMapCounter);

int main(int argc, const char** argv)
{
    Initialize(argc, argv);
    return TSimpleRunnerProgram().Run(argc, argv);
}
