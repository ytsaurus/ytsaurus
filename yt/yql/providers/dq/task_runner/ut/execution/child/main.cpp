#include <yt/yql/providers/dq/runtime/task_command_executor.h>

#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>

#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>

#include <util/datetime/base.h>

#include <util/stream/file.h>

#include <util/system/env.h>
#include <util/system/fs.h>

#include <cstdlib>
#include <unistd.h>

namespace {

constexpr int ChildWatchdogTimeoutSeconds = 30;

class TBlockingNode
    : public NKikimr::NMiniKQL::TMutableComputationNode<TBlockingNode>
{
public:
    explicit TBlockingNode(NKikimr::NMiniKQL::TComputationMutables& mutables)
        : TMutableComputationNode(mutables)
    { }

    NYql::NUdf::TUnboxedValuePod DoCalculate(
        NKikimr::NMiniKQL::TComputationContext& /*ctx*/) const
    {
        {
            TFileOutput output(GetEnv("DQ_PIPE_SMOKE_RUNNING_FILE"));
            output << "running";
        }
        // On test failure the parent removes the PID file to unblock Join without racing Kill.
        const auto pidFile = GetEnv("DQ_PIPE_SMOKE_PID_FILE");
        while (NFs::Exists(pidFile)) {
            Sleep(TDuration::MilliSeconds(10));
        }
        _exit(EXIT_FAILURE);
    }

private:
    void RegisterDependencies() const final
    { }
};

} // namespace

int main()
{
    // Cover stalls before the running marker, leaving time for cleanup within the suite timeout.
    alarm(ChildWatchdogTimeoutSeconds);
    {
        TFileOutput output(GetEnv("DQ_PIPE_SMOKE_PID_FILE"));
        output << getpid();
    }

    return NYql::NTaskRunnerProxy::CreateTaskCommandExecutor(
        NKikimr::NMiniKQL::GetCompositeWithBuiltinFactory({
            [] (NKikimr::NMiniKQL::TCallable& callable,
                const NKikimr::NMiniKQL::TComputationNodeFactoryContext& ctx)
                -> NKikimr::NMiniKQL::IComputationNode*
            {
                if (callable.GetType()->GetName() == "PipeSmokeBlock") {
                    return new TBlockingNode(ctx.Mutables);
                }
                return nullptr;
            },
        }),
        [] (const NYql::TTaskTransformArguments&, const NKikimr::NMiniKQL::IFunctionRegistry*) {
            return NKikimr::NMiniKQL::TCallableVisitFuncProvider{};
        },
        /*jobStats*/ nullptr);
}
