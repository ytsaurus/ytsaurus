# Move a C++ process function from the worker into a companion

In the [Word Count](examples/word_count.md) pipeline, `TWordCountFunction` counts words and writes the counts to an external table. This guide moves the `counter` computation into a separate process. The source continues to run in the worker. If a word has already been counted twice, its next occurrence after the move should bring the count to `3`.

## Check the function and its state {#check}

Look at the clients the function creates in `Init` and the methods it uses during processing. For example, a function that overrides `Sync` or reads another computation's internal state through `state_joiners` needs changes before it can run in a companion. See [C++ companion limitations](../concepts/companion.md#cpp-companion).

- **The function has no state.** Proceed to the build step.
- **State lives in an external table.** In Word Count, the function calls `InitExternalStateClient` for `/state`. Keep the existing `TSimpleExternalStateManager`, table path and key schema, with preloading enabled (`auto_preload = %true`). Both versions will update the same row.
- **The function registers internal state with `InitClient`.** If it has no stored values yet, declare the name in the computation's `parameters.internal_states`. For example, `InitClient(client, "count")` needs `internal_states = ["count"]`. A rollback must also account for values first written in the companion. If values already exist, see [Moving existing internal state](#existing-internal-state) before continuing.

## Build the companion {#build}

If the function class lives in the worker executable, move it into a shared source library. Create a companion executable that links this library and `yt/yt/flow/library/cpp/companion/server`. For the counter, use the following entry point.

```cpp
#include <yt/yt/flow/examples/cpp/word_count/lib/word_count_functions.h>

#include <yt/yt/flow/library/cpp/companion/server/companion_main.h>
#include <yt/yt/flow/library/cpp/companion/server/pipeline.h>

#include <utility>

int main(int argc, const char** argv)
{
    using namespace NYT::NFlow;

    NCompanionServer::TPipeline pipeline;
    pipeline.AddTransform<NExample::TWordCountFunction>("counter");
    return NCompanionServer::RunCompanionMain(argc, argv, std::move(pipeline));
}
```

The argument `"counter"` is the existing computation ID. If the function takes static or dynamic parameters, pass their types to `AddTransform` as you did for the worker registration. Keep `YT_FLOW_DEFINE_PROCESS_FUNCTION` in the original executable's entry point. In the companion, `AddTransform` already registers the class. [Example build file]({{source-root}}/yt/yt/flow/examples/cpp/companion_word_count/ya.make)

## Update the configuration {#configure}

1. Ship the executable to the workers. For a Vanilla deployment, for example, add `word_count_companion = "/path/to/built/companion_word_count"` to `vanilla.worker.local_files`. The value is the path to the build on the machine that launches the operation. The file appears as `word_count_companion` in the job's working directory.
1. Add the manager that launches the executable to `spec.resources`.

   ```yson
   CompanionManager = {
       resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager";
       parameters = {
           transport = "yt_rpc";
           entrypoint = {executable = "./word_count_companion";};
       };
   };
   ```

1. In `spec.computations.counter`, change `computation_class_name` from `NYT::NFlow::TProcessFunctionComputation` to `NYT::NFlow::NCompanion::TTransformCompanionComputation`. Add `CompanionManager = {worker = %true; controller = %false;}` to `required_resource_ids`. Keep `processing_function`, its parameters, the streams, `group_by_schema`, and the external manager `/state`. For other execution modes, choose the corresponding [computation class](../concepts/companion.md#computation-types).

## Switch the pipeline and verify the result {#switch}

Rehearse the move on a test pipeline first. Set `PIPELINE` to its path. Send the word `apple` twice and wait for `count = 2` in the counts table. Drain the pipeline.

```bash
yt flow stop-pipeline "$PIPELINE" --sync
```

Once it reaches `Stopped`, deploy the worker, companion and updated spec using the [release procedure](../devops/vanilla/releases.md). Start the pipeline if the runner has not already started it. Send `apple` once more and check that the same row now holds `count = 3`. If the row does not change, check the computation for errors.

```bash
yt flow execute "$PIPELINE" describe-computation --input-format json '{"computation_id":"counter"}'
```

To roll back this example, drain to `Stopped` again and deploy the previous release with the same external table path. The next occurrence of `apple` should bring the count to `4`. If a failing job prevents the pipeline from draining, follow the [recovery procedure](../devops/vanilla/releases.md#recovery-from-bad-spec).

## Moving existing internal state {#existing-internal-state}

Internal state survives a drain. When the function runs in the worker, each record holds the function's serialized value. A C++ companion expects a record with a `payload` field that holds the YSON bytes for that value. Switching the computation class alone causes a read error for a number such as `2`. A map such as `{count=2;}` can be accepted as empty state, causing the next call to write `1`.

If you need to keep these values, keep the function in the worker until you have tested migration in both directions on a copy of the data. Flow has no built-in command for this migration. To inspect sample records for `/count`, use the following command.

```bash
yt flow read-states "$PIPELINE" --computation-id counter --target key_state --name /count
```

A custom migration must cover all keys for each affected state name, including compressed records. Before restarting, switch the readers, including computations with `state_joiners`, to the same format as the writer. On rollback, convert the current values back even if the companion never started. If it committed updates, preserve them, including values for new keys.
