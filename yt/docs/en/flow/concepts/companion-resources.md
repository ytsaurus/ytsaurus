# Companion resources: brief design

A companion resource is a heavyweight object managed by Flow that lives in a companion process and is available to user process functions. Examples include an unpacked dictionary, model, or connection pool. The resource belongs to the whole companion process rather than a single job, so it must not hold mutable job state and must support concurrent use.

The C++, Go, Java/Kotlin, and Python companions support resources.

## Components {#components}

- The resource controller determines the desired revision and publishes it to Flow.
- `TCompanionResource` on a worker or controller acts as a proxy: it prepares the revision, manages its lifecycle, and sends commands to the companion.
- The companion stores resources by `resource_id`. The store belongs to the process and survives job creation and removal.
- A process function receives only the resources listed in `required_resource_ids`, under the names or aliases specified there. Aliases declared for a resource's dependencies are local to that resource.

## Delivery and references {#delivery-and-references}

The proxy calls `ResourceExecute(resource_id, command, argument)` over RPC. The command is an enum with two values: `init` and `unload`. The result contains a separate resource-command status and a structured `TError`.

The main path uses idempotent `init`. Its argument contains the static and dynamic specs, the prepared revision, incarnation identifier and generation, configuration generation, and exact dependency references. Dependencies are initialized before the resource that depends on them. `TJobInfo` receives the same exact references: `resource_id`, `incarnation_id`, `configuration_generation`, and an optional alias. Before user code starts, the companion checks each reference and exposes only matching instances to the process function.

## How dependencies update {#dependency-updates}

An incarnation ID identifies the resource proxy on the worker or controller. Each local resource manager tracks incarnation generations separately for each resource. The same resource can have generation 0 on both the worker and the controller. After recovery, the companion can create a new object with the same incarnation ID and generation.

Within an incarnation, the configuration generation advances when the resource's own configuration changes or when the exact reference to any direct dependency changes.

For example, suppose resource `A` copies a value from `B` at load time, and `B` copies it from `C`. If you change only the dynamic parameters of `C`, the companion applies the change, then reloads `B` followed by `A`. Both resources get new configuration generations. The proxies reuse the prepared revisions of `B` and `A`. You don't need to restart the companion.

## Reconfiguration and recovery {#reconfiguration-and-recovery}

- The proxy prepares a new target revision asynchronously through `PrepareResourceRevision`. It can change the spec but must preserve the revision ID. If preparation fails, the proxy does not send the revision to the companion.
- Successful preparation increments the configuration generation and starts a convergent `init`.
- In Go, Java/Kotlin, and Python, the resource receives the target revision in `ResourceContext`. The SDK considers it applied when loading or reconfiguration succeeds. After a failure, the proxy can resend the last successfully applied revision.
- The C++ companion publishes the new generation only after the resource applies the target revision. By contract, `Reconfigure` may only pass the target to an asynchronous switch. While `GetRevisionState` reports an applied revision that lags behind, `init` returns a temporary `resource_not_initialized`; retries converge without recreating the instance.
- The proxy includes the incarnation ID (`incarnation_id`) and generation (`incarnation_generation`) in `unload`. The companion treats a missing generation as zero. It unloads the current incarnation only when both values match.
- If `unload` arrives before the corresponding `init`, the companion rejects the late `init`. For example, suppose an `unload` for generation 3 arrives while generation 1 is active. Generation 1 stays active and can still accept repeated `init` commands. A new incarnation of this resource must have a generation greater than 3.
- The proxy periodically retries `init`, and each computation delivers its required resources through its own channel. This restores state after the companion process restarts.
- If `ProcessBatch` returns `RESOURCE_NOT_INITIALIZED`, the worker reinitializes the resource graph, refreshes the references and job information, and retries the request a bounded number of times.
- The proxy sends `unload` on a best-effort basis. If a batch already holds a reference to the resource, that reference keeps the object alive until the batch finishes. In C++ and Go, `unload` signals cancellation through the resource instance's context. Loading and background tasks that check this signal can stop early. Each subsequent batch, even in the same job, needs resources that match its references. If a resource is missing, the companion returns `RESOURCE_NOT_INITIALIZED`.
