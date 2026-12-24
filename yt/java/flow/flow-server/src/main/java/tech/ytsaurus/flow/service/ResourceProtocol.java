package tech.ytsaurus.flow.service;

import java.util.Arrays;
import java.util.List;

import org.jspecify.annotations.Nullable;
import tech.ytsaurus.core.GUID;
import tech.ytsaurus.flow.internal.resource.CompanionResourceInstanceReference;
import tech.ytsaurus.flow.rpc.EResourceExecuteStatus;

/**
 * Worker protocol history. Contains no live resource objects and performs no user-code calls.
 */
record ResourceProtocol(
        @Nullable Incarnation incarnation, @Nullable Long highestGeneration, @Nullable AppliedConfiguration applied
) {
    static final ResourceProtocol EMPTY = new ResourceProtocol(null, null, null);

    record Incarnation(GUID id, long generation) {
    }

    record AppliedConfiguration(
            long generation,
            AppliedSpecs specs,
            List<CompanionResourceInstanceReference> dependencies
    ) {
    }

    sealed interface InitDecision {
    }

    record Reply(ExecuteOutcome outcome) implements InitDecision {
    }

    /**
     * History to install before calling the factory, even if loading later fails.
     */
    record Create(ResourceProtocol history) implements InitDecision {
    }

    record Reconfigure() implements InitDecision {
    }

    InitDecision decideInit(
            String resourceId, InitCommandArg request, AppliedSpecs requestedSpecs, boolean resourceReady
    ) {
        var requested = new Incarnation(request.incarnationId(), request.incarnationGeneration());
        if (requested.equals(incarnation)) {
            return decideConfiguration(resourceId, request, requestedSpecs, resourceReady);
        }
        if (highestGeneration != null && Long.compareUnsigned(requested.generation(), highestGeneration) <= 0) {
            return reply(EResourceExecuteStatus.RES_STALE_RESOURCE_INCARNATION,
                    "Resource '%s' incarnation %s is stale".formatted(resourceId, requested.id()));
        }
        return new Create(new ResourceProtocol(requested, requested.generation(), null));
    }

    ResourceProtocol applied(InitCommandArg request, AppliedSpecs specs) {
        var configuration = new AppliedConfiguration(
                request.configurationGeneration(), specs, List.copyOf(request.dependencies()));
        return new ResourceProtocol(incarnation, highestGeneration, configuration);
    }

    ResourceProtocol unload(Incarnation target) {
        if (target.equals(incarnation)) {
            return new ResourceProtocol(null, highestGeneration, null);
        }
        // UNLOAD can overtake INIT. Fence new admissions without disturbing a different
        // incarnation, including its in-flight hooks and applied configuration.
        if (highestGeneration == null || Long.compareUnsigned(target.generation(), highestGeneration) > 0) {
            return new ResourceProtocol(incarnation, target.generation(), applied);
        }
        return this;
    }

    private InitDecision decideConfiguration(
            String resourceId, InitCommandArg request, AppliedSpecs requestedSpecs, boolean resourceReady
    ) {
        long appliedGeneration = 0;
        if (applied != null) {
            appliedGeneration = applied.generation();
        }
        long requestedGeneration = request.configurationGeneration();

        // Older requests never roll back a successfully applied configuration.
        if (requestedGeneration < appliedGeneration) {
            if (resourceReady) {
                return new Reply(ExecuteOutcome.ok());
            }
            return reply(EResourceExecuteStatus.RES_RESOURCE_NOT_INITIALIZED,
                    "Resource '%s' is not initialized at configuration generation %s".formatted(
                            resourceId, appliedGeneration));
        }

        if (applied != null) {
            // Static specs stay fixed within an incarnation, even after its instance fails.
            if (!Arrays.equals(applied.specs().spec(), requestedSpecs.spec())) {
                return reply(EResourceExecuteStatus.RES_ERROR,
                        "Static resource spec changed within resource '%s' incarnation %s".formatted(
                                resourceId, request.incarnationId()));
            }
        }

        List<CompanionResourceInstanceReference> appliedDependencies = List.of();
        if (applied != null) {
            appliedDependencies = applied.dependencies();
        }
        boolean sameDependencies = request.dependencies().equals(appliedDependencies);
        boolean sameConfigurationGeneration = requestedGeneration == appliedGeneration;

        if (sameConfigurationGeneration) {
            // Only a successful load/reconfigure binds the payload of this generation.
            if (applied != null) {
                if (!Arrays.equals(applied.specs().dynamicSpec(), requestedSpecs.dynamicSpec())) {
                    return conflict(resourceId, request, "dynamic specs");
                }
                if (!Arrays.equals(applied.specs().resourceRevision(), requestedSpecs.resourceRevision())) {
                    return conflict(resourceId, request, "revisions");
                }
            }
        }

        // Rebuild an unavailable instance, retaining its incarnation's spec history.
        if (!resourceReady) {
            return new Create(this);
        }

        // Changed dependencies require a fresh instance, even at the same configuration generation.
        if (!sameDependencies) {
            return new Create(this);
        }

        // The instance already serves the requested configuration and dependencies.
        if (sameConfigurationGeneration) {
            return new Reply(ExecuteOutcome.ok());
        }

        // Only a newer configuration of a ready instance can be applied in place.
        return new Reconfigure();
    }

    private static Reply conflict(String resourceId, InitCommandArg request, String what) {
        return reply(EResourceExecuteStatus.RES_ERROR,
                "Resource '%s' incarnation %s has conflicting %s at configuration generation %s".formatted(
                        resourceId, request.incarnationId(), what, request.configurationGeneration()));
    }

    private static Reply reply(EResourceExecuteStatus status, String message) {
        return new Reply(new ExecuteOutcome(status, message));
    }
}
