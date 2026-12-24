package tech.ytsaurus.flow.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.google.protobuf.ByteString;
import org.jspecify.annotations.Nullable;
import tech.ytsaurus.core.GUID;
import tech.ytsaurus.flow.internal.resource.CompanionResourceInstanceReference;
import tech.ytsaurus.flow.resource.FlowResource;
import tech.ytsaurus.flow.resource.ResourceContext;
import tech.ytsaurus.flow.resource.ResourceRevision;
import tech.ytsaurus.flow.utils.YsonUtils;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeNode;

/**
 * Parsed argument of the init command; field names mirror TInitResourceCommandArg.
 */
record InitCommandArg(
        YTreeNode spec,
        YTreeNode dynamicSpec,
        GUID incarnationId,
        long incarnationGeneration,
        long configurationGeneration,
        List<CompanionResourceInstanceReference> dependencies,
        @Nullable ResourceRevision targetRevision,
        byte[] serializedRevision
) {

    InitCommandArg(
            YTreeNode spec, YTreeNode dynamicSpec, GUID incarnationId, long incarnationGeneration,
            long configurationGeneration, List<CompanionResourceInstanceReference> dependencies,
            @Nullable YTreeNode resourceRevision
    ) {
        this(spec, dynamicSpec, incarnationId, incarnationGeneration, configurationGeneration, dependencies,
                parseRevision(resourceRevision),
                // Conflict checks cover the entire revision, including fields not exposed to hooks.
                resourceRevision == null ? new byte[0] : ResourceCommandYson.serializeRevision(resourceRevision));
    }

    private static @Nullable ResourceRevision parseRevision(@Nullable YTreeNode revision) {
        if (revision == null || revision.isEntityNode()) {
            return null;
        }
        var fields = revision.asMap();
        var id = fields.get("revision_id");
        if (id != null && (!id.isIntegerNode() || (!id.integerNode().isSigned() && id.longValue() < 0))) {
            throw new IllegalArgumentException("Resource revision_id must fit in a signed 64-bit integer");
        }
        var spec = fields.get("spec");
        return new ResourceRevision(id == null ? 0 : id.longValue(),
                spec == null ? null : ByteString.copyFrom(ResourceCommandYson.serializeRevision(spec)));
    }

    /**
     * Parses the YSON map argument of an init command.
     *
     * @param argument the command argument, already checked to be a YSON map.
     * @return the parsed argument.
     */
    static InitCommandArg parse(YTreeNode argument) {
        Map<String, YTreeNode> parsed = argument.asMap();
        YTreeNode incarnationIdNode = parsed.get("incarnation_id");
        if (incarnationIdNode == null) {
            throw new IllegalArgumentException("Init argument does not carry an incarnation id");
        }
        List<CompanionResourceInstanceReference> dependencies = new ArrayList<>();
        YTreeNode dependenciesNode = parsed.get("dependencies");
        if (dependenciesNode != null) {
            for (YTreeNode dependencyNode : dependenciesNode.asList()) {
                dependencies.add(parseReference(dependencyNode));
            }
        }
        return new InitCommandArg(
                // Required by TInitResourceCommandArg, which registers neither with a default:
                // silently substituting an empty dynamic spec would load the resource with no
                // dynamic parameters, answer RES_OK, and then reject the corrected payload at the
                // same configuration generation as a conflicting one. An explicitly present empty
                // map stays valid.
                required(parsed, "spec"),
                required(parsed, "dynamic_spec"),
                GUID.valueOf(incarnationIdNode.stringValue()),
                // The generations default to zero rather than being required, matching the wire
                // contract's defaults on the sending side.
                incarnationGeneration(parsed),
                YsonUtils.toLongOrDefault(parsed.get("configuration_generation"), 0),
                List.copyOf(dependencies),
                parsed.get("resource_revision")
        );
    }

    static YTreeNode parseArgument(@Nullable ByteString argument) {
        if (argument == null || argument.isEmpty()) {
            throw new IllegalArgumentException("Resource command argument is required");
        }
        YTreeNode parsed = ResourceCommandYson.parse(argument);
        if (!parsed.isMapNode()) {
            throw new IllegalArgumentException("Resource command argument must be a YSON map");
        }
        return parsed;
    }

    private static long incarnationGeneration(Map<String, YTreeNode> parsed) {
        var generation = parsed.get("incarnation_generation");
        if (generation == null) {
            return 0;
        }
        if (!generation.isIntegerNode() || (generation.integerNode().isSigned() && generation.longValue() < 0)) {
            throw new IllegalArgumentException("Incarnation generation must fit in an unsigned 64-bit integer");
        }
        return generation.longValue();
    }

    static ResourceProtocol.Incarnation parseUnload(@Nullable ByteString argument) {
        var parsed = parseArgument(argument).asMap();
        YTreeNode id = parsed.get("incarnation_id");
        if (id == null) {
            throw new IllegalArgumentException("Unload argument does not carry an incarnation id");
        }
        return new ResourceProtocol.Incarnation(GUID.valueOf(id.stringValue()), incarnationGeneration(parsed));
    }

    private static YTreeNode required(Map<String, YTreeNode> parsed, String key) {
        YTreeNode node = parsed.get(key);
        if (node == null) {
            throw new IllegalArgumentException("Init argument does not carry '%s'".formatted(key));
        }
        return node;
    }

    private static CompanionResourceInstanceReference parseReference(YTreeNode node) {
        Map<String, YTreeNode> map = node.asMap();
        YTreeNode aliasNode = map.get("alias");
        return new CompanionResourceInstanceReference(
                map.get("resource_id").stringValue(),
                GUID.valueOf(map.get("incarnation_id").stringValue()),
                map.get("configuration_generation").longValue(),
                aliasNode != null ? aliasNode.stringValue() : null
        );
    }

    /**
     * The companion-side resource class name from the static spec parameters.
     *
     * @throws IllegalArgumentException if the spec parameters do not name one.
     */
    String companionResourceClass() {
        YTreeNode classNameNode = null;
        if (spec.isMapNode()) {
            YTreeNode parameters = spec.asMap().get("parameters");
            if (parameters != null && parameters.isMapNode()) {
                classNameNode = parameters.asMap().get(ResourceStore.COMPANION_RESOURCE_CLASS_KEY);
            }
        }
        if (classNameNode == null) {
            throw new IllegalArgumentException(
                    "Resource spec parameters do not name a companion resource class under key '%s'".formatted(
                            ResourceStore.COMPANION_RESOURCE_CLASS_KEY)
            );
        }
        return classNameNode.stringValue();
    }

    /**
     * The {@code parameters} map of the static spec; an empty map node when it carries none.
     */
    YTreeNode specParameters() {
        return parameters(spec);
    }

    ResourceContext resourceContext(
            String resourceId, YTreeNode staticParameters, Map<String, FlowResource> dependencies
    ) {
        return new ResourceContext(resourceId, staticParameters, parameters(dynamicSpec), dependencies,
                incarnationId, incarnationGeneration, targetRevision);
    }

    private static YTreeNode parameters(YTreeNode spec) {
        if (spec.isMapNode()) {
            YTreeNode parameters = spec.asMap().get("parameters");
            if (parameters != null && parameters.isMapNode()) {
                return parameters;
            }
        }
        return YTree.builder().beginMap().endMap().build();
    }

    /**
     * The canonical byte form of the carried specs, used for the immutability and conflict checks.
     */
    AppliedSpecs canonicalSpecs() {
        return new AppliedSpecs(
                YsonUtils.serializeYTree(spec),
                YsonUtils.serializeYTree(dynamicSpec),
                serializedRevision
        );
    }
}
