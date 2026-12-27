package tech.ytsaurus.flow.service;

import java.util.List;
import java.util.Map;

import com.google.protobuf.ByteString;
import org.jspecify.annotations.Nullable;
import tech.ytsaurus.core.GUID;
import tech.ytsaurus.flow.utils.YsonUtils;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeBuilder;
import tech.ytsaurus.ysontree.YTreeNode;

/**
 * Fluent builder of the init command YSON argument.
 */
final class ResourceInitArgBuilder {
    private GUID incarnationId;
    private long incarnationGeneration = 1;
    private long configurationGeneration = 0;
    private Map<String, String> parameters = Map.of();
    private Map<String, String> dynamicParameters = Map.of();
    private List<YTreeNode> dependencies = List.of();
    private @Nullable YTreeNode revision;
    private String resourceClass = "TrackingResource";

    ResourceInitArgBuilder(GUID incarnationId) {
        this.incarnationId = incarnationId;
    }

    static ByteString buildUnload(GUID incarnationId, long generation) {
        return YsonUtils.protoFromYTree(YTree.mapBuilder()
                .key("incarnation_id").value(incarnationId.toString())
                .key("incarnation_generation").value(generation)
                .buildMap());
    }

    ResourceInitArgBuilder setIncarnationId(GUID incarnationId) {
        this.incarnationId = incarnationId;
        return this;
    }

    ResourceInitArgBuilder setIncarnationGeneration(long incarnationGeneration) {
        this.incarnationGeneration = incarnationGeneration;
        return this;
    }

    ResourceInitArgBuilder setConfigurationGeneration(long configurationGeneration) {
        this.configurationGeneration = configurationGeneration;
        return this;
    }

    ResourceInitArgBuilder setParameters(Map<String, String> parameters) {
        this.parameters = parameters;
        return this;
    }

    ResourceInitArgBuilder setDynamicParameters(Map<String, String> dynamicParameters) {
        this.dynamicParameters = dynamicParameters;
        return this;
    }

    ResourceInitArgBuilder setDependencies(List<YTreeNode> dependencies) {
        this.dependencies = dependencies;
        return this;
    }

    ResourceInitArgBuilder setRevision(YTreeNode revision) {
        this.revision = revision;
        return this;
    }

    ResourceInitArgBuilder setResourceClass(String resourceClass) {
        this.resourceClass = resourceClass;
        return this;
    }

    ByteString build() {
        YTreeBuilder specParameters = YTree.builder().beginMap()
                .key("companion_resource_class").value(resourceClass);
        parameters.forEach((key, value) -> specParameters.key(key).value(value));

        YTreeBuilder dynamicSpecParameters = YTree.builder().beginMap();
        dynamicParameters.forEach((key, value) -> dynamicSpecParameters.key(key).value(value));

        YTreeBuilder dependenciesList = YTree.builder().beginList();
        dependencies.forEach(dependenciesList::value);

        var argument = YTree.builder().beginMap()
                .key("spec").beginMap()
                .key("resource_class_name").value("WorkerProxy")
                .key("parameters").value(specParameters.endMap().build())
                .endMap()
                .key("dynamic_spec").beginMap()
                .key("parameters").value(dynamicSpecParameters.endMap().build())
                .endMap()
                .key("incarnation_id").value(incarnationId.toString())
                .key("incarnation_generation").value(incarnationGeneration)
                .key("configuration_generation").value(configurationGeneration)
                .key("dependencies").value(dependenciesList.endList().build());
        if (revision != null) {
            argument.key("resource_revision").value(revision);
        }
        return YsonUtils.protoFromYTree(argument.endMap().build());
    }
}
