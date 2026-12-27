package tech.ytsaurus.flow.tests.resource;

import tech.ytsaurus.flow.resource.FlowResource;
import tech.ytsaurus.flow.resource.ResourceContext;

/**
 * Snapshots the leaf value during load, just as the greeting snapshots this resource.
 */
public class GreetingDependencyResource implements FlowResource {

    private volatile String value;

    @Override
    public void load(ResourceContext context) {
        value = context.dependency("source", GreetingValueResource.class).getValue();
    }

    @Override
    public void unload() {
        // This resource holds only JVM data; there are no external resources to release.
    }

    public String getValue() {
        return value;
    }
}
