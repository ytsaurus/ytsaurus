package tech.ytsaurus.core.cypress;

import tech.ytsaurus.core.StringValueEnum;
import tech.ytsaurus.core.StringValueEnumResolver;

/**
 * Type of the cypress node.
 */
public enum CypressNodeType implements StringValueEnum {
    // Static nodes.
    STRING(300, "string_node"),
    INT64(301, "int64_node"),
    UINT64(306, "uint64_node"),
    DOUBLE(302, "double_node"),
    BOOLEAN(305, "boolean_node"),
    MAP(303, "map_node"),
    LIST(304, "list_node"),

    // Dynamic nodes.
    FILE(400, "file"),
    TABLE(401, "table"),
    LINK(417, "link"),
    USER_LINK(438, "user_link"),
    DOCUMENT(421, "document"),
    REPLICATED_TABLE(425, "replicated_table"),

    // Tablet Manager stuff.
    TABLET_CELL(700, "tablet_cell"),
    TABLET(702, "tablet"),
    TABLET_CELL_BUNDLE(706, "tablet_cell_bundle"),
    TABLE_REPLICA(709, "table_replica"),

    // YT Flow Pipeline.
    PIPELINE(1600, "pipeline"),

    // Queues.
    QUEUE_CONSUMER(1700, "queue_consumer"),
    QUEUE_PRODUCER(1701, "queue_producer"),

    // Portals.
    PORTAL_ENTRANCE(11000, "portal_entrance"),
    PORTAL_EXIT(11001, "portal_exit");

    public static final StringValueEnumResolver<CypressNodeType> R = StringValueEnumResolver.of(CypressNodeType.class);

    private final int protoValue;
    private final String value;

    CypressNodeType(int protoValue, String value) {
        this.protoValue = protoValue;
        this.value = value;
    }

    @Override
    public String value() {
        return value;
    }

    public int protoValue() {
        return protoValue;
    }
}
