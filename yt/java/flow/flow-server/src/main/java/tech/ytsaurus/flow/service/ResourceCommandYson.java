package tech.ytsaurus.flow.service;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

import com.google.protobuf.ByteString;
import tech.ytsaurus.yson.YsonBinaryWriter;
import tech.ytsaurus.ysontree.YTreeBinarySerializer;
import tech.ytsaurus.ysontree.YTreeBuilder;
import tech.ytsaurus.ysontree.YTreeNode;
import tech.ytsaurus.ysontree.YTreeNodeUtils;

/**
 * Keeps arbitrary YSON keys in the revision until it is serialized for hooks and conflict checks.
 * YTree uses String keys, so use a reversible one-byte mapping only inside resource_revision.
 * Its protocol field names are ASCII. All other command fields keep the usual UTF-8 decoding.
 */
final class ResourceCommandYson extends YTreeBuilder {
    private int depth;
    private boolean inRevision;

    static YTreeNode parse(ByteString argument) {
        var builder = new ResourceCommandYson();
        YTreeBinarySerializer.deserialize(argument.newInput(), builder);
        return builder.build();
    }

    @Override
    public void onKeyedItem(byte[] bytes, int offset, int length) {
        if (depth == 1) {
            String name = new String(bytes, offset, length, StandardCharsets.UTF_8);
            inRevision = name.equals("resource_revision");
            key(name);
        } else if (inRevision) {
            key(new String(bytes, offset, length, StandardCharsets.ISO_8859_1));
        } else {
            super.onKeyedItem(bytes, offset, length);
        }
    }

    @Override
    public void onBeginMap() {
        ++depth;
        super.onBeginMap();
    }

    @Override
    public void onEndMap() {
        --depth;
        super.onEndMap();
    }

    @Override
    public void onBeginAttributes() {
        ++depth;
        super.onBeginAttributes();
    }

    @Override
    public void onEndAttributes() {
        --depth;
        super.onEndAttributes();
    }

    static byte[] serializeRevision(YTreeNode node) {
        var output = new ByteArrayOutputStream();
        try (var writer = new YsonBinaryWriter(output) {
            @Override
            public void onKeyedItem(String key) {
                byte[] bytes = key.getBytes(StandardCharsets.ISO_8859_1);
                onKeyedItem(bytes, 0, bytes.length);
            }
        }) {
            YTreeNodeUtils.walk(node, writer, true, true);
        }
        return output.toByteArray();
    }
}
