package tech.ytsaurus.flow.resource;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.StandardCharsets;

import com.google.protobuf.ByteString;
import org.jspecify.annotations.Nullable;
import tech.ytsaurus.ysontree.YTreeBinarySerializer;
import tech.ytsaurus.ysontree.YTreeBuilder;
import tech.ytsaurus.ysontree.YTreeNode;

/**
 * Target revision prepared by the resource proxy.
 *
 * @param revisionId the controller's revision id, independent of the configuration generation.
 * @param specYson   the optional spec in binary YSON, preserving arbitrary map and attribute keys.
 */
public record ResourceRevision(long revisionId, @Nullable ByteString specYson) {
    /**
     * Returns the spec as a tree, or {@code null} if omitted.
     *
     * @throws IllegalStateException if a map or attribute key is not valid UTF-8.
     *                               Use {@link #specYson()} for such specs.
     */
    public @Nullable YTreeNode spec() {
        if (specYson == null) {
            return null;
        }
        var builder = new YTreeBuilder() {
            private final CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder();

            @Override
            public void onKeyedItem(byte[] bytes, int offset, int length) {
                try {
                    key(decoder.decode(ByteBuffer.wrap(bytes, offset, length)).toString());
                } catch (CharacterCodingException e) {
                    throw new IllegalStateException("Non-UTF-8 revision spec key; use specYson()", e);
                }
            }
        };
        YTreeBinarySerializer.deserialize(specYson.newInput(), builder);
        return builder.build();
    }
}
