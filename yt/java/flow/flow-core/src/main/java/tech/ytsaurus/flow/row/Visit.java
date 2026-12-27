package tech.ytsaurus.flow.row;

import org.jspecify.annotations.Nullable;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeNode;

/**
 * Represents NYT::NFlow::TVisit — a visit event emitted by a key-visitor stream.
 */
public class Visit extends MessageMeta implements Keyed {
    private final Payload key;
    private final @Nullable Long timestampUpperBound;

    public Visit(
            String messageId,
            long eventTimestamp,
            long systemTimestamp,
            String streamId,
            Payload key
    ) {
        super(messageId, eventTimestamp, systemTimestamp, streamId, /*streamSpecId*/ -1L);
        this.key = key;
        this.timestampUpperBound = null;
    }

    Visit(Builder<?> builder) {
        super(builder);
        this.key = builder.key;
        this.timestampUpperBound = builder.timestampUpperBound;
    }

    public static Builder<?> builder() {
        return new Builder<>();
    }

    @Override
    public Payload getKey() {
        return key;
    }

    /** Returns the inclusive scan cutoff in unsigned Unix seconds, or null for an unfiltered visit. */
    public @Nullable Long getTimestampUpperBound() {
        return timestampUpperBound;
    }

    @Override
    public YTreeNode toYTree() {
        var ytree = super.toYTree();
        ytree.mapNode().put("key", key.toYTree());
        if (timestampUpperBound != null) {
            ytree.mapNode().put("timestamp_upper_bound", YTree.unsignedLongNode(timestampUpperBound));
        }
        return ytree;
    }

    public static class Builder<T extends Visit.Builder<T>> extends MessageMeta.Builder<T> {
        private Payload key;
        private @Nullable Long timestampUpperBound;

        @SuppressWarnings("unchecked")
        @Override
        protected T self() {
            return (T) this;
        }

        public T setKey(Payload key) {
            this.key = key;
            return self();
        }

        public T setTimestampUpperBound(@Nullable Long timestampUpperBound) {
            this.timestampUpperBound = timestampUpperBound;
            return self();
        }

        @Override
        public Visit build() {
            return new Visit(this);
        }
    }
}
