package tech.ytsaurus.flow.state;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import tech.ytsaurus.flow.row.Payload;

/**
 * Binding of a state timestamp to a row column or its mapped profile field.
 * The SDK represents Unix seconds as an unsigned 64-bit value in a {@code long}.
 */
public record StateTimestamp(String column, int unitsPerSecond, int protoFieldNumber, boolean readOnly) {
    public StateTimestamp {
        if (unitsPerSecond <= 0) {
            throw new IllegalArgumentException("Invalid state timestamp scale: " + unitsPerSecond);
        }
    }

    private long decode(long value, boolean unsigned) {
        if (!unsigned && value < 0) {
            throw new IllegalArgumentException("Negative state timestamp in " + column);
        }
        return Long.divideUnsigned(value, unitsPerSecond);
    }

    private long encode(long seconds, long maxValue) {
        if (readOnly) {
            throw new UnsupportedOperationException("State timestamp is read-only: " + column);
        }
        if (Long.compareUnsigned(seconds, Long.divideUnsigned(maxValue, unitsPerSecond)) > 0) {
            throw new ArithmeticException("State timestamp out of range for " + column);
        }
        return seconds * unitsPerSecond;
    }

    private boolean isUnsignedColumn(Payload row, int index) {
        if (index < 0) {
            throw new IllegalArgumentException("State timestamp column not found: " + column);
        }
        return switch (row.getSchema().getColumnSchema(index).getWireType()) {
            case UINT64 -> true;
            case INT64 -> false;
            default -> throw new IllegalArgumentException("Expected an integer state timestamp column: " + column);
        };
    }

    long read(Payload row) {
        int index = row.getSchema().findColumn(column);
        boolean unsigned = isUnsignedColumn(row, index);
        Long value = row.get(index, Long.class);
        return value == null ? 0 : decode(value, unsigned);
    }

    Payload write(Payload row, long seconds) {
        int index = row.getSchema().findColumn(column);
        long value = encode(seconds, isUnsignedColumn(row, index) ? -1L : Long.MAX_VALUE);
        return row.toBuilder().set(column, seconds == 0 ? null : value).finish();
    }

    private FieldDescriptor field(Message message) {
        var field = message.getDescriptorForType().findFieldByNumber(protoFieldNumber);
        if (field == null || field.isRepeated()) {
            throw new IllegalArgumentException("No singular timestamp field for " + column);
        }
        return field;
    }

    long read(Message message) {
        var field = field(message);
        if (!message.hasField(field)) {
            return 0;
        }
        return switch (field.getType()) {
            case INT32, SINT32, SFIXED32, INT64, SINT64, SFIXED64 ->
                    decode(((Number) message.getField(field)).longValue(), false);
            case UINT32, FIXED32 -> decode(Integer.toUnsignedLong((Integer) message.getField(field)), true);
            case UINT64, FIXED64 -> decode((Long) message.getField(field), true);
            default -> throw new IllegalArgumentException("Expected an integer timestamp field for " + column);
        };
    }

    Message write(Message message, long seconds) {
        var field = field(message);
        Object value = switch (field.getType()) {
            case INT32, SINT32, SFIXED32 -> (int) encode(seconds, Integer.MAX_VALUE);
            case UINT32, FIXED32 -> (int) encode(seconds, 0xffff_ffffL);
            case INT64, SINT64, SFIXED64 -> encode(seconds, Long.MAX_VALUE);
            case UINT64, FIXED64 -> encode(seconds, -1L);
            default -> throw new IllegalArgumentException("Expected an integer timestamp field for " + column);
        };
        if (seconds == 0) {
            return message.toBuilder().clearField(field).build();
        }
        return message.toBuilder().setField(field, value).build();
    }
}
