package tech.ytsaurus.flow.state;

import org.junit.jupiter.api.Test;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.flow.row.Payload;
import tech.ytsaurus.flow.row.PayloadBuilder;
import tech.ytsaurus.typeinfo.TiType;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link ExternalStateAccessor} over a schema-less {@link StatesHolder}: only
 * {@code getOrDefault()} requires a schema and throws when it is missing.
 */
class ExternalStateAccessorTest {

    private static final String STATE_NAME = "/state";
    private static final TableSchema KEY_SCHEMA = TableSchema.builder()
            .addValue("k", TiType.string())
            .build();
    private static final TableSchema STATE_SCHEMA = TableSchema.builder()
            .addValue("count", TiType.int64())
            .build();

    private static Payload key() {
        return new PayloadBuilder(KEY_SCHEMA).set("k", "k1").finish();
    }

    private static Payload value(long count) {
        return new PayloadBuilder(STATE_SCHEMA).set("count", count).finish();
    }

    private static ExternalStateAccessor accessor(StatesHolder holder) {
        return new ExternalStateAccessor(key(), holder);
    }

    @Test
    void timestampIsAnAliasForOneColumn() {
        var schema = TableSchema.builder()
                .addValue("count", TiType.int64())
                .addValue("updated", TiType.uint64())
                .build();
        var binding = new StateTimestamp("updated", 1000, 0, false);
        var holder = new StatesHolder(STATE_NAME, KEY_SCHEMA, schema, StateFormat.SIMPLE_ROW, null, binding);
        var state = accessor(holder);
        assertEquals(0, state.getTimestamp());
        state.advanceTimestamp(0);
        assertTrue(holder.collectModifiedStates().isEmpty());
        state.set(new PayloadBuilder(schema).set("count", 7L).set("updated", 1999L).finish());
        assertEquals(1, state.getTimestamp());
        state.advanceTimestamp(1);
        assertEquals(1999L, state.getOrDefault().get("updated", Long.class));
        state.advanceTimestamp(6);
        state.advanceTimestamp(5);
        assertEquals(6000L, state.getOrDefault().get("updated", Long.class));
        assertEquals(7L, state.getOrDefault().get("count", Long.class));
        assertThrows(ArithmeticException.class, () -> state.setTimestamp(Long.MAX_VALUE));
        var joined = new ReadOnlyExternalStateAccessor(key(), holder);
        assertEquals(6, joined.getTimestamp());
        assertThrows(UnsupportedOperationException.class, () -> joined.setTimestamp(7));
        state.setTimestamp(0);
        assertNull(state.getOrDefault().get("updated", Long.class));
        assertEquals(7L, state.getOrDefault().get("count", Long.class));
        assertEquals(0, state.getTimestamp());
        state.clear();
        assertEquals(0, state.getTimestamp());
        state.setTimestamp(3);
        assertEquals(3, state.getTimestamp());
    }

    @Test
    void timestampChecksSignedRangeAndConfiguration() {
        var binding = new StateTimestamp("count", 1, 0, false);
        var state = accessor(new StatesHolder(
                STATE_NAME, KEY_SCHEMA, STATE_SCHEMA, StateFormat.SIMPLE_ROW, null, binding));
        state.set(value(-1));
        assertThrows(IllegalArgumentException.class, state::getTimestamp);
        assertThrows(ArithmeticException.class, () -> state.setTimestamp(-1));
        var unconfigured = accessor(new StatesHolder(STATE_NAME, KEY_SCHEMA, STATE_SCHEMA));
        assertThrows(IllegalStateException.class, unconfigured::getTimestamp);
        assertThrows(IllegalStateException.class, () -> unconfigured.setTimestamp(0));
    }

    @Test
    void getReturnsEmptyOnSchemalessHolderWhenAbsent() {
        var holder = new StatesHolder(STATE_NAME, KEY_SCHEMA, null);
        var acc = accessor(holder);
        assertNull(acc.get());
    }

    @Test
    void protoFormatHolderIsRejected() {
        // A row accessor over a proto-format holder would decode serialized
        // messages as rows.
        var holder = new StatesHolder(
                STATE_NAME, KEY_SCHEMA, null, StateFormat.PROTO, "Some.Type");
        var exception = assertThrows(IllegalStateException.class, () -> accessor(holder));
        assertTrue(exception.getMessage().contains("proto wire format"));

        var readOnlyException = assertThrows(
                IllegalStateException.class,
                () -> new ReadOnlyExternalStateAccessor(key(), holder));
        assertTrue(readOnlyException.getMessage().contains("proto wire format"));
    }

    @Test
    void setThenGetRoundTripsThroughWireBytes() {
        var holder = new StatesHolder(STATE_NAME, KEY_SCHEMA, STATE_SCHEMA);
        var acc = accessor(holder);
        acc.set(value(7L));
        assertEquals(7L, acc.get().get("count", Long.class));
    }

    @Test
    void readOnlyReadsButRejectsWrites() {
        var holder = new StatesHolder(STATE_NAME, KEY_SCHEMA, STATE_SCHEMA);
        var acc = accessor(holder);
        acc.set(value(7L));
        var readOnly = acc.readOnly();
        assertEquals(7L, readOnly.get().get("count", Long.class));
        assertThrows(UnsupportedOperationException.class, () -> readOnly.set(value(8L)));
        assertThrows(UnsupportedOperationException.class, readOnly::clear);
        assertSame(readOnly, readOnly.readOnly());
    }

    @Test
    void repeatedGetDecodesOnce() {
        var holder = new StatesHolder(STATE_NAME, KEY_SCHEMA, STATE_SCHEMA);
        var acc = accessor(holder);
        acc.set(value(7L));
        var first = acc.get();
        assertNotNull(first);
        assertSame(first, acc.get());
    }

    @Test
    void setThrowsOnSchemalessHolder() {
        // Values are stored as wire bytes encoded against the state schema; without one there is
        // nothing to encode with, and such a state could not be sent back to the worker anyway.
        var holder = new StatesHolder(STATE_NAME, KEY_SCHEMA, null);
        var acc = accessor(holder);
        assertThrows(UnsupportedOperationException.class, () -> acc.set(value(7L)));
    }

    @Test
    void clearWorksOnSchemalessHolder() {
        var holder = new StatesHolder(STATE_NAME, KEY_SCHEMA, null);
        var acc = accessor(holder);
        acc.clear();
        assertNull(acc.get());
    }

    @Test
    void getOrDefaultThrowsWhenSchemalessAndAbsent() {
        var holder = new StatesHolder(STATE_NAME, KEY_SCHEMA, null);
        var acc = accessor(holder);
        assertThrows(UnsupportedOperationException.class, acc::getOrDefault);
    }

    @Test
    void getOrDefaultReturnsEmptyPayloadWhenSchemaPresentAndAbsent() {
        var holder = new StatesHolder(STATE_NAME, KEY_SCHEMA, STATE_SCHEMA);
        var acc = accessor(holder);
        Payload p = acc.getOrDefault();
        assertNotNull(p);
    }
}
