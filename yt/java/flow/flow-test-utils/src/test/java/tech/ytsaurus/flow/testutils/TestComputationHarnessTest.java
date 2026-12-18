package tech.ytsaurus.flow.testutils;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import tech.ytsaurus.client.rows.UnversionedRow;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.flow.computation.Computation;
import tech.ytsaurus.flow.computation.OutputCollector;
import tech.ytsaurus.flow.computation.SourceComputation;
import tech.ytsaurus.flow.context.PipelineContext;
import tech.ytsaurus.flow.context.PipelineContextSnapshot;
import tech.ytsaurus.flow.context.RuntimeContext;
import tech.ytsaurus.flow.function.RowFunction;
import tech.ytsaurus.flow.job.JobContext;
import tech.ytsaurus.flow.resource.FlowResource;
import tech.ytsaurus.flow.resource.ResourceContext;
import tech.ytsaurus.flow.resource.ResourceLoadException;
import tech.ytsaurus.flow.row.ExtendedMessage;
import tech.ytsaurus.flow.row.Message;
import tech.ytsaurus.flow.row.Payload;
import tech.ytsaurus.flow.state.InternalStateDescriptor;
import tech.ytsaurus.flow.state.ProtoExternalStateDescriptor;
import tech.ytsaurus.flow.state.StateDescriptors;
import tech.ytsaurus.flow.stream.FlowStream;
import tech.ytsaurus.flow.test.TOptionalTestMessage;
import tech.ytsaurus.typeinfo.TiType;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeNode;
import tech.ytsaurus.ysontree.YTreeTextSerializer;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static tech.ytsaurus.flow.testutils.ComputationTestUtils.passthroughComputation;
import static tech.ytsaurus.flow.testutils.ComputationTestUtils.passthroughSourceComputation;

/**
 * Tests for {@link TestComputationHarness}.
 */
@DisplayName("TestComputationHarness Tests")
class TestComputationHarnessTest {

    private static final String COMPUTATION_ID = "test-computation";
    private static final String SOURCE_COMPUTATION_ID = "test-source-computation";
    private static final SchemaGenerator SCHEMAS = SchemaGenerator.builder().build();
    private static final TableSchema PAYLOAD_SCHEMA = SCHEMAS.createMixedSchema(4);
    private static final TableSchema KEY_SCHEMA = SCHEMAS.createStringSchema(1);
    // External state names must be path-like (leading slash) to be accepted by
    // StateDescriptors.external(...).
    private static final String EXT_STATE_A = "/state-a";
    private static final String EXT_STATE_B = "/state-b";
    private static final String INT_PROTO_STATE = "proto-state";
    private static final InternalStateDescriptor<TOptionalTestMessage> INT_PROTO =
            StateDescriptors.protobuf(INT_PROTO_STATE, TOptionalTestMessage.class);
    private static final String EXT_PROTO_STATE = "/proto-state-external";
    private static final ProtoExternalStateDescriptor<TOptionalTestMessage> EXT_PROTO =
            StateDescriptors.externalProto(EXT_PROTO_STATE, TOptionalTestMessage.class);

    private static String spec;
    private static String jinjaSpec;

    private TestComputationHarnessTest() {
    }

    @BeforeAll
    public static void initTest() throws IOException {
        spec = loadResource("pipeline.yson");
        jinjaSpec = loadResource("pipeline.yson.j2");
    }

    private static String loadResource(String name) throws IOException {
        try (var is = TestComputationHarnessTest.class.getClassLoader().getResourceAsStream(name)) {
            return new String(
                    Objects.requireNonNull(is, "Resource " + name + " not found").readAllBytes(),
                    StandardCharsets.UTF_8
            );
        }
    }

    private static PipelineContext ctx(String computationId, boolean isSource) {
        var context = new PipelineContext();
        if (isSource) {
            context.registerComputation(passthroughSourceComputation(computationId));
        } else {
            context.registerComputation(passthroughComputation(computationId));
        }
        return context;
    }

    private static List<ExtendedMessage> extMessages(int count) {
        var messages = new ArrayList<ExtendedMessage>(count);
        for (int i = 0; i < count; i++) {
            var payload = new Payload(
                    TestDataUtils.createUnversionedRow(PAYLOAD_SCHEMA, 10),
                    PAYLOAD_SCHEMA
            );
            var key = new Payload(
                    TestDataUtils.createUnversionedRow(KEY_SCHEMA, 10),
                    KEY_SCHEMA
            );
            messages.add(ExtendedMessage.builder()
                    .setStreamId("inputStream-0")
                    .setStreamSpecId(0L)
                    .setMessageId("<id>" + i)
                    .setSystemTimestamp(1712182928L)
                    .setEventTimestamp(1712182927L)
                    .setPayload(payload)
                    .setKey(key)
                    .build());
        }
        return messages;
    }

    /**
     * Computation that writes each incoming message's payload into the given external state(s),
     * keyed by the message key, then forwards the message. Used to exercise the response path:
     * only states the computation actually modifies are sent back.
     */
    private static Computation externalStateWriter(String computationId, List<String> stateNames) {
        return Computation.builder()
                .setComputationId(computationId)
                .setProcessFunction(new RowFunction() {
                    @Override
                    public void onMessage(ExtendedMessage message, OutputCollector output, RuntimeContext ctx) {
                        for (var stateName : stateNames) {
                            ctx.getState(StateDescriptors.external(stateName), message).set(message.getPayload());
                        }
                        output.addMessage(Message.builder()
                                .setStreamId(message.getStreamId())
                                .setPayload(message.getPayload())
                                .build());
                    }
                })
                .build();
    }

    /**
     * Pipeline context registering {@link #externalStateWriter} as {@link #COMPUTATION_ID}.
     */
    private static PipelineContext ctxWritingExternalStates(List<String> stateNames) {
        var context = new PipelineContext();
        context.registerComputation(externalStateWriter(COMPUTATION_ID, stateNames));
        return context;
    }

    /**
     * A copy of the base spec with the given external state managers declared on
     * {@link #COMPUTATION_ID}, so the computation is allowed to access those external states.
     */
    private static YTreeNode specDeclaringExternalStates(List<String> stateNames) {
        var node = YTreeTextSerializer.deserialize(spec);
        var managers = node.asMap().get("spec").asMap()
                .get("computations").asMap()
                .get(COMPUTATION_ID).asMap()
                .get("external_state_managers").asMap();
        for (var name : stateNames) {
            managers.put(name, YTree.mapBuilder()
                    .key("parameters").beginMap().key("path").value("//placeholder").endMap()
                    .endMap().build());
        }
        return node;
    }

    /**
     * A copy of the base spec with the given internal states declared on {@link #COMPUTATION_ID},
     * so the computation is allowed to access those internal states.
     */
    private static YTreeNode specDeclaringInternalStates(List<String> stateNames) {
        var node = YTreeTextSerializer.deserialize(spec);
        var parameters = node.asMap().get("spec").asMap()
                .get("computations").asMap()
                .get(COMPUTATION_ID).asMap()
                .get("parameters").asMap();
        var states = YTree.builder().beginList();
        stateNames.forEach(states::value);
        parameters.put("internal_states", states.endList().build());
        return node;
    }

    /**
     * Computation that records, per incoming message, whether {@link #INT_PROTO} holds a value
     * for the message key. Used to observe a seeded state exactly as a computation sees it.
     */
    private static Computation internalStateProbe(String computationId, List<Boolean> observed) {
        return Computation.builder()
                .setComputationId(computationId)
                .setProcessFunction(new RowFunction() {
                    @Override
                    public void onMessage(ExtendedMessage message, OutputCollector output, RuntimeContext ctx) {
                        observed.add(ctx.getState(INT_PROTO, message).get() != null);
                    }
                })
                .build();
    }

    /**
     * Computation that records, per incoming message, whether {@link #EXT_PROTO} holds a value
     * for the message key.
     */
    private static Computation externalProtoStateProbe(String computationId, List<Boolean> observed) {
        return Computation.builder()
                .setComputationId(computationId)
                .setProcessFunction(new RowFunction() {
                    @Override
                    public void onMessage(ExtendedMessage message, OutputCollector output, RuntimeContext ctx) {
                        observed.add(ctx.getState(EXT_PROTO, message).get() != null);
                    }
                })
                .build();
    }

    /**
     * Set of message keys (used to assert which external state entries a computation produced).
     */
    private static Set<UnversionedRow> keysOf(List<ExtendedMessage> messages) {
        return messages.stream().map(m -> m.getKey().getRow()).collect(Collectors.toSet());
    }

    /**
     * Builds {@code count} random {@link Payload} key/value entries for seeding external state.
     */
    private static Map<Payload, Payload> loadedExternalEntries(int count) {
        var entries = new LinkedHashMap<Payload, Payload>();
        for (int i = 0; i < count; i++) {
            var key = new Payload(TestDataUtils.createUnversionedRow(KEY_SCHEMA, 10), KEY_SCHEMA);
            var value = new Payload(TestDataUtils.createUnversionedRow(PAYLOAD_SCHEMA, 10), PAYLOAD_SCHEMA);
            entries.put(key, value);
        }
        return entries;
    }

    @Nested
    @DisplayName("Builder Validation Tests")
    class BuilderValidationTests {

        @Test
        @DisplayName("Build without PipelineContext throws IllegalStateException")
        void testBuildWithoutPipelineContext() {
            // Given: A builder with spec but no PipelineContext.
            var builder = TestComputationHarness.builder()
                    .setPipelineSpec(spec);

            // When & Then: Build throws IllegalStateException.
            var ex = assertThrows(IllegalStateException.class, builder::build);
            assertTrue(ex.getMessage().contains("PipelineContext"));
        }

        @Test
        @DisplayName("Build without PipelineSpec throws IllegalStateException")
        void testBuildWithoutPipelineSpec() {
            // Given: A builder with PipelineContext but no spec.
            var builder = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false));

            // When & Then: Build throws IllegalStateException.
            var ex = assertThrows(IllegalStateException.class, builder::build);
            assertTrue(ex.getMessage().contains("PipelineSpec"));
        }

        @Test
        @DisplayName("Build with required fields succeeds")
        void testBuildWithRequiredFields() {
            // Given: A builder with both required fields.
            var pipelineContext = ctx(COMPUTATION_ID, false);

            // When: Building the harness.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(pipelineContext)
                    .setPipelineSpec(spec)
                    .build();

            // Then: Harness is created and exposes an immutable snapshot of the context.
            assertNotNull(harness);
            assertNotNull(harness.getPipelineContextSnapshot());
        }

        @Test
        @DisplayName("Build with custom JobContext succeeds")
        void testBuildWithCustomJobContext() {
            // Given: A builder with a custom JobContext.
            // When: Building the harness.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .setJobContext(new JobContext())
                    .build();

            // Then: Harness is created successfully.
            assertNotNull(harness);
        }

        @Test
        @DisplayName("builder() returns a new Builder instance")
        void testBuilderFactory() {
            assertNotNull(TestComputationHarness.builder());
        }
    }

    @Nested
    @DisplayName("Pipeline Spec Parsing Tests")
    class PipelineSpecParsingTests {

        @Test
        @DisplayName("setPipelineSpec(String): parses YSON text")
        void testFromString() {
            // Given: A harness built from a YSON string spec.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();

            // Then: Streams from the spec are registered.
            assertAll(
                    () -> assertNotNull(harness.getStream("inputStream-0")),
                    () -> assertNotNull(harness.getStream("outputStream-0"))
            );
        }

        @Test
        @DisplayName("setPipelineSpec(YTreeNode): uses pre-parsed node")
        void testFromYTreeNode() {
            // Given: A pre-parsed YTreeNode spec.
            var node = YTreeTextSerializer.deserialize(spec);

            // When: Building harness with the node.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(node)
                    .build();

            // Then: Streams from the spec are registered.
            assertAll(
                    () -> assertNotNull(harness.getStream("inputStream-0")),
                    () -> assertNotNull(harness.getStream("outputStream-0"))
            );
        }

        @Test
        @DisplayName("setPipelineSpec(InputStream): reads from input stream")
        void testFromInputStream() {
            // Given: A spec provided as an InputStream.
            var is = new ByteArrayInputStream(spec.getBytes(StandardCharsets.UTF_8));

            // When: Building harness from the stream.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(is)
                    .build();

            // Then: Streams are registered.
            assertNotNull(harness.getStream("inputStream-0"));
        }

        @Test
        @DisplayName("setPipelineSpec(Reader): reads from reader")
        void testFromReader() {
            // Given: A spec provided as a Reader.
            // When: Building harness from the reader.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(new StringReader(spec))
                    .build();

            // Then: Streams are registered.
            assertNotNull(harness.getStream("inputStream-0"));
        }

        @Test
        @DisplayName("Last setPipelineSpec call wins")
        void testLastSetPipelineSpecWins() {
            // Given: A valid YTreeNode and an invalid string spec.
            var node = YTreeTextSerializer.deserialize(spec);

            // When: Setting invalid string first, then valid node — last call wins.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec("invalid yson")
                    .setPipelineSpec(node)
                    .build();

            // Then: The node spec (last set) is used.
            assertNotNull(harness.getStream("inputStream-0"));
        }

        @Test
        @DisplayName("Build registers streams from pipeline spec into context")
        void testBuildRegistersStreams() {
            // Given: A fresh PipelineContext.
            var pipelineContext = ctx(COMPUTATION_ID, false);

            // When: Building harness with the context.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(pipelineContext)
                    .setPipelineSpec(spec)
                    .build();

            // Then: Streams are present in the snapshot owned by the harness.
            var snapshotStreams = harness.getPipelineContextSnapshot().getStreamContext();
            assertAll(
                    () -> assertNotNull(snapshotStreams.getStream("inputStream-0")),
                    () -> assertNotNull(snapshotStreams.getStream("outputStream-0"))
            );
        }
    }

    @Nested
    @DisplayName("Jinja Template Tests")
    class JinjaTemplateTests {

        @Test
        @DisplayName("setJinjaContext(Map): renders template variables")
        void testFromMap() {
            // Given: A Jinja context map with template variables.
            var jinjaCtx = Map.<String, Object>of(
                    "computation_id", COMPUTATION_ID,
                    "wait_time", "10s"
            );

            // When: Building harness with Jinja spec and context.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(jinjaSpec)
                    .setJinjaContext(jinjaCtx)
                    .build();

            // Then: Template is rendered and streams/schemas are available.
            assertAll(
                    () -> assertNotNull(harness.getStream("inputStream-0")),
                    () -> assertNotNull(harness.getGroupBySchema(COMPUTATION_ID))
            );
        }

        @Test
        @DisplayName("setJinjaContext(Reader): loads properties from reader")
        void testFromReader() {
            // Given: Properties as a string reader.
            var props = "computation_id=" + COMPUTATION_ID + "\nwait_time=10s\n";

            // When: Building harness with Jinja context from reader.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(jinjaSpec)
                    .setJinjaContext(new StringReader(props))
                    .build();

            // Then: Template is rendered.
            assertNotNull(harness.getStream("inputStream-0"));
        }

        @Test
        @DisplayName("setJinjaContext(InputStream): loads properties from input stream")
        void testFromInputStream() {
            // Given: Properties as an input stream.
            var props = "computation_id=" + COMPUTATION_ID + "\nwait_time=10s\n";
            var is = new ByteArrayInputStream(props.getBytes(StandardCharsets.UTF_8));

            // When: Building harness with Jinja context from input stream.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(jinjaSpec)
                    .setJinjaContext(is)
                    .build();

            // Then: Template is rendered.
            assertNotNull(harness.getStream("inputStream-0"));
        }

        @Test
        @DisplayName("setJinjaContext(Properties): converts properties to context")
        void testFromProperties() {
            // Given: A Properties object with template variables.
            var props = new Properties();
            props.setProperty("computation_id", COMPUTATION_ID);
            props.setProperty("wait_time", "10s");

            // When: Building harness with Jinja context from Properties.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(jinjaSpec)
                    .setJinjaContext(props)
                    .build();

            // Then: Template is rendered.
            assertNotNull(harness.getStream("inputStream-0"));
        }

        @Test
        @DisplayName("setJinjaContext(Properties): loads from '=' delimited resource file")
        void testFromEqualsDelimitedPropertiesFile() throws IOException {
            // Given: Properties loaded from a '=' delimited resource file.
            var props = new Properties();
            try (var is = TestComputationHarnessTest.class.getClassLoader()
                    .getResourceAsStream("jinja-context-equals.properties")) {
                props.load(Objects.requireNonNull(is));
            }

            // When: Building harness with loaded properties.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(jinjaSpec)
                    .setJinjaContext(props)
                    .build();

            // Then: Template is rendered and streams/schemas are available.
            assertAll(
                    () -> assertNotNull(harness.getStream("inputStream-0")),
                    () -> assertNotNull(harness.getGroupBySchema(COMPUTATION_ID))
            );
        }

        @Test
        @DisplayName("setJinjaContext(Properties): loads from ':' delimited resource file")
        void testFromColonDelimitedPropertiesFile() throws IOException {
            // Given: Properties loaded from a ':' delimited resource file.
            var props = new Properties();
            try (var is = TestComputationHarnessTest.class.getClassLoader()
                    .getResourceAsStream("jinja-context-colon.properties")) {
                props.load(Objects.requireNonNull(is));
            }

            // When: Building harness with loaded properties.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(jinjaSpec)
                    .setJinjaContext(props)
                    .build();

            // Then: Template is rendered and streams/schemas are available.
            assertAll(
                    () -> assertNotNull(harness.getStream("inputStream-0")),
                    () -> assertNotNull(harness.getGroupBySchema(COMPUTATION_ID))
            );
        }
    }

    @Nested
    @DisplayName("External State Schema Tests")
    class ExternalStateSchemaTests {

        @Test
        @DisplayName("setExternalStateSchemas: replaces all schemas")
        void testSetAll() {
            // Given: A map of external state schemas.
            // When: Building harness with external state schemas.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .setExternalStateSchemas(Map.of("s1", SCHEMAS.createMixedSchema(4)))
                    .build();

            // Then: Harness is created successfully.
            assertNotNull(harness);
        }

        @Test
        @DisplayName("addExternalStateSchema: adds individual schemas")
        void testAddIndividual() {
            // Given: Individual external state schemas.
            var schema = SCHEMAS.createMixedSchema(4);

            // When: Adding schemas one by one.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .addExternalStateSchema("s1", schema)
                    .addExternalStateSchema("s2", schema)
                    .build();

            // Then: Harness is created successfully.
            assertNotNull(harness);
        }
    }

    @Nested
    @DisplayName("Accessor Method Tests")
    class AccessorMethodTests {

        @Test
        @DisplayName("getPipelineContextSnapshot: returns the snapshot built from the configured context")
        void testGetPipelineContextSnapshot() {
            // Given: A specific PipelineContext with a known computation.
            var pipelineContext = ctx(COMPUTATION_ID, false);

            // When: Building harness with the context.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(pipelineContext)
                    .setPipelineSpec(spec)
                    .build();

            // Then: The snapshot exposes the computation that was registered in the original context.
            var snapshot = harness.getPipelineContextSnapshot();
            assertNotNull(snapshot);
            assertNotNull(snapshot.getComputation(COMPUTATION_ID));
        }

        @Test
        @DisplayName("getStream: returns registered stream by id")
        void testGetStream() {
            // Given: A harness with registered streams.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();

            // When: Retrieving streams by id.
            FlowStream<?> in = harness.getStream("inputStream-0");
            FlowStream<?> out = harness.getStream("outputStream-0");

            // Then: Streams are found with correct ids.
            assertAll(
                    () -> assertNotNull(in),
                    () -> assertEquals("inputStream-0", in.getStreamId()),
                    () -> assertNotNull(out),
                    () -> assertEquals("outputStream-0", out.getStreamId())
            );
        }

        @Test
        @DisplayName("getStream: returns null for non-existent stream")
        void testGetStreamNotFound() {
            // Given: A harness with registered streams.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();

            // When & Then: Non-existent stream returns null.
            assertNull(harness.getStream("non-existent-stream"));
        }

        @Test
        @DisplayName("getGroupBySchema: returns schema for computation with group_by_schema")
        void testGetGroupBySchema() {
            // Given: A harness with a computation that has group_by_schema.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();

            // When: Retrieving the group-by schema.
            TableSchema gbs = harness.getGroupBySchema(COMPUTATION_ID);

            // Then: Schema is present and non-empty.
            assertNotNull(gbs);
            assertTrue(gbs.getColumnsCount() > 0);
        }

        @Test
        @DisplayName("getGroupBySchema: returns null for non-existent computation")
        void testGetGroupBySchemaNotFound() {
            // Given: A harness with registered computations.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();

            // When & Then: Non-existent computation returns null.
            assertNull(harness.getGroupBySchema("non-existent"));
        }
    }

    @Nested
    @DisplayName("Companion Resource Tests")
    class CompanionResourceTests {

        private static final String RESOURCE_ALIAS = "view";

        /**
         * Computation handing every message the resource it resolves by alias.
         */
        private PipelineContext ctxReadingResource(AtomicReference<FlowResource> seen) {
            var context = new PipelineContext();
            context.registerComputation(Computation.builder()
                    .setComputationId(COMPUTATION_ID)
                    .setProcessFunction((RowFunction) (message, output, ctx) ->
                            seen.set(ctx.getResource(RESOURCE_ALIAS)))
                    .build());
            return context;
        }

        @Test
        @DisplayName("Declared resource: visible to user code by alias, loaded once")
        void testResourceIsVisibleToUserCode() {
            // Given: A harness declaring a companion resource under an alias.
            var seen = new AtomicReference<FlowResource>();
            var resource = new TestHarnessResource();
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctxReadingResource(seen))
                    .setPipelineSpec(spec)
                    .addResource(RESOURCE_ALIAS, resource)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .build();

            // When: Processing the request.
            harness.doProcess(request);

            // Then: The computation saw the very instance the harness was given.
            assertAll(
                    () -> assertSame(resource, seen.get()),
                    () -> assertEquals(1, resource.loadCount)
            );
        }

        @Test
        @DisplayName("Undeclared resource: the batch is rejected before user code runs")
        void testUndeclaredResourceIsAbsent() {
            // Given: A harness declaring no resources at all.
            var seen = new AtomicReference<FlowResource>();
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctxReadingResource(seen))
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .build();

            // When & Then: The lookup of the missing alias fails inside the computation.
            assertThrows(RuntimeException.class, () -> harness.doProcess(request));
        }

        @Test
        @DisplayName("Two harnesses over one PipelineContext: the shared alias is registered once")
        void testTwoHarnessesShareOnePipelineContext() {
            // Given: One PipelineContext reused across harnesses, as a @BeforeAll setup would,
            // with a fresh resource instance per harness, as a @BeforeEach would.
            var seen = new AtomicReference<FlowResource>();
            var pipelineContext = ctxReadingResource(seen);
            var firstResource = new TestHarnessResource();
            var first = TestComputationHarness.builder()
                    .setPipelineContext(pipelineContext)
                    .setPipelineSpec(spec)
                    .addResource(RESOURCE_ALIAS, firstResource)
                    .build();

            // When: A second harness is built over the very same context and alias.
            var secondResource = new TestHarnessResource();
            var second = TestComputationHarness.builder()
                    .setPipelineContext(pipelineContext)
                    .setPipelineSpec(spec)
                    .addResource(RESOURCE_ALIAS, secondResource)
                    .build();

            // Then: Setup succeeds and each harness serves its own instance — sharing the
            // synthetic class name would silently hand the second harness the first's.
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .build();
            first.doProcess(request);
            assertSame(firstResource, seen.get());
            seen.set(null);
            second.doProcess(request);
            assertSame(secondResource, seen.get());
        }

        /**
         * Records how often the harness loaded it.
         */
        @Test
        @DisplayName("A shared PipelineContext does not retain the harness resources")
        void testSharedContextDoesNotRetainResources() {
            // Given: One context reused across builds, as a @BeforeAll setup would.
            var seen = new AtomicReference<FlowResource>();
            var pipelineContext = ctxReadingResource(seen);

            // When: Building harnesses over it, each with its own fixture.
            for (int i = 0; i < 3; ++i) {
                TestComputationHarness.builder()
                        .setPipelineContext(pipelineContext)
                        .setPipelineSpec(spec)
                        .addResource(RESOURCE_ALIAS, new TestHarnessResource())
                        .build();
            }

            // Then: The context is handed back as it was found. Otherwise each replaced fixture
            // would stay reachable through the supplier the context kept, for the life of the
            // context — with nothing bounding a parameterized or repeated test.
            assertTrue(new PipelineContextSnapshot(pipelineContext).getResourceFactories().isEmpty());
        }

        @Test
        @DisplayName("Closing the harness unloads the resources it loaded")
        void testCloseUnloadsResources() {
            // Given: A harness holding a loaded companion resource.
            var seen = new AtomicReference<FlowResource>();
            var resource = new TestHarnessResource();
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctxReadingResource(seen))
                    .setPipelineSpec(spec)
                    .addResource(RESOURCE_ALIAS, resource)
                    .build();
            assertEquals(0, resource.unloadCount);

            // When: Closing it, twice — a test may close explicitly inside try-with-resources.
            harness.close();
            harness.close();

            // Then: The unload hook ran exactly once; nothing a resource opened outlives the test.
            assertEquals(1, resource.unloadCount);
        }

        @Test
        void buildNeverMutatesCallerResourceRegistrations() {
            var registrations = new java.util.concurrent.atomic.AtomicInteger();
            var context = new PipelineContext() {
                @Override
                public void registerResourceClass(
                        String name, java.util.function.Supplier<? extends FlowResource> factory
                ) {
                    registrations.incrementAndGet();
                    super.registerResourceClass(name, factory);
                }

                @Override
                public boolean unregisterResourceClass(String name) {
                    registrations.incrementAndGet();
                    return super.unregisterResourceClass(name);
                }
            };
            context.registerResourceClass("Existing", TestHarnessResource::new);
            var initial = new PipelineContextSnapshot(context).getResourceFactories();
            var resource = new TestHarnessResource();
            try (var harness = TestComputationHarness.builder().setPipelineContext(context)
                    .setPipelineSpec(spec).addResource(RESOURCE_ALIAS, resource).build()) {
                assertEquals(1, registrations.get());
                assertEquals(initial, new PipelineContextSnapshot(context).getResourceFactories());
                assertEquals(1, resource.loadCount);
            }
            assertEquals(1, resource.unloadCount);
            assertEquals(1, registrations.get());
        }

        @Test
        void failingHarnessLoadCleansPreviouslyLoadedResourcesWithoutChangingContext() {
            var pipelineContext = new PipelineContext();
            var first = new TestHarnessResource();
            TestHarnessResource second = new TestHarnessResource() {
                @Override
                public void load(ResourceContext context) {
                    throw new IllegalStateException("load failed");
                }
            };
            assertThrows(IllegalStateException.class, () -> TestComputationHarness.builder()
                    .setPipelineContext(pipelineContext).setPipelineSpec(spec)
                    .addResource("a", first).addResource("b", second).build());
            // Every instance whose load was entered is cleaned, including the partial one.
            assertEquals(1, first.loadCount);
            assertEquals(1, first.unloadCount);
            assertEquals(1, second.unloadCount);
            assertTrue(new PipelineContextSnapshot(pipelineContext).getResourceFactories().isEmpty());
        }

        @Test
        void typedHarnessLoadFailureCleansEveryAttemptWithoutChangingContext() {
            var pipelineContext = new PipelineContext();
            pipelineContext.registerResourceClass("Existing", TestHarnessResource::new);
            var factories = new PipelineContextSnapshot(pipelineContext).getResourceFactories();
            var first = new TestHarnessResource();
            var second = new FlowResource() {
                private int loadCount;
                private int unloadCount;

                @Override
                public void load(ResourceContext context) throws ResourceLoadException {
                    ++loadCount;
                    throw new ResourceLoadException(
                            "Pool initialization failed", new IOException("Connection refused"));
                }

                @Override
                public void unload() {
                    ++unloadCount;
                }
            };

            var failure = assertThrows(IllegalStateException.class, () -> TestComputationHarness.builder()
                    .setPipelineContext(pipelineContext).setPipelineSpec(spec)
                    .addResource("a", first).addResource("b", second).build());

            assertTrue(failure.getMessage().contains("'b'"));
            assertTrue(failure.getMessage().contains("Pool initialization failed"));
            assertEquals(1, first.loadCount);
            assertEquals(1, first.unloadCount);
            assertEquals(1, second.loadCount);
            assertEquals(1, second.unloadCount);
            assertEquals(factories, new PipelineContextSnapshot(pipelineContext).getResourceFactories());
        }

        private class TestHarnessResource implements FlowResource {
            private int loadCount;
            private int unloadCount;

            @Override
            public void load(ResourceContext context) {
                ++loadCount;
            }

            @Override
            public void unload() {
                ++unloadCount;
            }
        }
    }

    @Nested
    @DisplayName("Watermark Tests")
    class WatermarkTests {

        @Test
        @DisplayName("Event and system watermarks reach user code per stream")
        void testWatermarksReachUserCode() {
            // Given: A computation recording the watermarks it sees.
            var seen = new AtomicReference<List<Long>>();
            var context = new PipelineContext();
            context.registerComputation(Computation.builder()
                    .setComputationId(COMPUTATION_ID)
                    .setProcessFunction((RowFunction) (message, output, ctx) ->
                            seen.set(Arrays.asList(
                                    ctx.getEpochEventWatermark("inputStream-0"),
                                    ctx.getEpochSystemWatermark("inputStream-0"),
                                    ctx.getEpochInputEventWatermark(),
                                    ctx.getEpochSystemWatermark("absent"))))
                    .build());
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(context)
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .addWatermark("inputStream-0", 100L)
                    .addSystemWatermark("inputStream-0", 110L)
                    .build();

            // When: Processing the request.
            harness.doProcess(request);

            // Then: The system watermark leaves the event ones intact; an absent stream has none.
            assertEquals(Arrays.asList(100L, 110L, 100L, null), seen.get());
        }

        @Test
        @DisplayName("The minimum watermark covers only the input streams of the spec")
        void testMinWatermarkCoversOnlyInputStreams() {
            // Given: A computation recording the minimum watermark it sees.
            var seen = new AtomicReference<Long>();
            var context = new PipelineContext();
            context.registerComputation(Computation.builder()
                    .setComputationId(COMPUTATION_ID)
                    .setProcessFunction((RowFunction) (message, output, ctx) ->
                            seen.set(ctx.getEpochInputEventWatermark()))
                    .build());
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(context)
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .addWatermark("inputStream-0", 100L)
                    .addWatermark("timerStream-0", 50L)
                    .build();

            // When: Processing the request.
            harness.doProcess(request);

            // Then: The timer stream watermark stays out of the minimum, as in C++.
            assertEquals(100L, seen.get());
        }
    }

    @Nested
    @DisplayName("DoProcess Tests")
    class DoProcessTests {

        @Test
        @DisplayName("doProcess: passthrough computation returns output messages")
        void testPassthrough() {
            // Given: A harness and a request with 5 messages.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(5))
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: All 5 messages are passed through.
            assertAll(
                    () -> assertNotNull(response),
                    () -> assertEquals(5, response.getOutputMessagesFlatten().size())
            );
        }

        @Test
        @DisplayName("doProcess: one harness serves several computations")
        void testSeveralComputations() {
            // Given: A harness hosting two computations; the companion keeps a separate job for each.
            var context = ctx(COMPUTATION_ID, false);
            context.registerComputation(passthroughSourceComputation(SOURCE_COMPUTATION_ID));
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(context)
                    .setPipelineSpec(spec)
                    .build();

            // When & Then: Requests alternating between the computations are all processed.
            for (String computationId : List.of(COMPUTATION_ID, SOURCE_COMPUTATION_ID, COMPUTATION_ID)) {
                var request = TestDoProcessRequest.builder(computationId)
                        .setMessages(extMessages(2))
                        .build();
                assertEquals(2, harness.doProcess(request).getOutputMessagesFlatten().size());
            }
        }

        @Test
        @DisplayName("doProcess: empty messages returns empty output")
        void testEmptyMessages() {
            // Given: A request with no messages.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(Collections.emptyList())
                    .build();

            // When: Processing the empty request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: Output is empty.
            assertAll(
                    () -> assertNotNull(response),
                    () -> assertTrue(response.getOutputMessagesFlatten().isEmpty())
            );
        }

        @Test
        @DisplayName("doProcess: non-existent computation throws RuntimeException")
        void testComputationNotFound() {
            // Given: A request for a non-existent computation.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder("non-existent")
                    .setMessages(extMessages(1))
                    .build();

            // When & Then: Exception is thrown.
            assertThrows(RuntimeException.class, () -> harness.doProcess(request));
        }

        @Test
        @DisplayName("doProcess: multiple messages processed correctly")
        void testMultipleMessages() {
            // Given: A request with 50 messages.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(50))
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: All 50 messages are passed through.
            assertEquals(50, response.getOutputMessagesFlatten().size());
        }

        @Test
        @DisplayName("doProcess: consecutive calls produce consistent results")
        void testIdempotency() {
            // Given: A harness and a request with 3 messages.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();
            var msgs = extMessages(3);
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(msgs)
                    .build();

            // When: Processing the same request twice.
            TestDoProcessResponse r1 = harness.doProcess(request);
            TestDoProcessResponse r2 = harness.doProcess(request);

            // Then: Both responses have the same size.
            assertAll(
                    () -> assertEquals(
                            r1.getOutputMessagesFlatten().size(),
                            r2.getOutputMessagesFlatten().size()
                    ),
                    () -> assertEquals(3, r1.getOutputMessagesFlatten().size())
            );
        }
    }

    @Nested
    @DisplayName("Distribute Tests")
    class DistributeTests {

        @Test
        @DisplayName("doProcess: source computation propagates the distribute flag")
        void testDistributeFlag() {
            // Given: A source computation that emits each message twice (distributed + not).
            var context = new PipelineContext();
            context.registerComputation(SourceComputation.builder()
                    .setComputationId(SOURCE_COMPUTATION_ID)
                    .setProcessFunction((RowFunction) (message, output, ctx) -> {
                        output.addMessage(Message.builder()
                                .setStreamId(message.getStreamId())
                                .setPayload(message.getPayload())
                                .build(), true);
                        output.addMessage(Message.builder()
                                .setStreamId(message.getStreamId())
                                .setPayload(message.getPayload())
                                .build(), false);
                    })
                    .build());

            var harness = TestComputationHarness.builder()
                    .setPipelineContext(context)
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder(SOURCE_COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: The distribute flags are carried through, in order.
            var distribute = response.getTransformResults().stream()
                    .flatMap(tr -> tr.getDistribute().stream())
                    .toList();
            assertEquals(List.of(true, false), distribute);
        }
    }

    @Nested
    @DisplayName("External State Response Tests")
    class ExternalStateResponseTests {

        @Test
        @DisplayName("external state names: empty when no external state in request")
        void testGetAllExternalStatesEmpty() {
            // Given: A request without any external state.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: There are no external state names.
            assertTrue(response.allStates().externalNames().isEmpty());
        }

        @Test
        @DisplayName("Timestamp settings reach both a schema-only row and a seeded profile")
        void testExternalStateTimestamps() {
            var pipeline = specDeclaringExternalStates(List.of(EXT_STATE_A, EXT_PROTO_STATE));
            var managers = pipeline.asMap().get("spec").asMap().get("computations").asMap()
                    .get(COMPUTATION_ID).asMap().get("external_state_managers").asMap();
            managers.get(EXT_STATE_A).asMap().put("timestamp", YTree.mapBuilder()
                    .key("column").value("ts").endMap().build());
            managers.get(EXT_PROTO_STATE).asMap().put("timestamp", YTree.mapBuilder()
                    .key("column").value("renamed").key("format").value("milli_seconds").endMap().build());

            var row = StateDescriptors.external(EXT_STATE_A);
            var context = new PipelineContext();
            context.registerComputation(Computation.builder()
                    .setComputationId(COMPUTATION_ID)
                    .setProcessFunction(new RowFunction() {
                        @Override
                        public void onMessage(ExtendedMessage message, OutputCollector output, RuntimeContext ctx) {
                            var state = ctx.getState(row, message);
                            assertEquals(0, state.getTimestamp());
                            state.setTimestamp(5);
                            var profile = ctx.getState(EXT_PROTO, message);
                            assertEquals(5, profile.getTimestamp());
                            profile.setTimestamp(6);
                        }
                    })
                    .build());

            var messages = extMessages(1);
            var key = messages.get(0).getKey();
            try (var harness = TestComputationHarness.builder()
                    .setPipelineContext(context)
                    .setPipelineSpec(pipeline)
                    .addExternalStateSchema(EXT_STATE_A, TableSchema.builder().addValue("ts", TiType.uint64()).build())
                    .addProtoTimestampField(EXT_PROTO_STATE, TOptionalTestMessage.COUNT_FIELD_NUMBER)
                    .build()) {
                var response = harness.doProcess(TestDoProcessRequest.builder(COMPUTATION_ID)
                        .setMessages(messages)
                        .setState(EXT_PROTO, key, TOptionalTestMessage.newBuilder().setCount(5999).build())
                        .build());
                var updates = response.modifiedStates();
                assertEquals(5L, updates.get(row, key).getOrDefault().get("ts", Long.class));
                assertEquals(6000L, updates.get(EXT_PROTO, key).getOrDefault().getCount());
            }
        }

        @Test
        @DisplayName("getExternalStateNames/Keys: reflect the states the computation modified")
        void testGetAllExternalStates() {
            // Given: A computation that writes two external states for every message, and a request
            // with three messages. Only modified states are sent back, so both states show up
            // keyed by the (distinct) message keys.
            var stateNames = List.of(EXT_STATE_A, EXT_STATE_B);
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctxWritingExternalStates(stateNames))
                    .setPipelineSpec(specDeclaringExternalStates(stateNames))
                    .addExternalStateSchema(EXT_STATE_A, PAYLOAD_SCHEMA)
                    .addExternalStateSchema(EXT_STATE_B, PAYLOAD_SCHEMA)
                    .build();
            var messages = extMessages(3);
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(messages)
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: Both modified external states are present, keyed by the message keys.
            var expectedKeys = keysOf(messages);
            assertAll(
                    () -> assertEquals(Set.of(EXT_STATE_A, EXT_STATE_B), response.allStates().externalNames()),
                    () -> assertEquals(expectedKeys, response.allStates().externalKeys(EXT_STATE_A)),
                    () -> assertEquals(expectedKeys, response.allStates().externalKeys(EXT_STATE_B)),
                    () -> assertEquals(expectedKeys.size(), response.allStates().externalSize(EXT_STATE_A)),
                    () -> assertEquals(expectedKeys.size(), response.allStates().externalSize(EXT_STATE_B))
            );
        }

        @Test
        @DisplayName("getExternalStateNames/Keys: returned sets are unmodifiable")
        void testGetExternalStateMetadataUnmodifiable() {
            // Given: A response with one external state modified by the computation.
            var stateNames = List.of(EXT_STATE_A);
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctxWritingExternalStates(stateNames))
                    .setPipelineSpec(specDeclaringExternalStates(stateNames))
                    .addExternalStateSchema(EXT_STATE_A, PAYLOAD_SCHEMA)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .build();
            var response = harness.doProcess(request);

            // When & Then: Mutating the returned sets throws.
            var names = response.allStates().externalNames();
            var keys = response.allStates().externalKeys(EXT_STATE_A);
            assertAll(
                    () -> assertThrows(UnsupportedOperationException.class, names::clear),
                    () -> assertThrows(UnsupportedOperationException.class, keys::clear)
            );
        }

        @Test
        @DisplayName("getExternalStateKeys(name): returns the keys the computation modified")
        void testGetExternalStatesByName() {
            // Given: A computation that writes one external state for every message, and a request
            // with four messages.
            var stateNames = List.of(EXT_STATE_A);
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctxWritingExternalStates(stateNames))
                    .setPipelineSpec(specDeclaringExternalStates(stateNames))
                    .addExternalStateSchema(EXT_STATE_A, PAYLOAD_SCHEMA)
                    .build();
            var messages = extMessages(4);
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(messages)
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: One entry per message key is returned for the requested state.
            var expectedKeys = keysOf(messages);
            Set<UnversionedRow> entries = response.allStates().externalKeys(EXT_STATE_A);
            assertAll(
                    () -> assertEquals(expectedKeys, entries),
                    () -> assertFalse(entries.isEmpty())
            );
        }

        @Test
        @DisplayName("getExternalStateKeys(name): returns empty set for unknown state")
        void testGetExternalStatesByNameUnknown() {
            // Given: A request without any external state.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: Querying an unknown state returns an empty set.
            assertTrue(response.allStates().externalKeys("missing").isEmpty());
        }

        @Test
        @DisplayName("getState(): exposes loaded states the computation did not modify")
        void testLoadedUnmodifiedExternalStatesAreVisible() {
            // Given: A passthrough computation (does not touch state) and a request that supplies
            // three external state entries.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .addExternalStateSchema(EXT_STATE_A, PAYLOAD_SCHEMA)
                    .build();
            var loaded = loadedExternalEntries(3);
            var builder = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1));
            loaded.forEach((k, v) -> builder.setState(StateDescriptors.external(EXT_STATE_A), k, v));
            var request = builder.build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: The loaded states are visible via the all-states view, but the modified view is
            // empty because the computation changed nothing.
            var loadedKeys = loaded.keySet().stream().map(Payload::getRow).collect(Collectors.toSet());
            assertAll(
                    () -> assertEquals(loadedKeys, response.allStates().externalKeys(EXT_STATE_A)),
                    () -> assertEquals(3, response.allStates().externalSize(EXT_STATE_A)),
                    () -> assertTrue(response.modifiedStates().externalNames().isEmpty()),
                    () -> assertEquals(0, response.modifiedStates().externalSize(EXT_STATE_A))
            );
        }

        @Test
        @DisplayName("getOrDefault(): a declared state the computation left alone reads its default")
        void testDeclaredUnmodifiedExternalStateHasDefault() {
            // Given: A passthrough computation and an external state declared on the harness but
            // never written. The request carries that state's schema, so the computation reads a
            // default value for it; both views must agree, the modified one included.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .addExternalStateSchema(EXT_STATE_A, PAYLOAD_SCHEMA)
                    .build();
            var response = harness.doProcess(TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .build());
            var extA = StateDescriptors.external(EXT_STATE_A);
            var someKey = new Payload(TestDataUtils.createUnversionedRow(KEY_SCHEMA, 10), KEY_SCHEMA);

            // Then: Both views hand out the empty payload instead of failing for a missing schema.
            assertAll(
                    () -> assertEquals(
                            PAYLOAD_SCHEMA,
                            response.allStates().get(extA, someKey).getOrDefault().getSchema()),
                    () -> assertEquals(
                            PAYLOAD_SCHEMA,
                            response.modifiedStates().get(extA, someKey).getOrDefault().getSchema())
            );
        }

        @Test
        @DisplayName("state readers are empty (not null) for unknown names and keys")
        void testStateAccessorsAreNullSafe() {
            // Given: A processed request with no states at all.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(spec)
                    .build();
            var response = harness.doProcess(TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(1))
                    .build());
            var someKey = new Payload(TestDataUtils.createUnversionedRow(KEY_SCHEMA, 10), KEY_SCHEMA);

            // Then: Unknown names/keys yield empty readers/sets rather than throwing.
            assertAll(
                    () -> assertNull(response.allStates()
                            .get(StateDescriptors.external("/missing"), someKey).get()),
                    () -> assertNull(response.allStates()
                            .get(StateDescriptors.raw("missing"), someKey).get()),
                    () -> assertNull(response.modifiedStates()
                            .get(StateDescriptors.external("/missing"), someKey).get()),
                    () -> assertTrue(response.allStates().externalKeys("missing").isEmpty()),
                    () -> assertTrue(response.allStates().internalKeys("missing").isEmpty()),
                    () -> assertEquals(0, response.allStates().externalSize("missing"))
            );
        }

        @Test
        @DisplayName("getState(): a loaded key the computation modifies appears once with the modified value")
        void testLoadedAndModifiedExternalStateOverlay() {
            // Given: A computation that writes the external state, and a single key that is both
            // supplied in the request (loaded) and written by the computation (modified).
            var stateNames = List.of(EXT_STATE_A);
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctxWritingExternalStates(stateNames))
                    .setPipelineSpec(specDeclaringExternalStates(stateNames))
                    .addExternalStateSchema(EXT_STATE_A, PAYLOAD_SCHEMA)
                    .build();

            var key = new Payload(TestDataUtils.createUnversionedRow(KEY_SCHEMA, 10), KEY_SCHEMA);
            var prePayload = new Payload(TestDataUtils.createUnversionedRow(PAYLOAD_SCHEMA, 10), PAYLOAD_SCHEMA);
            var messagePayload = new Payload(TestDataUtils.createUnversionedRow(PAYLOAD_SCHEMA, 10), PAYLOAD_SCHEMA);
            var message = ExtendedMessage.builder()
                    .setStreamId("inputStream-0")
                    .setStreamSpecId(0L)
                    .setMessageId("<id>0")
                    .setSystemTimestamp(1712182928L)
                    .setEventTimestamp(1712182927L)
                    .setPayload(messagePayload)
                    .setKey(key)
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(List.of(message))
                    .setState(StateDescriptors.external(EXT_STATE_A), key, prePayload)
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: The key collapses to a single entry (no stale loaded duplicate), and the
            // all-states view returns the modified value, not the loaded one.
            var extA = StateDescriptors.external(EXT_STATE_A);
            Payload allValue = response.allStates().get(extA, key).get();
            Payload modifiedValue = response.modifiedStates().get(extA, key).get();
            assertAll(
                    () -> assertEquals(1, response.allStates().externalSize(EXT_STATE_A)),
                    () -> assertEquals(Set.of(key.getRow()), response.allStates().externalKeys(EXT_STATE_A)),
                    () -> assertEquals(1, response.modifiedStates().externalSize(EXT_STATE_A)),
                    () -> assertNotNull(allValue),
                    () -> assertEquals(modifiedValue, allValue),
                    () -> assertNotEquals(prePayload, allValue)
            );
        }
    }

    @Nested
    @DisplayName("State Seeding Tests")
    class StateSeedingTests {

        @Test
        @DisplayName("a seeded value that encodes to no bytes is observed as absent")
        void testSeededEmptyProtoStateIsAbsent() {
            // Given: An all-default protobuf message seeded as an internal state. Setting one in
            // production sends a reset, the worker drops the row, and the next request carries no
            // entry for the key: the seeding path must reproduce that, or the test would certify a
            // state the pipeline cannot be in.
            var observed = new ArrayList<Boolean>();
            var context = new PipelineContext();
            context.registerComputation(internalStateProbe(COMPUTATION_ID, observed));
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(context)
                    .setPipelineSpec(specDeclaringInternalStates(List.of(INT_PROTO_STATE)))
                    .build();
            var messages = extMessages(1);
            var key = messages.get(0).getKey();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(messages)
                    .setState(INT_PROTO, key, TOptionalTestMessage.getDefaultInstance())
                    .build();

            // When: Processing the request.
            var response = harness.doProcess(request);

            // Then: The computation sees no value for the key, and so does the response view: the
            // assertion surface must not certify a state the computation was never handed.
            assertAll(
                    () -> assertEquals(List.of(false), observed),
                    () -> assertNull(response.allStates().get(INT_PROTO, key).get())
            );
        }

        @Test
        @DisplayName("a seeded all-default proto external state is observed as present")
        void testSeededEmptyProtoExternalStateIsPresent() {
            // Given: The same all-default message seeded as an external state. The proto wire
            // format keeps an empty payload distinct from an absent one, so here the key stays
            // present — the view must follow the wire, not guess.
            var observed = new ArrayList<Boolean>();
            var context = new PipelineContext();
            context.registerComputation(externalProtoStateProbe(COMPUTATION_ID, observed));
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(context)
                    .setPipelineSpec(specDeclaringExternalStates(List.of(EXT_PROTO_STATE)))
                    .build();
            var messages = extMessages(1);
            var key = messages.get(0).getKey();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(messages)
                    .setState(EXT_PROTO, key, TOptionalTestMessage.getDefaultInstance())
                    .build();

            // When: Processing the request.
            var response = harness.doProcess(request);

            // Then: The computation sees the value, and so does the response view.
            assertAll(
                    () -> assertEquals(List.of(true), observed),
                    () -> assertEquals(
                            TOptionalTestMessage.getDefaultInstance(),
                            response.allStates().get(EXT_PROTO, key).get())
            );
        }
    }

    @Nested
    @DisplayName("Missing Dynamic Spec Tests")
    class MissingDynamicSpecTests {

        /**
         * Parses the base spec and removes the top-level {@code dynamic_spec} block entirely.
         */
        private YTreeNode specWithoutDynamicSpec() {
            var node = YTreeTextSerializer.deserialize(spec);
            node.asMap().remove("dynamic_spec");
            return node;
        }

        /**
         * Parses the base spec and removes the per-computation entries from
         * {@code dynamic_spec/computations}, leaving the surrounding blocks present but empty.
         */
        private YTreeNode specWithoutDynamicComputations() {
            var node = YTreeTextSerializer.deserialize(spec);
            node.asMap().get("dynamic_spec").asMap().get("computations").asMap().clear();
            return node;
        }

        @Test
        @DisplayName("doProcess: succeeds when dynamic_spec is absent")
        void testDoProcessWithoutDynamicSpec() {
            // Given: A spec with no dynamic_spec block at all.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(specWithoutDynamicSpec())
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(5))
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: An empty dynamic block is synthesized on the fly and processing succeeds.
            assertAll(
                    () -> assertNotNull(response),
                    () -> assertEquals(5, response.getOutputMessagesFlatten().size())
            );
        }

        @Test
        @DisplayName("doProcess: succeeds when dynamic_spec has no computations entry")
        void testDoProcessWithoutDynamicComputationsEntry() {
            // Given: A spec whose dynamic_spec/computations does not contain the computation.
            var harness = TestComputationHarness.builder()
                    .setPipelineContext(ctx(COMPUTATION_ID, false))
                    .setPipelineSpec(specWithoutDynamicComputations())
                    .build();
            var request = TestDoProcessRequest.builder(COMPUTATION_ID)
                    .setMessages(extMessages(3))
                    .build();

            // When: Processing the request.
            TestDoProcessResponse response = harness.doProcess(request);

            // Then: Processing succeeds with a synthesized empty dynamic block.
            assertAll(
                    () -> assertNotNull(response),
                    () -> assertEquals(3, response.getOutputMessagesFlatten().size())
            );
        }
    }
}
