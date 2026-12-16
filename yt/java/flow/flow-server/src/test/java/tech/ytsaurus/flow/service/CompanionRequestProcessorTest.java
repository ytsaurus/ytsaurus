package tech.ytsaurus.flow.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.persistence.Entity;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.ytsaurus.core.GUID;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.flow.computation.Computation;
import tech.ytsaurus.flow.computation.OutputCollector;
import tech.ytsaurus.flow.context.PipelineContext;
import tech.ytsaurus.flow.context.PipelineContextSnapshot;
import tech.ytsaurus.flow.context.RuntimeContext;
import tech.ytsaurus.flow.function.RowFunction;
import tech.ytsaurus.flow.internal.resource.CompanionResourceInstanceReference;
import tech.ytsaurus.flow.job.Job;
import tech.ytsaurus.flow.job.JobContext;
import tech.ytsaurus.flow.resource.FlowResource;
import tech.ytsaurus.flow.resource.ResourceContext;
import tech.ytsaurus.flow.resource.ResourceLoadException;
import tech.ytsaurus.flow.row.ExtendedMessage;
import tech.ytsaurus.flow.row.Message;
import tech.ytsaurus.flow.rpc.EResourceCommand;
import tech.ytsaurus.flow.rpc.EResourceExecuteStatus;
import tech.ytsaurus.flow.rpc.EResponseStatus;
import tech.ytsaurus.flow.rpc.TJobInfo;
import tech.ytsaurus.flow.rpc.TReqListJobs;
import tech.ytsaurus.flow.rpc.TReqProcessBatch;
import tech.ytsaurus.flow.rpc.TReqPutJob;
import tech.ytsaurus.flow.rpc.TReqRemoveJob;
import tech.ytsaurus.flow.stream.FlowStreams;
import tech.ytsaurus.flow.testutils.ProtobufRequestBuilder;
import tech.ytsaurus.flow.testutils.SchemaGenerator;
import tech.ytsaurus.flow.testutils.SpecGenerator;
import tech.ytsaurus.flow.testutils.StreamInfo;
import tech.ytsaurus.flow.utils.ProtoUtils;
import tech.ytsaurus.flow.utils.YsonUtils;
import tech.ytsaurus.ysontree.YTree;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static tech.ytsaurus.flow.testutils.ComputationTestUtils.passthroughComputation;
import static tech.ytsaurus.flow.testutils.ComputationTestUtils.passthroughSourceComputation;

/**
 * Tests for {@link CompanionRequestProcessor} covering:
 * - ProcessBatch operations with various configurations
 * - State management (internal and external)
 * - Schema variations and edge cases
 * - Resource tracking and error handling
 */
@DisplayName("CompanionRequestProcessor Tests")
public class CompanionRequestProcessorTest {

    private static final String TEST_COMPUTATION_ID = "test-computation";
    private static final String TEST_SOURCE_COMPUTATION_ID = "test-source-computation";

    private TestFixture fixture;

    @BeforeEach
    void setUp() {
        fixture = new TestFixture();
    }

    /**
     * Test fixture providing common setup and helper methods.
     */
    private static class TestFixture {
        private final PipelineContext pipelineContext;
        private final JobContext jobContext;
        private final SchemaGenerator schemaGenerator;

        private CompanionRequestProcessor cachedProcessor;

        TestFixture() {
            this.pipelineContext = new PipelineContext();
            this.jobContext = new JobContext();
            this.schemaGenerator = SchemaGenerator.builder().build();

            // Register test computations
            pipelineContext.registerComputation(passthroughComputation(TEST_COMPUTATION_ID));
            pipelineContext.registerComputation(passthroughSourceComputation(TEST_SOURCE_COMPUTATION_ID));
        }

        CompanionRequestProcessor processor() {
            if (cachedProcessor == null) {
                cachedProcessor = new CompanionRequestProcessor(
                        new PipelineContextSnapshot(pipelineContext),
                        jobContext
                );
            }
            return cachedProcessor;
        }

        ProtobufRequestBuilder createRequestBuilder() {
            return new ProtobufRequestBuilder()
                    .setSchemaGenerator(schemaGenerator);
        }

        CompanionRequestProcessor.ProcessBatchResult processBatch(TReqProcessBatch request) throws Exception {
            return processor().processBatch(request);
        }

        CompanionRequestProcessor.CompanionInfoResult getCompanionInfo() {
            return processor().getCompanionInfo();
        }

        void registerComputation(Computation computation) {
            pipelineContext.registerComputation(computation);
        }
    }

    @Nested
    @DisplayName("ProcessBatch Tests")
    class ProcessBatchTests {

        @Test
        @DisplayName("Basic processing: with job info")
        void testProcessBatchWithJobInfo() throws Exception {
            // Given: A request with job info.
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .setAddJobInfo(true)
                    .createProcessBatch();

            // When: Processing batch
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: Request succeeds with valid response.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData()),
                    () -> assertNotNull(result.getResourceStats()),
                    () -> assertTrue(result.getResourceStats().getAllocatedBytes().toBytes() > 0)
            );
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 10, 100, 1000})
        @DisplayName("Variable message counts: process different batch sizes")
        void testProcessBatchWithDifferentMessageCounts(int messageCount) throws Exception {
            // Given: Requests with varying message counts.
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(messageCount)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: All requests succeed.
            assertAll(
                    () -> assertNotNull(result, "Result should not be null for message count: " + messageCount),
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData())
            );
        }

        @Test
        @DisplayName("Empty batch: no messages to process")
        void testProcessBatchEmptyMessages() throws Exception {
            // Given: A request with zero messages.
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(0)
                    .createProcessBatch();

            // When: Processing empty batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: Request succeeds with no output.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData()),
                    () -> assertEquals(0, result.getData().getOutputCount())
            );
        }

        @Test
        @DisplayName("Error handling: computation not found")
        void testProcessBatchComputationNotFound() {
            // Given: A request for non-existent computation.
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId("non-existent-computation")
                    .setMessageCount(10)
                    .createProcessBatch();

            // When & Then: Exception is thrown.
            IllegalArgumentException exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> fixture.processBatch(request)
            );
            assertTrue(exception.getMessage().contains("Computation not found"));
            assertTrue(exception.getMessage().contains("non-existent-computation"));
        }

        @Test
        @DisplayName("Error handling: job not found without job info")
        void testProcessBatchJobNotFound() throws Exception {
            // Given: A request without job info for a non-existent job.
            var nonExistentJobId = GUID.create();
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .setJobId(nonExistentJobId)
                    .setAddJobInfo(false)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: RS_JOB_NOT_FOUND status is returned.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_JOB_NOT_FOUND, result.getStatus()),
                    () -> assertNotNull(result.getResourceStats())
            );
        }

        @Test
        @DisplayName("Error handling: job registered for another computation")
        void testProcessBatchJobOfAnotherComputation() throws Exception {
            // Given: A job registered for one computation.
            var jobId = GUID.create();
            TReqProcessBatch seed = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(1)
                    .setJobId(jobId)
                    .setAddJobInfo(true)
                    .createProcessBatch();
            assertEquals(EResponseStatus.RS_OK, fixture.processBatch(seed).getStatus());

            // When: A batch addresses that job through another registered computation.
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_SOURCE_COMPUTATION_ID)
                    .setMessageCount(1)
                    .setJobId(jobId)
                    .setAddJobInfo(false)
                    .createProcessBatch();

            // Then: The batch is rejected instead of running with the context of the other job.
            IllegalArgumentException exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> fixture.processBatch(request)
            );
            assertTrue(exception.getMessage().contains("Job belongs to another computation"));
            assertTrue(exception.getMessage().contains(TEST_COMPUTATION_ID));
        }

        @Test
        @DisplayName("Error handling: job info cannot move a job to another computation")
        void testJobInfoCannotMoveJobToAnotherComputation() throws Exception {
            // Given: A job registered for one computation.
            var jobId = GUID.create();
            TReqProcessBatch seed = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(1)
                    .setJobId(jobId)
                    .setAddJobInfo(true)
                    .createProcessBatch();
            assertEquals(EResponseStatus.RS_OK, fixture.processBatch(seed).getStatus());

            // When & Then: Job info sent with a batch does not re-register it for another computation.
            TReqProcessBatch batch = fixture.createRequestBuilder()
                    .setComputationId(TEST_SOURCE_COMPUTATION_ID)
                    .setMessageCount(1)
                    .setJobId(jobId)
                    .setAddJobInfo(true)
                    .createProcessBatch();
            IllegalArgumentException batchException = assertThrows(
                    IllegalArgumentException.class,
                    () -> fixture.processBatch(batch)
            );
            assertTrue(batchException.getMessage().contains("Job belongs to another computation"));

            // When & Then: Neither does PutJob.
            TReqPutJob putJob = fixture.createRequestBuilder()
                    .setComputationId(TEST_SOURCE_COMPUTATION_ID)
                    .setJobId(jobId)
                    .createPutJob();
            IllegalArgumentException putJobException = assertThrows(
                    IllegalArgumentException.class,
                    () -> fixture.processor().putJob(putJob)
            );
            assertTrue(putJobException.getMessage().contains("Job belongs to another computation"));

            // Then: The original registration is intact and can still be updated.
            TReqProcessBatch original = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(1)
                    .setJobId(jobId)
                    .setAddJobInfo(false)
                    .createProcessBatch();
            assertEquals(EResponseStatus.RS_OK, fixture.processBatch(original).getStatus());
            assertEquals(EResponseStatus.RS_OK, fixture.processBatch(seed).getStatus());

            // Then: The id is bound to the job entry, so it is free again once the job is removed.
            TReqRemoveJob removeRequest = TReqRemoveJob.newBuilder()
                    .setRequestId(ProtoUtils.toProto(GUID.create()))
                    .setJobId(ProtoUtils.toProto(jobId))
                    .build();
            assertEquals(EResponseStatus.RS_OK, fixture.processor().removeJob(removeRequest));
            assertEquals(EResponseStatus.RS_OK, fixture.processor().putJob(putJob).getStatus());
        }

        @Test
        @DisplayName("RemoveJob: removed job is unknown until healed")
        void testRemoveJob() throws Exception {
            // Given: A registered job.
            var jobId = GUID.create();
            TReqProcessBatch seed = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(1)
                    .setJobId(jobId)
                    .setAddJobInfo(true)
                    .createProcessBatch();
            assertEquals(EResponseStatus.RS_OK, fixture.processBatch(seed).getStatus());

            TReqRemoveJob removeRequest = TReqRemoveJob.newBuilder()
                    .setRequestId(ProtoUtils.toProto(GUID.create()))
                    .setJobId(ProtoUtils.toProto(jobId))
                    .build();

            // When: Removing the job.
            assertEquals(EResponseStatus.RS_OK, fixture.processor().removeJob(removeRequest));

            // Then: The job is unknown until the worker heals it with job info.
            TReqProcessBatch batch = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(1)
                    .setJobId(jobId)
                    .setAddJobInfo(false)
                    .createProcessBatch();
            assertEquals(EResponseStatus.RS_JOB_NOT_FOUND, fixture.processBatch(batch).getStatus());

            // Removal is idempotent.
            assertEquals(EResponseStatus.RS_OK, fixture.processor().removeJob(removeRequest));
        }

        @Test
        @DisplayName("ListJobs: reports the registry contents")
        void testListJobs() throws Exception {
            TReqListJobs listRequest = TReqListJobs.newBuilder()
                    .setRequestId(ProtoUtils.toProto(GUID.create()))
                    .build();
            assertTrue(fixture.processor().listJobs(listRequest).isEmpty());

            var jobId = GUID.create();
            TReqProcessBatch seed = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(1)
                    .setJobId(jobId)
                    .setAddJobInfo(true)
                    .createProcessBatch();
            assertEquals(EResponseStatus.RS_OK, fixture.processBatch(seed).getStatus());

            assertEquals(Set.of(jobId), fixture.processor().listJobs(listRequest));

            TReqRemoveJob removeRequest = TReqRemoveJob.newBuilder()
                    .setRequestId(ProtoUtils.toProto(GUID.create()))
                    .setJobId(ProtoUtils.toProto(jobId))
                    .build();
            assertEquals(EResponseStatus.RS_OK, fixture.processor().removeJob(removeRequest));

            assertTrue(fixture.processor().listJobs(listRequest).isEmpty());
        }

        @ParameterizedTest
        @ValueSource(booleans = {true, false})
        @DisplayName("Job handling: with job info or via putJob")
        void testJobHandling(boolean useJobInfo) throws Exception {
            // Given: A new job ID.
            var newJobId = GUID.create();

            if (!useJobInfo) {
                // When using putJob: First put the job.
                TReqPutJob putJobRequest = fixture.createRequestBuilder()
                        .setComputationId(TEST_COMPUTATION_ID)
                        .setJobId(newJobId)
                        .createPutJob();
                CompanionRequestProcessor.PutJobResult putResult = fixture.processor().putJob(putJobRequest);
                assertEquals(EResponseStatus.RS_OK, putResult.getStatus());
            }

            // Given: ProcessBatch request with or without job info.
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .setJobId(newJobId)
                    .setAddJobInfo(useJobInfo)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: Request succeeds.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData()),
                    () -> assertNotNull(result.getResourceStats())
            );
        }
    }

    @Nested
    @DisplayName("Job Spec Validation Tests")
    class JobSpecValidationTests {

        @Test
        @DisplayName("Batch validation: runs for inline and registered jobs before user code")
        void testValidateRequestRunsBeforeUserCode() throws Exception {
            // Given: A computation counting processed messages and a validator recording validated batches.
            var computationId = "validated-computation";
            var processed = new AtomicInteger();
            fixture.registerComputation(Computation.builder()
                    .setComputationId(computationId)
                    .setProcessFunction((RowFunction) (message, output, ctx) -> processed.incrementAndGet())
                    .build());
            var validated = new ArrayList<GUID>();
            var reject = new AtomicBoolean();
            var processor = new CompanionRequestProcessor(
                    new PipelineContextSnapshot(fixture.pipelineContext), fixture.jobContext, new JobSpecValidator() {
                        @Override
                        public void validate(String id, TJobInfo jobInfo) {
                        }

                        @Override
                        public void validateRequest(Job job, TReqProcessBatch request) {
                            validated.add(job.getJobId());
                            if (reject.get()) {
                                throw new IllegalArgumentException("Rejected batch");
                            }
                        }
                    });
            var jobId = GUID.create();
            TReqProcessBatch inline = fixture.createRequestBuilder()
                    .setComputationId(computationId)
                    .setMessageCount(2)
                    .setJobId(jobId)
                    .setAddJobInfo(true)
                    .createProcessBatch();
            TReqProcessBatch registered = fixture.createRequestBuilder()
                    .setComputationId(computationId)
                    .setMessageCount(2)
                    .setJobId(jobId)
                    .setAddJobInfo(false)
                    .createProcessBatch();

            // When: Processing a batch with job info, then one for the registered job.
            assertEquals(EResponseStatus.RS_OK, processor.processBatch(inline).getStatus());
            assertEquals(EResponseStatus.RS_OK, processor.processBatch(registered).getStatus());

            // Then: Both batches are validated and processed.
            assertEquals(List.of(jobId, jobId), validated);
            assertEquals(4, processed.get());

            // When & Then: A rejected batch fails without reaching user code.
            reject.set(true);
            var error = assertThrows(IllegalArgumentException.class, () -> processor.processBatch(registered));
            assertTrue(error.getMessage().contains("Rejected batch"), error.getMessage());
            assertEquals(4, processed.get());
        }
    }

    @Nested
    @DisplayName("State Management Tests")
    class InternalStateManagementTests {

        @Test
        @DisplayName("Internal state: single state processing")
        void testProcessBatchWithInternalState() throws Exception {
            // Given: A request with internal state.
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .addInternalState("test-internal-state", 100)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: The passthrough computation does not modify the state, so only modified states
            // are sent back -- none here.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData()),
                    () -> assertEquals(0, result.getData().getInternalStatesCount()),
                    () -> assertEquals(0, result.getData().getExternalStatesCount())
            );
        }

        @Test
        @DisplayName("External state: single state processing")
        void testProcessBatchWithExternalState() throws Exception {
            // Given: A request with external state.
            var externalStateSchema = fixture.schemaGenerator.createMixedSchema(10);
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .addExternalState("test-external-state", 50, externalStateSchema)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: The passthrough computation does not modify the state, so only modified states
            // are sent back -- none here.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData()),
                    () -> assertEquals(0, result.getData().getInternalStatesCount()),
                    () -> assertEquals(0, result.getData().getExternalStatesCount())
            );
        }

        @Test
        @DisplayName("Multiple states: both internal and external")
        void testProcessBatchWithMultipleStates() throws Exception {
            // Given: A request with multiple states.
            var externalStateSchema = fixture.schemaGenerator.createMixedSchema(10);
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .addInternalState("internal-state-1", 100)
                    .addInternalState("internal-state-2", 200)
                    .addExternalState("external-state-1", 50, externalStateSchema)
                    .addExternalState("external-state-2", 75, externalStateSchema)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: The passthrough computation does not modify any state, so no states are sent
            // back even though several were supplied in the request.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertEquals(0, result.getData().getInternalStatesCount()),
                    () -> assertEquals(0, result.getData().getExternalStatesCount())
            );
        }
    }

    @Nested
    @DisplayName("Schema Variation Tests")
    class SchemaVariationTests {

        @ParameterizedTest
        @ValueSource(strings = {"string", "number", "mixed"})
        @DisplayName("Various schemas: process different column types")
        void testProcessBatchWithVariousSchemas(String schemaType) throws Exception {
            // Given: A request with specified schema type.
            var schema = switch (schemaType) {
                case "string" -> fixture.schemaGenerator.createStringSchema(10);
                case "number" -> fixture.schemaGenerator.createNumberSchema(10);
                case "mixed" -> fixture.schemaGenerator.createMixedSchema(20);
                default -> throw new IllegalArgumentException("Unknown schema type: " + schemaType);
            };

            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .setPayloadSchema(schema)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: Request succeeds.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData())
            );
        }

        @Test
        @DisplayName("Large schema: process many columns")
        void testProcessBatchWithVeryLargeSchema() throws Exception {
            // Given: A request with large schema (1000 columns).
            var largeSchema = fixture.schemaGenerator.createMixedSchema(1000);
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .setPayloadSchema(largeSchema)
                    .createProcessBatch();

            // When: Processing batch
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: Request succeeds
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData())
            );
        }

        @Test
        @DisplayName("Huge schema: exceeds column limit")
        void testProcessBatchHugeSchemaThrows() {
            // Given: A request with huge schema (1024 columns - exceeds limit).
            var largeSchema = fixture.schemaGenerator.createMixedSchema(1024);
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .setPayloadSchema(largeSchema)
                    .createProcessBatch();

            // When & Then: Exception is thrown.
            IllegalStateException exception = assertThrows(
                    IllegalStateException.class,
                    () -> fixture.processBatch(request)
            );
            assertTrue(exception.getMessage().contains("Unsupported number of values"));
        }

        @Test
        @DisplayName("Custom key schema: process with custom keys")
        void testProcessBatchWithCustomKeySchema() throws Exception {
            // Given: A request with custom key schema.
            var customKeySchema = fixture.schemaGenerator.createStringSchema(3);
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .setKeySchema(customKeySchema)
                    .setKeyStringsSize(50)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: Request succeeds.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData())
            );
        }
    }

    @Nested
    @DisplayName("Custom Computation Tests")
    class CustomComputationTests {

        @Test
        @DisplayName("Filtering computation: emit only matching messages")
        void testProcessBatchWithFilteringComputation() throws Exception {
            // Given: A computation that filters messages (every second message).
            String filterComputationId = "filter-computation";
            Computation filterComputation = Computation.builder()
                    .setComputationId(filterComputationId)
                    .setProcessFunction(new RowFunction() {
                        private final AtomicInteger counter = new AtomicInteger(0);

                        @Override
                        public void onMessage(ExtendedMessage message, OutputCollector output, RuntimeContext ctx) {
                            // Filter: only pass every second message
                            if (counter.incrementAndGet() % 2 == 0) {
                                output.addMessage(
                                        Message.builder()
                                                .setStreamId(message.getStreamId())
                                                .setPayload(message.getPayload())
                                                .build()
                                );
                            }
                        }
                    })
                    .build();
            fixture.registerComputation(filterComputation);

            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(filterComputationId)
                    .setMessageCount(10)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: Only half the messages are emitted.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData()),
                    () -> assertEquals(5, result.getData().getOutputCount())
            );
        }
    }

    @Nested
    @DisplayName("Typed Computation Tests")
    class TypedComputationTests {

        @Test
        void testProcessBatchWithTypedComputation() throws Exception {
            // Given: A computation that filters messages (every second message).
            String typedComputationId = "typed-computation";
            fixture.pipelineContext.registerStream(FlowStreams.typed("typed-stream", Mixed2.class));
            fixture.pipelineContext.registerStream(FlowStreams.typed("inputStream-0", Mixed2.class));
            Computation filterComputation = Computation.builder()
                    .setComputationId(typedComputationId)
                    .setProcessFunction(new RowFunction() {
                        private final AtomicInteger counter = new AtomicInteger(0);

                        @Override
                        public void onMessage(ExtendedMessage message, OutputCollector output, RuntimeContext ctx) {
                            // Filter: only pass every second message
                            if (counter.incrementAndGet() % 2 == 0) {
                                var outputPayload = new Mixed2();
                                Mixed2 inputPayload = message.getPayload();
                                outputPayload.hashColumn = inputPayload.hashColumn;
                                outputPayload.strColumn0 = inputPayload.strColumn0;
                                outputPayload.numColumn0 = inputPayload.numColumn0;
                                output.addMessage(
                                        Message.builder()
                                                .setStreamId("typed-stream")
                                                .setPayload(outputPayload)
                                                .build()
                                );
                            }
                        }
                    })
                    .build();
            fixture.registerComputation(filterComputation);

            // When: Processing batch.
            TableSchema mixedSchema = SchemaGenerator.builder().build().createMixedSchema(2);
            SpecGenerator specGenerator = SpecGenerator.builder()
                    .setOutputStreams(List.of(new StreamInfo("typed-stream", mixedSchema, 0L)))
                    .setInputStreams(List.of(new StreamInfo("inputStream-0", mixedSchema, 1L)))
                    .setOutputStreamSchema(mixedSchema)
                    .setInputStreamSchema(mixedSchema)
                    .build();
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(typedComputationId)
                    .setSpecGenerator(specGenerator)
                    .setPayloadSchema(mixedSchema)
                    .setMessageCount(10)
                    .createProcessBatch();
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);
            // Then: Only half the messages are emitted.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData()),
                    () -> assertEquals(5, result.getData().getOutputCount())
            );
        }

        @Entity
        static class Mixed2 {
            long hashColumn;
            String strColumn0;
            long numColumn0;
        }
    }

    @Nested
    @DisplayName("Resource Tracking Tests")
    class ResourceTrackingTests {

        @Test
        @DisplayName("ProcessBatch: tracks resource usage")
        void testProcessBatchResourceStatsTracking() throws Exception {
            // Given: A request with substantial payload.
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(100)
                    .setValueStringsSize(500)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: Resource stats are tracked.
            assertAll(
                    () -> assertNotNull(result.getResourceStats()),
                    () -> assertTrue(result.getResourceStats().getAllocatedBytes().toBytes() > 0,
                            "Should allocate memory for processing"),
                    () -> assertTrue(result.getResourceStats().getCpuTime().toNanos() >= 0,
                            "CPU time should be non-negative")
            );
        }

    }

    @Nested
    @DisplayName("Companion Resource Tests")
    class CompanionResourceTests {

        private static final GUID INCARNATION = GUID.valueOf("1-2-3-4");
        private static final String RESOURCE_COMPUTATION_ID = "resource-computation";
        private static final String RESOURCE_ID = "r";
        private static final String RESOURCE_ALIAS = "view";

        private final AtomicReference<FlowResource> seenResource = new AtomicReference<>();

        /**
         * Registers a resource class and a computation reading the resource by alias, then builds
         * the processor.
         */
        private CompanionRequestProcessor setUpProcessor() {
            fixture.pipelineContext.registerResourceClass("TestResource", TestResource::new);
            fixture.registerComputation(Computation.builder()
                    .setComputationId(RESOURCE_COMPUTATION_ID)
                    .setProcessFunction((RowFunction) (message, output, ctx) ->
                            seenResource.set(ctx.getResource(RESOURCE_ALIAS)))
                    .build());
            return fixture.processor();
        }

        private ByteString initArg() {
            return initArg(0, List.of());
        }

        private ByteString initArg(long generation, List<String> dependencies) {
            var refs = YTree.builder().beginList();
            for (String id : dependencies) {
                refs.beginMap()
                        .key("resource_id").value(id)
                        .key("incarnation_id").value(INCARNATION.toString())
                        .key("configuration_generation").value(0)
                        .endMap();
            }
            return YsonUtils.protoFromYTree(YTree.builder().beginMap()
                    .key("spec").beginMap()
                    .key("resource_class_name").value("WorkerProxy")
                    .key("parameters").beginMap()
                    .key("companion_resource_class").value("TestResource")
                    .endMap()
                    .endMap()
                    .key("dynamic_spec").beginMap()
                    .key("parameters").beginMap().endMap()
                    .endMap()
                    .key("incarnation_id").value(INCARNATION.toString())
                    .key("incarnation_generation").value(1)
                    .key("configuration_generation").value(generation)
                    .key("dependencies").value(refs.endList().build())
                    .endMap().build());
        }

        private TReqProcessBatch resourceRequest(long configurationGeneration) {
            return fixture.createRequestBuilder()
                    .setComputationId(RESOURCE_COMPUTATION_ID)
                    .setMessageCount(1)
                    .addCompanionResource(RESOURCE_ID, INCARNATION, configurationGeneration, RESOURCE_ALIAS)
                    .createProcessBatch();
        }

        @Test
        @DisplayName("Uninitialized resource: batch is rejected in-band")
        void testUninitializedResourceRejectsBatchInBand() throws Exception {
            var processor = setUpProcessor();

            var result = processor.processBatch(resourceRequest(0));

            assertEquals(EResponseStatus.RS_RESOURCE_NOT_INITIALIZED, result.getStatus());
        }

        @Test
        void typedLoadFailureRejectsBatchUntilSuccessfulRetry() throws Exception {
            var attempts = new AtomicInteger();
            var computationCalls = new AtomicInteger();
            class RetriableResource implements FlowResource {
                private int unloadCount;

                @Override
                public void load(ResourceContext context) throws ResourceLoadException {
                    if (attempts.getAndIncrement() == 0) {
                        throw new ResourceLoadException("Pool initialization failed");
                    }
                }

                @Override
                public void unload() {
                    ++unloadCount;
                }
            }
            var instances = new ArrayList<RetriableResource>();
            fixture.pipelineContext.registerResourceClass("TestResource", () -> {
                var resource = new RetriableResource();
                instances.add(resource);
                return resource;
            });
            fixture.registerComputation(Computation.builder()
                    .setComputationId(RESOURCE_COMPUTATION_ID)
                    .setProcessFunction((RowFunction) (message, output, ctx) -> {
                        computationCalls.incrementAndGet();
                        seenResource.set(ctx.getResource(RESOURCE_ALIAS));
                    }).build());
            var processor = fixture.processor();
            var store = processor.getResourceStore();
            try {
                var failed = store.execute(RESOURCE_ID, EResourceCommand.RC_INIT_VALUE, initArg());
                assertEquals(EResourceExecuteStatus.RES_ERROR, failed.status());
                assertTrue(failed.errorMessage().contains("Pool initialization failed"));
                var partial = instances.get(0);
                assertEquals(1, partial.unloadCount);
                assertEquals(EResponseStatus.RS_RESOURCE_NOT_INITIALIZED,
                        processor.processBatch(resourceRequest(0)).getStatus());
                assertEquals(0, computationCalls.get());

                assertEquals(EResourceExecuteStatus.RES_OK,
                        store.execute(RESOURCE_ID, EResourceCommand.RC_INIT_VALUE, initArg()).status());
                assertEquals(EResponseStatus.RS_OK, processor.processBatch(resourceRequest(0)).getStatus());
                var loaded = instances.get(1);
                assertNotSame(partial, loaded);
                assertSame(loaded, seenResource.get());
                assertEquals(1, computationCalls.get());
                assertEquals(0, loaded.unloadCount);
                assertTrue(store.shutdown());
                assertEquals(1, partial.unloadCount);
                assertEquals(1, loaded.unloadCount);
            } finally {
                store.shutdown();
            }
        }

        @Test
        @DisplayName("Initialized resource: visible to user code by alias")
        void testInitializedResourceIsVisibleToUserCode() throws Exception {
            var processor = setUpProcessor();
            var outcome = processor.getResourceStore()
                    .execute(RESOURCE_ID, EResourceCommand.RC_INIT_VALUE, initArg());
            assertEquals(EResourceExecuteStatus.RES_OK, outcome.status());

            var result = processor.processBatch(resourceRequest(0));

            assertEquals(EResponseStatus.RS_OK, result.getStatus());
            var lease = processor.getResourceStore().acquire(List.of(
                    new CompanionResourceInstanceReference(RESOURCE_ID, INCARNATION, 0, RESOURCE_ALIAS)));
            assertNotNull(lease);
            try {
                assertSame(lease.resources().get(RESOURCE_ALIAS), seenResource.get());
            } finally {
                lease.release();
            }
        }

        @Test
        @DisplayName("Resource retired mid-batch: the running batch keeps a usable instance")
        void testResourceRetiredMidBatchStaysUsable() throws Exception {
            var retiringComputationId = "resource-retiring-computation";
            var processorRef = new AtomicReference<CompanionRequestProcessor>();
            var unloadedDuringBatch = new AtomicBoolean(true);
            fixture.pipelineContext.registerResourceClass("TestResource", TestResource::new);
            fixture.registerComputation(Computation.builder()
                    .setComputationId(retiringComputationId)
                    .setProcessFunction((RowFunction) (message, output, ctx) -> {
                        var resource = (TestResource) ctx.getResource(RESOURCE_ALIAS);
                        // Retire the resource while this very batch is running.
                        processorRef.get().getResourceStore().execute(
                                RESOURCE_ID, EResourceCommand.RC_UNLOAD_VALUE, unloadArg());
                        seenResource.set(resource);
                        unloadedDuringBatch.set(resource.unloaded);
                    })
                    .build());
            var processor = fixture.processor();
            processorRef.set(processor);
            assertEquals(
                    EResourceExecuteStatus.RES_OK,
                    processor.getResourceStore()
                            .execute(RESOURCE_ID, EResourceCommand.RC_INIT_VALUE, initArg()).status());

            var request = fixture.createRequestBuilder()
                    .setComputationId(retiringComputationId)
                    .setMessageCount(1)
                    .addCompanionResource(RESOURCE_ID, INCARNATION, 0, RESOURCE_ALIAS)
                    .createProcessBatch();
            var result = processor.processBatch(request);

            assertEquals(EResponseStatus.RS_OK, result.getStatus());
            var resource = (TestResource) seenResource.get();
            assertNotNull(resource);
            // The lease held the instance for the whole batch; the hook ran once it was released.
            assertFalse(unloadedDuringBatch.get());
            assertTrue(resource.unloaded);
        }

        @Test
        void batchWaitsForSameGenerationRecoveryOfTheFullChain() throws Exception {
            var processor = setUpProcessor();
            var store = processor.getResourceStore();
            var request = fixture.createRequestBuilder()
                    .setComputationId(RESOURCE_COMPUTATION_ID)
                    .setMessageCount(1)
                    .addCompanionResource(RESOURCE_ID, INCARNATION, 0, RESOURCE_ALIAS)
                    .addCompanionResource("middle", INCARNATION, 0, null)
                    .addCompanionResource("leaf", INCARNATION, 0, null)
                    .createProcessBatch();
            var middle = initArg(0, List.of("leaf"));
            var root = initArg(0, List.of("middle"));
            int init = EResourceCommand.RC_INIT_VALUE;
            assertEquals(EResourceExecuteStatus.RES_OK, store.execute("leaf", init, initArg()).status());
            assertEquals(EResourceExecuteStatus.RES_OK, store.execute("middle", init, middle).status());
            assertEquals(EResourceExecuteStatus.RES_OK, store.execute(RESOURCE_ID, init, root).status());
            assertEquals(EResourceExecuteStatus.RES_ERROR, store.execute("leaf", init, initArg(1, List.of())).status());

            assertEquals(EResourceExecuteStatus.RES_OK, store.execute("leaf", init, initArg()).status());
            assertEquals(EResponseStatus.RS_RESOURCE_NOT_INITIALIZED, processor.processBatch(request).getStatus());
            assertEquals(EResourceExecuteStatus.RES_OK, store.execute("middle", init, middle).status());
            assertEquals(EResponseStatus.RS_RESOURCE_NOT_INITIALIZED, processor.processBatch(request).getStatus());
            assertNull(seenResource.get());
            assertEquals(EResourceExecuteStatus.RES_OK, store.execute(RESOURCE_ID, init, root).status());
            assertEquals(EResponseStatus.RS_OK, processor.processBatch(request).getStatus());
            assertNotNull(seenResource.get());
            assertTrue(store.shutdown());
        }

        @Test
        @DisplayName("Stale reference: batch is rejected in-band")
        void testStaleReferenceRejectsBatchInBand() throws Exception {
            var processor = setUpProcessor();
            var outcome = processor.getResourceStore()
                    .execute(RESOURCE_ID, EResourceCommand.RC_INIT_VALUE, initArg());
            assertEquals(EResourceExecuteStatus.RES_OK, outcome.status());

            var result = processor.processBatch(resourceRequest(3));

            assertEquals(EResponseStatus.RS_RESOURCE_NOT_INITIALIZED, result.getStatus());
        }

        @Test
        void injectedStoreIsUsedAndFatalLeaseCleanupIsNotHiddenByBatchFailure() {
            var fatal = new OutOfMemoryError("unload, simulated");
            var batchFailure = new IllegalArgumentException("batch failed");
            var resource = new FlowResource() {
                @Override
                public void load(ResourceContext context) {
                }

                @Override
                public void unload() {
                    throw fatal;
                }
            };
            var store = new ResourceStore(Map.of("TestResource", () -> resource));
            fixture.registerComputation(Computation.builder()
                    .setComputationId(RESOURCE_COMPUTATION_ID)
                    .setProcessFunction((RowFunction) (message, output, ctx) -> {
                        assertSame(resource, ctx.getResource(RESOURCE_ALIAS));
                        assertFalse(store.shutdown());
                        throw batchFailure;
                    }).build());
            var processor = new CompanionRequestProcessor(
                    new PipelineContextSnapshot(fixture.pipelineContext), new JobContext(), store);
            assertSame(store, processor.getResourceStore());
            assertEquals(EResourceExecuteStatus.RES_OK,
                    store.execute(RESOURCE_ID, EResourceCommand.RC_INIT_VALUE, initArg()).status());
            assertSame(fatal, assertThrows(OutOfMemoryError.class,
                    () -> processor.processBatch(resourceRequest(0))));
            assertSame(batchFailure, fatal.getSuppressed()[0]);
            assertTrue(store.shutdown());
        }

        private ByteString unloadArg() {
            return YsonUtils.protoFromYTree(YTree.builder().beginMap()
                    .key("incarnation_id").value(INCARNATION.toString())
                    .endMap().build());
        }

        static class TestResource implements FlowResource {
            volatile boolean unloaded;

            @Override
            public void load(ResourceContext context) {
            }

            @Override
            public void reconfigure(ResourceContext context) {
                throw new IllegalStateException("reconfigure failed");
            }

            @Override
            public void unload() {
                unloaded = true;
            }
        }
    }

    @Nested
    @DisplayName("CompanionInfo Tests")
    class CompanionInfoTests {

        @Test
        @DisplayName("Basic info: retrieve companion information")
        void testGetCompanionInfoSuccess() {
            // When: Getting companion info.
            CompanionRequestProcessor.CompanionInfoResult result = fixture.getCompanionInfo();

            // Then: Info is returned successfully.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getPayload()),
                    () -> assertNotNull(result.getPayload().toString())
            );
        }

        @Test
        @DisplayName("With computations: info includes registered computations")
        void testGetCompanionInfoWithRegisteredComputations() {
            // Given: Additional registered computations.
            fixture.registerComputation(passthroughComputation("computation-1"));
            fixture.registerComputation(passthroughComputation("computation-2"));
            fixture.registerComputation(passthroughSourceComputation("source-computation-1"));

            // When: Getting companion info.
            CompanionRequestProcessor.CompanionInfoResult result = fixture.getCompanionInfo();

            // Then: Info includes computation details.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getPayload()),
                    () -> {
                        String payloadString = result.getPayload().toString();
                        assertTrue(payloadString.contains("computation-1") || payloadString.contains("computations"));
                    }
            );
        }
    }

    @Nested
    @DisplayName("Edge Cases and Error Handling")
    class EdgeCaseTests {

        @Test
        @DisplayName("Constructor: null pipeline context throws")
        void testConstructorNullPipelineContext() {
            // When & Then: Null pipeline context throws.
            assertThrows(
                    NullPointerException.class,
                    () -> new CompanionRequestProcessor(null, fixture.jobContext)
            );
        }

        @Test
        @DisplayName("Constructor: null job context throws")
        void testConstructorNullJobContext() {
            // When & Then: Null job context throws.
            assertThrows(
                    NullPointerException.class,
                    () -> new CompanionRequestProcessor(new PipelineContextSnapshot(fixture.pipelineContext), null)
            );
        }

        @Test
        @DisplayName("Idempotency: consecutive calls produce consistent results")
        void testIdempotency() throws Exception {
            // Given: Same processBatch request processed multiple times.
            TReqProcessBatch batchRequest = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .createProcessBatch();

            // When: Processing multiple batches consecutively.
            CompanionRequestProcessor.ProcessBatchResult batchResult1 = fixture.processBatch(batchRequest);
            CompanionRequestProcessor.ProcessBatchResult batchResult2 = fixture.processBatch(batchRequest);

            // Then: All operations are idempotent.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, batchResult1.getStatus()),
                    () -> assertEquals(EResponseStatus.RS_OK, batchResult2.getStatus()),
                    () -> assertEquals(batchResult1.getData(), batchResult2.getData())
            );
        }

        @Test
        @DisplayName("Edge cases: small strings and result structure")
        void testEdgeCases() throws Exception {
            // Given: A request with very small strings.
            TReqProcessBatch request = fixture.createRequestBuilder()
                    .setComputationId(TEST_COMPUTATION_ID)
                    .setMessageCount(10)
                    .setValueStringsSize(1)
                    .setKeyStringsSize(1)
                    .createProcessBatch();

            // When: Processing batch.
            CompanionRequestProcessor.ProcessBatchResult result = fixture.processBatch(request);

            // Then: Request succeeds and all result components are present.
            assertAll(
                    () -> assertEquals(EResponseStatus.RS_OK, result.getStatus()),
                    () -> assertNotNull(result.getData()),
                    () -> assertNotNull(result.getResourceStats()),
                    () -> assertNotNull(result.getResourceStats().getAllocatedBytes()),
                    () -> assertNotNull(result.getResourceStats().getCpuTime())
            );
        }
    }
}
