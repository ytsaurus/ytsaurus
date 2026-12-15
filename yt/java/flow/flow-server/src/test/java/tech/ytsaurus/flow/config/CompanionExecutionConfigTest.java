package tech.ytsaurus.flow.config;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CompanionExecutionConfigTest {

    private static EnvironmentReader companionEnv(FlowRunMode mode, String companionConfigYson) {
        EnvironmentReader reader = Mockito.mock(EnvironmentReader.class);
        Mockito.when(reader.getVarOptional(Mockito.anyString())).thenReturn(Optional.empty());
        Mockito.when(reader.getVarOptional(EnvironmentReader.ENV_VAR_FLOW_MODE))
                .thenReturn(Optional.of(mode.name()));
        Mockito.when(reader.getVarOptional(CompanionExecutionConfig.ENV_VAR_COMPANION_CONFIG))
                .thenReturn(Optional.of(companionConfigYson));
        return reader;
    }

    @Test
    public void parsesAllFieldsFromCompanionConfigYson() throws IOException {
        String yson = loadResource("/companion_config.yson");

        CompanionExecutionConfig config = CompanionExecutionConfig.fromYTreeText(yson);

        assertEquals(8080, config.port());
        assertEquals(8081, config.monitoringPort());
        assertEquals("test_cluster", config.clusterUrl());
        assertEquals("//some/yt/path/pipeline", config.pipelinePath());
    }

    @Test
    public void companionConfigYsonRoundTripsThroughSerializer() {
        CompanionExecutionConfig original = CompanionExecutionConfig.builder()
                .port(12345)
                .monitoringPort(54321)
                .clusterUrl("cluster-x")
                .pipelinePath("//x/y/z")
                .build();

        CompanionExecutionConfig parsed = CompanionExecutionConfig.fromYTreeText(original.toYTreeText());

        assertEquals(original, parsed);
    }

    @Test
    public void companionConfigUsesDefaultsForMissingFields() {
        CompanionExecutionConfig config = CompanionExecutionConfig.fromYTreeText("{\"port\" = 9999}");

        assertEquals(9999, config.port());
        assertEquals(0, config.monitoringPort());
        assertEquals("", config.clusterUrl());
        assertEquals("", config.pipelinePath());
    }

    // Keep companion configs forward-compatible across SDK versions.
    @Test
    public void companionConfigIgnoresUnknownFields() {
        CompanionExecutionConfig config = CompanionExecutionConfig.fromYTreeText(
                "{\"port\" = 9999; \"monitoring\" = {\"grid_step\" = 5000}; \"future_field\" = 1}");

        assertEquals(9999, config.port());
        assertEquals(0, config.monitoringPort());
    }

    @Test
    public void companionConfigRejectsNonMapYson() {
        assertThrows(IllegalArgumentException.class,
                () -> CompanionExecutionConfig.fromYTreeText("[1; 2; 3]"));
    }

    @Test
    public void fromEnvironmentExposesAllCompanionConfigFields() throws IOException {
        String yson = loadResource("/companion_config.yson");
        EnvironmentReader reader = companionEnv(FlowRunMode.Worker, yson);

        CompanionExecutionConfig config = CompanionExecutionConfig.fromEnvironment(reader);

        assertEquals(8080, config.port());
        assertEquals("test_cluster", config.clusterUrl());
        assertEquals("//some/yt/path/pipeline", config.pipelinePath());
    }

    @Test
    public void fromEnvironmentAcceptsControllerMode() throws IOException {
        String yson = loadResource("/companion_config.yson");
        assertEquals(CompanionExecutionConfig.fromYTreeText(yson),
                CompanionExecutionConfig.fromEnvironment(companionEnv(FlowRunMode.Controller, yson)));
    }

    @Test
    public void exceptionOnMissingCompanionConfigEnvVar() {
        EnvironmentReader reader = Mockito.mock(EnvironmentReader.class);
        Mockito.when(reader.getVarOptional(Mockito.anyString())).thenReturn(Optional.empty());
        Mockito.when(reader.getVarOptional(EnvironmentReader.ENV_VAR_FLOW_MODE))
                .thenReturn(Optional.of("Worker"));

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> CompanionExecutionConfig.fromEnvironment(reader));
        assertTrue(
                ex.getMessage().contains(CompanionExecutionConfig.ENV_VAR_COMPANION_CONFIG),
                "Exception message should name the missing env var");
    }

    @Test
    public void exceptionOnUnknownFlowMode() {
        EnvironmentReader reader = Mockito.mock(EnvironmentReader.class);
        Mockito.when(reader.getVarOptional(Mockito.anyString())).thenReturn(Optional.empty());
        Mockito.when(reader.getVarOptional(EnvironmentReader.ENV_VAR_FLOW_MODE))
                .thenReturn(Optional.of("runner"));

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> CompanionExecutionConfig.fromEnvironment(reader));
        assertTrue(
                ex.getMessage().contains("unknown value"),
                "Exception message should mention the wrong-mode reason, got: " + ex.getMessage());
    }

    @Test
    public void exceptionOnMissingFlowMode() {
        EnvironmentReader reader = Mockito.mock(EnvironmentReader.class);
        Mockito.when(reader.getVarOptional(Mockito.anyString())).thenReturn(Optional.empty());

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> CompanionExecutionConfig.fromEnvironment(reader));
        assertTrue(
                ex.getMessage().contains(EnvironmentReader.ENV_VAR_FLOW_MODE),
                "Exception message should name the missing env var, got: " + ex.getMessage());
    }

    @Test
    public void withPortReturnsCopyWithReplacedPort() {
        CompanionExecutionConfig original = CompanionExecutionConfig.builder()
                .port(1000)
                .monitoringPort(2000)
                .clusterUrl("c")
                .pipelinePath("p")
                .build();

        CompanionExecutionConfig patched = original.withPort(5000);

        assertEquals(1000, original.port(), "original must be unchanged");
        assertEquals(5000, patched.port());
        // Other fields preserved.
        assertEquals(2000, patched.monitoringPort());
        assertEquals("c", patched.clusterUrl());
        assertEquals("p", patched.pipelinePath());
    }

    private static String loadResource(String path) throws IOException {
        try (InputStream in = CompanionExecutionConfigTest.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IOException("Resource not found: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
