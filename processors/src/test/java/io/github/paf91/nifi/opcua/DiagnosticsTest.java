/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.*;

import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.processor.*;
import org.apache.nifi.util.TestRunner;
import org.eclipse.milo.opcua.stack.core.types.builtin.*;
import org.eclipse.milo.opcua.stack.core.types.enumerated.*;
import org.eclipse.milo.opcua.stack.core.types.structured.*;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.concurrent.atomic.*;
import java.util.function.Consumer;

class DiagnosticsTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(ServerCertificateValidation.class)
    void verificationUsesTheConfiguredServerValidation(ServerCertificateValidation mode) {
        AtomicReference<OpcSettings> captured = new AtomicReference<>();
        ConsumeOPCUA processor =
                new ConsumeOPCUA() {
                    @Override
                    protected AutoCloseable verifyConnection(
                            OpcSettings settings,
                            ConnectionAttempt attempt,
                            ConnectionDiagnostics report) {
                        captured.set(settings);
                        report.serverCertificateValidation(settings.serverCertificateValidation());
                        return () -> {};
                    }
                };
        TestRunner runner = ProcessorTest.configured(processor);
        runner.setProperty(ConsumeOPCUA.SERVER_CERTIFICATE_VALIDATION, mode.value());
        ConfigVerificationResult result =
                processor.verify(runner.getProcessContext(), null, Collections.emptyMap()).get(0);
        assertEquals(ConfigVerificationResult.Outcome.SUCCESSFUL, result.getOutcome());
        assertEquals(mode, captured.get().serverCertificateValidation());
        assertTrue(result.getExplanation().contains("serverCertificateValidation=" + mode.value()));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"None, None", "invalid, unavailable"})
    void verificationReportsConfigurationFailuresBeforeConnecting(String mode, String expected) {
        ConsumeOPCUA processor = new ConsumeOPCUA();
        TestRunner runner = ProcessorTest.configured(processor);
        runner.removeProperty("DemoSwitch");
        runner.setProperty(ConsumeOPCUA.SERVER_CERTIFICATE_VALIDATION, mode);
        ConfigVerificationResult result =
                processor.verify(runner.getProcessContext(), null, Collections.emptyMap()).get(0);
        assertEquals(ConfigVerificationResult.Outcome.FAILED, result.getOutcome());
        String text = result.getExplanation();
        String header =
                "Verification failed. Stage = Configuration. Server Certificate Validation = ";
        assertTrue(text.startsWith(header + expected + "."), text);
        assertTrue(text.contains("at least one NodeId"), text);
    }

    @Test
    void quietSubscriptionKeepAliveDoesNotPretendToBeAFreshValue() {
        ConnectionDiagnostics report = new ConnectionDiagnostics();
        assertFalse(report.sessionActive(new NodeId(1, "one")));
        report.keepAlive();
        assertNotNull(report.snapshot().get("lastKeepAliveReceivedAt"));
        assertNull(report.snapshot().get("lastNotificationReceivedAt"));
        report.notification(
                new DataValue(new Variant("must-not-appear"), StatusCode.GOOD, null, null));
        String goodTime = (String) report.snapshot().get("lastGoodValueReceivedAt");
        assertNotNull(goodTime);
        report.notification(new DataValue(new Variant(123), StatusCode.BAD, null, null));
        assertEquals(goodTime, report.snapshot().get("lastGoodValueReceivedAt"));
        assertEquals(2L, report.snapshot().get("notificationsReceived"));
        assertFalse(report.snapshot().toString().contains("must-not-appear"));
        report.sessionInactive();
        assertEquals(false, report.snapshot().get("sessionActive"));
        assertFalse(report.sessionActive(new NodeId(1, "one")));
        assertTrue(report.sessionActive(new NodeId(1, "two")));
        assertEquals(3, report.snapshot().get("sessionActivations"));
        assertEquals(true, report.snapshot().get("settingsMayBeStale"));
    }

    @Test
    void reportsNotificationGapsOnceAndIgnoresLateCallbacks() {
        ConsumeOPCUA processor = new ProcessorTest.OfflineProcessor();
        TestRunner runner = ProcessorTest.configured(processor);
        ConnectionAttempt generation = new ConnectionAttempt();
        try {
            runner.run(1, false, true);
            processor.recordDataLoss(generation);
            processor.recordDataLoss(generation);
            generation.cancel();
            processor.recordDataLoss(generation);

            runner.run(1, false, false);
            assertEquals(1, runner.getLogger().getErrorMessages().size());
            String message = runner.getLogger().getErrorMessages().get(0).toString();
            assertTrue(message.contains("OPC UA client detected gaps in notifications"), message);
            assertTrue(message.contains("loss events = 2"), message);
            assertFalse(message.contains("server"), message);
            String counter = "OPC UA server data loss events";
            assertEquals(Long.valueOf(2), runner.getCounterValue(counter));

            runner.run(1, false, false);
            assertEquals(1, runner.getLogger().getErrorMessages().size());
            assertEquals(Long.valueOf(2), runner.getCounterValue(counter));
            assertEquals(
                    2L,
                    processor
                            .diagnosticSnapshot(runner.getProcessContext())
                            .get("serverDataLossEvents"));
        } finally {
            runner.shutdown();
        }
    }

    @Test
    void countsOnlyDataValueQueueOverflowBeforeADropAndKeepsStatusRouting() throws Exception {
        ConsumeOPCUA p = new ProcessorTest.OfflineProcessor();
        TestRunner r = ProcessorTest.configured(p);
        r.setProperty(ConsumeOPCUA.QUALITY_ROUTING, "true");
        r.setProperty(ConsumeOPCUA.BUFFER, "8");
        r.setProperty(ConsumeOPCUA.DIAGNOSTICS_INTERVAL, "3600");
        p.start(r.getProcessContext());
        try {
            StatusCode[] status = {
                new StatusCode(0x0080L),
                new StatusCode(0x0400L),
                new StatusCode(0x0880L),
                new StatusCode(0x0C80L),
                null,
                new StatusCode(0x4480L),
                new StatusCode(0x40000480L),
                new StatusCode(0x80000480L),
                new StatusCode(0x0480L)
            };
            for (int i = 0; i < status.length; i++) {
                p.acceptForTest(
                        ByteLimitsTest.TAG, new DataValue(new Variant(i), status[i], null, null));
                assertEquals(
                        (long) Math.max(0, i - 4),
                        p.diagnosticSnapshot(r.getProcessContext())
                                .get("serverQueueOverflowNotifications"),
                        "status " + status[i]);
            }
            r.run(1, false, false);
            assertEquals(
                    Arrays.asList(0, 1, 2, 3, 5),
                    OutputOptionsTest.values(r, ConsumeOPCUA.SUCCESS));
            assertEquals(Arrays.asList(4, 6), OutputOptionsTest.values(r, ConsumeOPCUA.UNCERTAIN));
            assertEquals(
                    Collections.singletonList(7), OutputOptionsTest.values(r, ConsumeOPCUA.BAD));
            r.assertTransferCount(ConsumeOPCUA.DIAGNOSTICS, 1);
            JsonNode health =
                    JSON.readTree(
                            r.getContentAsByteArray(
                                    r.getFlowFilesForRelationship(ConsumeOPCUA.DIAGNOSTICS)
                                            .get(0)));
            assertEquals(4L, health.get("serverQueueOverflowNotifications").longValue());
            assertEquals(0L, health.get("serverDataLossEvents").longValue());
            assertEquals(1L, health.get("notificationsDropped").longValue());
            assertEquals(
                    4L,
                    p.diagnosticSnapshot(r.getProcessContext())
                            .get("serverQueueOverflowNotifications"));
        } finally {
            p.stop();
        }
    }

    @Test
    void sessionInitializationDistinguishesReactivationWithoutCountingAnotherActivation() {
        ConnectionDiagnostics report = new ConnectionDiagnostics();
        assertFalse(report.recordSessionId(new NodeId(1, "first")));
        assertFalse(report.sessionActive(new NodeId(1, "first")));
        report.sessionInactive();
        assertFalse(report.recordSessionId(new NodeId(1, "first")));
        assertEquals(false, report.snapshot().get("settingsMayBeStale"));
        assertTrue(report.recordSessionId(new NodeId(1, "replacement")));
        assertEquals(true, report.snapshot().get("settingsMayBeStale"));
        assertEquals(false, report.snapshot().get("sessionActive"));
        assertEquals(1, report.snapshot().get("sessionActivations"));
    }

    @Test
    void boundsMetadataAndRemovesEndpointCredentialsBeforeRendering() {
        ConnectionDiagnostics report =
                new ConnectionDiagnostics(value -> value.replace("very\nsecret", "[redacted]"));
        EndpointDescription endpoint =
                new EndpointDescription(
                        "opc.tcp://name:password@localhost:4840/path?token=hidden#fragment",
                        null,
                        ByteString.NULL_VALUE,
                        MessageSecurityMode.None,
                        "policy",
                        new UserTokenPolicy[0],
                        "transport",
                        null);
        report.endpoints(Collections.nCopies(100, endpoint));
        report.selected(endpoint);
        report.namespaces(new String[200]);
        TagDefinition tag =
                TagDefinition.parse(
                        String.join("", Collections.nCopies(505, "a")) + "very\nsecret",
                        "ns=2;s=x",
                        100,
                        10);
        for (int i = 0; i < 200; i++) report.item(tag, 500, 1);
        Map<String, Object> snapshot = report.snapshot();
        assertEquals(50, ((List<?>) snapshot.get("advertisedEndpoints")).size());
        assertEquals(128, ((List<?>) snapshot.get("namespaces")).size());
        assertEquals(100, ((List<?>) snapshot.get("monitoredItems")).size());
        assertEquals(true, snapshot.get("itemDetailsTruncated"));
        String text = snapshot.toString();
        for (String secret :
                Arrays.asList("name:", "password", "hidden", "fragment", "very", "secret"))
            assertFalse(text.contains(secret), secret);
        assertTrue(text.contains("opc.tcp://localhost:4840/path"));
    }

    @Test
    void verificationClosesItsOwnConnectionWithoutChangingDeliveryState() throws Exception {
        AtomicBoolean closed = new AtomicBoolean();
        AtomicReference<ConnectionAttempt> attempt = new AtomicReference<>();
        ConsumeOPCUA processor =
                new ProcessorTest.OfflineProcessor() {
                    @Override
                    protected AutoCloseable verifyConnection(
                            OpcSettings settings,
                            ConnectionAttempt generation,
                            ConnectionDiagnostics report) {
                        attempt.set(generation);
                        report.sessionActive(new NodeId(1, "verify"));
                        report.stage("Subscribed");
                        return () -> closed.set(true);
                    }
                };
        TestRunner r = ProcessorTest.configured(processor);
        processor.start(r.getProcessContext());
        try {
            processor.acceptForTest(ByteLimitsTest.TAG, new DataValue(new Variant(21)));
            List<ConfigVerificationResult> result =
                    processor.verify(r.getProcessContext(), null, Collections.emptyMap());
            assertEquals(ConfigVerificationResult.Outcome.SUCCESSFUL, result.get(0).getOutcome());
            assertTrue(closed.get());
            assertThrows(Exception.class, () -> attempt.get().check());
            assertEquals(
                    0L,
                    processor.diagnosticSnapshot(r.getProcessContext()).get("connectionAttempts"));
            r.run(1, false, false);
            r.assertTransferCount(ConsumeOPCUA.SUCCESS, 1);
            r.assertTransferCount(ConsumeOPCUA.DIAGNOSTICS, 0);
        } finally {
            processor.stop();
        }
    }

    @Test
    void verificationRedactsSecretsBeforeNormalizingOrTruncatingMetadata() {
        ConsumeOPCUA p =
                new ConsumeOPCUA() {
                    @Override
                    protected AutoCloseable verifyConnection(
                            OpcSettings settings,
                            ConnectionAttempt generation,
                            ConnectionDiagnostics report)
                            throws Exception {
                        report.namespaces(
                                new String[] {
                                    String.join("", Collections.nCopies(505, "a"))
                                            + "private\npassword"
                                });
                        throw new IllegalArgumentException(
                                "server says private\npassword and private");
                    }
                };
        TestRunner r = ProcessorTest.configured(p);
        r.setProperty(ConsumeOPCUA.PASSWORD, "private\npassword");
        r.setProperty(ConsumeOPCUA.KEY_PASSWORD, "private");
        ConfigVerificationResult result =
                p.verify(r.getProcessContext(), null, Collections.emptyMap()).get(0);
        assertEquals(ConfigVerificationResult.Outcome.FAILED, result.getOutcome());
        assertFalse(result.getExplanation().contains("private"));
        assertFalse(result.getExplanation().contains("password"));
        assertFalse(result.getExplanation().contains("\n"));
        assertTrue(result.getExplanation().contains("[redacted]"));
    }

    @Test
    void diagnosticCommitFailureRetriesReportAndDataTogether() throws Exception {
        ProcessorTest.OfflineProcessor p = new ProcessorTest.OfflineProcessor();
        TestRunner r = ProcessorTest.configured(p);
        r.setProperty(ConsumeOPCUA.DIAGNOSTICS_INTERVAL, "3600");
        p.start(r.getProcessContext());
        try {
            Map<?, ?> empty = (Map<?, ?>) p.diagnosticSnapshot(r.getProcessContext()).get("buffer");
            assertTrue(empty.containsKey("oldestQueuedAgeMs"));
            assertNull(empty.get("oldestQueuedAgeMs"));
            p.acceptForTest(
                    ByteLimitsTest.TAG,
                    new DataValue(new Variant("measurement-must-not-appear-in-health")));
            Thread.sleep(20);
            long age =
                    ((Number)
                                    ((Map<?, ?>)
                                                    p.diagnosticSnapshot(r.getProcessContext())
                                                            .get("buffer"))
                                            .get("oldestQueuedAgeMs"))
                            .longValue();
            assertTrue(age >= 20);
            ProcessSession failed = spy(r.getProcessSessionFactory().createSession());
            AtomicReference<Consumer<Throwable>> failure = new AtomicReference<>();
            doAnswer(
                            call -> {
                                failure.set(call.getArgument(1));
                                return null;
                            })
                    .when(failed)
                    .commitAsync(any(Runnable.class), any());
            p.onTrigger(r.getProcessContext(), failed);
            ProcessSession waiting = spy(r.getProcessSessionFactory().createSession());
            p.onTrigger(r.getProcessContext(), waiting);
            verify(waiting, never()).create();
            failed.rollback();
            failure.get().accept(new IllegalStateException("failed"));
            r.run(2, false, false);
            r.assertTransferCount(ConsumeOPCUA.SUCCESS, 1);
            r.assertTransferCount(ConsumeOPCUA.DIAGNOSTICS, 1);
            byte[] content =
                    r.getContentAsByteArray(
                            r.getFlowFilesForRelationship(ConsumeOPCUA.DIAGNOSTICS).get(0));
            JsonNode health = JSON.readTree(content);
            assertEquals(
                    1, health.get("buffer").get("records").asInt()); // snapshot before data commit
            assertTrue(health.get("buffer").get("reserved").asBoolean());
            assertTrue(health.get("buffer").get("oldestQueuedAgeMs").asLong() >= age);
            assertNull(
                    ((Map<?, ?>) p.diagnosticSnapshot(r.getProcessContext()).get("buffer"))
                            .get("oldestQueuedAgeMs"));
            assertFalse(
                    new String(content, java.nio.charset.StandardCharsets.UTF_8)
                            .contains("measurement-must-not-appear"));
        } finally {
            p.stop();
        }
    }

    @Test
    void canReportFailureWithNoMeasurementsAndRetryAfterSerializationFailure() throws Exception {
        ConsumeOPCUA p =
                new ConsumeOPCUA() {
                    @Override
                    protected AutoCloseable openConnection(ProcessContext c, ConnectionAttempt a) {
                        throw new IllegalStateException("test-only-password cannot connect");
                    }
                };
        TestRunner r = ProcessorTest.configured(p);
        r.setProperty(ConsumeOPCUA.DIAGNOSTICS_INTERVAL, "60");
        p.start(r.getProcessContext());
        try {
            ProcessSession failed = spy(r.getProcessSessionFactory().createSession());
            doThrow(new IllegalStateException("repository unavailable")).when(failed).create();
            assertThrows(RuntimeException.class, () -> p.onTrigger(r.getProcessContext(), failed));
            verify(failed).rollback();
            r.run(1, false, false);
            r.assertTransferCount(ConsumeOPCUA.SUCCESS, 0);
            r.assertTransferCount(ConsumeOPCUA.DIAGNOSTICS, 1);
            JsonNode health =
                    JSON.readTree(
                            r.getContentAsByteArray(
                                    r.getFlowFilesForRelationship(ConsumeOPCUA.DIAGNOSTICS)
                                            .get(0)));
            assertEquals("RETRYING", health.get("state").asText());
            assertEquals(1, health.get("connectionAttempts").asInt());
            assertFalse(health.get("lastFailure").asText().contains("test-only-password"));
        } finally {
            p.stop();
        }
    }

    @Test
    void oldPendingReportCannotDelayReportsAfterConfigurationChange() throws Exception {
        ProcessorTest.OfflineProcessor p = new ProcessorTest.OfflineProcessor();
        TestRunner r = ProcessorTest.configured(p);
        r.setProperty(ConsumeOPCUA.DIAGNOSTICS_INTERVAL, "3600");
        p.start(r.getProcessContext());
        ProcessSession pending = spy(r.getProcessSessionFactory().createSession());
        AtomicReference<Runnable> committed = new AtomicReference<>();
        doAnswer(
                        call -> {
                            committed.set(call.getArgument(0));
                            return null;
                        })
                .when(pending)
                .commitAsync(any(Runnable.class), any());
        p.onTrigger(r.getProcessContext(), pending);
        p.stop();
        r.setProperty(ConsumeOPCUA.DIAGNOSTICS_INTERVAL, "1");
        p.start(r.getProcessContext());
        try {
            pending.commitAsync();
            committed.get().run();
            r.run(1, false, false);
            r.assertTransferCount(ConsumeOPCUA.DIAGNOSTICS, 2);
            r.assertTransferCount(ConsumeOPCUA.SUCCESS, 0);
        } finally {
            p.stop();
        }
    }
}
