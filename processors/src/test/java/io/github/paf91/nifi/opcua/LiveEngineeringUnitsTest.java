/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.eclipse.milo.opcua.sdk.core.QualifiedProperty;
import org.eclipse.milo.opcua.sdk.core.Reference;
import org.eclipse.milo.opcua.sdk.server.nodes.UaNodeContext;
import org.eclipse.milo.opcua.sdk.server.nodes.UaVariableNode;
import org.eclipse.milo.opcua.sdk.server.subscriptions.Subscription;
import org.eclipse.milo.opcua.stack.core.Identifiers;
import org.eclipse.milo.opcua.stack.core.types.builtin.*;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UShort;
import org.eclipse.milo.opcua.stack.core.types.structured.EUInformation;
import org.eclipse.milo.opcua.stack.core.types.structured.Range;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

@Timeout(40)
class LiveEngineeringUnitsTest {
    private static final String UNITS_NAMESPACE = "http://www.opcfoundation.org/UA/units/un/cefact";
    private static final QualifiedProperty<EUInformation> ENGINEERING_UNITS =
            new QualifiedProperty<>(
                    "http://opcfoundation.org/UA/",
                    "EngineeringUnits",
                    Identifiers.EUInformation.expanded(),
                    -1,
                    EUInformation.class);
    private static final QualifiedProperty<Range> EU_RANGE =
            new QualifiedProperty<>(
                    "http://opcfoundation.org/UA/",
                    "EURange",
                    Identifiers.Range.expanded(),
                    -1,
                    Range.class);
    private static final EUInformation CELSIUS = units(0x43454c, "°C", "degree Celsius");
    private static final EUInformation FAHRENHEIT = units(0x464148, "°F", "degree Fahrenheit");
    private static final long SEMANTICS_CHANGED = 0x00004000L;
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir Path dir;
    private final SecureSubscriptionTest fixture = new SecureSubscriptionTest();
    private LiveEngineeringUnitsNamespace namespace;

    @BeforeEach
    void start() throws Exception {
        fixture.dir = dir;
        fixture.startServer();
        namespace = new LiveEngineeringUnitsNamespace(fixture.server);
        namespace.startup();
    }

    @AfterEach
    void stop() throws Exception {
        try {
            if (namespace != null) namespace.shutdown();
        } finally {
            fixture.closeServer();
        }
    }

    @Test
    void refreshesEngineeringUnitsOnTheOriginalSubscriptionEvenIfTheBufferIsFull()
            throws Exception {
        UaVariableNode target = namespace.addAnalogItem("temperature", 20);
        UaVariableNode control = namespace.addAnalogItem("control", 25);
        ConsumeOPCUA processor = new ConsumeOPCUA();
        TestRunner runner = ProcessorTest.configured(processor);
        runner.setProperty(ConsumeOPCUA.ENDPOINT, fixture.endpoint);
        runner.setProperty(ConsumeOPCUA.CERTIFICATE, dir.resolve("client.der").toString());
        runner.setProperty(ConsumeOPCUA.PRIVATE_KEY, dir.resolve("client.pem").toString());
        runner.setProperty(ConsumeOPCUA.PKI, dir.resolve("pki").toString());
        runner.setProperty(ConsumeOPCUA.PASSWORD, "test-password");
        runner.setProperty(ConsumeOPCUA.PUBLISHING, "100");
        runner.setProperty(ConsumeOPCUA.SAMPLING, "50");
        runner.setProperty(ConsumeOPCUA.BUFFER, "2");
        runner.setProperty(
                ConsumeOPCUA.OUTPUT_FIELDS,
                "tag,value,statusCode,quality,dataType,engineeringUnits");
        runner.removeProperty("DemoSwitch");
        runner.setProperty("temperature", target.getNodeId().toParseableString());
        runner.setProperty("control", control.getNodeId().toParseableString());

        try {
            runner.run(1, false, true);
            assertUnits(awaitReading(runner, "temperature", 20), CELSIUS);
            assertUnits(awaitReading(runner, "control", 25), CELSIUS);
            assertEquals(1, fixture.server.getSubscriptions().size());
            Subscription subscription =
                    fixture.server.getSubscriptions().values().iterator().next();
            NodeId sessionId = subscription.getSession().getSessionId();
            assertEquals(2, subscription.getMonitoredItems().size());

            // Reconfigure the live property and signal the semantic change on the sampled value.
            target.setProperty(ENGINEERING_UNITS, FAHRENHEIT);
            target.setValue(value(68, SEMANTICS_CHANGED));
            JsonNode flagged = awaitReading(runner, "temperature", 68);
            assertTrue(flagged.path("engineeringUnits").isNull(), flagged.toString());
            assertReadingTypeAndStatus(flagged, "0x00004000");

            control.setValue(value(26, 0));
            JsonNode unaffected = awaitReading(runner, "control", 26);
            assertReadingTypeAndStatus(unaffected, "0x00000000");
            assertUnits(unaffected, CELSIUS);
            awaitRefreshedUnits(runner, target, 69, FAHRENHEIT);

            // A flagged notification that cannot be enqueued must still invalidate metadata.
            processor.acceptForTest(ByteLimitsTest.TAG, value(1, 0));
            processor.acceptForTest(ByteLimitsTest.TAG, value(2, 0));
            long dropped = dropped(processor, runner);
            target.setProperty(ENGINEERING_UNITS, CELSIUS);
            target.setValue(value(200, SEMANTICS_CHANGED));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            while (dropped(processor, runner) == dropped && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(dropped + 1, dropped(processor, runner));
            runner.run(1, false, false);
            awaitRefreshedUnits(runner, target, 201, CELSIUS);

            assertSame(subscription, fixture.server.getSubscriptions().get(subscription.getId()));
            assertEquals(sessionId, subscription.getSession().getSessionId());
        } finally {
            runner.shutdown();
        }
    }

    static UaVariableNode createAnalogItem(
            UaNodeContext context, UShort namespaceIndex, String name, double initial) {
        NodeId id = new NodeId(namespaceIndex, name);
        UaVariableNode node =
                UaVariableNode.builder(context)
                        .setNodeId(id)
                        .setBrowseName(new QualifiedName(namespaceIndex, name))
                        .setDisplayName(LocalizedText.english(name))
                        .setDataType(Identifiers.Double)
                        .setTypeDefinition(Identifiers.AnalogItemType)
                        .setValue(value(initial, 0))
                        .addReference(
                                new Reference(
                                        id,
                                        Identifiers.Organizes,
                                        Identifiers.ObjectsFolder.expanded(),
                                        false))
                        .buildAndAdd();
        node.setProperty(EU_RANGE, new Range(-273.15d, 10000d));
        node.setProperty(ENGINEERING_UNITS, CELSIUS);
        return node;
    }

    private static DataValue value(double value, long status) {
        DateTime time = DateTime.now();
        return new DataValue(new Variant(value), new StatusCode(status), time, time);
    }

    private static EUInformation units(int id, String name, String description) {
        return new EUInformation(
                UNITS_NAMESPACE,
                id,
                LocalizedText.english(name),
                LocalizedText.english(description));
    }

    private static void assertReadingTypeAndStatus(JsonNode record, String status) {
        assertEquals(Identifiers.Double.toParseableString(), record.path("dataType").asText());
        assertEquals(status, record.path("statusCode").asText());
        assertEquals("Good", record.path("quality").asText());
    }

    private static void assertUnits(JsonNode record, EUInformation units) {
        JsonNode actual = record.path("engineeringUnits");
        assertEquals(UNITS_NAMESPACE, actual.path("namespaceUri").asText(), record.toString());
        assertEquals(units.getUnitId(), actual.path("unitId").asInt(), record.toString());
        assertEquals(
                units.getDisplayName().getText(),
                actual.path("displayName").asText(),
                record.toString());
        assertEquals(
                units.getDescription().getText(),
                actual.path("description").asText(),
                record.toString());
    }

    private static JsonNode awaitReading(TestRunner runner, String tag, double value)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        do {
            runner.run(1, false, false);
            for (MockFlowFile file : runner.getFlowFilesForRelationship(ConsumeOPCUA.SUCCESS)) {
                for (JsonNode record : JSON.readTree(runner.getContentAsByteArray(file))) {
                    if (tag.equals(record.path("tag").asText())
                            && value == record.path("value").asDouble()) {
                        return record;
                    }
                }
            }
            Thread.sleep(20);
        } while (System.nanoTime() < deadline);
        return fail("No value " + value + " for " + tag);
    }

    private static void awaitRefreshedUnits(
            TestRunner runner, UaVariableNode target, int firstValue, EUInformation units)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        for (int next = firstValue; System.nanoTime() < deadline; next++) {
            target.setValue(value(next, 0));
            JsonNode reading = awaitReading(runner, "temperature", next);
            assertReadingTypeAndStatus(reading, "0x00000000");
            if (!reading.path("engineeringUnits").isNull()) {
                assertUnits(reading, units);
                return;
            }
        }
        fail("No refreshed engineering units on the original subscription");
    }

    private static long dropped(ConsumeOPCUA processor, TestRunner runner) {
        return (Long)
                processor
                        .diagnosticSnapshot(runner.getProcessContext())
                        .get("notificationsDropped");
    }
}
