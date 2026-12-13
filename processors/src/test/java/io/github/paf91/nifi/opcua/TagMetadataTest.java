/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.uint;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.*;

import org.eclipse.milo.opcua.stack.core.*;
import org.eclipse.milo.opcua.stack.core.types.builtin.*;
import org.eclipse.milo.opcua.stack.core.types.structured.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

@Timeout(15)
class TagMetadataTest {
    private static final OutputSettings OUTPUT =
            OutputOptionsTest.output(
                    "tag,value,dataType,engineeringUnits", "JSON Array", "ISO-8601", false, 0);
    private static final EUInformation UNITS =
            new EUInformation(
                    "http://www.opcfoundation.org/UA/units/un/cefact",
                    4408652,
                    LocalizedText.english("°C"),
                    LocalizedText.english("degree Celsius"));
    private static final String DOUBLE = Identifiers.Double.toParseableString();
    private static final StatusCode SEMANTICS_CHANGED = new StatusCode(0x4000L);

    private static List<TagDefinition> tags(int count) {
        List<TagDefinition> tags = new ArrayList<>();
        for (int i = 0; i < count; i++)
            tags.add(TagDefinition.parse("tag" + i, "ns=2;i=" + (i + 1), 100, 10));
        return tags;
    }

    private static CompletableFuture<ReadResponse> read(List<ReadValueId> requests) {
        return read(requests, UNITS);
    }

    private static CompletableFuture<ReadResponse> read(List<ReadValueId> requests, Object units) {
        DataValue[] values = new DataValue[requests.size()];
        for (int i = 0; i < values.length; i++)
            values[i] =
                    new DataValue(
                            new Variant(
                                    requests.get(i)
                                                    .getAttributeId()
                                                    .equals(AttributeId.DataType.uid())
                                            ? Identifiers.Double
                                            : units));
        return CompletableFuture.completedFuture(new ReadResponse(null, values, null));
    }

    private static CompletableFuture<TranslateBrowsePathsToNodeIdsResponse> translate(
            List<BrowsePath> paths) {
        BrowsePathResult[] results = new BrowsePathResult[paths.size()];
        for (int i = 0; i < results.length; i++) {
            assertEquals(
                    "EngineeringUnits",
                    paths.get(i).getRelativePath().getElements()[0].getTargetName().getName());
            assertEquals(
                    Identifiers.HasProperty,
                    paths.get(i).getRelativePath().getElements()[0].getReferenceTypeId());
            results[i] =
                    new BrowsePathResult(
                            StatusCode.GOOD,
                            new BrowsePathTarget[] {
                                new BrowsePathTarget(
                                        new NodeId(2, "units").expanded(), uint(0xffffffffL))
                            });
        }
        return CompletableFuture.completedFuture(
                new TranslateBrowsePathsToNodeIdsResponse(null, results, null));
    }

    private static TagMetadataReader reader(
            ConnectionAttempt attempt,
            int timeout,
            Function<List<ReadValueId>, CompletableFuture<ReadResponse>> read,
            Function<List<BrowsePath>, CompletableFuture<TranslateBrowsePathsToNodeIdsResponse>>
                    translate) {
        return new TagMetadataReader(
                attempt, timeout, read, translate, new NamespaceTable(), extension -> UNITS);
    }

    private static <T> CompletableFuture<T> failure(Exception error) {
        CompletableFuture<T> future = new CompletableFuture<>();
        future.completeExceptionally(error);
        return future;
    }

    @Test
    void repeatedSignalsCoalesceAndAnOlderLookupCannotPublishAfterANewerSignal() throws Exception {
        ConnectionAttempt attempt = new ConnectionAttempt();
        List<TagDefinition> tags = tags(3);
        TagMetadata initial = new TagMetadata(DOUBLE, UNITS);
        TagDefinition target = tags.get(0).withMetadata(initial);
        TagDefinition second = tags.get(1).withMetadata(initial);
        TagDefinition quiet = tags.get(2).withMetadata(initial);
        BlockingQueue<List<TagDefinition>> requests = new LinkedBlockingQueue<>();
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch releaseSecond = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        EngineeringUnitsRefresh refresh =
                new EngineeringUnitsRefresh(
                        attempt,
                        500,
                        batch -> {
                            int call = calls.incrementAndGet();
                            requests.add(batch);
                            CountDownLatch release = call == 1 ? releaseFirst : releaseSecond;
                            assertTrue(release.await(5, TimeUnit.SECONDS));
                            return Collections.nCopies(
                                    batch.size(), new TagMetadata("ignored", UNITS));
                        });
        try {
            TagDefinition flagged = refresh.snapshot(target, SEMANTICS_CHANGED);
            assertFalse(flagged.metadata().hasUnits());
            assertEquals(DOUBLE, flagged.metadata().dataType);
            assertEquals(Collections.singletonList(target), requests.poll(3, TimeUnit.SECONDS));

            for (int i = 0; i < 10; i++)
                assertFalse(refresh.snapshot(target, SEMANTICS_CHANGED).metadata().hasUnits());
            assertFalse(refresh.snapshot(second, SEMANTICS_CHANGED).metadata().hasUnits());
            assertSame(quiet, refresh.snapshot(quiet, StatusCode.GOOD));
            assertEquals(1, calls.get());

            releaseFirst.countDown();
            assertEquals(Arrays.asList(target, second), requests.poll(3, TimeUnit.SECONDS));
            assertFalse(refresh.snapshot(target, StatusCode.GOOD).metadata().hasUnits());
            releaseSecond.countDown();
            assertEquals(DOUBLE, awaitUnits(refresh, target).metadata().dataType);
            assertEquals(DOUBLE, awaitUnits(refresh, second).metadata().dataType);
            assertEquals(2, calls.get());
            assertFalse(flagged.metadata().hasUnits());
            assertSame(quiet, refresh.snapshot(quiet, StatusCode.GOOD));
        } finally {
            attempt.cancel();
        }
    }

    @Test
    void cancelledLookupCannotPublishIntoTheSuccessor() throws Exception {
        ConnectionAttempt original = new ConnectionAttempt();
        ConnectionAttempt successor = new ConnectionAttempt();
        TagMetadata initial = new TagMetadata(DOUBLE, UNITS);
        TagDefinition tag = tags(1).get(0).withMetadata(initial);
        BlockingQueue<Thread> worker = new LinkedBlockingQueue<>();
        CompletableFuture<TagMetadata> late = new CompletableFuture<>();
        EngineeringUnitsRefresh oldRefresh =
                new EngineeringUnitsRefresh(
                        original,
                        500,
                        batch -> {
                            worker.add(Thread.currentThread());
                            return Collections.singletonList(late.join());
                        });
        EngineeringUnitsRefresh newRefresh =
                new EngineeringUnitsRefresh(
                        successor, 500, batch -> Collections.singletonList(initial));
        try {
            assertFalse(oldRefresh.snapshot(tag, SEMANTICS_CHANGED).metadata().hasUnits());
            Thread oldWorker = worker.poll(3, TimeUnit.SECONDS);
            assertNotNull(oldWorker);
            original.cancel();
            assertSame(tag, newRefresh.snapshot(tag, StatusCode.GOOD));
            assertFalse(newRefresh.snapshot(tag, SEMANTICS_CHANGED).metadata().hasUnits());
            TagDefinition updated = awaitUnits(newRefresh, tag);

            late.complete(initial);
            oldWorker.join(TimeUnit.SECONDS.toMillis(3));
            assertFalse(oldWorker.isAlive());
            assertNull(oldRefresh.snapshot(tag, StatusCode.GOOD));
            assertSame(updated, newRefresh.snapshot(tag, StatusCode.GOOD));
        } finally {
            late.complete(initial);
            original.cancel();
            successor.cancel();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void missingOrFailedLookupRetriesOnlyWhenTheAffectedTagIsSeenAgain(boolean throwsError)
            throws Exception {
        ConnectionAttempt attempt = new ConnectionAttempt();
        TagMetadata initial = new TagMetadata(DOUBLE, UNITS);
        List<TagDefinition> tags = tags(2);
        TagDefinition target = tags.get(0).withMetadata(initial);
        TagDefinition quiet = tags.get(1).withMetadata(initial);
        BlockingQueue<List<TagDefinition>> requests = new LinkedBlockingQueue<>();
        AtomicInteger calls = new AtomicInteger();
        EngineeringUnitsRefresh refresh =
                new EngineeringUnitsRefresh(
                        attempt,
                        500,
                        batch -> {
                            requests.add(batch);
                            if (calls.incrementAndGet() == 1) {
                                if (throwsError)
                                    throw new TimeoutException("metadata lookup failed");
                                return Collections.singletonList(TagMetadata.EMPTY);
                            }
                            return Collections.singletonList(initial);
                        });
        try {
            assertFalse(refresh.snapshot(target, SEMANTICS_CHANGED).metadata().hasUnits());
            assertEquals(Collections.singletonList(target), requests.poll(3, TimeUnit.SECONDS));
            assertNull(requests.poll(1500, TimeUnit.MILLISECONDS), "Lookup retried without demand");
            assertSame(quiet, refresh.snapshot(quiet, StatusCode.GOOD));
            assertEquals(DOUBLE, awaitUnits(refresh, target).metadata().dataType);
            assertEquals(Collections.singletonList(target), requests.poll(3, TimeUnit.SECONDS));
            assertEquals(2, calls.get());
        } finally {
            attempt.cancel();
        }
    }

    @Test
    void skipsLiveUnitsRefreshForDataTypeOnlyAndForVerification() {
        ConnectionAttempt attempt = new ConnectionAttempt();
        try {
            TagMetadataReader reader =
                    reader(
                            attempt,
                            1000,
                            requests -> fail("Unrequested metadata read"),
                            paths -> fail("Unrequested EngineeringUnits browse"));
            BiConsumer<TagDefinition, DataValue> consumer = (tag, value) -> {};
            OutputSettings dataTypeOnly =
                    OutputOptionsTest.output(
                            "tag,value,dataType", "JSON Array", "ISO-8601", false, 0);
            assertSame(
                    consumer,
                    reader.refreshUnitsOnChange(
                            consumer, dataTypeOnly, new ConnectionDiagnostics()));
            assertSame(
                    consumer,
                    reader.refreshUnitsOnChange(
                            consumer,
                            OUTPUT,
                            new ConnectionDiagnostics(UnaryOperator.identity(), true)));
        } finally {
            attempt.cancel();
        }
    }

    private static TagDefinition awaitUnits(EngineeringUnitsRefresh refresh, TagDefinition tag)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        do {
            TagDefinition snapshot = refresh.snapshot(tag, StatusCode.GOOD);
            if (snapshot.metadata().hasUnits()) return snapshot;
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        return fail("No refreshed units for " + tag.alias());
    }

    @Test
    void defaultConfigurationMakesNoMetadataRequests() throws Exception {
        List<TagDefinition> tags = tags(1);
        assertSame(
                tags,
                reader(
                                new ConnectionAttempt(),
                                1000,
                                requests -> {
                                    fail("Unrequested metadata read");
                                    return null;
                                },
                                paths -> {
                                    fail("Unrequested metadata browse");
                                    return null;
                                })
                        .load(tags, OutputSettings.DEFAULT, new ConnectionDiagnostics()));
    }

    @Test
    void batchesMetadataAndReusesTheBoundedSnapshotWithoutFurtherReads() throws Exception {
        AtomicInteger reads = new AtomicInteger(), browses = new AtomicInteger();
        Set<Integer> missingUnits = new HashSet<>(Arrays.asList(98, 101, 198, 201));
        Set<NodeId> unitTargets = new HashSet<>();
        ConnectionDiagnostics report = new ConnectionDiagnostics();
        List<TagDefinition> resolved =
                reader(
                                new ConnectionAttempt(),
                                3000,
                                requests -> {
                                    assertTrue(requests.size() <= 100);
                                    reads.incrementAndGet();
                                    DataValue[] values = new DataValue[requests.size()];
                                    for (int i = 0; i < requests.size(); i++) {
                                        ReadValueId request = requests.get(i);
                                        Object value;
                                        if (request.getAttributeId()
                                                .equals(AttributeId.DataType.uid())) {
                                            int tag =
                                                    ((Number) request.getNodeId().getIdentifier())
                                                                    .intValue()
                                                            - 1;
                                            value = new NodeId(3, 1000 + tag);
                                        } else {
                                            assertEquals(
                                                    AttributeId.Value.uid(),
                                                    request.getAttributeId());
                                            assertTrue(
                                                    unitTargets.add(request.getNodeId()),
                                                    "Each units target is read once");
                                            int tag =
                                                    Integer.parseInt(
                                                            request.getNodeId()
                                                                    .getIdentifier()
                                                                    .toString()
                                                                    .substring(6));
                                            assertFalse(missingUnits.contains(tag));
                                            value =
                                                    new EUInformation(
                                                            "urn:test:units:" + tag,
                                                            10000 + tag,
                                                            LocalizedText.english("unit-" + tag),
                                                            LocalizedText.english(
                                                                    "description-" + tag));
                                        }
                                        values[i] = new DataValue(new Variant(value));
                                    }
                                    return CompletableFuture.completedFuture(
                                            new ReadResponse(null, values, null));
                                },
                                paths -> {
                                    assertTrue(paths.size() <= 100);
                                    browses.incrementAndGet();
                                    BrowsePathResult[] results = new BrowsePathResult[paths.size()];
                                    for (int i = 0; i < paths.size(); i++) {
                                        BrowsePath path = paths.get(i);
                                        int tag =
                                                ((Number) path.getStartingNode().getIdentifier())
                                                                .intValue()
                                                        - 1;
                                        assertEquals(
                                                "EngineeringUnits",
                                                path.getRelativePath()
                                                        .getElements()[0]
                                                        .getTargetName()
                                                        .getName());
                                        results[i] =
                                                missingUnits.contains(tag)
                                                        ? new BrowsePathResult(
                                                                new StatusCode(
                                                                        StatusCodes.Bad_NoMatch),
                                                                null)
                                                        : new BrowsePathResult(
                                                                StatusCode.GOOD,
                                                                new BrowsePathTarget[] {
                                                                    new BrowsePathTarget(
                                                                            new NodeId(
                                                                                            2,
                                                                                            "units-"
                                                                                                    + tag)
                                                                                    .expanded(),
                                                                            uint(0xffffffffL))
                                                                });
                                    }
                                    return CompletableFuture.completedFuture(
                                            new TranslateBrowsePathsToNodeIdsResponse(
                                                    null, results, null));
                                })
                        .load(tags(205), OUTPUT, report);
        assertEquals(205, resolved.size());
        assertEquals(6, reads.get());
        assertEquals(3, browses.get());
        assertEquals(201, unitTargets.size());
        ObjectMapper json = new ObjectMapper();
        for (int pass = 0; pass < 2; pass++) {
            for (int i = 0; i < resolved.size(); i++) {
                TagDefinition tag = resolved.get(i);
                JsonNode record =
                        json.readTree(
                                NotificationJson.encode(
                                        tag, new DataValue(new Variant(2500 + i)), 4096, OUTPUT));
                assertEquals("tag" + i, record.get("tag").asText());
                assertEquals(2500 + i, record.get("value").intValue());
                assertEquals("ns=3;i=" + (1000 + i), record.get("dataType").asText());
                JsonNode units = record.get("engineeringUnits");
                if (missingUnits.contains(i))
                    assertTrue(units.isNull(), "Missing units for tag " + i);
                else {
                    assertEquals("urn:test:units:" + i, units.get("namespaceUri").asText());
                    assertEquals("unit-" + i, units.get("displayName").asText());
                    assertEquals("description-" + i, units.get("description").asText());
                    assertEquals(10000 + i, units.get("unitId").intValue());
                }
            }
        }
        assertEquals(6, reads.get());
        assertEquals(3, browses.get());
        assertNull(((Map<?, ?>) report.snapshot().get("tagMetadata")).get("failure"));
        assertSame(
                TagMetadata.EMPTY,
                resolved.get(0).resolved(new NodeId(4, 1)).metadata(),
                "New namespace/session resolution must discard cached metadata");
    }

    @ParameterizedTest
    @ValueSource(strings = {"dataType", "engineeringUnits"})
    void readsOnlySelectedMetadata(String field) throws Exception {
        AtomicInteger reads = new AtomicInteger(), browses = new AtomicInteger();
        OutputSettings selected =
                OutputOptionsTest.output("tag,value," + field, "JSON Array", "ISO-8601", false, 0);
        reader(
                        new ConnectionAttempt(),
                        2000,
                        requests -> {
                            reads.incrementAndGet();
                            assertEquals(
                                    field.equals("dataType")
                                            ? AttributeId.DataType.uid()
                                            : AttributeId.Value.uid(),
                                    requests.get(0).getAttributeId());
                            return read(requests);
                        },
                        paths -> {
                            browses.incrementAndGet();
                            return translate(paths);
                        })
                .load(tags(2), selected, new ConnectionDiagnostics());
        assertEquals(1, reads.get());
        assertEquals(field.equals("dataType") ? 0 : 1, browses.get());
    }

    static Stream<Exception> sizeRejections() {
        return Stream.of(
                new UaException(StatusCodes.Bad_TooManyOperations),
                new UaException(StatusCodes.Bad_RequestTooLarge),
                new UaException(StatusCodes.Bad_ResponseTooLarge),
                new UaSerializationException(
                        StatusCodes.Bad_RequestTooLarge,
                        "request exceeds remote max message size"));
    }

    @ParameterizedTest
    @MethodSource("sizeRejections")
    void retriesHalfTheRejectedMetadataRequest(Exception rejection) throws Exception {
        List<Integer> reads = new ArrayList<>(), browses = new ArrayList<>();
        ConnectionDiagnostics report = new ConnectionDiagnostics();
        List<TagDefinition> resolved =
                reader(
                                new ConnectionAttempt(),
                                2000,
                                requests -> {
                                    reads.add(requests.size());
                                    return requests.size() > 2
                                            ? failure(rejection)
                                            : read(requests);
                                },
                                paths -> {
                                    browses.add(paths.size());
                                    return paths.size() > 2 ? failure(rejection) : translate(paths);
                                })
                        .load(tags(5), OUTPUT, report);
        assertAll(
                () -> assertEquals(Arrays.asList(5, 2, 2, 1), browses),
                () -> assertEquals(Arrays.asList(5, 2, 2, 1, 5, 2, 2, 1), reads));
        assertNull(((Map<?, ?>) report.snapshot().get("tagMetadata")).get("failure"));
        assertEquals(5, resolved.size());
        ObjectMapper json = new ObjectMapper();
        for (TagDefinition tag : resolved) {
            JsonNode record =
                    json.readTree(
                            NotificationJson.encode(
                                    tag, new DataValue(new Variant(1)), 4096, OUTPUT));
            assertEquals(Identifiers.Double.toParseableString(), record.get("dataType").asText());
            JsonNode units = record.get("engineeringUnits");
            assertEquals(UNITS.getNamespaceUri(), units.get("namespaceUri").asText());
            assertEquals(UNITS.getUnitId().intValue(), units.get("unitId").intValue());
            assertEquals(UNITS.getDisplayName().getText(), units.get("displayName").asText());
            assertEquals(UNITS.getDescription().getText(), units.get("description").asText());
        }
    }

    @ParameterizedTest
    @MethodSource("sizeRejections")
    void doesNotRepeatAnIndivisibleRejectedRead(Exception rejection) throws Exception {
        List<Integer> sizes = new ArrayList<>();
        List<TagDefinition> resolved =
                reader(
                                new ConnectionAttempt(),
                                2000,
                                requests -> {
                                    sizes.add(requests.size());
                                    return failure(rejection);
                                },
                                TagMetadataTest::translate)
                        .load(tags(1), OUTPUT, new ConnectionDiagnostics());
        assertEquals(Collections.singletonList(1), sizes);
        assertNull(resolved.get(0).metadata().dataType);
    }

    static Stream<Arguments> otherReadFailures() {
        return Stream.of(
                Arguments.of(
                        new UaSerializationException(
                                StatusCodes.Bad_EncodingError, "encoding details"),
                        "ExecutionException(Bad_EncodingError)"),
                Arguments.of(
                        new UaSerializationException(0xffff0000L, "unknown status details"),
                        "ExecutionException"));
    }

    @ParameterizedTest
    @MethodSource("otherReadFailures")
    void doesNotSplitAReadForOtherStatuses(Exception rejection, String expectedFailure)
            throws Exception {
        List<Integer> sizes = new ArrayList<>();
        ConnectionDiagnostics report = new ConnectionDiagnostics();
        List<TagDefinition> resolved =
                reader(
                                new ConnectionAttempt(),
                                2000,
                                requests -> {
                                    sizes.add(requests.size());
                                    return failure(rejection);
                                },
                                TagMetadataTest::translate)
                        .load(tags(5), OUTPUT, report);
        assertEquals(Collections.singletonList(5), sizes);
        assertEquals(
                expectedFailure, ((Map<?, ?>) report.snapshot().get("tagMetadata")).get("failure"));
        for (TagDefinition tag : resolved) assertNull(tag.metadata().dataType);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readsShortUnitsThroughProtocolSizedPropertyIdentifiers(boolean opaque) throws Exception {
        String character = "\uD83C\uDF21";
        String atLimit = String.join("", Collections.nCopies(4096, character));
        NodeId valid =
                opaque ? new NodeId(2, new ByteString(new byte[4096])) : new NodeId(2, atLimit);
        NodeId tooLong =
                opaque
                        ? new NodeId(2, new ByteString(new byte[4097]))
                        : new NodeId(2, atLimit + character);
        List<NodeId> reads = new ArrayList<>();
        List<TagDefinition> resolved =
                reader(
                                new ConnectionAttempt(),
                                2000,
                                requests -> {
                                    for (ReadValueId request : requests)
                                        reads.add(request.getNodeId());
                                    return read(requests);
                                },
                                paths -> {
                                    BrowsePathResult[] results = new BrowsePathResult[2];
                                    for (int i = 0; i < results.length; i++) {
                                        NodeId id = i == 0 ? valid : tooLong;
                                        results[i] =
                                                new BrowsePathResult(
                                                        StatusCode.GOOD,
                                                        new BrowsePathTarget[] {
                                                            new BrowsePathTarget(
                                                                    id.expanded(),
                                                                    uint(0xffffffffL))
                                                        });
                                    }
                                    return CompletableFuture.completedFuture(
                                            new TranslateBrowsePathsToNodeIdsResponse(
                                                    null, results, null));
                                })
                        .load(
                                tags(2),
                                OutputOptionsTest.output(
                                        "tag,value,engineeringUnits",
                                        "JSON Array",
                                        "ISO-8601",
                                        false,
                                        0),
                                new ConnectionDiagnostics());
        assertEquals(Collections.singletonList(valid), reads);
        assertTrue(resolved.get(0).metadata().hasUnits());
        assertFalse(resolved.get(1).metadata().hasUnits());
    }

    @Test
    void missingPropertiesAndBadAttributesRemainNullWithoutFailingSubscriptionSetup()
            throws Exception {
        List<TagDefinition> resolved =
                reader(
                                new ConnectionAttempt(),
                                2000,
                                requests ->
                                        CompletableFuture.completedFuture(
                                                new ReadResponse(
                                                        null,
                                                        new DataValue[] {
                                                            new DataValue(StatusCode.BAD)
                                                        },
                                                        null)),
                                paths ->
                                        CompletableFuture.completedFuture(
                                                new TranslateBrowsePathsToNodeIdsResponse(
                                                        null,
                                                        new BrowsePathResult[] {
                                                            new BrowsePathResult(
                                                                    new StatusCode(
                                                                            StatusCodes
                                                                                    .Bad_NoMatch),
                                                                    null)
                                                        },
                                                        null)))
                        .load(tags(1), OUTPUT, new ConnectionDiagnostics());
        assertNull(resolved.get(0).metadata().dataType);
        assertFalse(resolved.get(0).metadata().hasUnits());
    }

    @ParameterizedTest
    @ValueSource(strings = {"multiple", "partial", "remote", "missing"})
    void rejectsAmbiguousPartialOrRemotePropertyTargets(String scenario) throws Exception {
        ExpandedNodeId id =
                scenario.equals("remote")
                        ? ExpandedNodeId.parse("svr=1;ns=2;i=1")
                        : new NodeId(2, 1).expanded();
        BrowsePathTarget target =
                new BrowsePathTarget(id, uint(scenario.equals("partial") ? 0 : 0xffffffffL));
        BrowsePathTarget[] targets =
                scenario.equals("multiple")
                        ? new BrowsePathTarget[] {target, target}
                        : scenario.equals("missing")
                                ? new BrowsePathTarget[0]
                                : new BrowsePathTarget[] {target};
        OutputSettings selected =
                OutputOptionsTest.output(
                        "tag,value,engineeringUnits", "JSON Array", "ISO-8601", false, 0);
        List<TagDefinition> resolved =
                reader(
                                new ConnectionAttempt(),
                                2000,
                                requests -> {
                                    fail("Must not read an invalid target");
                                    return null;
                                },
                                paths ->
                                        CompletableFuture.completedFuture(
                                                new TranslateBrowsePathsToNodeIdsResponse(
                                                        null,
                                                        new BrowsePathResult[] {
                                                            new BrowsePathResult(
                                                                    StatusCode.GOOD, targets)
                                                        },
                                                        null)))
                        .load(tags(1), selected, new ConnectionDiagnostics());
        assertFalse(resolved.get(0).metadata().hasUnits());
    }

    @Test
    void oneDeadlineCancelsStalledMetadataAndFallsBackToNulls() throws Exception {
        CompletableFuture<ReadResponse> pending = new CompletableFuture<>();
        ConnectionDiagnostics report = new ConnectionDiagnostics();
        long started = System.nanoTime();
        List<TagDefinition> resolved =
                reader(new ConnectionAttempt(), 80, requests -> pending, TagMetadataTest::translate)
                        .load(tags(200), OUTPUT, report);
        assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(2));
        assertTrue(pending.isCancelled());
        assertEquals(
                "TimeoutException",
                ((Map<?, ?>) report.snapshot().get("tagMetadata")).get("failure"));
        assertEquals(200, resolved.size());
        assertNull(resolved.get(0).metadata().dataType);
    }

    @Test
    void discardsUnitsDecodedAtTheDeadlineAndAllowsAFreshLookup() throws Exception {
        int timeout = 100;
        AtomicLong now = new AtomicLong();
        AtomicInteger decodes = new AtomicInteger();
        ExtensionObject encoded =
                extension(
                        Identifiers.EUInformation_Encoding_DefaultBinary,
                        new ByteString(new byte[4]));
        TagMetadataReader reader =
                new TagMetadataReader(
                        new ConnectionAttempt(null, now::get),
                        timeout,
                        requests -> read(requests, encoded),
                        TagMetadataTest::translate,
                        new NamespaceTable(),
                        value -> {
                            assertSame(encoded, value);
                            if (decodes.incrementAndGet() == 1)
                                now.set(TimeUnit.MILLISECONDS.toNanos(timeout));
                            return UNITS;
                        });
        ConnectionDiagnostics report = new ConnectionDiagnostics();
        List<TagDefinition> resolved = reader.load(tags(1), OUTPUT, report);
        assertEquals(1, decodes.get());
        assertEquals(
                "TimeoutException",
                ((Map<?, ?>) report.snapshot().get("tagMetadata")).get("failure"));
        JsonNode record =
                new ObjectMapper()
                        .readTree(
                                NotificationJson.encode(
                                        resolved.get(0),
                                        new DataValue(new Variant(42)),
                                        4096,
                                        OUTPUT));
        assertEquals(42, record.get("value").intValue());
        assertEquals(DOUBLE, record.get("dataType").asText());
        assertTrue(record.get("engineeringUnits").isNull());

        assertTrue(reader.readEngineeringUnits(resolved).get(0).hasUnits());
        assertEquals(2, decodes.get());
    }

    @Test
    void stopCancellationIsNotConvertedIntoOptionalMetadataFailure() throws Exception {
        ConnectionAttempt attempt = new ConnectionAttempt();
        AtomicInteger calls = new AtomicInteger();
        assertThrows(
                CancellationException.class,
                () ->
                        reader(
                                        attempt,
                                        2000,
                                        requests -> {
                                            calls.incrementAndGet();
                                            attempt.cancel();
                                            return new CompletableFuture<>();
                                        },
                                        TagMetadataTest::translate)
                                .load(tags(1), OUTPUT, new ConnectionDiagnostics()));
        assertEquals(1, calls.get());
    }

    @Test
    void oversizedOrMalformedMetadataDoesNotEnterTheCache() throws Exception {
        String huge = String.join("", Collections.nCopies(2000, "x"));
        TagMetadata metadata =
                new TagMetadata(
                        huge,
                        new EUInformation(
                                huge, 1, LocalizedText.english("x"), LocalizedText.english("x")));
        assertNull(metadata.dataType);
        assertFalse(metadata.hasUnits());
        ConnectionDiagnostics report = new ConnectionDiagnostics();
        List<TagDefinition> resolved =
                reader(
                                new ConnectionAttempt(),
                                2000,
                                requests ->
                                        CompletableFuture.completedFuture(
                                                new ReadResponse(null, new DataValue[0], null)),
                                TagMetadataTest::translate)
                        .load(tags(1), OUTPUT, report);
        assertNull(resolved.get(0).metadata().dataType);
        assertEquals(
                "IllegalArgumentException",
                ((Map<?, ?>) report.snapshot().get("tagMetadata")).get("failure"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"binary", "xml", "unknown"})
    void refusesOversizedOrUnrelatedExtensionBodiesBeforeDecoding(String kind) throws Exception {
        NodeId id =
                kind.equals("binary")
                        ? Identifiers.EUInformation_Encoding_DefaultBinary
                        : kind.equals("xml")
                                ? Identifiers.EUInformation_Encoding_DefaultXml
                                : new NodeId(2, 999);
        Object body =
                kind.equals("xml")
                        ? MemoryBoundsTest.xml(String.join("", Collections.nCopies(16385, "x")))
                        : new ByteString(new byte[kind.equals("binary") ? 16385 : 4]);
        assertRejectedExtension(extension(id, body));
    }

    private static ExtensionObject extension(NodeId id, Object body) throws Exception {
        Class<?> type = body instanceof XmlElement ? XmlElement.class : ByteString.class;
        try {
            return ExtensionObject.class.getConstructor(type, NodeId.class).newInstance(body, id);
        } catch (NoSuchMethodException modern) {
            return (ExtensionObject)
                    ExtensionObject.class
                            .getMethod("of", type, NodeId.class)
                            .invoke(null, body, id);
        }
    }

    static void assertRejectedExtension(ExtensionObject encoded) throws Exception {
        OutputSettings selected =
                OutputOptionsTest.output(
                        "tag,value,engineeringUnits", "JSON Array", "ISO-8601", false, 0);
        TagMetadataReader reader =
                new TagMetadataReader(
                        new ConnectionAttempt(),
                        2000,
                        requests -> read(requests, encoded),
                        TagMetadataTest::translate,
                        new NamespaceTable(),
                        ignored -> {
                            fail("Unsafe extension must not be decoded");
                            return null;
                        });
        assertFalse(
                reader.load(tags(1), selected, new ConnectionDiagnostics())
                        .get(0)
                        .metadata()
                        .hasUnits());
    }
}
