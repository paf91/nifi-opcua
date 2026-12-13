/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import org.eclipse.milo.opcua.sdk.client.OpcUaClient;
import org.eclipse.milo.opcua.sdk.client.OpcUaSession;
import org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaSubscription;
import org.eclipse.milo.opcua.stack.core.AttributeId;
import org.eclipse.milo.opcua.stack.core.Identifiers;
import org.eclipse.milo.opcua.stack.core.StatusCodes;
import org.eclipse.milo.opcua.stack.core.UaException;
import org.eclipse.milo.opcua.stack.core.UaServiceFaultException;
import org.eclipse.milo.opcua.stack.core.channel.MessageAbortException;
import org.eclipse.milo.opcua.stack.core.types.builtin.*;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UInteger;
import org.eclipse.milo.opcua.stack.core.types.enumerated.TimestampsToReturn;
import org.eclipse.milo.opcua.stack.core.types.structured.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class MonitoredItemCreationTest {
    private static final NodeId TOKEN = new NodeId(0, 7);
    private static final UInteger LIMIT_HANDLE = uint(42);
    private final OpcUaClient client = mock(OpcUaClient.class, CALLS_REAL_METHODS);
    private final OpcUaSubscription subscription =
            new OpcUaSubscription(
                    client, uint(1), 1000.0, uint(60), uint(20), uint(65535), true, ubyte(0));
    private final List<CreateMonitoredItemsRequest> sent = new ArrayList<>();
    private final CompletableFuture<ReadResponse> limitRead = new CompletableFuture<>();
    private int nextRequestHandle = LIMIT_HANDLE.intValue();
    private int serverLimit = 100;
    private int nextItemId = 1;
    private int lowerLimitAfterItems = Integer.MAX_VALUE;
    private long rejectionStatus = StatusCodes.Bad_TooManyOperations;
    private StatusCode itemStatus = StatusCode.GOOD;
    private Runnable onLimitRead = () -> {};
    private Runnable onRejection = () -> {};

    private RequestHeader requestHeader(NodeId token) {
        return new RequestHeader(
                token, DateTime.now(), uint(nextRequestHandle++), uint(0), null, uint(1000), null);
    }

    @BeforeEach
    void simulateServerResponses() {
        OpcUaSession session = mock(OpcUaSession.class);
        when(session.getAuthenticationToken()).thenReturn(TOKEN);
        doReturn(CompletableFuture.completedFuture(session)).when(client).getSession();
        doAnswer(call -> requestHeader(call.getArgument(0)))
                .when(client)
                .newRequestHeader(any(NodeId.class));
        doAnswer(
                        call -> {
                            ReadRequest request = call.getArgument(0);
                            assertEquals(
                                    TOKEN, request.getRequestHeader().getAuthenticationToken());
                            assertEquals(
                                    LIMIT_HANDLE, request.getRequestHeader().getRequestHandle());
                            assertEquals(0.0, request.getMaxAge());
                            assertEquals(
                                    TimestampsToReturn.Neither, request.getTimestampsToReturn());
                            assertEquals(1, request.getNodesToRead().length);
                            ReadValueId limit = request.getNodesToRead()[0];
                            assertEquals(
                                    Identifiers
                                            .Server_ServerCapabilities_OperationLimits_MaxMonitoredItemsPerCall,
                                    limit.getNodeId());
                            assertEquals(AttributeId.Value.uid(), limit.getAttributeId());
                            onLimitRead.run();
                            return limitRead;
                        })
                .when(client)
                .sendRequest(any(ReadRequest.class));
        // Exercise Milo's real subscription and request construction, replacing only transport.
        doAnswer(
                        call -> {
                            CreateMonitoredItemsRequest request = call.getArgument(0);
                            sent.add(request);
                            int size = request.getItemsToCreate().length;
                            if (nextItemId > lowerLimitAfterItems) serverLimit = 2;
                            CompletableFuture<CreateMonitoredItemsResponse> response =
                                    new CompletableFuture<>();
                            if (size > serverLimit) {
                                onRejection.run();
                                response.completeExceptionally(
                                        serviceFault(
                                                request.getRequestHeader().getRequestHandle(),
                                                rejectionStatus));
                            } else {
                                MonitoredItemCreateResult[] results =
                                        new MonitoredItemCreateResult[size];
                                for (int i = 0; i < size; i++) {
                                    results[i] =
                                            new MonitoredItemCreateResult(
                                                    itemStatus,
                                                    uint(nextItemId++),
                                                    1000.0,
                                                    uint(10),
                                                    null);
                                }
                                response.complete(
                                        new CreateMonitoredItemsResponse(
                                                null, results, new DiagnosticInfo[0]));
                            }
                            return response;
                        })
                .when(client)
                .sendRequest(any(CreateMonitoredItemsRequest.class));
    }

    private static UaServiceFaultException serviceFault(UInteger handle, long status) {
        ResponseHeader header =
                new ResponseHeader(
                        DateTime.now(), handle, new StatusCode(status), null, new String[0], null);
        return new UaServiceFaultException(new ServiceFault(header));
    }

    private void advertise(DataValue... values) {
        limitRead.complete(new ReadResponse(null, values, null));
    }

    private void createOneItem(ConnectionAttempt attempt, long timeout) throws Exception {
        OpcConnection.createMonitoredItems(
                client, subscription, tags(1), (tag, value) -> {}, attempt, timeout);
    }

    private List<TagDefinition> tags(int count) {
        List<TagDefinition> tags = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            tags.add(
                    new TagDefinition(
                            "tag" + i, new NodeId(2, "tag" + i), 100 + i, i + 1, i % 2 == 0));
        }
        return tags;
    }

    private List<Integer> batchSizes() {
        return sent.stream().map(r -> r.getItemsToCreate().length).collect(Collectors.toList());
    }

    @Test
    void respectsServerLimitAndPreservesEveryTagAcrossBatches() throws Exception {
        serverLimit = 50;
        advertise(new DataValue(new Variant(uint(serverLimit))));
        List<TagDefinition> tags = tags(101);
        OpcConnection.createMonitoredItems(
                client, subscription, tags, (tag, value) -> {}, new ConnectionAttempt(), 1000);
        assertEquals(Arrays.asList(50, 50, 1), batchSizes());
        assertEquals(tags.size(), subscription.getMonitoredItems().size());
        List<MonitoredItemCreateRequest> requests =
                sent.stream()
                        .flatMap(r -> Arrays.stream(r.getItemsToCreate()))
                        .collect(Collectors.toList());
        Set<Object> handles = new HashSet<>();
        for (int i = 0; i < tags.size(); i++) {
            TagDefinition tag = tags.get(i);
            MonitoredItemCreateRequest request = requests.get(i);
            assertEquals(tag.nodeId(), request.getItemToMonitor().getNodeId());
            MonitoringParameters parameters = request.getRequestedParameters();
            assertEquals(tag.samplingIntervalMs(), parameters.getSamplingInterval());
            assertEquals(uint(tag.queueSize()), parameters.getQueueSize());
            assertEquals(tag.discardOldest(), parameters.getDiscardOldest());
            assertTrue(handles.add(parameters.getClientHandle()));
        }
    }

    static Stream<DataValue> absentInvalidOrLargerLimits() {
        return Stream.of(
                new DataValue(new StatusCode(StatusCodes.Bad_NodeIdUnknown)),
                new DataValue(new StatusCode(StatusCodes.Bad_UserAccessDenied)),
                new DataValue(Variant.NULL_VALUE),
                new DataValue(new Variant("50")),
                new DataValue(new Variant(uint(0))),
                new DataValue(new Variant(uint(100))),
                new DataValue(new Variant(uint(1000))),
                new DataValue(new Variant(uint(0xffffffffL))));
    }

    @ParameterizedTest
    @MethodSource("absentInvalidOrLargerLimits")
    void retainsLocalCapWhenNoSmallerUsableLimitExists(DataValue limit) throws Exception {
        advertise(limit);
        OpcConnection.createMonitoredItems(
                client, subscription, tags(101), (tag, value) -> {}, new ConnectionAttempt(), 1000);
        assertEquals(Arrays.asList(100, 1), batchSizes());
    }

    @ParameterizedTest
    @ValueSource(longs = {StatusCodes.Bad_ServiceUnsupported, StatusCodes.Bad_UserAccessDenied})
    void retainsLocalCapWhenTheServerRejectsTheOptionalLimitRead(long status) throws Exception {
        limitRead.completeExceptionally(serviceFault(LIMIT_HANDLE, status));
        List<TagDefinition> tags = tags(101);
        OpcConnection.createMonitoredItems(
                client, subscription, tags, (tag, value) -> {}, new ConnectionAttempt(), 1000);
        verify(client).sendRequest(any(ReadRequest.class));
        assertEquals(Arrays.asList(100, 1), batchSizes());
        assertEquals(
                tags.stream().map(TagDefinition::nodeId).collect(Collectors.toSet()),
                subscription.getMonitoredItems().stream()
                        .map(item -> item.getReadValueId().getNodeId())
                        .collect(Collectors.toSet()));
    }

    @ParameterizedTest
    @ValueSource(longs = {StatusCodes.Bad_ServiceUnsupported, StatusCodes.Bad_UserAccessDenied})
    void propagatesSessionFaultsBeforeReadingTheLimit(long status) {
        UaServiceFaultException fault = serviceFault(LIMIT_HANDLE, status);
        CompletableFuture<OpcUaSession> session = new CompletableFuture<>();
        session.completeExceptionally(fault);
        doReturn(session).when(client).getSession();
        assertSetupFailure(fault);
        verify(client, never()).sendRequest(any(ReadRequest.class));
    }

    static Stream<Exception> fatalLimitReadFailures() {
        return Stream.of(
                serviceFault(uint(0), StatusCodes.Bad_UserAccessDenied),
                serviceFault(
                        uint(LIMIT_HANDLE.longValue() + 1), StatusCodes.Bad_ServiceUnsupported),
                serviceFault(LIMIT_HANDLE, StatusCodes.Bad_SessionIdInvalid),
                serviceFault(LIMIT_HANDLE, StatusCodes.Bad_Timeout),
                new UaException(StatusCodes.Bad_UserAccessDenied),
                new UaException(StatusCodes.Bad_ServiceUnsupported),
                new UaException(StatusCodes.Bad_ConnectionClosed));
    }

    @ParameterizedTest
    @MethodSource("fatalLimitReadFailures")
    void propagatesOtherLimitReadFailures(Exception failure) {
        limitRead.completeExceptionally(failure);
        assertSetupFailure(failure);
        verify(client).sendRequest(any(ReadRequest.class));
    }

    private void assertSetupFailure(Exception failure) {
        ExecutionException error =
                assertThrows(
                        ExecutionException.class,
                        () -> createOneItem(new ConnectionAttempt(), 1000));
        assertSame(failure, error.getCause());
        assertTrue(sent.isEmpty());
    }

    @Test
    void stopsWhenTheLimitReadReturnsNoResults() {
        advertise();
        assertThrows(
                IllegalStateException.class, () -> createOneItem(new ConnectionAttempt(), 1000));
        assertTrue(sent.isEmpty());
    }

    @Test
    void sessionTimeoutLeavesTheSharedSessionFutureIntact() {
        CompletableFuture<OpcUaSession> session = new CompletableFuture<>();
        doReturn(session).when(client).getSession();
        assertThrows(TimeoutException.class, () -> createOneItem(new ConnectionAttempt(), 25));
        assertFalse(session.isDone());
        verify(client, never()).sendRequest(any(ReadRequest.class));
        assertTrue(sent.isEmpty());
    }

    @Test
    void doesNotSendTheLimitReadAfterTheDeadlineExpires() {
        AtomicLong now = new AtomicLong();
        ConnectionAttempt attempt = new ConnectionAttempt(null, now::get);
        advertise(new DataValue(new Variant(uint(1))));
        doAnswer(
                        call -> {
                            now.set(TimeUnit.SECONDS.toNanos(1));
                            return requestHeader(TOKEN);
                        })
                .when(client)
                .newRequestHeader(TOKEN);
        assertThrows(TimeoutException.class, () -> createOneItem(attempt, 1000));
        verify(client, never()).sendRequest(any(ReadRequest.class));
        assertTrue(sent.isEmpty());
    }

    @Test
    void timesOutTheLimitReadBeforeCreatingItems() {
        assertThrows(TimeoutException.class, () -> createOneItem(new ConnectionAttempt(), 100));
        assertTrue(limitRead.isCancelled());
        assertTrue(sent.isEmpty());
    }

    @Test
    void stoppingSetupCancelsThePendingLimitRead() {
        ConnectionAttempt attempt = new ConnectionAttempt();
        onLimitRead = attempt::cancel;
        assertThrows(CancellationException.class, () -> createOneItem(attempt, 1000));
        assertTrue(limitRead.isCancelled());
        assertTrue(sent.isEmpty());
    }

    @Test
    void interruptedLimitReadPreservesTheInterruptFlag() {
        onLimitRead = () -> Thread.currentThread().interrupt();
        try {
            assertThrows(
                    InterruptedException.class, () -> createOneItem(new ConnectionAttempt(), 1000));
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        assertTrue(limitRead.isCancelled());
        assertTrue(sent.isEmpty());
    }

    @Test
    void recoversFromAnUnadvertisedServerItemLimit() throws Exception {
        serverLimit = 50;
        advertise(new DataValue(new StatusCode(StatusCodes.Bad_NodeIdUnknown)));
        OpcConnection.createMonitoredItems(
                client, subscription, tags(101), (tag, value) -> {}, new ConnectionAttempt(), 1000);
        assertEquals(101, subscription.getMonitoredItems().size());
        assertEquals(Arrays.asList(100, 50, 50, 1), batchSizes());
    }

    @ParameterizedTest
    @ValueSource(longs = {StatusCodes.Bad_TooManyOperations, StatusCodes.Bad_RequestTooLarge})
    void shrinksStaleLimitWithoutRepeatingAcceptedChunksOrMisroutingValues(long status)
            throws Exception {
        rejectionStatus = status;
        serverLimit = 3;
        lowerLimitAfterItems = 3;
        advertise(new DataValue(new Variant(uint(3))));
        List<TagDefinition> tags = tags(8);
        Map<TagDefinition, DataValue> received = new LinkedHashMap<>();
        OpcConnection.createMonitoredItems(
                client, subscription, tags, received::put, new ConnectionAttempt(), 1000);
        assertEquals(Arrays.asList(3, 3, 1, 1, 1, 1, 1), batchSizes());
        assertEquals(8, subscription.getMonitoredItems().size());
        Set<NodeId> nodes = new HashSet<>();
        // Deliver through Milo's installed consumer, without a network or mock subscription.
        java.lang.reflect.Method notify =
                org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaMonitoredItem.class
                        .getDeclaredMethod("onValueArrived", DataValue.class);
        notify.setAccessible(true);
        for (org.eclipse.milo.opcua.sdk.client.api.subscriptions.UaMonitoredItem item :
                subscription.getMonitoredItems()) {
            assertTrue(nodes.add(item.getReadValueId().getNodeId()));
            notify.invoke(
                    item,
                    new DataValue(
                            new Variant(item.getReadValueId().getNodeId().toParseableString())));
        }
        assertEquals(8, received.size());
        for (TagDefinition tag : tags)
            assertEquals(tag.nodeId().toParseableString(), received.get(tag).getValue().getValue());
    }

    @ParameterizedTest
    @ValueSource(longs = {StatusCodes.Bad_TooManyOperations, StatusCodes.Bad_RequestTooLarge})
    void stopsWhenEvenOneItemExceedsTheLimit(long status) {
        rejectionStatus = status;
        serverLimit = 0;
        advertise(new DataValue(new Variant(uint(100))));
        Exception error =
                assertThrows(
                        Exception.class,
                        () ->
                                OpcConnection.createMonitoredItems(
                                        client,
                                        subscription,
                                        tags(3),
                                        (tag, value) -> {},
                                        new ConnectionAttempt(),
                                        1000));
        assertEquals(status, UaException.extractStatusCode(error).get().getValue());
        assertEquals(Arrays.asList(3, 1), batchSizes());
        assertTrue(subscription.getMonitoredItems().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(
            longs = {
                StatusCodes.Bad_UserAccessDenied,
                StatusCodes.Bad_Timeout,
                StatusCodes.Bad_ResponseTooLarge
            })
    void doesNotRetryOtherServiceFailures(long status) {
        serverLimit = 0;
        rejectionStatus = status;
        advertise(new DataValue(new Variant(uint(100))));
        Exception error =
                assertThrows(
                        Exception.class,
                        () ->
                                OpcConnection.createMonitoredItems(
                                        client,
                                        subscription,
                                        tags(3),
                                        (tag, value) -> {},
                                        new ConnectionAttempt(),
                                        1000));
        assertEquals(status, UaException.extractStatusCode(error).get().getValue());
        assertEquals(Collections.singletonList(3), batchSizes());
    }

    @Test
    void stopsAfterAChannelAbortWithARequestSizeStatus() {
        MessageAbortException abort = mock(MessageAbortException.class);
        when(abort.getStatusCode()).thenReturn(new StatusCode(StatusCodes.Bad_RequestTooLarge));
        CompletableFuture<CreateMonitoredItemsResponse> failed = new CompletableFuture<>();
        failed.completeExceptionally(abort);
        doReturn(failed).when(client).sendRequest(any(CreateMonitoredItemsRequest.class));
        advertise(new DataValue(new Variant(uint(100))));
        ExecutionException error =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                OpcConnection.createMonitoredItems(
                                        client,
                                        subscription,
                                        tags(3),
                                        (tag, value) -> {},
                                        new ConnectionAttempt(),
                                        1000));
        assertSame(abort, error.getCause());
        verify(client, times(1)).sendRequest(any(CreateMonitoredItemsRequest.class));
    }

    @Test
    void cancellationStopsAdaptiveRetries() {
        serverLimit = 0;
        ConnectionAttempt attempt = new ConnectionAttempt();
        onRejection = attempt::cancel;
        advertise(new DataValue(new Variant(uint(100))));
        assertThrows(
                CancellationException.class,
                () ->
                        OpcConnection.createMonitoredItems(
                                client, subscription, tags(3), (tag, value) -> {}, attempt, 1000));
        assertEquals(Collections.singletonList(3), batchSizes());
    }

    @ParameterizedTest
    @ValueSource(longs = {StatusCodes.Bad_TooManyOperations, StatusCodes.Bad_RequestTooLarge})
    void doesNotRetryPerItemFailuresAsAServiceRejection(long status) {
        itemStatus = new StatusCode(status);
        advertise(new DataValue(new Variant(uint(100))));
        IllegalStateException error =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                OpcConnection.createMonitoredItems(
                                        client,
                                        subscription,
                                        tags(3),
                                        (tag, value) -> {},
                                        new ConnectionAttempt(),
                                        1000));
        assertTrue(error.getMessage().contains("Server rejected monitored item"));
        assertEquals(Collections.singletonList(3), batchSizes());
    }
}
