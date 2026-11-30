package org.flexlb.balance.schedulev2.decode;

import org.flexlb.balance.endpoint.DecodeEndpoint;
import org.flexlb.balance.endpoint.DecodeEndpoint.PreemptionBeginResult;
import org.flexlb.balance.endpoint.EndpointRegistry;
import org.flexlb.balance.eviction.DecodePreemptionCoordinator;
import org.flexlb.balance.scheduler.CancelReason;
import org.flexlb.balance.scheduler.EndpointEventHandler;
import org.flexlb.balance.scheduler.PlacementAvailability;
import org.flexlb.balance.scheduler.QueueCapacity;
import org.flexlb.balance.scheduler.RequestRegistry;
import org.flexlb.balance.scheduler.SchedulingTestConfig;
import org.flexlb.balance.schedulev2.PrefillPublishCheck;
import org.flexlb.balance.schedulev2.QueueBlockReason;
import org.flexlb.balance.schedulev2.RequestCleanup;
import org.flexlb.balance.schedulev2.V2TestSupport;
import org.flexlb.balance.schedulev2.main.MainQueue;
import org.flexlb.balance.schedulev2.prefill.DispatchedRequest;
import org.flexlb.balance.schedulev2.request.Request;
import org.flexlb.balance.schedulev2.request.RequestTable;
import org.flexlb.balance.schedulev2.request.Stage;
import org.flexlb.balance.strategy.DecodeSelector;
import org.flexlb.balance.strategy.SelectedDecode;
import org.flexlb.config.ConfigService;
import org.flexlb.config.DispatcherConfig;
import org.flexlb.config.FlexlbConfig;
import org.flexlb.config.QueueOrderingConfig;
import org.flexlb.dao.BalanceContext;
import org.flexlb.dao.loadbalance.Response;
import org.flexlb.dao.loadbalance.StrategyErrorType;
import org.flexlb.dao.master.WorkerStatus;
import org.flexlb.dao.route.DecodeRequirement;
import org.flexlb.dao.route.RoleType;
import org.flexlb.engine.grpc.EngineRpcService.TaskInfoPB;
import org.flexlb.engine.grpc.EngineRpcService.WorkerStatusPB;
import org.flexlb.enums.DecodeTaskPhase;
import org.flexlb.enums.TaskPhase;
import org.flexlb.service.grpc.EngineStatusConverter;
import org.flexlb.service.grpc.WorkerStatusPBs;
import org.flexlb.service.monitor.RequestSchedulerReporter;
import org.flexlb.service.monitor.V2QueueReporter;
import org.flexlb.sync.status.WorkerDirectory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DecodeQueueConsumerTest {

    private final FlexlbConfig config = SchedulingTestConfig.newConfig();
    private final ConfigService configService = mock(ConfigService.class);
    private final RequestSchedulerReporter reporter = mock(RequestSchedulerReporter.class);
    private final V2QueueReporter queueReporter = mock(V2QueueReporter.class);
    private final PrefillPublishCheck prefillCheck = mock(PrefillPublishCheck.class);
    private final DecodeQueue decodeQueue = new DecodeQueue(true, null);
    private final RequestTable requestTable = new RequestTable();
    private final QueueCapacity queueCapacity = new QueueCapacity();
    private final MainQueue mainQueue = new MainQueue(queueCapacity, 1, true, queueReporter);
    private final RequestCleanup cleanup = spy(new RequestCleanup(requestTable, mainQueue, queueCapacity,
            new org.flexlb.balance.schedulev2.prefill.PrefillQueueRegistry(),
            List.of(new DecodeQueueBucket(List.of(), decodeQueue))));
    private final DecodeSelector selector = mock(DecodeSelector.class);
    private final EndpointRegistry endpointRegistry = mock(EndpointRegistry.class);
    private final WorkerDirectory workerDirectory = new WorkerDirectory(endpointRegistry);
    private final PlacementAvailability availability = new PlacementAvailability();
    private final EndpointEventHandler endpointEvents = new EndpointEventHandler(mock(RequestRegistry.class),
            mock(org.flexlb.balance.schedulev2.prefill.PrefillQueueRegistry.class), configService, reporter);
    private final DecodeEndpoint decode = spy(new DecodeEndpoint(
            WorkerStatus.createDiscovered(RoleType.DECODE, "g", "127.0.0.2", 8080, 8081, "test", null, 0, 1, false),
            endpointEvents));
    private final DecodeEndpoint otherDecode = new DecodeEndpoint(
            WorkerStatus.createDiscovered(RoleType.DECODE, "g", "127.0.0.3", 8080, 8081, "test", null, 0, 1, false),
            endpointEvents);
    private final List<Request> requests = new ArrayList<>();
    private DecodeQueueConsumerPoll pool;

    DecodeQueueConsumerTest() {
        config.getDispatcher().setType(DispatcherConfig.Type.NON_BATCH_V2);
        config.getRouter().getRoles().getDecode().getAvailability().setMaxEngineRequests(1L);
        when(configService.loadBalanceConfig()).thenReturn(config);
        when(prefillCheck.isAvailable(any())).thenReturn(true);
        when(selector.select(any(), any(), isNull())).thenAnswer(call -> success(decode));
        when(endpointRegistry.decodeRoutingEntries())
                .thenAnswer(call -> EndpointRegistry.getEndpointsByRole(RoleType.DECODE)
                        .entrySet()
                        .stream()
                        .map(entry -> Map.entry(entry.getKey(), (DecodeEndpoint) entry.getValue()))
                        .toList());
    }

    @AfterEach
    void close() {
        for (Request request : requests) {
            request.cancel(CancelReason.CLIENT_CANCELLED);
        }
        if (pool != null) {
            pool.close();
        }
        decode.close();
        otherDecode.close();
        EndpointRegistry.getEndpointsByRole(RoleType.DECODE).clear();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 8})
    void publishesQueuedRequestsWithConfiguredConsumerCount(int count) throws Exception {
        config.getRouter().getRoles().getDecode().getAvailability().setMaxEngineRequests(64L);
        for (int i = 1; i <= 32; i++) {
            addWaiting(Integer.toString(i), 30);
        }
        start(count);
        for (Request request : requests) {
            assertTrue(response(request).isSuccess());
        }
        pool.close();
        assertEquals(32, decode.getInflightCount());
        assertEquals(0, requestTable.size());
        assertEquals(0, decodeQueue.waitingCount());
    }

    @Test
    void singleConsumerTakesHigherPriorityThenFifoWithinSamePriority() throws Exception {
        config.getRouter().getRoles().getDecode().getAvailability().setMaxEngineRequests(10L);
        Request low = addWaiting("1", 30);
        Request high = addWaiting("2", 80);
        Request nextHigh = addWaiting("3", 80);
        List<String> selected = new ArrayList<>();
        doAnswer(call -> {
            DecodeRequirement requirement = call.<BalanceContext>getArgument(0).getDecodeRequirement();
            selected.add(requirement.requestId());
            return success(decode);
        }).when(selector).select(any(), any(), isNull());
        start(1);

        assertTrue(response(low).isSuccess());
        assertTrue(response(high).isSuccess());
        assertTrue(response(nextHigh).isSuccess());
        pool.close();
        assertEquals(List.of("2", "3", "1"), selected);
    }

    @Test
    void multipleConsumersSelectConcurrentlyAndEachRequestIsPublishedOnce() throws Exception {
        config.getRouter().getRoles().getDecode().getAvailability().setMaxEngineRequests(10L);
        Request first = addWaiting("1", 30);
        Request second = addWaiting("2", 30);
        decodeQueue.addWaiting(first);
        CountDownLatch selecting = new CountDownLatch(2);
        CountDownLatch releaseSelection = new CountDownLatch(1);
        doAnswer(call -> {
            assertTrue(Thread.currentThread().getName().startsWith("flexlb-v2-decode-consumer-"));
            selecting.countDown();
            assertTrue(releaseSelection.await(5, TimeUnit.SECONDS));
            return success(decode);
        }).when(selector).select(any(), any(), isNull());
        start(2);
        try {
            assertTrue(selecting.await(5, TimeUnit.SECONDS));
        } finally {
            releaseSelection.countDown();
        }

        assertTrue(response(first).isSuccess());
        assertTrue(response(second).isSuccess());
        pool.close();
        assertEquals(2, decode.getInflightCount());
        verify(selector, times(1)).select(eq(first.ctx()), any(), isNull());
        verify(selector, times(1)).select(eq(second.ctx()), any(), isNull());
        assertEquals(0, requestTable.size());
    }

    @Test
    void concurrentConsumersCannotOverReserveSameDecode() throws Exception {
        Request first = addWaiting("1", 30);
        Request second = addWaiting("2", 30);
        CountDownLatch selecting = new CountDownLatch(2);
        CountDownLatch releaseSelection = new CountDownLatch(1);
        CountDownLatch published = new CountDownLatch(1);
        first.future().thenRun(published::countDown);
        second.future().thenRun(published::countDown);
        doAnswer(call -> {
            selecting.countDown();
            assertTrue(releaseSelection.await(5, TimeUnit.SECONDS));
            return success(decode);
        }).when(selector).select(any(), any(), isNull());
        start(2);
        try {
            assertTrue(selecting.await(5, TimeUnit.SECONDS));
        } finally {
            releaseSelection.countDown();
        }
        assertTrue(published.await(5, TimeUnit.SECONDS));
        pool.close();

        assertEquals(1, decode.getInflightCount());
        assertEquals(1L, requests.stream().filter(r -> r.stage() == Stage.PUBLISHED).count());
        verify(prefillCheck, times(1)).release(any());
    }

    @ParameterizedTest
    @EnumSource(value = CancelReason.class, names = {"CLIENT_CANCELLED", "DEADLINE_EXCEEDED"})
    void decodeBlockedRequestKeepsPrefillSlotUntilCancelled(CancelReason cancelReason) throws Exception {
        Request request = addWaiting("1", 30);
        var prefillQueue = request.selectedPrefill().endpoint().prefillQueue();
        CountDownLatch selecting = new CountDownLatch(1);
        doAnswer(call -> {
            selecting.countDown();
            return null;
        }).when(selector).select(any(), any(), isNull());
        start(1);
        assertTrue(selecting.await(5, TimeUnit.SECONDS));
        assertEquals(1L, prefillQueue.inflightCount());
        verify(prefillCheck, never()).release(request);
        assertEquals(Stage.DECODE_WAITING, request.stage());
        assertEquals(1, requestTable.size());
        assertEquals(0, decodeQueue.waitingCount());

        request.cancel(cancelReason);
        pool.close();
        assertEquals(0L, prefillQueue.inflightCount());
        verify(prefillCheck).release(request);
        assertNull(request.decodeChoice());
        assertEquals(0L, queueCapacity.globalQueueAndEngineSubQueueCount());
    }

    @Test
    void anotherConsumerCanPublishWhileLargeRequestWaits() throws Exception {
        Request large = addWaiting("1", 30);
        Request small = addWaiting("2", 30);
        doAnswer(call -> call.getArgument(0) == large.ctx() ? null : success(decode)).when(selector)
                .select(any(), any(), isNull());
        start(2);

        assertTrue(response(small).isSuccess());
        assertFalse(large.future().isDone());
        large.cancel(CancelReason.CLIENT_CANCELLED);
        pool.close();
        assertEquals(1, decode.getInflightCount());
    }

    @Test
    void publishedAddressesRetainReservationsAndReleaseQueueQuota() throws Exception {
        Request request = addWaiting("1", 30);
        assertTrue(queueCapacity.tryReserveEngineSubQueueSlot(config, RoleType.PREFILL, 1));
        request.holdQueueSlot(RoleType.PREFILL);
        start(1);

        Response response = response(request);
        assertTrue(response.isSuccess());
        pool.close();
        assertSame(request.selectedPrefill().serverStatus(), response.getServerStatus().get(0));
        assertEquals("127.0.0.2", response.getServerStatus().get(1).getServerIp());
        assertNotNull(decode.reservationHandle("1"));
        assertEquals(0, requestTable.size());
        assertEquals(0L, queueCapacity.globalQueueAndEngineSubQueueCount());
        assertEquals(0, queueCapacity.engineSubQueueWaiting(RoleType.PREFILL));
        verify(prefillCheck, never()).release(request);
    }

    @Test
    void releasedDecodeCapacityLetsWaitingConsumerPublish() throws Exception {
        Request first = addWaiting("1", 30);
        CountDownLatch tried = new CountDownLatch(1);
        doAnswer(call -> {
            DecodeRequirement requirement = call.<BalanceContext>getArgument(0).getDecodeRequirement();
            if ("2".equals(requirement.requestId())) {
                tried.countDown();
                return SelectedDecode.whenAllCandidatesFull(decode);
            }
            return success(decode);
        }).when(selector).select(any(), any(), isNull());
        start(1);
        assertTrue(response(first).isSuccess());
        Request second = addWaiting("2", 30);
        assertTrue(tried.await(5, TimeUnit.SECONDS));

        decode.release(first.decodeChoice().reservation(), DecodeEndpoint.ReleaseReason.EXPIRED);
        assertTrue(response(second).isSuccess());
        pool.close();
        assertEquals(1, decode.getInflightCount());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retirementKeepsSelectedRouteButNewRequestsUseAnotherDecode(boolean retireBeforeReserve) throws Exception {
        var running = WorkerStatusPB.newBuilder()
                .setAlive(true)
                .setStatusVersion(1L)
                .setRoleType(WorkerStatusPBs.role(RoleType.DECODE))
                .setTotalKvCache(1000L)
                .setAvailableKvCache(1000L)
                .setRunningQueryLen(1);
        updateDecodeStatus(decode, running, false);
        updateDecodeStatus(otherDecode, running, false);
        register(decode);
        DecodeSelector realSelector = new DecodeSelector(workerDirectory);
        when(selector.select(any(), any(), isNull())).thenAnswer(call -> {
            var selection = realSelector.select(call.getArgument(0), call.getArgument(1), null);
            if (retireBeforeReserve && selection != null && selection.endpoint() == decode) {
                retireSelectedDecode();
            }
            return selection;
        });
        doAnswer(call -> {
            var reserved = (DecodeEndpoint.DispatchReservation) call.callRealMethod();
            assertNotNull(reserved);
            retireSelectedDecode();
            return reserved;
        }).when(decode).reserveForDispatch(eq("1"), anyLong(), anyLong(), anyInt(), any());

        Request first = addWaiting("1", 30);
        start(1);
        assertEquals(decode.getIp(), response(first).getServerStatus().getLast().getServerIp());
        Request second = addWaiting("2", 30);
        assertEquals(otherDecode.getIp(), response(second).getServerStatus().getLast().getServerIp());
        pool.close();

        assertEquals(0, decode.getInflightCount());
        assertNotNull(otherDecode.reservationHandle("2"));
    }

    private void retireSelectedDecode() {
        EndpointRegistry.getEndpointsByRole(RoleType.DECODE).remove(decode.ipPort(), decode);
        decode.close();
        register(otherDecode);
    }

    @Test
    void cancellationDuringReserveReleasesLocalResources() throws Exception {
        Request request = addWaiting("1", 30);
        doAnswer(call -> {
            Object result = call.callRealMethod();
            request.cancel(CancelReason.CLIENT_CANCELLED);
            return result;
        }).when(decode).reserveForDispatch(eq("1"), anyLong(), anyLong(), anyInt(), any());
        start(1);

        assertFalse(response(request).isSuccess());
        pool.close();
        assertNull(request.decodeChoice());
        assertNull(decode.reservationHandle("1"));
        verify(prefillCheck).release(request);
    }

    @Test
    void cancellationDuringSelectionDoesNotPublishOrLeakResources() throws Exception {
        Request request = addWaiting("1", 30);
        doAnswer(call -> {
            request.cancel(CancelReason.CLIENT_CANCELLED);
            return success(decode);
        }).when(selector).select(eq(request.ctx()), any(), isNull());
        start(1);

        assertFalse(response(request).isSuccess());
        pool.close();
        assertEquals(0, decode.routingView().totalLoad());
        assertNull(request.decodeChoice());
        verify(prefillCheck).release(request);
    }

    @Test
    void prefillUnavailableAtLoopStartReturnsToMainWithoutReservingDecode() throws Exception {
        Request request = addWaiting("1", 30);
        when(prefillCheck.isAvailable(request)).thenReturn(false);
        CountDownLatch returned = new CountDownLatch(1);
        doAnswer(call -> {
            Object result = call.callRealMethod();
            returned.countDown();
            return result;
        }).when(cleanup).returnToMain(eq(request), any());
        start(1);

        assertTrue(returned.await(5, TimeUnit.SECONDS));
        pool.close();
        assertEquals(Stage.MAIN_WAITING, request.stage());
        assertFalse(request.future().isDone());
        assertNull(request.selectedPrefill());
        assertNull(request.decodeChoice());
        assertEquals(1, mainQueue.size());
        assertEquals(1L, queueCapacity.globalQueueAndEngineSubQueueCount());
        assertEquals(0, decode.getInflightCount());
        verify(selector, never()).select(any(), any(), isNull());
        verify(prefillCheck).release(request);
    }

    @Test
    void prefillUnavailableOnRetryReturnsToMainAndReleasesHeldSlot() throws Exception {
        Request request = addWaiting("1", 30);
        AtomicBoolean prefillAvailable = new AtomicBoolean(true);
        when(prefillCheck.isAvailable(request)).thenAnswer(call -> prefillAvailable.get());
        doAnswer(call -> {
            prefillAvailable.set(false);
            return null;
        }).when(selector).select(eq(request.ctx()), any(), isNull());
        CountDownLatch returned = new CountDownLatch(1);
        doAnswer(call -> {
            Object result = call.callRealMethod();
            returned.countDown();
            return result;
        }).when(cleanup).returnToMain(eq(request), any());
        start(1);

        assertTrue(returned.await(5, TimeUnit.SECONDS));
        pool.close();
        assertEquals(Stage.MAIN_WAITING, request.stage());
        assertFalse(request.future().isDone());
        assertEquals(1, mainQueue.size());
        assertEquals(0, decode.getInflightCount());
        verify(selector, times(1)).select(eq(request.ctx()), any(), isNull());
        verify(prefillCheck).release(request);
    }

    @Test
    void cancellationAtLoopPrefillCheckDoesNotRequeueEndedRequest() throws Exception {
        Request request = addWaiting("1", 30);
        when(prefillCheck.isAvailable(request)).thenAnswer(call -> {
            request.cancel(CancelReason.CLIENT_CANCELLED);
            return false;
        });
        start(1);

        assertFalse(response(request).isSuccess());
        pool.close();
        assertEquals(0, mainQueue.size());
        assertNull(request.decodeChoice());
        assertEquals(0, decode.getInflightCount());
    }

    @Test
    void consumerContinuesAfterSelectionError() throws Exception {
        Request first = addWaiting("1", 30);
        doAnswer(call -> {
            throw new AssertionError("test selection failure");
        }).when(selector).select(eq(first.ctx()), any(), isNull());
        start(1);
        assertEquals(StrategyErrorType.DISPATCH_FAILED.getErrorCode(), response(first).getCode());

        Request next = addWaiting("2", 30);
        assertTrue(response(next).isSuccess());
        pool.close();
    }

    @Test
    void requirementFailureFailsRequestWithoutReservation() throws Exception {
        config.getRouter().getRoles().getDecode().getAvailability().setMaxKvUsagePercent(0L);
        Request request = addWaiting("1", 30);
        register(decode);
        DecodeSelector realSelector = new DecodeSelector(workerDirectory);
        when(selector.select(any(), any(), isNull()))
                .thenAnswer(call -> realSelector.select(call.getArgument(0), call.getArgument(1), null));
        start(1);

        assertEquals(StrategyErrorType.DISPATCH_FAILED.getErrorCode(), response(request).getCode());
        pool.close();
        assertNull(decode.reservationHandle("1"));
        verify(selector).select(any(), any(), isNull());
        verify(prefillCheck).release(request);
    }

    @Test
    void reservationRaceReselectsAnotherDecodeWithoutPreemption() throws Exception {
        config.queueScheduler().getOrdering().setType(QueueOrderingConfig.Type.PRIORITY);
        config.getRouter().getRoles().getDecode().getCostEstimator().setExpression("kvcache_used_ratio");
        var running = WorkerStatusPB.newBuilder()
                .setAlive(true)
                .setStatusVersion(1L)
                .setRoleType(WorkerStatusPBs.role(RoleType.DECODE))
                .setTotalKvCache(1000L)
                .setAvailableKvCache(1000L)
                .setRunningQueryLen(1);
        updateDecodeStatus(decode, running, false);
        updateDecodeStatus(otherDecode, running.setAvailableKvCache(900L), false);
        register(decode);
        register(otherDecode);
        DecodeSelector realSelector = new DecodeSelector(workerDirectory);
        when(selector.select(any(), any(), isNull()))
                .thenAnswer(call -> realSelector.select(call.getArgument(0), call.getArgument(1), null));
        doAnswer(call -> {
            assertNotNull(decode.reserveUnqueued("2", 16L, 16L, 30));
            return call.callRealMethod();
        }).when(decode).reserveForDispatch(eq("1"), anyLong(), anyLong(), anyInt(), any());

        Request request = addWaiting("1", 80);
        start(1);

        Response result = response(request);
        assertTrue(result.isSuccess());
        pool.close();
        assertEquals(otherDecode.getIp(), result.getServerStatus().getLast().getServerIp());
        assertTrue(result.getServerStatus().getLast().getPreemptRequestIds().isEmpty());
        verify(selector, times(2)).select(eq(request.ctx()), eq("g"), isNull());
        verify(decode, never()).collectReturnPreemptionCandidates(any());
    }

    @Test
    void higherPriorityRequestPreemptsPublishedRequest() throws Exception {
        config.queueScheduler().getOrdering().setType(QueueOrderingConfig.Type.PRIORITY);
        doReturn(success(decode), SelectedDecode.whenAllCandidatesFull(decode)).when(selector)
                .select(any(), any(), isNull());
        Request low = addWaiting("1", 30);
        start(1);
        assertTrue(response(low).isSuccess());
        Request high = addWaiting("2", 80);

        assertTrue(response(high).isSuccess());
        pool.close();
        assertEquals(List.of("1"), high.future().join().getServerStatus().get(1).getPreemptRequestIds());
        verify(queueReporter).decodePreempted(80, 30, DecodeTaskPhase.ENGINE_MAY_HAVE_SEEN, decode.ipPort());
    }

    @Test
    void cancelledPreemptionDoesNotReportVictimAndCanBeRetried() throws Exception {
        config.queueScheduler().getOrdering().setType(QueueOrderingConfig.Type.PRIORITY);
        doReturn(success(decode), SelectedDecode.whenAllCandidatesFull(decode)).when(selector)
                .select(any(), any(), isNull());
        Request low = addWaiting("1", 30);
        doAnswer(call -> {
            DecodeEndpoint.ReservationHandle reservation = call.getArgument(0);
            if ("2".equals(reservation.requestId())) {
                requestTable.get("2").cancel(CancelReason.CLIENT_CANCELLED);
            }
            return call.callRealMethod();
        }).when(decode).acquireDispatchPermit(any(), any());
        start(1);
        assertTrue(response(low).isSuccess());
        Request high = addWaiting("2", 80);
        assertFalse(response(high).isSuccess());
        Request next = addWaiting("3", 80);

        assertTrue(response(next).isSuccess());
        pool.close();
        assertNull(decode.reservationHandle("2"));
        verify(queueReporter, times(1)).decodePreempted(80, 30, DecodeTaskPhase.ENGINE_MAY_HAVE_SEEN, decode.ipPort());
    }

    @ParameterizedTest
    @EnumSource(value = PreemptionBeginResult.class, names = {"VICTIM_GONE", "VICTIM_ALREADY_CLAIMED"})
    void stalePreemptionPlanLeavesNoReservationOrVictimIds(PreemptionBeginResult expectedRejection) throws Exception {
        config.queueScheduler().getOrdering().setType(QueueOrderingConfig.Type.PRIORITY);
        updateDecodeStatus(otherDecode, Map.of(), Map.of(), false);
        var plannedVictims = new CompletableFuture<List<DecodeEndpoint.ReservationHandle>>();
        var commitResult = new CompletableFuture<PreemptionBeginResult>();
        var allowCommit = new CountDownLatch(1);
        var allowRetry = new CountDownLatch(1);
        doAnswer(call -> {
            List<DecodeEndpoint.ReservationHandle> victims = call.getArgument(1);
            plannedVictims.complete(victims);
            assertTrue(allowCommit.await(5, TimeUnit.SECONDS));
            var result = (PreemptionBeginResult) call.callRealMethod();
            commitResult.complete(result);
            return result;
        }).when(decode).beginReturnedPreemption(anyLong(), any(), eq("2"), anyLong(), anyLong(), anyInt(), any());
        when(selector.select(any(), any(), isNull())).thenAnswer(call -> {
            if (commitResult.isDone()) {
                assertTrue(allowRetry.await(5, TimeUnit.SECONDS));
                return success(otherDecode);
            }
            if ("2".equals(call.<BalanceContext>getArgument(0).getRequestId())) {
                return SelectedDecode.whenAllCandidatesFull(decode);
            }
            return success(decode);
        });
        Request low = addWaiting("1", 30);
        start(1);
        assertTrue(response(low).isSuccess());
        var victim = low.decodeChoice().reservation();
        assertNotNull(victim);
        updateDecodeStatus(decode, Map.of("1", task("1", TaskPhase.RUNNING)), Map.of(), false);
        assertTrue(decode.isAcceptedByEngine(victim));
        Request high = addWaiting("2", 80);
        try {
            assertEquals(List.of(victim), plannedVictims.get(5, TimeUnit.SECONDS));
            if (expectedRejection == PreemptionBeginResult.VICTIM_GONE) {
                updateDecodeStatus(decode, Map.of(), Map.of("1", task("1", TaskPhase.RUNNING)), false);
                assertTrue(decode.resourceSnapshot().confirmed().isEmpty());
            } else {
                var requirement = high.ctx().getDecodeRequirement();
                assertEquals(PreemptionBeginResult.SUCCESS,
                        decode.beginReturnedPreemption(101L, List.of(victim), "3", requirement.inputKvTokens(),
                                requirement.inputAndMaxOutputKvTokens(), 90, requirement.capacity()));
            }
            var beforeCommit = decode.resourceSnapshot();
            allowCommit.countDown();

            assertEquals(expectedRejection, commitResult.get(5, TimeUnit.SECONDS));
            assertNull(decode.reservationHandle("2"));
            assertEquals(beforeCommit, decode.resourceSnapshot());
            assertFalse(high.future().isDone());
        } finally {
            allowCommit.countDown();
            allowRetry.countDown();
            decodeQueue.wake();
        }

        Response result = response(high);
        assertTrue(result.isSuccess());
        var decodeStatus = result.getServerStatus().getLast();
        assertEquals(otherDecode.getIp(), decodeStatus.getServerIp());
        assertTrue(decodeStatus.getPreemptRequestIds().isEmpty());
        verify(queueReporter, never()).decodePreempted(anyInt(), anyInt(), any(), any());
    }

    @Test
    void oversizedRequestCanUseEmptyDecodeWithoutPermit() throws Exception {
        Request request = addWaiting("1", 30);
        request.ctx().getRequest().setMaxNewTokens(2000);
        updateDecodeStatus(otherDecode, Map.of(), Map.of(), false);
        DecodeSelector realSelector = new DecodeSelector(workerDirectory);
        when(selector.select(any(), any(), isNull()))
                .thenAnswer(call -> realSelector.select(call.getArgument(0), call.getArgument(1), null));
        register(otherDecode);
        start(1);

        assertTrue(response(request).isSuccess());
        pool.close();
        assertSame(otherDecode, request.decodeChoice().endpoint());
        assertEquals(1, otherDecode.getInflightCount());
    }

    @Test
    void emptyDecodeShortcutWaitsUntilEveryDpRankIsRegistered() throws Exception {
        updateDpStatus(decode, 0);
        updateDpStatus(otherDecode, 1);
        register(decode);
        DecodeSelector realSelector = new DecodeSelector(workerDirectory);
        when(selector.select(any(), any(), isNull()))
                .thenAnswer(call -> realSelector.select(call.getArgument(0), call.getArgument(1), null));
        CountDownLatch blocked = new CountDownLatch(1);
        doAnswer(call -> {
            blocked.countDown();
            return null;
        }).when(queueReporter)
                .blocked(any(), eq(Stage.DECODE_WAITING), eq(QueueBlockReason.NO_AVAILABLE_DECODE), eq("all"));
        Request request = addWaiting("1", 30);
        start(1);

        assertTrue(blocked.await(5, TimeUnit.SECONDS));
        assertFalse(request.future().isDone());
        assertNull(decode.reservationHandle("1"));

        register(otherDecode);

        assertTrue(response(request).isSuccess());
        pool.close();
        assertEquals(1, decode.getInflightCount() + otherDecode.getInflightCount());
    }

    @Test
    void emptyDecodeShortcutDoesNotRecheckPrefillBeforePublish() throws Exception {
        Request request = addWaiting("1", 30);
        AtomicBoolean prefillAvailable = new AtomicBoolean(true);
        when(prefillCheck.isAvailable(request)).thenAnswer(call -> prefillAvailable.get());
        DecodeEndpoint emptyDecode = spy(otherDecode);
        doReturn(new SelectedDecode(emptyDecode, true)).when(selector).select(any(), any(), isNull());
        doAnswer(call -> {
            prefillAvailable.set(false);
            return call.callRealMethod();
        }).when(emptyDecode).reserveIfEmpty(any(), anyLong(), anyLong(), anyInt());
        register(emptyDecode);
        start(1);

        assertTrue(response(request).isSuccess());
        pool.close();
        assertFalse(prefillAvailable.get());
        assertEquals(1, otherDecode.getInflightCount());
        verify(prefillCheck, never()).release(request);
    }

    @Test
    void cancellationDuringEmptyReservationReleasesResources() throws Exception {
        Request request = addWaiting("1", 30);
        DecodeEndpoint emptyDecode = spy(otherDecode);
        doReturn(new SelectedDecode(emptyDecode, true)).when(selector).select(any(), any(), isNull());
        doAnswer(call -> {
            Object result = call.callRealMethod();
            request.cancel(CancelReason.CLIENT_CANCELLED);
            return result;
        }).when(emptyDecode).reserveIfEmpty(any(), anyLong(), anyLong(), anyInt());
        register(emptyDecode);
        start(1);

        assertFalse(response(request).isSuccess());
        pool.close();
        assertEquals(0, otherDecode.getInflightCount());
        assertNull(request.decodeChoice());
    }

    @Test
    void publishedReservationExpiresOnWorkerStatusTimeout() throws Exception {
        config.getRequestLifecycle().getRequest().setStatusUpdateTimeoutMs(1000L);
        Request request = addWaiting("1", 30);
        start(1);
        assertTrue(response(request).isSuccess());
        pool.close();
        markRequestStale(decode, "1");

        updateDecodeStatus(decode, Map.of(), Map.of(), false);
        assertNull(decode.reservationHandle("1"));
        verify(reporter).reportStatusUpdateTimeout(RoleType.DECODE, decode.ipPort());
    }

    @Test
    void missingActiveRequestKeepsCapacityUntilStatusTimeout() throws Exception {
        config.getRequestLifecycle().getRequest().setStatusUpdateTimeoutMs(Long.MAX_VALUE);
        Request request = addWaiting("1", 30);
        start(1);
        assertTrue(response(request).isSuccess());
        pool.close();
        updateDecodeStatus(decode, Map.of("1", task("1", TaskPhase.RECEIVED)), Map.of(), false);
        updateDecodeStatus(decode, Map.of(), Map.of(), false);
        assertNotNull(decode.reservationHandle("1"));
        assertEquals(1L, decode.routingView().totalLoad());
        verify(reporter, never()).reportStatusUpdateTimeout(RoleType.DECODE, decode.ipPort());

        config.getRequestLifecycle().getRequest().setStatusUpdateTimeoutMs(1000L);
        markRequestStale(decode, "1");
        updateDecodeStatus(decode, Map.of(), Map.of(), false);
        assertNull(decode.reservationHandle("1"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void finishedOrRetiredDuringPublicationDoesNotRecreateReservation(boolean retire) throws Exception {
        Request request = addWaiting("1", 30);
        request.future().thenRun(() -> {
            if (retire) {
                decode.close();
            } else {
                updateDecodeStatus(decode, Map.of(), Map.of("1", task("1", TaskPhase.RUNNING)), false);
            }
        });
        start(1);

        assertTrue(response(request).isSuccess());
        pool.close();
        assertNull(decode.reservationHandle("1"));
    }

    @Test
    void unchangedHeartbeatDoesNotExpireEmptyDecodeReservation() throws Exception {
        config.getRequestLifecycle().getRequest().setStatusUpdateTimeoutMs(1000L);
        Request request = addWaiting("1", 30);
        doReturn(new SelectedDecode(otherDecode, true)).when(selector).select(any(), any(), isNull());
        register(otherDecode);
        start(1);
        assertTrue(response(request).isSuccess());
        pool.close();
        markRequestStale(otherDecode, "1");
        updateDecodeStatus(otherDecode, Map.of(), Map.of(), true);
        assertNotNull(otherDecode.reservationHandle("1"));

        updateDecodeStatus(otherDecode, Map.of(), Map.of(), false);
        assertNull(otherDecode.reservationHandle("1"));
    }

    private void start(int count) {
        pool = new DecodeQueueConsumerPoll(count, List.of(decodeQueue), availability,
                queue -> new DecodeQueueConsumer(queue, cleanup, selector, new DecodePreemptionCoordinator(reporter),
                        prefillCheck, queueReporter, decodeQueue::wake));
        pool.start();
    }

    private Request addWaiting(String id, int priority) {
        Request request = V2TestSupport.request(config, id, priority, 16L);
        request.setQueueSeq(Long.parseLong(id));
        var prefillQueue = V2TestSupport.prefillEndpoint("p1:8000").prefillQueue();
        V2TestSupport.dispatch(prefillQueue, new DispatchedRequest(request, 0L, configService));
        assertNull(prefillQueue.tryAcquirePublishSlot(request, 1));
        request.selectedPrefill().serverStatus().setGroup("g");
        queueCapacity.increaseTotalQueueCount(request.future());
        requestTable.add(request);
        request.future().whenComplete((response, failure) -> {
            if (request.stage().isEnded()) {
                cleanup.releaseEnded(request);
            }
        });
        requests.add(request);
        decodeQueue.addWaiting(request);
        return request;
    }

    private static Response response(Request request) throws Exception {
        return request.future().get(5, TimeUnit.SECONDS);
    }

    private static SelectedDecode success(DecodeEndpoint endpoint) {
        return new SelectedDecode(endpoint, false);
    }

    private static void register(DecodeEndpoint endpoint) {
        EndpointRegistry.getEndpointsByRole(RoleType.DECODE).put(endpoint.getStatus().getLogicalIpPort(), endpoint);
    }

    @SuppressWarnings("unchecked")
    private static void markRequestStale(DecodeEndpoint endpoint, String id) {
        Object state = org.springframework.test.util.ReflectionTestUtils.getField(endpoint, "state");
        Map<String, org.flexlb.balance.endpoint.DecodeRequestState> requests =
                (Map<String, org.flexlb.balance.endpoint.DecodeRequestState>) org.springframework.test.util.ReflectionTestUtils
                        .getField(state, "decodeRequests");
        long staleAtMs = System.currentTimeMillis() - 10_000L;
        requests.get(id).setPublishedAtMs(staleAtMs);
        requests.get(id).setLastSeenAtMs(staleAtMs);
    }

    private static void updateDecodeStatus(DecodeEndpoint endpoint,
                                           Map<String, TaskInfoPB.Builder> active,
                                           Map<String, TaskInfoPB.Builder> finished,
                                           boolean sameVersion) {
        WorkerStatus status = endpoint.getStatus();
        WorkerStatusPB.Builder response = WorkerStatusPB.newBuilder();
        response.setAlive(true);
        response.setRoleType(WorkerStatusPBs.role(RoleType.DECODE));
        response.setTotalKvCache(1000L);
        response.setAvailableKvCache(1000L);
        WorkerStatusPBs.setRunningTasks(response, active);
        WorkerStatusPBs.setFinishedTasks(response, finished);
        response.setStatusVersion(sameVersion
                ? status.appliedStatusCursor().statusVersion()
                : Math.max(1L, status.appliedStatusCursor().statusVersion() + 1));
        updateDecodeStatus(endpoint, response, sameVersion);
    }

    private static void updateDpStatus(DecodeEndpoint endpoint, int rank) {
        WorkerStatusPB.Builder response = WorkerStatusPB.newBuilder();
        response.setAlive(true);
        response.setRoleType(WorkerStatusPBs.role(RoleType.DECODE));
        response.setStatusVersion(1L);
        response.setDpMasterAddress("127.0.0.2");
        response.setDpSize(2);
        response.setDpRank(rank);
        updateDecodeStatus(endpoint, response, false);
    }

    private static void updateDecodeStatus(DecodeEndpoint endpoint,
                                           WorkerStatusPB.Builder response,
                                           boolean sameVersion) {
        WorkerStatus status = endpoint.getStatus();
        Runnable notify;
        status.lock.lock();
        try {
            var observation = EngineStatusConverter.convertToStatusObservation(status, response.build());
            notify = sameVersion
                    ? endpoint.observeStatusHeartbeat(status, observation)
                    : endpoint.applyPreparedStatus(status, status.prepareNewStatus(observation));
        } finally {
            status.lock.unlock();
        }
        notify.run();
    }

    private static TaskInfoPB.Builder task(String id, TaskPhase phase) {
        TaskInfoPB.Builder task = TaskInfoPB.newBuilder();
        task.setRequestIdStr(id);
        WorkerStatusPBs.phase(task, phase);
        task.setInputLength(16L);
        return task;
    }
}
