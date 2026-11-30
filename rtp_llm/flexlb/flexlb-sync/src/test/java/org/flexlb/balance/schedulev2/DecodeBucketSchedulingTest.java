package org.flexlb.balance.schedulev2;

import org.flexlb.balance.endpoint.DecodeEndpoint;
import org.flexlb.balance.endpoint.EndpointRegistry;
import org.flexlb.balance.endpoint.PrefillEndpoint;
import org.flexlb.balance.eviction.DecodePreemptionCoordinator;
import org.flexlb.balance.scheduler.CancelReason;
import org.flexlb.balance.scheduler.DefaultRouter;
import org.flexlb.balance.scheduler.EndpointEventHandler;
import org.flexlb.balance.scheduler.PlacementAvailability;
import org.flexlb.balance.scheduler.QueueCapacity;
import org.flexlb.balance.scheduler.RequestRegistry;
import org.flexlb.balance.scheduler.SchedulingTestConfig;
import org.flexlb.balance.schedulev2.prefill.PrefillQueueRegistry;
import org.flexlb.balance.schedulev2.request.Request;
import org.flexlb.balance.schedulev2.request.Stage;
import org.flexlb.balance.strategy.CostBasedPrefillStrategy;
import org.flexlb.balance.strategy.DecodeSelector;
import org.flexlb.balance.strategy.PrefillCandidateWork;
import org.flexlb.balance.strategy.RequestWorkLoadEstimateResult;
import org.flexlb.cache.domain.CacheMatchResult;
import org.flexlb.cache.domain.CacheMatchSource;
import org.flexlb.config.ConfigService;
import org.flexlb.config.FlexlbConfig;
import org.flexlb.config.ModelMetaConfig;
import org.flexlb.dao.loadbalance.Response;
import org.flexlb.dao.loadbalance.ServerStatus;
import org.flexlb.dao.loadbalance.StrategyErrorType;
import org.flexlb.dao.master.WorkerHost;
import org.flexlb.dao.master.WorkerStatus;
import org.flexlb.dao.route.RoleType;
import org.flexlb.service.config.parser.ModelServiceConfigParser;
import org.flexlb.service.monitor.RequestSchedulerReporter;
import org.flexlb.service.monitor.V2QueueReporter;
import org.flexlb.sync.status.WorkerDirectory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DecodeBucketSchedulingTest {
    private static final String BUCKET_ROUTE =
            """
                    {"role_endpoints":[{"group":"g",
                      "prefill_endpoint":{"address":"p","discovery":{"type":"vipserver"}},
                      "decode_buckets":[
                        {"name":"short","constraints":[{"type":"INPUT_TOKENS","max":8191}],
                         "endpoint":{"address":"d-short","discovery":{"type":"vipserver"}}},
                        {"name":"long","endpoint":{"address":"d-long","discovery":{"type":"vipserver"}}}]}]}
                    """;
    private final FlexlbConfig config = SchedulingTestConfig.newConfig();
    private final ConfigService configService = mock(ConfigService.class);
    private final RequestSchedulerReporter reporter = mock(RequestSchedulerReporter.class);
    private final PrefillQueueRegistry queues = new PrefillQueueRegistry();
    private final EndpointEventHandler events =
            new EndpointEventHandler(mock(RequestRegistry.class), queues, configService, reporter);
    private final PrefillEndpoint prefill = V2TestSupport.prefillEndpoint("p:8000");
    private final Map<String, PrefillEndpoint> routablePrefills = new ConcurrentHashMap<>();
    private final DecodeEndpoint shortDecode = decode("127.0.0.2", "d-short");
    private final DecodeEndpoint longDecode = decode("127.0.0.3", "d-long");
    private final V2QueueReporter queueReporter = mock(V2QueueReporter.class);
    private RequestSchedulerV2 scheduler;

    @AfterEach
    void close() {
        if (scheduler != null) {
            scheduler.close();
        }
        shortDecode.close();
        longDecode.close();
    }

    @Test
    void blockedLongRequestsLeaveShortConsumerFreeAndCancelledWaiterReleasesPrefill() throws Exception {
        start(BUCKET_ROUTE, List.of(shortDecode, longDecode));
        var occupied = longDecode.reserveUnqueued("already-running", 8192L, 8192L, 90);
        CountDownLatch longBlocked = onLongDecodeBlocked();
        var firstLong = submit("first-long", 8192L, 40);
        assertTrue(longBlocked.await(5, TimeUnit.SECONDS));
        var cancelledLong = submit("second-long", 8193L, 40);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (prefill.prefillQueue().inflightCount() < 2 && System.nanoTime() < deadline) {
            Thread.sleep(2L);
        }
        assertEquals(2L, prefill.prefillQueue().inflightCount());

        var shortResult = deliveredDecode(submit("short", 8191L, 40));
        assertEquals(shortDecode.getIp(), shortResult.getServerIp());
        assertTrue(shortResult.getPreemptRequestIds().isEmpty());
        assertFalse(firstLong.isDone());
        assertFalse(cancelledLong.isDone());

        scheduler.cancelRequest("second-long", 0L, CancelReason.CLIENT_CANCELLED);
        assertEquals(StrategyErrorType.REQUEST_CANCELLED.getErrorCode(), cancelledLong.join().getCode());
        assertEquals(2L, prefill.prefillQueue().inflightCount());
        longDecode.release(occupied, DecodeEndpoint.ReleaseReason.EXPIRED);
        assertEquals(longDecode.getIp(), deliveredDecode(firstLong).getServerIp());
        assertNull(longDecode.reservationHandle("second-long"));
    }

    @Test
    void losingPrefillWhileLongDecodeIsFullRetainsDeadlineAndBucketOnRetry() throws Exception {
        var replacement = V2TestSupport.prefillEndpoint("127.0.0.4:8000");
        when(replacement.getIp()).thenReturn("127.0.0.4");
        start(BUCKET_ROUTE, List.of(shortDecode, longDecode), replacement);
        var occupied = longDecode.reserveUnqueued("already-running", 8192L, 8192L, 90);
        var firstDeadline = new CompletableFuture<Long>();
        var retryDeadline = new CompletableFuture<Long>();
        var deadlinesByPrefill = Map.of(prefill, firstDeadline, replacement, retryDeadline);
        doAnswer(call -> {
            Request waiting = call.getArgument(0);
            deadlinesByPrefill.get(waiting.selectedPrefill().endpoint())
                    .complete(waiting.ctx().getRequestExpiresAtMs());
            return null;
        }).when(queueReporter).blocked(any(), eq(Stage.DECODE_WAITING), any(), eq(longDecode.ipPort()));

        var context = V2TestSupport.request(config, "long-retry", 40, 8192L).ctx();
        long originalDeadline = context.getRequestExpiresAtMs();
        var future = scheduler.submit(context);
        assertEquals(originalDeadline, firstDeadline.get(5, TimeUnit.SECONDS));
        assertEquals(1L, prefill.prefillQueue().inflightCount());

        routablePrefills.remove(prefill.ipPort());
        assertEquals(originalDeadline, retryDeadline.get(5, TimeUnit.SECONDS));
        assertEquals(0L, prefill.prefillQueue().inflightCount());
        assertEquals(1L, replacement.prefillQueue().inflightCount());
        assertFalse(future.isDone());

        longDecode.release(occupied, DecodeEndpoint.ReleaseReason.EXPIRED);
        assertEquals(longDecode.getIp(), deliveredDecode(future).getServerIp());
        assertEquals(List.of(replacement.getIp()),
                future.join()
                        .getServerStatus()
                        .stream()
                        .filter(status -> status.getRole() == RoleType.PREFILL)
                        .map(ServerStatus::getServerIp)
                        .toList());
        assertEquals(0, shortDecode.getInflightCount());
    }

    @Test
    void returnPreemptionUsesOnlyVictimsFromTheSelectedBucket() throws Exception {
        SchedulingTestConfig.usePriorityQueue(config);
        start(BUCKET_ROUTE, List.of(shortDecode, longDecode));
        assertEquals(shortDecode.getIp(), deliveredDecode(submit("short-low", 16, 10)).getServerIp());
        assertEquals(longDecode.getIp(), deliveredDecode(submit("long-low", 8192, 30)).getServerIp());

        var high = deliveredDecode(submit("long-high", 8192, 80));
        assertEquals(longDecode.getIp(), high.getServerIp());
        assertEquals(List.of("long-low"), high.getPreemptRequestIds());

        CountDownLatch blocked = onLongDecodeBlocked();
        var samePriority = submit("another-long", 8192, 80);
        assertTrue(blocked.await(5, TimeUnit.SECONDS));
        assertFalse(samePriority.isDone());
        scheduler.cancelRequest("another-long", 0L, CancelReason.CLIENT_CANCELLED);
        assertEquals(List.of("short-low"), deliveredDecode(submit("short-high", 16, 80)).getPreemptRequestIds());
    }

    @Test
    void usesAvailableWorkerBeforeReturningAnyVictimsInTheSameBucket() throws Exception {
        SchedulingTestConfig.usePriorityQueue(config);
        var secondLongWorker = decode("127.0.0.4", "d-long");
        try {
            longDecode.reserveUnqueued("long-low", 8192L, 8192L, 20);
            start(BUCKET_ROUTE, List.of(shortDecode, longDecode, secondLongWorker));
            var result = deliveredDecode(submit("long-high", 8192, 80));
            assertEquals(secondLongWorker.getIp(), result.getServerIp());
            assertTrue(result.getPreemptRequestIds().isEmpty());
        } finally {
            secondLongWorker.close();
        }
    }

    @Test
    void legacyEndpointSelectsGroupMemberWithoutDiscoveryPoolMetadata() throws Exception {
        var legacyWorker = decode("127.0.0.4", null);
        try {
            start("""
                    {"role_endpoints":[{"group":"g",
                      "prefill_endpoint":{"address":"p","discovery":{"type":"vipserver"}},
                      "decode_endpoint":{"address":"legacy","discovery":{"type":"vipserver"}}}]}
                    """, List.of(legacyWorker));
            assertEquals(legacyWorker.getIp(), deliveredDecode(submit("legacy", 8192, 50)).getServerIp());
        } finally {
            legacyWorker.close();
        }
    }

    private void start(String modelRoute, List<DecodeEndpoint> workers, PrefillEndpoint... fallbackPrefills) {
        config.getDispatcher().setDecodeQueueThreads(2);
        config.getDispatcher().setMainQueueConsumerThreads(1);
        config.getDispatcher().setMaxInflightPerPrefillWorker(6);
        config.getRouter().getRoles().getDecode().getAvailability().setMaxEngineRequests(1L);
        when(configService.loadBalanceConfig()).thenReturn(config);
        var model = new ModelMetaConfig(ModelServiceConfigParser.parse(modelRoute));
        EndpointRegistry registry = mock(EndpointRegistry.class);
        when(registry.getEndpointCount(RoleType.PREFILL)).thenAnswer(call -> routablePrefills.size());
        when(registry.get(eq(RoleType.PREFILL), any())).thenAnswer(call -> routablePrefills.get(call.getArgument(1)));
        when(registry.decodeRoutingEntries())
                .thenReturn(workers.stream().map(worker -> Map.entry(worker.ipPort(), worker)).toList());
        var prefillWorkers = new ArrayList<>(List.of(prefill));
        prefillWorkers.addAll(List.of(fallbackPrefills));
        for (var worker : prefillWorkers) {
            routablePrefills.put(worker.ipPort(), worker);
            V2TestSupport.report(worker, 1L, 1_000_000L, 1_000_000L, Map.of());
            V2TestSupport.register(queues, worker);
        }
        var strategy = mock(CostBasedPrefillStrategy.class);
        var estimate = RequestWorkLoadEstimateResult.success(CacheMatchResult.empty(CacheMatchSource.LOCAL_SYNC),
                prefillWorkers.stream()
                        .map(worker -> new PrefillCandidateWork(worker.ipPort(), worker, 0L, 0L, 10L, 16L))
                        .toList());
        when(strategy.prepare(any(), any(), any())).thenReturn(estimate);
        when(strategy.selectPrepared(any(), any(), any(), any(), any())).thenAnswer(call -> {
            var worker = prefillWorkers.stream()
                    .filter(p -> routablePrefills.containsKey(p.ipPort()))
                    .findFirst()
                    .orElseThrow();
            var selected = V2TestSupport.selected(worker, 0L, 10L);
            selected.serverStatus().setGroup("g");
            selected.serverStatus().setRole(RoleType.PREFILL);
            selected.serverStatus().setServerIp(worker.getIp());
            return selected;
        });
        scheduler = new RequestSchedulerV2(configService, new QueueCapacity(), registry, new PlacementAvailability(),
                mock(DefaultRouter.class), strategy, new DecodeSelector(new WorkerDirectory(registry)), queues, model,
                new DecodePreemptionCoordinator(reporter), queueReporter);
    }

    private DecodeEndpoint decode(String ip, String poolAddress) {
        var host = new WorkerHost(ip, 8000, 8001, 8005, 8001, "test", "g", "", 0, 1, false, poolAddress);
        return new DecodeEndpoint(WorkerStatus.createDiscovered(RoleType.DECODE, host), events);
    }

    private CountDownLatch onLongDecodeBlocked() {
        var blocked = new CountDownLatch(1);
        doAnswer(call -> {
            blocked.countDown();
            return null;
        }).when(queueReporter).blocked(any(), eq(Stage.DECODE_WAITING), any(), eq(longDecode.ipPort()));
        return blocked;
    }

    private CompletableFuture<Response> submit(String id, long seqLen, int priority) {
        var context = V2TestSupport.request(config, id, priority, seqLen).ctx();
        context.getRequest().setMaxNewTokens(8192);
        return scheduler.submit(context);
    }

    private static ServerStatus deliveredDecode(CompletableFuture<Response> future) throws Exception {
        var response = future.get(5, TimeUnit.SECONDS);
        assertTrue(response.isSuccess(), response.getErrorMessage());
        var statuses =
                response.getServerStatus().stream().filter(status -> status.getRole() == RoleType.DECODE).toList();
        assertEquals(1, statuses.size());
        return statuses.getFirst();
    }
}
