package org.flexlb.balance.schedulev2;

import org.flexlb.balance.endpoint.EndpointRegistry;
import org.flexlb.balance.eviction.DecodePreemptionCoordinator;
import org.flexlb.balance.scheduler.DefaultRouter;
import org.flexlb.balance.scheduler.PlacementAvailability;
import org.flexlb.balance.scheduler.QueueCapacity;
import org.flexlb.balance.scheduler.SchedulingTestConfig;
import org.flexlb.balance.schedulev2.prefill.PrefillQueueRegistry;
import org.flexlb.balance.schedulev2.request.SelectedPrefill;
import org.flexlb.balance.strategy.CostBasedPrefillStrategy;
import org.flexlb.balance.strategy.DecodeSelector;
import org.flexlb.balance.strategy.RequestWorkLoadEstimateResult;
import org.flexlb.cache.domain.CacheMatchResult;
import org.flexlb.cache.domain.CacheMatchSource;
import org.flexlb.config.ConfigService;
import org.flexlb.config.FlexlbConfig;
import org.flexlb.config.ModelMetaConfig;
import org.flexlb.dao.BalanceContext;
import org.flexlb.dao.SchedulingMetadata;
import org.flexlb.dao.loadbalance.Request;
import org.flexlb.dao.loadbalance.Response;
import org.flexlb.dao.route.RoleType;
import org.flexlb.service.monitor.V2QueueReporter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * Exercises the scheduler with a full main queue and a KVCM service that holds, then resumes, successful RPCs.
 */
@EnabledIfSystemProperty(named = "flexlb.preparePressure", matches = "true")
class RequestPreparePressureTest {
    private static final int REQUESTS = 50_000;
    private static final int ENDPOINTS = 8;
    private static final int WINDOW = 24;
    private final FlexlbConfig config = SchedulingTestConfig.newConfig();
    private final AtomicInteger visibleEndpoints = new AtomicInteger();

    @Test
    void limitsPreparationAndGivesTheNextSlotToHighPriority() throws Exception {
        try (var kvcm = new SlowPrepareKvcm()) {
            var scheduler = createScheduler(kvcm);
            try {
                var futures = new ArrayList<CompletableFuture<Response>>(REQUESTS);
                for (int i = 0; i < REQUESTS - 1; i++) {
                    futures.add(submit(scheduler, i, 50));
                }
                assertEquals(REQUESTS - 1, scheduler.queuedRequestCount());
                visibleEndpoints.set(ENDPOINTS);
                verifyFullWindow(kvcm, scheduler, futures);
                long recoveryStart = System.nanoTime();
                kvcm.recover();
                CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(120, TimeUnit.SECONDS);
                long successes = futures.stream().map(CompletableFuture::join).filter(Response::isSuccess).count();
                assertEquals(REQUESTS, successes);
                assertEquals(0, scheduler.queuedRequestCount());
                assertEquals(REQUESTS, kvcm.calls.get());
                assertEquals(WINDOW, kvcm.peak.get());
                System.out.printf("PREPARE_PRESSURE requests=%d endpoints=%d consumers=48 window=%d "
                        + "peakRpc=%d successes=%d remaining=%d recoveryMs=%d%n", REQUESTS, ENDPOINTS, WINDOW,
                        kvcm.peak.get(), successes, scheduler.queuedRequestCount(),
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - recoveryStart));
            } finally {
                kvcm.recover();
                scheduler.close();
            }
        }
    }

    private void verifyFullWindow(SlowPrepareKvcm kvcm,
                                  RequestSchedulerV2 scheduler,
                                  List<CompletableFuture<Response>> futures) throws InterruptedException {
        var first = kvcm.pending.poll(10, TimeUnit.SECONDS);
        assertNotNull(first);
        Set<String> received = new HashSet<>(Set.of(first.id()));
        for (int i = 1; i < WINDOW; i++) {
            var pending = kvcm.pending.poll(5, TimeUnit.SECONDS);
            assertNotNull(pending);
            received.add(pending.id());
        }
        assertEquals(IntStream.range(0, WINDOW).mapToObj(Integer::toString).collect(Collectors.toSet()), received);
        futures.add(submit(scheduler, REQUESTS - 1, 100));
        assertNull(kvcm.pending.poll(400, TimeUnit.MILLISECONDS), "full window must hold even for high priority");
        int waiting = scheduler.queuedRequestCount();
        assertEquals(REQUESTS - WINDOW, waiting, "deep requests must stay in main queue");
        first.reply().complete(null);
        var next = kvcm.pending.poll(5, TimeUnit.SECONDS);
        assertNotNull(next);
        assertEquals(Integer.toString(REQUESTS - 1), next.id());
        assertEquals(WINDOW + 1, kvcm.calls.get());
        System.out.printf("PREPARE_SLOW heldRpc=%d waitingMain=%d nextRpcId=%s%n", received.size(), waiting, next.id());
    }

    private RequestSchedulerV2 createScheduler(SlowPrepareKvcm kvcm) {
        SchedulingTestConfig.usePriorityQueue(config).setMaxQueuedRequests(REQUESTS);
        var dispatcher = config.getDispatcher();
        dispatcher.setMainQueueConsumerThreads(48);
        dispatcher.setRequestPrepareThreads(32);
        dispatcher.setRequestPrepareMaxThreads(32);
        dispatcher.setMaxPrepareWindow(WINDOW);
        dispatcher.setMaxInflightPerPrefillWorker(REQUESTS);
        var configService = mock(ConfigService.class, withSettings().stubOnly());
        when(configService.loadBalanceConfig()).thenReturn(config);
        var model = mock(ModelMetaConfig.class);
        when(model.getRequiredRoles()).thenReturn(Set.of(RoleType.PDFUSION));
        var queues = new PrefillQueueRegistry();
        var registry = mock(EndpointRegistry.class, withSettings().stubOnly());
        when(registry.getEndpointCount(RoleType.PDFUSION)).thenAnswer(call -> visibleEndpoints.get());
        var choices = new ArrayList<SelectedPrefill>();
        for (int i = 0; i < ENDPOINTS; i++) {
            var endpoint = V2TestSupport.prefillEndpoint("p" + i + ":8000");
            when(endpoint.getStatus().getRole()).thenReturn(RoleType.PDFUSION);
            V2TestSupport.report(endpoint, 1L, Long.MAX_VALUE / 2, Long.MAX_VALUE / 2, Map.of());
            V2TestSupport.register(queues, endpoint);
            when(registry.get(RoleType.PDFUSION, endpoint.ipPort())).thenReturn(endpoint);
            choices.add(V2TestSupport.selected(endpoint, 0L, 1L, 16L));
        }
        var strategy = mock(CostBasedPrefillStrategy.class, withSettings().stubOnly());
        var cacheMatch = CacheMatchResult.empty(CacheMatchSource.LOCAL_SYNC);
        when(strategy.prepare(any(), any(), any())).thenAnswer(call -> {
            BalanceContext ctx = call.getArgument(0);
            kvcm.query(ctx.getRequestId());
            return RequestWorkLoadEstimateResult.success(cacheMatch, List.of());
        });
        when(strategy.selectPrepared(any(), any(), any(), any(), any())).thenAnswer(call -> {
            BalanceContext ctx = call.getArgument(0);
            return choices.get(Integer.parseInt(ctx.getRequestId()) % ENDPOINTS);
        });
        var router = mock(DefaultRouter.class, withSettings().stubOnly());
        var reporter = mock(V2QueueReporter.class, withSettings().stubOnly());
        return new RequestSchedulerV2(configService, new QueueCapacity(), registry, new PlacementAvailability(), router,
                strategy, mock(DecodeSelector.class), queues, model, mock(DecodePreemptionCoordinator.class), reporter);
    }

    private CompletableFuture<Response> submit(RequestSchedulerV2 scheduler, int id, int priority) {
        Request request = new Request();
        request.setRequestId(Integer.toString(id));
        request.setSeqLen(16L);
        var context = new BalanceContext(config);
        context.setRequest(request);
        context.setSchedulingMetadata(SchedulingMetadata.explicit(priority,
                System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(3)));
        return scheduler.submit(context);
    }
}
