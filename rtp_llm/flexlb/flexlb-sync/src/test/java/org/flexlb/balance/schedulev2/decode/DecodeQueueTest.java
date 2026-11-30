package org.flexlb.balance.schedulev2.decode;

import org.flexlb.balance.scheduler.CancelReason;
import org.flexlb.balance.scheduler.QueueCapacity;
import org.flexlb.balance.scheduler.SchedulingTestConfig;
import org.flexlb.balance.schedulev2.RequestCleanup;
import org.flexlb.balance.schedulev2.V2TestSupport;
import org.flexlb.balance.schedulev2.main.MainQueue;
import org.flexlb.balance.schedulev2.prefill.PrefillQueueRegistry;
import org.flexlb.balance.schedulev2.request.Request;
import org.flexlb.balance.schedulev2.request.RequestTable;
import org.flexlb.balance.schedulev2.request.Stage;
import org.flexlb.config.ModelMetaConfig;
import org.flexlb.service.config.parser.ModelServiceConfigParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DecodeQueueTest {

    @Test
    void everyConstraintMustMatchBeforeSelectingTheFirstEligibleQueue() {
        var route = ModelServiceConfigParser.parse("""
                {"role_endpoints":[{"group":"inference","decode_buckets":[
                  {"name":"medium","constraints":[{"type":"INPUT_TOKENS","min":4096},{"type":"INPUT_TOKENS","max":8192}],
                   "endpoint":{"address":"d-medium","discovery":{"type":"vipserver"}}},
                  {"name":"long","constraints":[{"type":"INPUT_TOKENS","min":8192}],
                   "endpoint":{"address":"d-long","discovery":{"type":"vipserver"}}},
                  {"name":"short","endpoint":{"address":"d-short","discovery":{"type":"vipserver"}}}]}]}
                """);
        var buckets = DecodeQueueBucket.create(new ModelMetaConfig(route), false);
        var config = SchedulingTestConfig.newConfig();
        var shortInput = V2TestSupport.request(config, "short", 50, 4095);
        var sharedBoundary = V2TestSupport.request(config, "overlap", 50, 8192);
        var longInput = V2TestSupport.request(config, "long", 50, 8193);

        assertEquals("d-short", DecodeQueueBucket.queueFor(buckets, shortInput).getDecodePoolAddress());
        assertEquals("d-medium", DecodeQueueBucket.queueFor(buckets, sharedBoundary).getDecodePoolAddress());
        assertEquals("d-long", DecodeQueueBucket.queueFor(buckets, longInput).getDecodePoolAddress());
    }

    @ParameterizedTest
    @EnumSource(value = CancelReason.class, names = {"CLIENT_CANCELLED", "DEADLINE_EXCEEDED"})
    void endedWaiterIsRemovedFromItsBucketBeforeConsumersResume(CancelReason reason) {
        var route = ModelServiceConfigParser
                .parse("""
                        {"role_endpoints":[{"group":"inference","decode_buckets":[
                          {"name":"short","constraints":[{"type":"INPUT_TOKENS","max":8191}],
                           "endpoint":{"address":"d-short","discovery":{"type":"vipserver"}}},
                          {"name":"long","endpoint":{"address":"d-long","discovery":{"type":"vipserver"}}}]}]}
                        """);
        var buckets = DecodeQueueBucket.create(new ModelMetaConfig(route), false);
        var shortQueue = buckets.getFirst().queue();
        var longQueue = buckets.getLast().queue();
        var cleanup = new RequestCleanup(new RequestTable(), mock(MainQueue.class), new QueueCapacity(),
                new PrefillQueueRegistry(), buckets);
        var config = SchedulingTestConfig.newConfig();
        var shortRequest = V2TestSupport.request(config, "short", 50, 8191);
        var longRequest = V2TestSupport.request(config, "long", 50, 8192);
        for (var request : List.of(shortRequest, longRequest)) {
            assertTrue(request.moveTo(Stage.MAIN_WAITING, Stage.PREFILL_WAITING));
            assertTrue(request.moveTo(Stage.PREFILL_WAITING, Stage.DECODE_WAITING));
            DecodeQueueBucket.queueFor(buckets, request).addWaiting(request);
        }
        assertEquals(1, longQueue.waitingCount());

        longRequest.cancel(reason);
        cleanup.releaseEnded(longRequest);

        assertEquals(0, longQueue.waitingCount());
        assertEquals(1, shortQueue.waitingCount());
    }

    @Test
    void addingRequestWakesWaitingConsumer() throws Exception {
        DecodeQueue queue = new DecodeQueue(false, null);
        Request head = mock(Request.class);
        when(head.stage()).thenReturn(Stage.DECODE_WAITING);
        CountDownLatch started = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var taken = executor.submit(() -> queue.take(() -> {
                started.countDown();
                return true;
            }));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            queue.addWaiting(head);
            assertSame(head, taken.get(5, TimeUnit.SECONDS));
            assertEquals(0, queue.waitingCount());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void closingWakesAllWaitingConsumers() throws Exception {
        DecodeQueue queue = new DecodeQueue(false, null);
        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch started = new CountDownLatch(2);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> {
                started.countDown();
                return queue.take(running::get);
            });
            var second = executor.submit(() -> {
                started.countDown();
                return queue.take(running::get);
            });
            assertTrue(started.await(5, TimeUnit.SECONDS));
            running.set(false);
            queue.wake();
            assertNull(first.get(5, TimeUnit.SECONDS));
            assertNull(second.get(5, TimeUnit.SECONDS));
        } finally {
            running.set(false);
            queue.wake();
            executor.shutdownNow();
        }
    }

    @Test
    void requestCancelledDuringInsertionIsDiscardedOnNextTake() throws InterruptedException {
        DecodeQueue queue = new DecodeQueue(false, null);
        Request cancelled = mock(Request.class);
        when(cancelled.queueSeq()).thenReturn(1L);
        // 模拟入队检查后立即取消，允许已结束记录暂留队列，下一次出队再丢弃。
        when(cancelled.stage()).thenReturn(Stage.DECODE_WAITING, Stage.CANCELLED);
        queue.addWaiting(cancelled);
        assertEquals(1, queue.waitingCount());

        Request ready = mock(Request.class);
        when(ready.queueSeq()).thenReturn(2L);
        when(ready.stage()).thenReturn(Stage.DECODE_WAITING);
        queue.addWaiting(ready);
        Request taken = queue.take(() -> true);

        assertSame(ready, taken);
        assertEquals(0, queue.waitingCount());
    }
}
