package org.flexlb.balance.schedulev2.decode;

import org.flexlb.balance.scheduler.PlacementAvailability;
import org.flexlb.dao.route.RoleType;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

class DecodeQueueConsumerPollTest {

    @Test
    void dividesTotalConsumersAcrossPoolsInConfigurationOrder() {
        var shortQueue = new DecodeQueue(false, "d-short");
        var longQueue = new DecodeQueue(false, "d-long");
        var queues = List.of(shortQueue, longQueue);
        List<DecodeQueue> assignments = new ArrayList<>();
        var pool = new DecodeQueueConsumerPoll(5, queues, new PlacementAvailability(), queue -> {
            assignments.add(queue);
            return mock(DecodeQueueConsumer.class);
        });
        pool.close();
        assertEquals(List.of(shortQueue, shortQueue, shortQueue, longQueue, longQueue), assignments);
        assertThrows(IllegalArgumentException.class, () -> new DecodeQueueConsumerPoll(1, queues,
                new PlacementAvailability(), queue -> mock(DecodeQueueConsumer.class)));
    }

    @Test
    void startsConfiguredThreadsAndWaitsForTheirExit() throws Exception {
        List<DecodeQueueConsumer> consumers = new ArrayList<>();
        ConcurrentLinkedQueue<Thread> threads = new ConcurrentLinkedQueue<>();
        CountDownLatch started = new CountDownLatch(4);
        CountDownLatch finish = new CountDownLatch(1);
        DecodeQueueConsumerPoll pool = new DecodeQueueConsumerPoll(4, List.of(new DecodeQueue(false, null)),
                new PlacementAvailability(), queue -> {
                    DecodeQueueConsumer consumer = mock(DecodeQueueConsumer.class);
                    doAnswer(call -> {
                        threads.add(Thread.currentThread());
                        started.countDown();
                        assertTrue(finish.await(5, TimeUnit.SECONDS));
                        return null;
                    }).when(consumer).run();
                    doAnswer(call -> {
                        finish.countDown();
                        return null;
                    }).when(consumer).close();
                    consumers.add(consumer);
                    return consumer;
                });
        try {
            pool.start();
            pool.start();
            assertTrue(started.await(5, TimeUnit.SECONDS));
        } finally {
            finish.countDown();
            pool.close();
        }
        assertEquals(4, threads.size());
        assertEquals(4L, threads.stream().map(Thread::getName).distinct().count());
        for (Thread thread : threads) {
            assertTrue(thread.getName().startsWith("flexlb-v2-decode-consumer-"));
            assertFalse(thread.isAlive());
        }
        for (DecodeQueueConsumer consumer : consumers) {
            verify(consumer).run();
            verify(consumer).close();
        }
    }

    @Test
    void keepsClusterListenerWithoutWakingConsumersAndRemovesItOnClose() {
        DecodeQueue queue = new DecodeQueue(false, null);
        PlacementAvailability availability = spy(new PlacementAvailability());
        DecodeQueueConsumerPoll pool = new DecodeQueueConsumerPoll(1, List.of(queue), availability,
                ignored -> mock(DecodeQueueConsumer.class));
        pool.start();
        try {
            long version = queue.changeVersion();
            availability.capacityChanged(RoleType.DECODE, "g", "d2");
            availability.topologyChanged(RoleType.DECODE, "g", "d3");
            availability.capacityChanged(RoleType.PREFILL, "g", "p1");
            assertEquals(version, queue.changeVersion());
        } finally {
            pool.close();
        }
        var listener = ArgumentCaptor.forClass(PlacementAvailability.Listener.class);
        verify(availability).addListener(listener.capture());
        verify(availability).removeListener(listener.getValue());
    }

    @Test
    void closeBeforeStartDoesNotLaunchConsumer() {
        DecodeQueueConsumer consumer = mock(DecodeQueueConsumer.class);
        DecodeQueueConsumerPoll pool = new DecodeQueueConsumerPoll(1, List.of(new DecodeQueue(false, null)),
                new PlacementAvailability(), queue -> consumer);
        pool.close();
        pool.start();
        pool.close();
        verify(consumer, never()).run();
        verify(consumer).close();
    }
}
