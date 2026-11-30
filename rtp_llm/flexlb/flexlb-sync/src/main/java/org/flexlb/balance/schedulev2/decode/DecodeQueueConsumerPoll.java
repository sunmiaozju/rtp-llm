package org.flexlb.balance.schedulev2.decode;

import org.flexlb.balance.scheduler.PlacementAvailability;
import org.flexlb.util.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * 启动时创建固定数量的 Decode 消费线程，关闭时唤醒并等待消费者归还未发布资源。
 * 不使用额外任务队列，不在运行中扩缩线程数。
 */
public final class DecodeQueueConsumerPoll {

    private final List<DecodeQueueConsumer> consumers = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();
    private final PlacementAvailability placementAvailability;
    private final PlacementAvailability.Listener availabilityListener;
    private boolean started;
    private boolean closed;

    public DecodeQueueConsumerPoll(int count,
                                   List<DecodeQueue> queues,
                                   PlacementAvailability placementAvailability,
                                   Function<DecodeQueue, DecodeQueueConsumer> consumerFactory) {
        this.placementAvailability = placementAvailability;
        this.availabilityListener = event -> {};
        if (count < queues.size()) {
            throw new IllegalArgumentException("dispatcher.decodeQueueThreads (" + count
                    + ") must provide at least one consumer per decode bucket (" + queues.size() + ")");
        }
        for (int i = 0; i < queues.size(); i++) {
            int threadCount = count / queues.size() + (i < count % queues.size() ? 1 : 0);
            for (int j = 0; j < threadCount; j++) {
                DecodeQueueConsumer consumer = consumerFactory.apply(queues.get(i));
                consumers.add(consumer);
                Thread thread = new Thread(consumer, "flexlb-v2-decode-consumer-" + (threads.size() + 1));
                thread.setDaemon(true);
                threads.add(thread);
            }
        }
    }

    public synchronized void start() {
        if (started || closed) {
            return;
        }
        started = true;
        // 1. 先监听全体 Decode 的容量及上下线变化，再启动消费者，不限于上一次选中的节点。
        placementAvailability.addListener(availabilityListener);
        threads.forEach(Thread::start);
    }

    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            placementAvailability.removeListener(availabilityListener);
            consumers.forEach(DecodeQueueConsumer::close);
        }
        // 2. 不中断资源操作；等待线程自行退出并归还，每个池合计最多等待 10 秒。
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
        for (Thread thread : threads) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                Logger.warn("V2 decode consumers did not stop within shutdown timeout");
                return;
            }
            try {
                TimeUnit.NANOSECONDS.timedJoin(thread, remaining);
                if (thread.isAlive()) {
                    Logger.warn("V2 decode consumers did not stop within shutdown timeout");
                    return;
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
