package org.flexlb.balance.schedulev2.decode;

import lombok.Getter;
import org.flexlb.balance.schedulev2.request.Request;
import org.flexlb.balance.schedulev2.request.RequestOrder;
import org.flexlb.balance.schedulev2.request.Stage;

import java.util.concurrent.ConcurrentSkipListSet;
import java.util.function.BooleanSupplier;

/**
 * 一个 Decode 池的等待队列，按 {@link RequestOrder} 排序。入队请求已占 Prefill 名额。
 */
public final class DecodeQueue {

    private final ConcurrentSkipListSet<Request> waiting;
    // 配置中的服务发现地址（如 VipServer 域名）；单池模式为 null，只按流量 group 选节点。
    @Getter
    private final String decodePoolAddress;
    private final String decodePoolName;
    private volatile long changeVersion;

    public DecodeQueue(boolean priorityOrdering, String decodePoolAddress) {
        this(priorityOrdering, decodePoolAddress, null);
    }

    public DecodeQueue(boolean priorityOrdering, String decodePoolAddress, String decodePoolName) {
        this.waiting = new ConcurrentSkipListSet<>(RequestOrder.of(priorityOrdering));
        this.decodePoolAddress = decodePoolAddress;
        this.decodePoolName = decodePoolName;
    }

    public void addWaiting(Request request) {
        if (request.stage() != Stage.DECODE_WAITING) {
            return;
        }
        request.setDecodePoolName(decodePoolName);
        waiting.add(request);
    }

    public void removeWaiting(Request request) {
        waiting.remove(request);
    }

    public int waitingCount() {
        return waiting.size();
    }

    public Request take(BooleanSupplier running) throws InterruptedException {
        while (running.getAsBoolean()) {
            long version = changeVersion;
            Request request = waiting.pollFirst();
            if (request == null) {
                if (running.getAsBoolean()) {
                    //noinspection BusyWait
                    Thread.sleep(10);
                }
            } else if (request.stage() == Stage.DECODE_WAITING) {
                return request;
            }
        }
        return null;
    }

    public long changeVersion() {
        return changeVersion;
    }

    public synchronized void wake() {
        changeVersion++;
        notifyAll();
    }

}
