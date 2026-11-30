package org.flexlb.balance.schedulev2.decode;

import org.flexlb.balance.schedulev2.request.Request;
import org.flexlb.config.ModelMetaConfig;
import org.flexlb.dao.constraint.BucketConstraint;
import org.flexlb.dao.route.RoleType;

import java.util.List;

/**
 * 启动时绑定请求匹配条件和 Decode 队列；入队和清理使用相同的规则。
 */
public record DecodeQueueBucket(List<BucketConstraint> constraints, DecodeQueue queue) {

    public static List<DecodeQueueBucket> create(ModelMetaConfig model, boolean priorityOrdering) {
        if (!model.getRequiredRoles().contains(RoleType.DECODE)) {
            return List.of();
        }
        var buckets = model.decodeBuckets();
        if (buckets.isEmpty()) {
            return List.of(new DecodeQueueBucket(List.of(), new DecodeQueue(priorityOrdering, null)));
        }
        return buckets.stream()
                .map(bucket -> new DecodeQueueBucket(bucket.getConstraints(),
                        new DecodeQueue(priorityOrdering, bucket.getEndpoint().getAddress(), bucket.getName())))
                .toList();
    }

    /**
     * 按顺序返回第一个满足条件的队列；最后一个桶无条件接收其余请求。
     */
    public static DecodeQueue queueFor(List<DecodeQueueBucket> buckets, Request request) {
        for (DecodeQueueBucket bucket : buckets) {
            if (bucket.matches(request)) {
                return bucket.queue;
            }
        }
        throw new IllegalStateException("No decode queue for request " + request.requestId());
    }

    private boolean matches(Request request) {
        for (BucketConstraint constraint : constraints) {
            if (!constraint.matches(request.ctx().getRequest())) {
                return false;
            }
        }
        return true;
    }
}
