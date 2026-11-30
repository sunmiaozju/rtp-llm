package org.flexlb.service.monitor;

import org.flexlb.balance.scheduler.RequestState;
import org.flexlb.balance.schedulev2.QueueBlockReason;
import org.flexlb.balance.schedulev2.prefill.PrefillQueue;
import org.flexlb.balance.schedulev2.request.QueueProgress;
import org.flexlb.balance.schedulev2.request.Request;
import org.flexlb.balance.schedulev2.request.RequestTable;
import org.flexlb.balance.schedulev2.request.Stage;
import org.flexlb.dao.BalanceMetrics;
import org.flexlb.dao.BalanceMetrics.PrefillRouteMetrics;
import org.flexlb.dao.loadbalance.Response;
import org.flexlb.dao.loadbalance.StrategyErrorType;
import org.flexlb.enums.DecodeTaskPhase;
import org.flexlb.enums.FlexMetricType;
import org.flexlb.enums.FlexPriorityType;
import org.flexlb.metric.FlexMetricTags;
import org.flexlb.metric.FlexMonitor;
import org.flexlb.metric.FlexStatisticsType;
import org.flexlb.util.Logger;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.flexlb.constant.MetricConstant.AUTO_TPM_VICTIM_COUNT;
import static org.flexlb.constant.MetricConstant.CACHE_AFFINITY_DECISION;
import static org.flexlb.constant.MetricConstant.CACHE_AFFINITY_OVER_CAP_MS;
import static org.flexlb.constant.MetricConstant.CACHE_ROUTING_CANDIDATE_MAX_HIT_TOKENS;
import static org.flexlb.constant.MetricConstant.CACHE_ROUTING_SELECTED_MATCH_HIT_TOKENS;
import static org.flexlb.constant.MetricConstant.REQUEST_PREFILL_ESTIMATED_COMPUTE_TOKENS;
import static org.flexlb.constant.MetricConstant.SCHEDULE_V2_PREFILL_INFLIGHT;
import static org.flexlb.constant.MetricConstant.SCHEDULE_V2_PREFILL_INFLIGHT_LIMIT;
import static org.flexlb.constant.MetricConstant.SCHEDULE_V2_QUEUE_BLOCKED_ATTEMPT_QPS;
import static org.flexlb.constant.MetricConstant.SCHEDULE_V2_QUEUE_BLOCKED_QPS;
import static org.flexlb.constant.MetricConstant.SCHEDULE_V2_QUEUE_DEPTH;
import static org.flexlb.constant.MetricConstant.SCHEDULE_V2_QUEUE_OLDEST_WAIT_MS;
import static org.flexlb.constant.MetricConstant.SCHEDULE_V2_QUEUE_REJECTED_QPS;
import static org.flexlb.constant.MetricConstant.SCHEDULE_V2_QUEUE_WAIT_MS;
import static org.flexlb.constant.MetricConstant.SCHEDULE_V2_REQUEST_PREPARE_SUBMIT_REJECTED_QPS;

/**
 * V2 的实际等待人数与出队检查结果。人数按请求阶段采样，不把共享名额当作 Prefill 队列长度。
 * blocked.qps 统计新进入阻塞原因的请求，blocked_attempt.qps 统计每次未通过的检查。
 */
@Component
public class V2QueueReporter {

    private Set<String> previousPrefillEndpoints = Set.of();
    private final FlexMonitor monitor;
    private final AsyncRequestMetrics asyncRequestMetrics;
    private Set<QueueKey> previousQueues = Set.of();

    public V2QueueReporter(FlexMonitor monitor, AsyncRequestMetrics asyncRequestMetrics) {
        this.monitor = monitor;
        this.asyncRequestMetrics = asyncRequestMetrics;
    }

    @PostConstruct
    public void init() {
        monitor.register(REQUEST_PREFILL_ESTIMATED_COMPUTE_TOKENS, FlexMetricType.GAUGE, FlexStatisticsType.SUMMARY);
        monitor.register(SCHEDULE_V2_QUEUE_DEPTH, FlexMetricType.GAUGE, FlexPriorityType.NORMAL);
        monitor.register(SCHEDULE_V2_QUEUE_OLDEST_WAIT_MS, FlexMetricType.GAUGE, FlexPriorityType.NORMAL);
        monitor.register(SCHEDULE_V2_PREFILL_INFLIGHT, FlexMetricType.GAUGE, FlexPriorityType.NORMAL);
        monitor.register(SCHEDULE_V2_PREFILL_INFLIGHT_LIMIT, FlexMetricType.GAUGE, FlexPriorityType.NORMAL);
        monitor.register(SCHEDULE_V2_QUEUE_WAIT_MS, FlexMetricType.TIMER, FlexPriorityType.NORMAL);
        monitor.register(SCHEDULE_V2_QUEUE_BLOCKED_QPS, FlexMetricType.QPS, FlexPriorityType.NORMAL);
        monitor.register(SCHEDULE_V2_QUEUE_BLOCKED_ATTEMPT_QPS, FlexMetricType.QPS, FlexPriorityType.NORMAL);
        monitor.register(SCHEDULE_V2_QUEUE_REJECTED_QPS, FlexMetricType.QPS, FlexPriorityType.NORMAL);
        monitor.register(SCHEDULE_V2_REQUEST_PREPARE_SUBMIT_REJECTED_QPS, FlexMetricType.QPS, FlexPriorityType.NORMAL);
    }

    public void blocked(Request request, Stage stage, QueueBlockReason reason, String endpoint) {
        if (request.stage() != stage) {
            return;
        }
        BalanceMetrics metrics = request.ctx().getMetrics();
        var key = new BalanceMetrics.QueueBlockMetricKey(queueName(stage), reason.name());
        var counts = metrics.getBlockedCounts().computeIfAbsent(key, ignored -> new BalanceMetrics.BlockCounts());
        counts.getAttemptCount().incrementAndGet();
        if (request.recordBlock(stage, reason.name(), endpoint)) {
            counts.getDeduplicatedBlockCount().incrementAndGet();
        }
    }

    /**
     * 高优先级请求使 Prefill 等待请求退回主队列时，每次成功迁移上报一次。
     * 被退回请求继续排队，不计为拒绝或请求失败。
     */
    public void preemptedReturn(int preemptorPriority, int victimPriority, String endpoint) {
        reportPreemption("prefill_return_to_main", "prefill", "main", "requeue", preemptorPriority, victimPriority,
                null);
    }

    public void mainPreempted(int preemptorPriority, int victimPriority) {
        reportPreemption("main_evicted", "main", "none", "reject", preemptorPriority, victimPriority, null);
    }

    /**
     * 成功返回 Decode 抢占指令后，按每个受害者在选中时的阶段计数，不代表引擎已确认取消。
     * dispatched_unconfirmed 表示已开始下发，但 WorkerStatus 尚未确认引擎接收，不能归为运行中。
     */
    public void decodePreempted(Request preemptor, int victimPriority, DecodeTaskPhase phase) {
        String scenario = switch (phase) {
            case RUNNING -> "decode_running";
            case ACCEPTED_NOT_RUNNING -> "decode_accepted";
            case ENGINE_MAY_HAVE_SEEN -> "decode_dispatched_unconfirmed";
            case MASTER_QUEUED_NOT_DISPATCHED -> throw new IllegalArgumentException("victim is still in master queue");
        };
        reportPreemption(scenario, "decode_engine", "none", "return_cancel_instruction", preemptor.priority(),
                victimPriority, preemptor.getDecodePoolName());
    }

    private void reportPreemption(String scenario,
                                  String fromQueue,
                                  String toQueue,
                                  String action,
                                  int preemptorPriority,
                                  int victimPriority,
                                  String decodePool) {
        report(AUTO_TPM_VICTIM_COUNT,
                FlexMetricTags.of("case", scenario, "stage", fromQueue, "from_queue", fromQueue, "to_queue", toQueue,
                        "action", action, "incoming_priority", String.valueOf(preemptorPriority), "victim_priority",
                        String.valueOf(victimPriority), "decode_pool", decodePool),
                1L);
    }

    /**
     * 请求完成后统一提交指标，不在完成线程调用监控后端。
     */
    public void completed(Request request, Response response) {
        QueueProgress progress = request.queueProgress();
        int priority = request.priority();
        String reason = rejectionReason(request, response, progress.stage());
        BalanceMetrics metrics = request.ctx().getMetrics();
        boolean succeeded = response != null && response.isSuccess();
        MetricInput input = new MetricInput(progress, priority, reason, metrics, succeeded,
                metrics.getPrepareSubmitRejectedCount(), request.getDecodePoolName());
        asyncRequestMetrics.submit(() -> reportCompletion(input));
    }

    private record MetricInput(QueueProgress progress,
                               int priority,
                               String rejectionReason,
                               BalanceMetrics metrics,
                               boolean succeeded,
                               int prepareSubmitRejectedCount,
                               String decodePool) {
    }

    private static String rejectionReason(Request request, Response response, Stage stage) {
        if (!stage.isEnded() && (response == null || response.isSuccess())) {
            return null;
        }
        if (stage == Stage.CANCELLED && request.toRequestState().state() == RequestState.Phase.TIMED_OUT) {
            return "REQUEST_TIMEOUT";
        }
        if (response != null) {
            for (StrategyErrorType error : StrategyErrorType.values()) {
                if (error.getErrorCode() == response.getCode()) {
                    return error.name();
                }
            }
        }
        return stage == Stage.CANCELLED ? "REQUEST_CANCELLED" : "UNKNOWN";
    }

    private void reportCompletion(MetricInput input) {
        reportQueueCompletion(input);
        reportPrepareSubmitRejected(input);
        if (input.succeeded()) {
            PrefillRouteMetrics sample = input.metrics().getPrefillRouteMetrics();
            if (sample != null) {
                reportPrefillRouteMetrics(sample);
            }
            Long estimatedPrefillComputeTokens = input.metrics().getEstimatedPrefillComputeTokens();
            if (estimatedPrefillComputeTokens != null) {
                report(REQUEST_PREFILL_ESTIMATED_COMPUTE_TOKENS, FlexMetricTags.of(), estimatedPrefillComputeTokens);
            }
        }
    }

    private void reportQueueCompletion(MetricInput input) {
        QueueProgress progress = input.progress();
        int priority = input.priority();
        String reason = input.rejectionReason();
        reportBlockCounts(input.metrics(), priority, input.decodePool());
        if (reason != null) {
            report(SCHEDULE_V2_QUEUE_REJECTED_QPS,
                    blockTags(queueName(progress.previousStage()), reason, priority, input.decodePool()), 1L);
        }
        String result = progress.stage() == Stage.PUBLISHED ? "success" : "failed";
        report(SCHEDULE_V2_QUEUE_WAIT_MS, FlexMetricTags.of("queue", "main", "result", result), progress.mainMs());
        report(SCHEDULE_V2_QUEUE_WAIT_MS, FlexMetricTags.of("queue", "prefill", "result", result), progress.prefillMs());
        report(SCHEDULE_V2_QUEUE_WAIT_MS,
                FlexMetricTags.of("queue", "decode", "result", result, "decode_pool", input.decodePool()),
                progress.decodeMs());
    }

    private void reportPrepareSubmitRejected(MetricInput input) {
        if (input.prepareSubmitRejectedCount() > 0) {
            report(SCHEDULE_V2_REQUEST_PREPARE_SUBMIT_REJECTED_QPS,
                    FlexMetricTags.of("priority", String.valueOf(input.priority())),
                    input.prepareSubmitRejectedCount());
        }
    }

    private void reportPrefillRouteMetrics(PrefillRouteMetrics sample) {
        FlexMetricTags tags = FlexMetricTags.of();
        report(CACHE_ROUTING_SELECTED_MATCH_HIT_TOKENS, tags, sample.selectedHitTokens());
        report(CACHE_ROUTING_CANDIDATE_MAX_HIT_TOKENS, tags, sample.candidateMaxHitTokens());
        if (sample.affinityDecision() != null) {
            report(CACHE_AFFINITY_DECISION, FlexMetricTags.of("decision", sample.affinityDecision()), 1L);
        }
        if (sample.overCapMs() != null) {
            report(CACHE_AFFINITY_OVER_CAP_MS, tags, sample.overCapMs());
        }
    }

    private void reportBlockCounts(BalanceMetrics metrics, int priority, String decodePool) {
        metrics.getBlockedCounts().forEach((key, counts) -> {
            long blocks = counts.getDeduplicatedBlockCount().get();
            long attempts = counts.getAttemptCount().get();
            FlexMetricTags tags = blockTags(key.queue(), key.reason(), priority, decodePool);
            if (attempts > 0L) {
                report(SCHEDULE_V2_QUEUE_BLOCKED_ATTEMPT_QPS, tags, attempts);
            }
            if (blocks > 0L) {
                report(SCHEDULE_V2_QUEUE_BLOCKED_QPS, tags, blocks);
            }
        });
    }

    /**
     * 每秒读取一次阶段，过渡中的请求只归属一个队列。已发布请求不计入等待。
     * 空队列继续报零，节点移除后的下一轮补零，避免大盘保留旧值。
     */
    public void sample(RequestTable requests, List<String> prefillEndpoints, List<String> decodePoolNames) {
        Map<QueueKey, Long> counts = new HashMap<>();
        Map<QueueKey, Long> oldest = new HashMap<>();
        counts.put(new QueueKey("main", "all", null), 0L);
        for (String queue : List.of("decode_waiting", "decode_reserved")) {
            if (decodePoolNames.isEmpty()) {
                counts.put(new QueueKey(queue, "all", null), 0L);
            }
            for (String pool : decodePoolNames) {
                counts.put(new QueueKey(queue, "all", pool), 0L);
            }
        }
        for (String endpoint : prefillEndpoints) {
            counts.put(new QueueKey("prefill", endpoint, null), 0L);
        }
        long now = System.nanoTime();
        for (Request request : requests.list()) {
            QueueProgress progress = request.queueProgress();
            Stage stage = progress.stage();
            if (stage.isEnded() || stage == Stage.PUBLISHED) {
                continue;
            }
            var choice = request.selectedPrefill();
            String endpoint = stage == Stage.PREFILL_WAITING && choice != null ? choice.endpoint().ipPort() : "all";
            String pool = null;
            if (stage == Stage.DECODE_WAITING || stage == Stage.DECODE_RESERVED) {
                pool = request.getDecodePoolName();
                if (!decodePoolNames.isEmpty() && pool == null) {
                    continue;
                }
            }
            QueueKey key = new QueueKey(queueName(stage), endpoint, pool);
            counts.merge(key, 1L, Long::sum);
            long ageMs =
                    java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(Math.max(0L, now - progress.enteredAtNanos()));
            oldest.merge(key, ageMs, Math::max);
        }
        Set<QueueKey> keys = new HashSet<>(previousQueues);
        keys.addAll(counts.keySet());
        for (QueueKey key : keys) {
            FlexMetricTags tags = FlexMetricTags.of("queue", key.queue(), "endpoint", key.endpoint(), "decode_pool",
                    key.decodePool());
            report(SCHEDULE_V2_QUEUE_DEPTH, tags, counts.getOrDefault(key, 0L));
            report(SCHEDULE_V2_QUEUE_OLDEST_WAIT_MS, tags, oldest.getOrDefault(key, 0L));
        }
        keys.retainAll(counts.keySet());
        previousQueues = keys;
    }

    /**
     * 每秒采样准入占用数和当前配置上限。移除的端点补零，避免保留旧占用。
     */
    public synchronized void samplePrefillInflight(List<PrefillQueue> queues, int limit) {
        Set<String> endpoints = new HashSet<>();
        for (PrefillQueue queue : queues) {
            String endpoint = queue.endpoint().ipPort();
            endpoints.add(endpoint);
            FlexMetricTags tags = FlexMetricTags.of("endpoint", endpoint);
            report(SCHEDULE_V2_PREFILL_INFLIGHT, tags, queue.inflightCount());
        }
        for (String endpoint : previousPrefillEndpoints) {
            if (!endpoints.contains(endpoint)) {
                FlexMetricTags tags = FlexMetricTags.of("endpoint", endpoint);
                report(SCHEDULE_V2_PREFILL_INFLIGHT, tags, 0L);
            }
        }
        report(SCHEDULE_V2_PREFILL_INFLIGHT_LIMIT, FlexMetricTags.of(), limit);
        previousPrefillEndpoints = endpoints;
    }

    public static String queueName(Stage stage) {
        return switch (stage) {
            case MAIN_WAITING -> "main";
            case PREFILL_WAITING -> "prefill";
            case DECODE_WAITING -> "decode_waiting";
            case DECODE_RESERVED -> "decode_reserved";
            default -> "none";
        };
    }

    private static FlexMetricTags blockTags(String queue, String reason, int priority, String decodePool) {
        boolean isDecodeQueue = queue.equals("decode_waiting") || queue.equals("decode_reserved");
        return FlexMetricTags.of("queue", queue, "reason", reason, "priority", String.valueOf(priority), "decode_pool",
                isDecodeQueue ? decodePool : null);
    }

    private void report(String metric, FlexMetricTags tags, long value) {
        try {
            monitor.report(metric, tags, value);
        } catch (Throwable failure) {
            Logger.warn("V2 queue metric report failed: metric={}", metric, failure);
        }
    }

    private record QueueKey(String queue, String endpoint, String decodePool) {
    }
}
