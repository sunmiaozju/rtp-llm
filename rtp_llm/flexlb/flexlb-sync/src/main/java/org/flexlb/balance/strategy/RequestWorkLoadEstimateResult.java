package org.flexlb.balance.strategy;

import org.flexlb.cache.domain.CacheMatchResult;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 缓存匹配和候选 Prefill 的耗时估算
 */
public record RequestWorkLoadEstimateResult(CacheMatchResult cacheMatch,
                                            List<PrefillCandidateWork> candidates,
                                            Throwable failure,
                                            long preparedAtNanos,
                                            double ttlJitterFactor) {

    public static final double TTL_JITTER_RATIO = 0.15;

    public RequestWorkLoadEstimateResult(CacheMatchResult cacheMatch,
                                         List<PrefillCandidateWork> candidates,
                                         Throwable failure,
                                         long preparedAtNanos) {
        this(cacheMatch, candidates, failure, preparedAtNanos, 1.0);
    }

    public static RequestWorkLoadEstimateResult success(CacheMatchResult cacheMatch,
                                                        List<PrefillCandidateWork> candidates) {
        return new RequestWorkLoadEstimateResult(cacheMatch, candidates, null, System.nanoTime(),
                randomTtlJitterFactor());
    }

    public static RequestWorkLoadEstimateResult failed(Throwable failure) {
        return new RequestWorkLoadEstimateResult(null, List.of(), failure, System.nanoTime(),
                randomTtlJitterFactor());
    }

    private static double randomTtlJitterFactor() {
        return ThreadLocalRandom.current().nextDouble(1.0 - TTL_JITTER_RATIO, 1.0 + TTL_JITTER_RATIO);
    }

    public long effectiveTtlMs(long ttlMs) {
        return Math.max(1L, Math.round(ttlMs * ttlJitterFactor));
    }

    public boolean expired(long ttlMs) {
        if (ttlMs <= 0L) {
            return true;
        }
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - preparedAtNanos) >= effectiveTtlMs(ttlMs);
    }
}
