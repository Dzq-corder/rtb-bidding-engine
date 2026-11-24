package com.rtb.common.breaker;

import com.rtb.common.CircuitBreaker;

/**
 * 本地熔断门：包装项目早期自写的 {@link CircuitBreaker}，<b>保留作对照基线</b>。
 *
 * <p>存在意义是能产出 A/B 数据：把 {@code rtb.circuit-breaker.impl} 在
 * {@code local} / {@code sentinel} 之间切换，其余配置不变，对比同一故障演练下的
 * 「熔断打开时刻、短路比例、恢复耗时、P99」。没有这条基线，「换成 Sentinel 更好」就只是一句话。
 *
 * <p><b>历史注记</b>：原实现曾刻意保留一个已知缺陷作 A/B 对照——
 * {@code CircuitBreaker#onFailure()} 在 {@code OPEN} 状态下也会
 * {@code openedAt.set(now)} 重置冷却计时，导致冷却期可能永远走不完。
 * <b>2026-11-24 已在 {@code CircuitBreaker} 中修复</b>（OPEN 态失败回报直接忽略），
 * 修复前的对照数据见 {@code data/bench_sentinel_ab.md}。
 */
public class LocalBreakerGate implements BreakerGate {

    private final String resource;
    private final CircuitBreaker delegate;

    public LocalBreakerGate(String resource, CircuitBreaker delegate) {
        this.resource = resource;
        this.delegate = delegate;
    }

    @Override
    public <T> T call(BreakerAction<T> action) throws Exception {
        if (!delegate.allowRequest()) {
            // OPEN 冷却中 / HALF_OPEN 探活名额已被占 → 短路，不触达下游
            throw new BreakerOpenException(resource + "[local]", null);
        }
        try {
            T result = action.run();
            delegate.onSuccess();
            return result;
        } catch (Exception e) {
            delegate.onFailure();
            throw e;
        }
    }

    @Override
    public String impl() {
        return "local(resource=" + resource + ", state=" + delegate.currentState() + ")";
    }
}
