package com.rtb;

import com.rtb.common.CircuitBreaker;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link CircuitBreaker} 状态机单测（纯 JUnit，无外部依赖）。
 *
 * <p>核心回归：2026-11-24 修复「OPEN 态 onFailure 重置 openedAt」——
 * 迟到的僵尸任务回报会不断把冷却起点往后推，长尾慢请求下冷却期永远走不完。
 * {@link #onFailureInOpenStateDoesNotResetCooldown} 用时间窗口精确区分新旧行为。
 */
class CircuitBreakerTest {

    private static final int THRESHOLD = 3;
    private static final long COOLDOWN_MS = 100;

    private static CircuitBreaker newBreaker() {
        return new CircuitBreaker(THRESHOLD, COOLDOWN_MS);
    }

    private static void trip(CircuitBreaker b) {
        for (int i = 0; i < THRESHOLD; i++) {
            b.onFailure();
        }
    }

    @Test
    @DisplayName("连续失败达到阈值 → OPEN，冷却期内全部短路")
    void openAfterConsecutiveFailures() {
        CircuitBreaker b = newBreaker();
        assertTrue(b.allowRequest());
        trip(b);
        assertEquals("OPEN", b.currentState());
        assertFalse(b.allowRequest());
    }

    @Test
    @DisplayName("成功复位：连续失败被成功清零，不误进 OPEN（抗抖动）")
    void successResetsConsecutiveFailures() {
        CircuitBreaker b = newBreaker();
        b.onFailure();
        b.onFailure();
        b.onSuccess();
        b.onFailure();
        b.onFailure();
        assertEquals("CLOSED", b.currentState());
        assertTrue(b.allowRequest());
    }

    @Test
    @DisplayName("核心回归：OPEN 态收到迟到失败回报，冷却起点不被重置，到点即可探活")
    void onFailureInOpenStateDoesNotResetCooldown() throws Exception {
        CircuitBreaker b = newBreaker();
        trip(b);
        assertEquals("OPEN", b.currentState());
        assertFalse(b.allowRequest());

        // 冷却走到一半时，模拟池中积压的僵尸任务陆续回报失败。
        // 旧实现：openedAt 被重置为此刻；新实现：openedAt 保持不变。
        Thread.sleep(COOLDOWN_MS / 2);
        b.onFailure();
        b.onFailure();

        // 再等半个冷却：新实现距最初 open 已满一个冷却 → 放行探活；
        // 旧实现距被重置的 openedAt 只过了半个冷却 → 仍短路。以此区分两种行为。
        Thread.sleep(COOLDOWN_MS / 2);
        assertTrue(b.allowRequest());
        assertEquals("HALF_OPEN", b.currentState());
    }

    @Test
    @DisplayName("HALF_OPEN 探活成功 → CLOSED 自愈")
    void halfOpenProbeSuccessCloses() throws Exception {
        CircuitBreaker b = newBreaker();
        trip(b);
        Thread.sleep(COOLDOWN_MS + 20);
        assertTrue(b.allowRequest());
        b.onSuccess();
        assertEquals("CLOSED", b.currentState());
        assertTrue(b.allowRequest());
    }

    @Test
    @DisplayName("HALF_OPEN 探活失败 → 回 OPEN 重新冷却")
    void halfOpenProbeFailureReopens() throws Exception {
        CircuitBreaker b = newBreaker();
        trip(b);
        Thread.sleep(COOLDOWN_MS + 20);
        assertTrue(b.allowRequest());
        b.onFailure();
        assertEquals("OPEN", b.currentState());
        assertFalse(b.allowRequest());
    }

    @Test
    @DisplayName("HALF_OPEN 只放一个探活：名额被占时其它请求仍被短路")
    void halfOpenAllowsOnlyOneProbe() throws Exception {
        CircuitBreaker b = newBreaker();
        trip(b);
        Thread.sleep(COOLDOWN_MS + 20);
        assertTrue(b.allowRequest());
        assertFalse(b.allowRequest());
    }
}
