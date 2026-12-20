package com.rtb;

import com.rtb.entity.Ad;
import com.rtb.service.FrequencyService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * FrequencyService 单测（纯 Mockito，<b>不启动 Spring 上下文、不依赖 Redis</b>）。
 *
 * <p>覆盖三类容易被写错的行为：
 * <ol>
 *   <li><b>降级</b>：Redis 抛异常时必须「放行」，绝不能因为频控把广告拦掉；</li>
 *   <li><b>边界</b>：只检查前 maxCheck 个候选，其后的即便超频也保留；</li>
 *   <li><b>TTL</b>：只在 INCR 首次创建（返回 1）时补过期，避免每条请求多发一次 EXPIRE。</li>
 * </ol>
 */
class FrequencyServiceTest {

    private StringRedisTemplate redis;
    private ValueOperations<String, String> ops;
    private ListOperations<String, String> listOps;
    private FrequencyService service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        ops = mock(ValueOperations.class);
        listOps = mock(ListOperations.class);
        when(redis.opsForValue()).thenReturn(ops);
        when(redis.opsForList()).thenReturn(listOps);

        service = new FrequencyService(redis);
        ReflectionTestUtils.setField(service, "enabled", true);
        ReflectionTestUtils.setField(service, "dailyCap", 3);
        ReflectionTestUtils.setField(service, "maxCheck", 50);
        ReflectionTestUtils.setField(service, "ttlSeconds", 172800L);
        ReflectionTestUtils.setField(service, "seenEnabled", true);
        ReflectionTestUtils.setField(service, "seenSize", 10);
        ReflectionTestUtils.setField(service, "seenTtlSeconds", 1800L);
    }

    private static Ad ad(long id, String bid) {
        Ad a = new Ad();
        a.setId(id);
        a.setAdvertiserId(1);
        a.setBid(new BigDecimal(bid));
        return a;
    }

    // ---------------- identOf ----------------

    @Test
    @DisplayName("标识拼接：userId 优先，其次 IP，都没有则返回 null（不频控）")
    void identOf_priority() {
        assertEquals("u:10086", FrequencyService.identOf("10086", "203.0.113.7"));
        assertEquals("u:10086", FrequencyService.identOf(" 10086 ", null));
        assertEquals("ip:203.0.113.7", FrequencyService.identOf(null, "203.0.113.7"));
        assertEquals("ip:203.0.113.7", FrequencyService.identOf("  ", "203.0.113.7"));
        assertNull(FrequencyService.identOf(null, null));
    }

    // ---------------- filter ----------------

    @Test
    @DisplayName("达到上限的候选被剔除，未达上限的保留，顺序不变")
    void filter_removesCappedCandidates() {
        List<Ad> matched = List.of(ad(101, "1.5"), ad(102, "1.2"), ad(103, "0.9"));
        // 101 已达 3 次（上限 3）、102 只有 1 次、103 无记录
        when(ops.multiGet(anyList())).thenReturn(Arrays.asList("3", "1", null));

        FrequencyService.FilterResult r = service.filter("u:1", matched);

        assertEquals(1, r.filtered());
        assertEquals(List.of(102L, 103L), r.remaining().stream().map(Ad::getId).toList());
    }

    @Test
    @DisplayName("Redis 异常时放行全部候选（频控降级，绝不能因为频控不出广告）")
    void filter_failOpenOnRedisError() {
        List<Ad> matched = List.of(ad(101, "1.5"), ad(102, "1.2"));
        when(ops.multiGet(anyList())).thenThrow(new RedisConnectionFailureException("mock down"));

        FrequencyService.FilterResult r = service.filter("u:1", matched);

        assertEquals(0, r.filtered());
        assertEquals(2, r.remaining().size());
    }

    @Test
    @DisplayName("只检查前 maxCheck 个：其后的候选即便已超频也一律保留")
    void filter_onlyChecksFirstN() {
        ReflectionTestUtils.setField(service, "maxCheck", 2);
        List<Ad> matched = List.of(ad(101, "1.5"), ad(102, "1.2"), ad(103, "0.9"));
        when(ops.multiGet(anyList())).thenReturn(Arrays.asList("5", "0"));  // 只返回 2 个 key 的值

        FrequencyService.FilterResult r = service.filter("u:1", matched);

        assertEquals(1, r.filtered());
        // 103 未参与判断 → 保留，即使它的真实计数可能已超限
        assertEquals(List.of(102L, 103L), r.remaining().stream().map(Ad::getId).toList());
    }

    @Test
    @DisplayName("无标识（userId 与 IP 都为空）时不查 Redis，直接放行")
    void filter_noIdent_noRedisCall() {
        List<Ad> matched = List.of(ad(101, "1.5"));

        FrequencyService.FilterResult r = service.filter(null, matched);

        assertEquals(0, r.filtered());
        assertEquals(1, r.remaining().size());
        verifyNoInteractions(ops);
    }

    @Test
    @DisplayName("enabled=false 时整条链路跳过，不产生任何 Redis 交互（压测 A/B 对照的前提）")
    void filter_disabled_noRedisCall() {
        ReflectionTestUtils.setField(service, "enabled", false);
        List<Ad> matched = List.of(ad(101, "1.5"));

        service.filter("u:1", matched);
        service.recordWin("u:1", 101L);

        verifyNoInteractions(ops);
    }

    @Test
    @DisplayName("脏数据（非数字）按 0 处理，等价于放行")
    void filter_garbageValueTreatedAsZero() {
        List<Ad> matched = List.of(ad(101, "1.5"));
        when(ops.multiGet(anyList())).thenReturn(List.of("not-a-number"));

        FrequencyService.FilterResult r = service.filter("u:1", matched);

        assertEquals(0, r.filtered());
        assertEquals(1, r.remaining().size());
    }

    // ---------------- recordWin ----------------

    @Test
    @DisplayName("recordWin 用一段 Lua 原子完成 INCR + 首次 EXPIRE（TTL 作为 ARGV 随脚本下发）")
    void recordWin_executesAtomicLua() {
        when(redis.execute(any(RedisScript.class), anyList(), anyString())).thenReturn(1L);

        service.recordWin("u:1", 101L);

        // TTL 参数必须随脚本下发；「首次才 EXPIRE」的判定在 Redis 端 Lua 内完成，
        // 消除「INCR 后进程挂掉、key 永不过期」的中间态
        verify(redis).execute(any(RedisScript.class), anyList(), eq("172800"));
    }

    @Test
    @DisplayName("每次中标恰好一次脚本调用（原「非首次不再 EXPIRE」的判定已移入 Lua）")
    void recordWin_singleScriptCallPerWin() {
        when(redis.execute(any(RedisScript.class), anyList(), anyString())).thenReturn(2L);

        service.recordWin("u:1", 101L);

        verify(redis, times(1)).execute(any(RedisScript.class), anyList(), anyString());
    }

    @Test
    @DisplayName("计数失败只记日志，不外抛（不能影响竞价返回）")
    void recordWin_failSilently() {
        when(redis.execute(any(RedisScript.class), anyList(), anyString()))
                .thenThrow(new RedisConnectionFailureException("mock down"));

        // 不抛异常即通过
        service.recordWin("u:1", 101L);
    }

    // ---------------- filterSeen（跨请求去重）----------------

    @Test
    @DisplayName("最近看过的广告被剔除，没看过的保留，顺序不变")
    void filterSeen_removesRecentlySeen() {
        List<Ad> matched = List.of(ad(101, "1.5"), ad(102, "1.2"), ad(103, "0.9"));
        // 最近看过 101、103
        when(listOps.range(anyString(), eq(0L), eq(-1L))).thenReturn(List.of("101", "103"));

        FrequencyService.FilterResult r = service.filterSeen("u:1", matched);

        assertEquals(2, r.filtered());
        assertEquals(List.of(102L), r.remaining().stream().map(Ad::getId).toList());
    }

    @Test
    @DisplayName("seen 为空时全部放行，不误剔")
    void filterSeen_emptySeenPassThrough() {
        List<Ad> matched = List.of(ad(101, "1.5"), ad(102, "1.2"));
        when(listOps.range(anyString(), eq(0L), eq(-1L))).thenReturn(List.of());

        FrequencyService.FilterResult r = service.filterSeen("u:1", matched);

        assertEquals(0, r.filtered());
        assertEquals(2, r.remaining().size());
    }

    @Test
    @DisplayName("Redis 异常时放行全部候选（seen 降级，绝不能因为去重不出广告）")
    void filterSeen_failOpenOnRedisError() {
        List<Ad> matched = List.of(ad(101, "1.5"), ad(102, "1.2"));
        when(listOps.range(anyString(), eq(0L), eq(-1L)))
                .thenThrow(new RedisConnectionFailureException("mock down"));

        FrequencyService.FilterResult r = service.filterSeen("u:1", matched);

        assertEquals(0, r.filtered());
        assertEquals(2, r.remaining().size());
    }

    @Test
    @DisplayName("无标识时不查 Redis，直接放行")
    void filterSeen_noIdent_noRedisCall() {
        List<Ad> matched = List.of(ad(101, "1.5"));

        service.filterSeen(null, matched);

        verifyNoInteractions(listOps);
    }

    @Test
    @DisplayName("seenEnabled=false 时整条 seen 链路跳过")
    void filterSeen_disabled_noRedisCall() {
        ReflectionTestUtils.setField(service, "seenEnabled", false);
        List<Ad> matched = List.of(ad(101, "1.5"));

        service.filterSeen("u:1", matched);
        service.recordSeen("u:1", 101L);

        verifyNoInteractions(listOps);
    }

    // ---------------- recordSeen ----------------

    @Test
    @DisplayName("recordSeen 用一段 Lua 原子完成 LREM+LPUSH+LTRIM+EXPIRE（长度与 TTL 随脚本下发）")
    void recordSeen_executesAtomicLua() {
        when(redis.execute(any(RedisScript.class), anyList(), any(), any(), any())).thenReturn(1L);

        service.recordSeen("u:1", 101L);

        verify(redis).execute(any(RedisScript.class), anyList(),
                eq("101"), eq("10"), eq("1800"));
    }

    @Test
    @DisplayName("seen 记录失败只记日志，不外抛")
    void recordSeen_failSilently() {
        when(redis.execute(any(RedisScript.class), anyList(), any(), any(), any()))
                .thenThrow(new RedisConnectionFailureException("mock down"));

        // 不抛异常即通过
        service.recordSeen("u:1", 101L);
    }
}
