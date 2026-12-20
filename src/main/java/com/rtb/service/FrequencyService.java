package com.rtb.service;

import com.rtb.entity.Ad;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 频次控制（Frequency Capping）—— 解决「同一用户反复刷到同一广告」。
 *
 * <p><b>规则</b>：同标识 + 同广告 + 同自然日，曝光上限 {@code rtb.freq.daily-cap} 次；
 * 达到上限的候选在竞价时被剔除，不参与二价、不被计费。
 *
 * <p><b>标识</b>：{@code u:{userId}} 优先；未传 userId 时退化为 {@code ip:{clientIp}}；两者都无 → 不频控。
 *
 * <p><b>软频控</b>：计数发生在「中标」而非「真实曝光」（项目暂无曝光回传接口），
 * 因此允许轻微超发，换来实现成本最低、且与 bid_event 链路天然衔接。
 *
 * <p><b>降级</b>：本类的任何异常都不外抛，一律「放行」。频控是体验优化，
 * 绝不能因为它导致不出广告——这与预算扣减（错了就是扣错钱）是两种完全不同的失败语义。
 * 也因此<b>刻意不套 {@code redisBreaker}</b>：那个门承载的是「Redis 是否可信到可以扣钱」，
 * 频控查不动不该累加它的失败计数。
 */
@Slf4j
@Service
public class FrequencyService {

    private static final String KEY_PREFIX = "freq:";
    private static final DateTimeFormatter DAY_FMT = DateTimeFormatter.ofPattern("yyyyMMdd");

    private final StringRedisTemplate redis;

    /**
     * 中标计数 Lua：INCR + 首次 EXPIRE 在<b>一段脚本内原子完成</b>。
     *
     * <p>为什么不用「INCR → 判断 ==1 → EXPIRE」三步 Java 写法：两步之间进程若挂掉，
     * key 已创建但永远没有 TTL（Redis 是 noeviction 持久化），这条频控计数会
     * <b>永不过期、永久压制该用户对该广告的曝光</b>。Lua 在 Redis 单线程内执行，
     * 「计数=1」与「设 TTL」不可能被拆开，天然消除这个中间态。
     */
    private static final RedisScript<Long> WIN_SCRIPT = RedisScript.of(
            "local v = redis.call('INCR', KEYS[1]) "
                    + "if v == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end "
                    + "return v", Long.class);

    /**
     * seen 记录 Lua：LREM 去重 + LPUSH 头部插入 + LTRIM 截断 + EXPIRE 续期，一段脚本原子完成。
     *
     * <p>为什么不用 Java 四步：与 WIN_SCRIPT 同理，拆开会有「插入后没截断/没 TTL」的中间态。
     * LREM 先删旧值再 LPUSH，保证同一广告在列表里只有一条、且总排在最前（最新）。
     * ARGV: [1]=adId, [2]=保留长度(seenSize), [3]=TTL(秒)
     */
    private static final RedisScript<Long> SEEN_SCRIPT = RedisScript.of(
            "redis.call('LREM', KEYS[1], 0, ARGV[1]) "
                    + "redis.call('LPUSH', KEYS[1], ARGV[1]) "
                    + "redis.call('LTRIM', KEYS[1], 0, tonumber(ARGV[2]) - 1) "
                    + "redis.call('EXPIRE', KEYS[1], ARGV[3]) "
                    + "return 1", Long.class);

    /** 总开关：false 时整条链路跳过，行为与改造前完全一致（压测 A/B 对照用） */
    @Value("${rtb.freq.enabled:true}")
    private boolean enabled;

    /** 同标识 + 同广告 + 同自然日的曝光上限 */
    @Value("${rtb.freq.daily-cap:3}")
    private int dailyCap;

    /**
     * 单次竞价最多检查前多少个候选（按出价降序）。
     * 计费是 fall-through，正常第 1 个就成交，698 个候选全量 MGET 是白付 RT。
     * {@code <= 0} 表示不限制（全量检查）。
     */
    @Value("${rtb.freq.max-check:50}")
    private int maxCheck;

    /** 计数 key 的 TTL（秒），默认 2 天，与预算 key 口径一致 */
    @Value("${rtb.freq.ttl-seconds:172800}")
    private long ttlSeconds;

    // ===== 跨请求去重（seen）：记住用户最近看过的广告，避免连续刷到同一条 =====
    // 与上面的「单广告每日频控」是两个互补维度：
    //   · 频控管「一天最多看几次」，按自然日计数；
    //   · seen 管「最近几条别重复」，按滚动窗口，不跨自然日重置。

    /** seen 总开关：false 时整条 seen 链路跳过 */
    @Value("${rtb.freq.seen.enabled:true}")
    private boolean seenEnabled;

    /** 记住最近多少条已展示广告（List 长度上限） */
    @Value("${rtb.freq.seen.size:10}")
    private int seenSize;

    /** seen key 的 TTL（秒），默认 30 分钟：用户长时间不刷后允许重新看到 */
    @Value("${rtb.freq.seen.ttl-seconds:1800}")
    private long seenTtlSeconds;

    public FrequencyService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /**
     * 过滤结果。
     *
     * @param remaining 可参与计费的候选（保持原出价降序）
     * @param filtered  被频控剔除的数量
     */
    public record FilterResult(List<Ad> remaining, int filtered) {
        public static FilterResult passThrough(List<Ad> matched) {
            return new FilterResult(matched, 0);
        }
    }

    /**
     * 批量判断并剔除已超频的候选。
     *
     * <p>实现要点：<b>一次 {@code multiGet}（MGET）</b>取回全部计数再在内存判断，
     * 绝不逐个 GET——N 个候选逐个 GET 就是 N 次往返，直接把这跳从 1ms 拉到几十毫秒。
     *
     * @param ident   频控标识（见 {@link #identOf}），null 表示无标识、直接放行
     * @param matched 候选列表（出价降序，频控前）
     */
    public FilterResult filter(String ident, List<Ad> matched) {
        if (!enabled || dailyCap <= 0 || ident == null || matched == null || matched.isEmpty()) {
            return FilterResult.passThrough(matched);
        }
        try {
            int checkN = (maxCheck <= 0) ? matched.size() : Math.min(matched.size(), maxCheck);
            List<String> keys = new ArrayList<>(checkN);
            for (int i = 0; i < checkN; i++) {
                keys.add(key(ident, matched.get(i).getId()));
            }
            List<String> vals = redis.opsForValue().multiGet(keys);

            List<Ad> remain = new ArrayList<>(matched.size());
            int filtered = 0;
            for (int i = 0; i < matched.size(); i++) {
                // checkN 之后的候选未做判断，一律保留（只查前 N 的取舍，见方案 §4.4）
                if (i < checkN && cntOf(vals, i) >= dailyCap) {
                    filtered++;
                } else {
                    remain.add(matched.get(i));
                }
            }
            if (filtered > 0) {
                log.debug("频控剔除 {} 个候选 ident={}", filtered, ident);
            }
            return new FilterResult(remain, filtered);
        } catch (Exception e) {
            // 频控降级：放行。绝不影响出广告。
            // 打 getSimpleName：多数 Redis 异常 message 为 null，只打 getMessage 会输出空串。
            log.warn("频控查询失败，本次放行 ident={}: {} - {}",
                    ident, e.getClass().getSimpleName(), e.getMessage());
            return FilterResult.passThrough(matched);
        }
    }

    /**
     * 中标后计数 +1。
     *
     * <p>必须在 {@code billCostMs} 统计<b>之后</b>调用：否则它的耗时会被算进「计费耗时」，
     * 污染这个已用于压测归因的指标。
     *
     * <p>失败只记日志：漏计一次只是让该用户多看一次，不影响正确性。
     */
    public void recordWin(String ident, Long adId) {
        if (!enabled || dailyCap <= 0 || ident == null || adId == null) {
            return;
        }
        try {
            String k = key(ident, adId);
            // 原子执行：INCR 与首次 EXPIRE 不可分割（见 WIN_SCRIPT 注释）
            redis.execute(WIN_SCRIPT, List.of(k), String.valueOf(ttlSeconds));
        } catch (Exception e) {
            log.warn("频控计数失败（忽略） ident={} adId={}: {}",
                    ident, adId, e.getClass().getSimpleName());
        }
    }

    /**
     * 由 userId / clientIp 组装频控标识。
     *
     * <p>带 {@code u:} / {@code ip:} 前缀是为了在同一 key 命名空间下区分标识类型，
     * 避免 user_id 与 IP 字面值撞车。
     *
     * @return null 表示无标识 → 不频控
     */
    public static String identOf(String userId, String clientIp) {
        if (userId != null && !userId.isBlank()) {
            return "u:" + userId.trim();
        }
        if (clientIp != null && !clientIp.isBlank()) {
            return "ip:" + clientIp.trim();
        }
        return null;
    }

    /** 供演示/排障读取当前计数，不参与竞价决策 */
    public int currentCount(String ident, Long adId) {
        if (ident == null || adId == null) {
            return 0;
        }
        try {
            String v = redis.opsForValue().get(key(ident, adId));
            return v == null ? 0 : Integer.parseInt(v);
        } catch (Exception e) {
            log.warn("读取频控计数失败 ident={} adId={}: {}", ident, adId, e.getClass().getSimpleName());
            return 0;
        }
    }

    // ==================== 跨请求去重（seen）====================

    /**
     * 剔除该标识「最近看过」的广告，避免连续刷新看到同一条。
     *
     * <p>一次 {@code LRANGE} 取回整个 seen 列表（最多 seenSize 条，默认 10），
     * 在内存里转 Set 逐个判断候选是否在最近展示里——N 个候选一次往返，不逐条查。
     *
     * <p>与频控一样降级放行：seen 是体验优化，异常绝不能导致不出广告。
     *
     * @param ident   频控标识（与单广告频控共用，见 {@link #identOf}）
     * @param matched 候选列表（出价降序，seen 过滤前）
     */
    public FilterResult filterSeen(String ident, List<Ad> matched) {
        if (!seenEnabled || seenSize <= 0 || ident == null || matched == null || matched.isEmpty()) {
            return FilterResult.passThrough(matched);
        }
        try {
            ListOperations<String, String> list = redis.opsForList();
            List<String> seen = list.range(seenKey(ident), 0, -1);
            if (seen == null || seen.isEmpty()) {
                return FilterResult.passThrough(matched);
            }
            Set<String> seenIds = new HashSet<>(seen);   // O(1) 判断，避免每条候选线性扫列表
            List<Ad> remain = new ArrayList<>(matched.size());
            int filtered = 0;
            for (Ad ad : matched) {
                if (seenIds.contains(String.valueOf(ad.getId()))) {
                    filtered++;
                } else {
                    remain.add(ad);
                }
            }
            if (filtered > 0) {
                log.debug("seen 去重剔除 {} 个候选 ident={}", filtered, ident);
            }
            return new FilterResult(remain, filtered);
        } catch (Exception e) {
            log.warn("seen 查询失败，本次放行 ident={}: {} - {}",
                    ident, e.getClass().getSimpleName(), e.getMessage());
            return FilterResult.passThrough(matched);
        }
    }

    /**
     * 中标后把广告记入 seen 列表（最近展示），Lua 原子去重+插入+截断+续期。
     *
     * <p>与 {@link #recordWin} 一样放在 billCostMs 之后调用，且内部 try-catch，
     * 失败只记日志、不影响竞价返回。
     */
    public void recordSeen(String ident, Long adId) {
        if (!seenEnabled || seenSize <= 0 || ident == null || adId == null) {
            return;
        }
        try {
            redis.execute(SEEN_SCRIPT, List.of(seenKey(ident)),
                    String.valueOf(adId), String.valueOf(seenSize), String.valueOf(seenTtlSeconds));
        } catch (Exception e) {
            log.warn("seen 记录失败（忽略） ident={} adId={}: {}",
                    ident, adId, e.getClass().getSimpleName());
        }
    }

    /** seen key 结构：{@code seen:{ident}}，不带日期——靠 LTRIM 滚动窗口 + TTL 控制，不跨自然日重置 */
    private String seenKey(String ident) {
        return "seen:" + ident;
    }

    /**
     * key 结构：{@code freq:{ident}:ad:{adId}:{yyyyMMdd}}
     *
     * <p>{@code ad:} 是预留的 scope 位，将来加广告主级频控时换成 {@code adv:{advId}}，
     * 结构不变、无需迁移数据。日期用服务器本地时区，与预算 key（budget:{adId}:{yyyyMMdd}）同口径，
     * 避免「预算按 A 时区跨天、频控按 B 时区跨天」的错位。
     */
    private String key(String ident, Long adId) {
        return KEY_PREFIX + ident + ":ad:" + adId + ":" + LocalDate.now().format(DAY_FMT);
    }

    /** 越界 + null 安全的计数解析；脏数据（非数字）按 0 处理，等价于放行 */
    private static int cntOf(List<String> vals, int i) {
        if (vals == null || i >= vals.size()) {
            return 0;
        }
        String v = vals.get(i);
        if (v == null || v.isEmpty()) {
            return 0;
        }
        try {
            return Integer.parseInt(v);
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
