package com.rtb.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rtb.entity.Ad;
import com.rtb.mapper.AdMapper;
import com.rtb.service.BudgetService;
import com.rtb.dto.BidEvent;
import com.rtb.mq.BidEventPublisher;
import com.rtb.service.BidDetailBuffer;
import com.rtb.common.breaker.BreakerGate;
import com.rtb.common.breaker.BreakerOpenException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import com.rtb.dto.BidRequest;
import com.rtb.entity.BidLog;
import com.rtb.common.TargetingMapper;

/**
 * 竞价主链路 · M1 朴素实现 + M3 预算 Lua + M4 二价 + M5 超时/熔断/兜底 + M6 事件旁路
 *
 * <p>链路：候选检索 → 定向过滤（已下推 SQL）→ 二价计费（fall-through）→ 返回。
 *
 * <p><b>本轮（M5）新增的韧性机制</b>：
 * <ul>
 *   <li><b>超时预算</b>：入链定 {@code deadline = now + total-ms}，计费循环内超期即放弃后续候选、
 *       直接兜底。<b>M9 起链路内不再有应用级线程池</b>：DB 超时由 MySQL 优化器 hint
 *       {@code MAX_EXECUTION_TIME(800)}（服务端毫秒级）+ MyBatis {@code timeout="1"} 兜住；
 *       Redis 超时由 Lettuce 的 {@code spring.data.redis.timeout(200ms)} 兜住。</li>
 *   <li><b>熔断</b>：DB 检索与 Redis 计费各持独立熔断器；
 *       连续失败超阈值 → OPEN（后续请求短路兜底），冷却后 HALF_OPEN 放一个探活，成功自愈。</li>
 *   <li><b>兜底广告</b>：任何失败（超时 / 熔断 OPEN / 候选为空 / 预算耗尽）一律返回 Redis 中的
 *       兜底广告（代码静态常量作最后保底），<b>绝不返回空广告、绝不请求失败</b>。</li>
 * </ul>
 *
 * <p><b>M6（事件旁路）</b>：每次 {@code /bid} 在 return 之前都会通过 {@link BidEventPublisher}
 * 异步投递一条 {@link BidEvent} 到 Kafka（分区键=adId），由三个独立消费组异步落库。
 * 发送是 fire-and-forget 且包在 try-catch 中，<b>绝不增加延迟、绝不因 Kafka 故障影响主链路</b>。
 *
 * <p>注意：M1<b>没有</b>本地缓存、<b>没有</b>走 MQ（同步链路刻意不进 MQ）。
 * 统计代码已注释（2026-10-06），/bid 只做纯服务化链路。
 */
@Slf4j
@Service
public class BidService {

    private final AdMapper adMapper;
    private final BudgetService budgetService;
    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;
    private final BidEventPublisher bidEventPublisher;
    /** M7：竞价明细异步落库缓冲（本地有界队列 + 后台批量刷盘） */
    private final BidDetailBuffer bidDetailBuffer;
    /** M9：「预算耗尽」状态回写缓冲（本地有界队列 + 后台批量 UPDATE） */
    private final ExhaustedBuffer exhaustedBuffer;
    /** 频控（frequency capping）：同标识 + 同广告 + 同自然日曝光上限 */
    private final FrequencyService frequencyService;

    /** 二价最小加价单位（元）。默认 1 分，可通过 rtb.min-increment 覆盖 */
    @Value("${rtb.min-increment:0.01}")
    private BigDecimal minIncrement;

    /**
     * M10：候选检索上限（按出价降序 top-N）。
     * 二价只需前 2 名定胜出与成交价，正常第 1 个就成交；留 100 给 fall-through、
     * 频控剔除、seen 去重留余量。加 LIMIT 后 MySQL 走 top-N 堆排序，不再全量 filesort。
     */
    @Value("${rtb.retrieve.limit:100}")
    private int retrieveLimit;

    /**
     * M5：整条链路总超时预算（ms），SLA 闸门。
     * M9 去线程池后仅用于计费循环的阶段截止判断（{@code now > deadline} 即放弃后续候选）。
     */
    @Value("${rtb.timeout.total-ms:1000}")
    private long totalTimeoutMs;

    /** M5：强制兜底开关，用于演示/复现「依赖全面故障」场景 */
    @Value("${rtb.fallback.force:false}")
    private boolean forceFallback;

    /**
     * 兜底总开关。<b>仅用于 A/B 对照实验</b>：置 false 时复现「没有兜底机制的旧实现」——
     * 所有失败出口直接返回空广告（hasAd=false），用来测量改造前的空广告率。
     * 生产语义下恒为 true：任何失败都必须收敛到兜底广告。
     */
    @Value("${rtb.fallback.enabled:true}")
    private boolean fallbackEnabled;

    /** M5/M8：DB 与 Redis 各自独立的熔断门（impl 可切 sentinel / local），互不影响 */
    private final BreakerGate dbBreaker;
    private final BreakerGate redisBreaker;

    /** M5：兜底广告静态常量（Redis 不可用时的最后保底，保证永远有广告可返回） */
    private static final Ad STATIC_FALLBACK = buildStaticFallback();

    private static final String FALLBACK_AD_JSON =
            "{\"adId\":999999,\"advertiserId\":0,\"title\":\"兜底保底广告\",\"categoryCode\":\"mobile\",\"bid\":0.01}";

    private static final String FALLBACK_REDIS_KEY = "fallback:ad";

    public BidService(AdMapper adMapper,
                      BudgetService budgetService,
                      StringRedisTemplate redis,
                      ObjectMapper objectMapper,
                      BidEventPublisher bidEventPublisher,
                      BidDetailBuffer bidDetailBuffer,
                      ExhaustedBuffer exhaustedBuffer,
                      FrequencyService frequencyService,
                      @Qualifier("dbBreakerGate") BreakerGate dbBreaker,
                      @Qualifier("redisBreakerGate") BreakerGate redisBreaker) {
        this.adMapper = adMapper;
        this.budgetService = budgetService;
        this.redis = redis;
        this.objectMapper = objectMapper;
        this.bidEventPublisher = bidEventPublisher;
        this.bidDetailBuffer = bidDetailBuffer;
        this.exhaustedBuffer = exhaustedBuffer;
        this.frequencyService = frequencyService;
        this.dbBreaker = dbBreaker;
        this.redisBreaker = redisBreaker;
        seedFallbackAd();
    }

    /**
     * 执行一次竞价。M5 下任何「不该打 / 打失败 / 超时 / 预算耗尽」都统一收敛到兜底广告。
     * M6 下每个出口在 return 前都会异步发布一条竞价事件（旁路，不影响返回）。
     */
    public BidRequest.Result bid(BidRequest req) {
        // 本次竞价请求的全局唯一 ID，用于日志追踪、数据对账与 Kafka 事件关联
        String requestId = UUID.randomUUID().toString().replace("-", "");
        // 链路起点（纳秒），后续各阶段耗时都以它为基准计算
        long startNanos = System.nanoTime();
        // 总超时截止时刻（纳秒）= 起点 + 总超时预算；计费循环在 deadline 内推进，超期即兜底，防止越 SLA
        long deadline = startNanos + totalTimeoutMs * 1_000_000L;
        // 候选检索阶段耗时（ms），初始 0，检索完成后回填，用于埋点与对账
        int candidateCostMs = 0;
        // 计费（Redis 预算扣减）阶段耗时（ms），初始 0，扣减完成后回填，用于埋点与对账
        int billCostMs = 0;

        // 强制兜底（演示/复现开关）：直接返回兜底广告，模拟依赖全面故障
        if (forceFallback) {
            BidRequest.Result r = buildFallback(requestId);
            emit(requestId, req, r, ms(startNanos, System.nanoTime()), 0, 0, 0);
            return r;
        }

        // ---------------------------------------------------------
        // ① 候选检索（套熔断，超时下沉到 SQL 层）。ORDER BY a.bid DESC 已把出价排序下推到 SQL。
        // ---------------------------------------------------------
        // 候选检索阶段起点（纳秒），用于计算该阶段耗时
        long cStart = System.nanoTime();
        // 调用候选检索：DB 熔断在内部判断；返回 null 表示熔断 OPEN / SQL 超时(800ms) / 异常
        List<Ad> candidates = retrieveCandidates(req);
        // 回填候选检索耗时（ms），供埋点与对账使用
        candidateCostMs = ms(cStart, System.nanoTime());
        if (candidates == null) {
            // 候选检索失败（DB 熔断 OPEN / 超时 / 异常）→ 兜底，绝不返回空结果
            BidRequest.Result r = buildFallback(requestId);
            // 发布一条兜底竞价事件（旁路），并带上已统计的候选检索耗时
            emit(requestId, req, r, ms(startNanos, System.nanoTime()), candidateCostMs, 0, 0);
            // 直接返回兜底结果，结束本次竞价
            return r;
        }

        // ---------------------------------------------------------
        // ② 定向过滤已在 SQL 的 WHERE/JOIN 完成，这里仅作拷贝占位
        // ---------------------------------------------------------
        List<Ad> matched = new ArrayList<>(candidates);

        // 候选为空（检索无命中）→ 兜底，不返回空广告
        if (matched.isEmpty()) {
            BidRequest.Result r = buildFallback(requestId);
            emit(requestId, req, r, ms(startNanos, System.nanoTime()), candidateCostMs, 0, 0);
            return r;
        }

        // ---------------------------------------------------------
        // ②.5 频控过滤（软频控，纯读、无副作用、异常自动放行）
        //      放在预算预热之前：先剔掉注定不能投的候选，少建一批 key、少几次扣减往返。
        //      被剔除的候选不参与后续二价计算 —— 它本来就不能展示，不应充当「次高价」。
        // ---------------------------------------------------------
        String freqIdent = FrequencyService.identOf(req.getUserId(), req.getClientIp());
        FrequencyService.FilterResult freqResult = frequencyService.filter(freqIdent, matched);
        List<Ad> effective = freqResult.remaining();
        int freqFiltered = freqResult.filtered();

        // ②.6 跨请求去重（seen）：剔除该用户最近看过的广告，避免连续刷新看到同一条。
        //      与单广告频控互补：频控管「一天最多几次」，seen 管「最近几条别重复」。
        //      同样放在预热/计费之前，被剔除的候选不参与二价、不扣费。
        //      同样纯读、异常放行；filtered 累加到 freqFiltered 一起带出。
        FrequencyService.FilterResult seenResult = frequencyService.filterSeen(freqIdent, effective);
        effective = seenResult.remaining();
        freqFiltered += seenResult.filtered();

        // 候选全部超频/全部看过 → 兜底（与「检索为空」同一出口，绝不返回空广告）
        if (effective.isEmpty()) {
            BidRequest.Result r = buildFallback(requestId);
            // 把真实剔除数带出去，便于区分「无候选」与「全部超频」两种兜底
            r.setFreqFilteredCnt(freqFiltered);
            emit(requestId, req, r, ms(startNanos, System.nanoTime()), candidateCostMs, 0, freqFiltered);
            return r;
        }

        // 检索阶段预算预热：为本次候选惰性补建 Redis 预算 key（SET NX + 2 天过期），
        // 把「初始化写」从计费热路径挪到检索侧。best-effort：失败忽略，计费时 Lua 会惰性兜底。
        // 预热对象是频控后的 effective —— 预热的应当是「真正可能成交的候选」。
        try {
            budgetService.warmBudgets(effective);
        } catch (Exception e) {
            log.warn("预算预热失败（忽略，计费时惰性兜底）requestId={}: {}", requestId, e.getMessage());
        }

        // ---------------------------------------------------------
        // ③ 二价计费（Vickrey）+ fall-through
        //    候选已按出价降序（SQL ORDER BY a.bid DESC）。
        //    胜出者 = 沿降序第一个预算充足的候选；成交价 = min(胜出者出价, 次高出价 + 最小加价)。
        //    套 Redis 熔断 + 整体 deadline 约束：Redis 挂 / 预算耗尽 / 阶段超期 → 兜底。
        // ---------------------------------------------------------
        Ad winner = null;
        BigDecimal payPrice = null;
        Long adId = null;
        Integer advertiserId = null;

        long bStart = System.nanoTime();
        // M7 修正：余额不足需回写 MySQL 状态的广告先收集，计费相位结束后再统一落库，
        // 彻底脱离 Redis 超时包裹、Redis 熔断与 billCostMs（Redis 计费耗时）计时。
        List<Long> exhaustedToMark = new ArrayList<>();
        for (int i = 0; i < effective.size(); i++) {
            // 整体超时预算耗尽 → 放弃后续计费，兜底收尾
            if (System.nanoTime() > deadline) {
                break;
            }
            Ad candidate = effective.get(i);
            // 二价成交价：次高出价 + 最小加价，且不超过自身出价
            // 次高从「频控后」的 effective 取：被频控剔除的候选不能展示，不应充当二价参照
            BigDecimal secondBid = (i + 1 < effective.size())
                    ? effective.get(i + 1).getBid()    // 下一名（次高）的出价
                    : candidate.getBid();               // 仅一名候选，次高=自身
            BigDecimal price = secondBid.add(minIncrement).min(candidate.getBid());

            boolean deducted = false;
            boolean redisFailed = false;
            try {
                // 熔断门包裹单次扣减：粒度是「一次 Redis 调用」，慢调用阈值才对得上
                // spring.data.redis.timeout(200ms)。
                deducted = redisBreaker.call(() -> budgetService.deduct(
                        candidate.getId(), candidate.getDailyBudget(), price));
            } catch (BreakerOpenException e) {
                // 熔断未放行（短路，未触达 Redis）→ 本请求不再尝试任何候选，整段计费放弃 → 兜底
                log.warn("Redis 计费熔断短路（未放行），走兜底");
                break;
            } catch (Exception e) {
                // 仅 Lettuce 命令超时 / 连接异常才算 Redis 失败；
                // 余额不足（deduct 正常返回 false）不属于 Redis 故障，不在此分支。
                redisFailed = true;
                deducted = false;
            }
            if (deducted) {
                winner = candidate;
                payPrice = price;
                adId = candidate.getId();
                advertiserId = candidate.getAdvertiserId();
                break;
            }
            // M7 修正（职责解耦）：仅收集「Redis 正常返回余额不足」的候选，
            // 不在计费相位内写 MySQL（避免污染 billCostMs、受 Redis 200ms 子超时约束、
            // 误开 Redis 熔断器）。Redis 故障（redisFailed）的候选不收集、不误标。
            if (!redisFailed) {
                exhaustedToMark.add(candidate.getId());
            }
        }

        billCostMs = ms(bStart, System.nanoTime());   // ← 此时仅含 Redis 扣减耗时，不含后续 MySQL 回写

        // M9 修正：计费相位之外、把「余额不足」的广告 id 投递到后台缓冲，由常驻线程
        // 攒批回写 MySQL 状态（ad.status=3，使检索 SQL 的 WHERE a.status=1 后续直接排除）。
        // 这里只做一次 offer（纳秒级），请求线程不再等待 DB —— 即便本条请求已走兜底返回，
        // 回写仍会在后台完成。已完全脱离 Redis 超时包裹、Redis 熔断器与 billCostMs 计时；
        // 数据可丢（丢了下一次请求再判一次余额不足即自愈），队列满时直接丢弃。
        for (Long id : exhaustedToMark) {
            exhaustedBuffer.enqueue(id);
        }

        // Redis 熔断 OPEN / 预算全部不足 / 整体超时 → 兜底广告保底
        if (winner == null) {
            BidRequest.Result r = buildFallback(requestId);
            emit(requestId, req, r, ms(startNanos, System.nanoTime()), candidateCostMs, billCostMs, freqFiltered);
            return r;
        }

        // ---------------------------------------------------------
        // ④.5 频控计数（中标即计数，软频控）
        //      位置必须在 billCostMs 之后：否则它的耗时会被算进「计费耗时」，
        //      污染这个已经用于压测归因的指标。
        //      不套 redisBreaker：那个门承载「Redis 是否可信到可以扣钱」，
        //      频控失败不该累加它的失败计数（否则 Redis 抖一下会误开预算熔断）。
        //      recordWin 内部 try-catch，失败只记日志，不影响本次返回。
        // ---------------------------------------------------------
        frequencyService.recordWin(freqIdent, winner.getId());
        // seen 去重计数：同样在 billCostMs 之后、内部 try-catch，失败不影响返回
        frequencyService.recordSeen(freqIdent, winner.getId());

        BidRequest.Result r = buildResult(requestId, candidates, matched, effective, winner, payPrice);
        emit(requestId, req, r, ms(startNanos, System.nanoTime()), candidateCostMs, billCostMs, freqFiltered);
        return r;
    }

    /**
     * M6：构造并发布竞价事件（旁路）。无论胜出还是兜底，都发送一条事件供下游三消费组使用。
     * 内部已 try-catch，任何异常都不影响主链路返回。
     */
    private void publishBidEvent(String requestId, String region, BidRequest.Result r) {
        try {
            BidEvent e = BidEvent.builder()
                    .eventId(UUID.randomUUID().toString().replace("-", ""))
                    .requestId(requestId)
                    .ts(System.currentTimeMillis())
                    .region(region)
                    .adId(r.getWinner() != null ? r.getWinner().getAdId() : null)
                    .advertiserId(r.getWinner() != null ? r.getWinner().getAdvertiserId() : null)
                    .winBid(r.getWinner() != null ? r.getWinner().getBid() : null)
                    .payPrice(r.getPayPrice())
                    .fallback(Boolean.TRUE.equals(r.getFallback()))
                    .hasAd(Boolean.TRUE.equals(r.getHasAd()))
                    .priceMode(r.getPriceMode() == null ? 0 : r.getPriceMode())
                    .build();
            bidEventPublisher.publish(e);
        } catch (Exception ex) {
            log.warn("发布竞价事件失败（忽略，不影响竞价返回）requestId={}: {}", requestId, ex.getMessage());
        }
    }

    /**
     * M7：把一次竞价结果「事件旁路(Kafka) + 明细落库(本地队列)」合并发出。
     * 主链路每个 return 前调用一次，保证计费事件与竞价明细一一对应、且都不阻塞返回。
     *
     * @param costMs          整条链路总耗时（ms），入链到 return 的墙钟时间
     * @param candidateCostMs 候选检索耗时（ms），DB 调用，含 SQL 内定向过滤/排序
     * @param billCostMs     计费耗时（ms），Redis 预算扣减循环
     */
    private void emit(String requestId, BidRequest req, BidRequest.Result r,
                      int costMs, int candidateCostMs, int billCostMs, int freqFiltered) {
        // 1) 计费事件旁路（Kafka，fire-and-forget，不阻塞）
        publishBidEvent(requestId, req.getRegion(), r);
        // 2) 竞价明细入本地有界队列，后台线程批量落库（可丢、可采样）
        try {
            BidLog log = new BidLog();
            log.setRequestId(requestId);
            log.setAdId(r.getWinner() != null ? r.getWinner().getAdId() : null);
            log.setAdvertiserId(r.getWinner() != null ? r.getWinner().getAdvertiserId() : null);
            log.setSlotCode(req.getSlotCode());
            // 频控维度：userId。IP/OS/UA 为统计与反作弊维度（此前 IP 不入库，2026-11-24 统计补全后放开）
            log.setUserId(req.getUserId());
            log.setIp(req.getClientIp());
            log.setOs(req.getOs());
            log.setUa(req.getUa());
            log.setRegion(req.getRegion());
            log.setAge(req.getAge());
            log.setGender(req.getGender());
            log.setInterests(req.getInterests() != null ? req.getInterests() : "");
            log.setCandidateCnt(r.getCandidateCnt());
            log.setMatchCnt(r.getMatchCnt());
            log.setFreqFilteredCnt(freqFiltered);
            log.setHasAd(Boolean.TRUE.equals(r.getHasAd()) ? 1 : 0);
            // 兜底不再静默：兜底出口（r.fallback=true）落 1，兜底率可直接按此列统计
            log.setIsFallback(Boolean.TRUE.equals(r.getFallback()) ? 1 : 0);
            log.setWinBid(r.getWinner() != null ? r.getWinner().getBid() : null);
            log.setPayPrice(r.getPayPrice());
            log.setCostMs(costMs);
            log.setCandidateCost(candidateCostMs);
            // 定向过滤与出价排序在 M1 已下推进 SQL（WHERE/JOIN/ORDER BY a.bid DESC），
            // 不单独计时，瓶颈完全落在 candidate_cost（DB 检索）。
            log.setFilterCost(0);
            log.setSortCost(0);
            log.setBillCost(billCostMs);
            log.setBidAt(LocalDateTime.now());
            bidDetailBuffer.enqueue(log);
        } catch (Exception ex) {
            log.warn("构造/入队竞价明细失败（忽略，不影响竞价返回）requestId={}: {}", requestId, ex.getMessage());
        }
    }

    private static int ms(long fromNanos, long toNanos) {
        return (int) ((toNanos - fromNanos) / 1_000_000);
    }

    /**
     * ① 候选检索：熔断 OPEN 直接短路；否则同步调用 DB。
     *
     * <p><b>M9（去线程池）</b>：不再用「线程池 + {@code get(timeout)}」包裹，改同步调用，
     * 超时下沉到 SQL 层，由两道闸门负责：
     * <ul>
     *   <li>MySQL 优化器 hint {@code MAX_EXECUTION_TIME(800)}：<b>服务端</b>毫秒级中断，只作用于本 SELECT；</li>
     *   <li>MyBatis {@code timeout="1"}：<b>客户端</b>秒级保险丝（驱动强制取消）。</li>
     * </ul>
     * 代价：请求线程会被阻塞至多约 800ms~1s；换来的是竞价链路里没有任何应用级线程池。
     *
     * @return 候选列表；任一失败（熔断/超时/异常）返回 null，由调用方走兜底
     */
    private List<Ad> retrieveCandidates(BidRequest req) {
        try {
            // 熔断门在外、SQL 在内：门测到的是这次 DB 调用的真实 RT，
            // 慢调用比例可直接捕捉「DB 变慢」，无需手工计时上报。
            // 超时由 SQL hint(800ms) + MyBatis timeout(1s) 兜住。
            return dbBreaker.call(() -> adMapper.findCandidates(
                    req.getRegion(),
                    TargetingMapper.resolveAgeBucket(req.getAge(), req.getAgeBucket()),
                    TargetingMapper.toGender(req.getGender()),
                    parseInterests(req.getInterests()),
                    retrieveLimit));
        } catch (BreakerOpenException e) {
            // 熔断未放行：短路，本次未触达 DB
            log.warn("候选检索熔断短路（DB 未放行），走兜底");
            return null;
        } catch (Exception e) {
            // SQLTimeoutException（MyBatis timeout）/ 3024 Query execution was interrupted
            // （MAX_EXECUTION_TIME 服务端中断）/ 其它 DB 异常，统一计一次失败
            log.warn("候选检索失败（超时/异常），走兜底: {} - {}", e.getClass().getSimpleName(), e.getMessage());
            return null;
        }
    }

    /**
     * 解析逗号分隔的兴趣串为兴趣标签列表（中文原值，如「数码科技,游戏电竞」）。
     * 去首尾空白、去空串、去重复；null/空串返回 null（mapper 拼掉兴趣过滤）。
     * 用 LinkedHashSet 去重且保留请求顺序，IN 列表短（一个用户几个兴趣），无性能顾虑。
     */
    private static List<String> parseInterests(String raw) {
        if (raw == null || raw.isBlank()) return null;
        java.util.LinkedHashSet<String> set = new java.util.LinkedHashSet<>();
        for (String part : raw.split(",")) {
            String s = part.trim();
            if (!s.isEmpty()) set.add(s);
        }
        return set.isEmpty() ? null : new ArrayList<>(set);
    }

    /** 兜底广告出口：Redis 优先，失败回退静态常量。hasAd=1、fallback=true、不计二价 */
    private BidRequest.Result buildFallback(String requestId) {
        // A/B 对照组：兜底关闭时返回真正的空广告，用于测量改造前的空广告率
        if (!fallbackEnabled) {
            BidRequest.Result empty = new BidRequest.Result();
            empty.setRequestId(requestId);
            empty.setHasAd(false);
            empty.setFallback(false);
            empty.setPriceMode(2);
            empty.setCandidateCnt(0);
            empty.setMatchCnt(0);
            empty.setFreqFilteredCnt(0);
            empty.setTopCandidates(List.of());
            return empty;
        }
        Ad ad = loadFallbackAd();
        BidRequest.Result r = new BidRequest.Result();
        r.setRequestId(requestId);
        r.setHasAd(true);
        r.setFallback(true);
        r.setPriceMode(2);          // 2 = 兜底，区别于 0 一价 / 1 二价
        r.setPayPrice(null);        // 兜底不计费
        r.setCandidateCnt(0);
        r.setMatchCnt(0);
        // 由调用方按需覆盖（候选全部超频的场景会把真实剔除数填进来）
        r.setFreqFilteredCnt(0);
        r.setTopCandidates(List.of());

        BidRequest.AdInfo info = new BidRequest.AdInfo();
        info.setAdId(ad.getId());
        info.setAdvertiserId(ad.getAdvertiserId());
        info.setTitle(ad.getTitle());
        info.setCategoryCode(ad.getCategoryCode());
        info.setBid(ad.getBid());
        r.setWinner(info);
        return r;
    }

    /** 从 Redis 读兜底广告；缺失或解析失败则回退静态常量 */
    private Ad loadFallbackAd() {
        try {
            String s = redis.opsForValue().get(FALLBACK_REDIS_KEY);
            if (s != null && !s.isBlank()) {
                Map<String, Object> m = objectMapper.readValue(s, Map.class);
                Ad a = new Ad();
                a.setId(Long.parseLong(String.valueOf(m.get("adId"))));
                a.setAdvertiserId(Integer.parseInt(String.valueOf(m.get("advertiserId"))));
                a.setTitle(String.valueOf(m.get("title")));
                a.setCategoryCode(String.valueOf(m.get("categoryCode")));
                a.setBid(new BigDecimal(String.valueOf(m.get("bid"))));
                return a;
            }
        } catch (Exception e) {
            log.warn("读取 Redis 兜底广告失败，回退静态兜底: {}", e.getMessage());
        }
        return STATIC_FALLBACK;
    }

    /** 启动时把兜底广告写入 Redis（best-effort，Redis 不在也可后续用静态常量） */
    private void seedFallbackAd() {
        try {
            redis.opsForValue().setIfAbsent(FALLBACK_REDIS_KEY, FALLBACK_AD_JSON);
        } catch (Exception e) {
            log.warn("兜底广告预热到 Redis 失败（将仅使用静态兜底）: {}", e.getMessage());
        }
    }

    private static Ad buildStaticFallback() {
        Ad a = new Ad();
        a.setId(999999L);
        a.setAdvertiserId(0);
        a.setTitle("兜底保底广告");
        a.setCategoryCode("mobile");
        a.setBid(BigDecimal.valueOf(0.01));
        return a;
    }

    /**
     * @param candidates 检索返回的全部候选（频控前）
     * @param matched    定向过滤后、频控前（matchCnt 口径）
     * @param effective  频控后、真正参与计费的候选（topCandidates 与二价都基于它）
     */
    private BidRequest.Result buildResult(String requestId, List<Ad> candidates,
                                          List<Ad> matched, List<Ad> effective,
                                          Ad winner, BigDecimal payPrice) {
        BidRequest.Result r = new BidRequest.Result();
        r.setRequestId(requestId);
        r.setHasAd(winner != null);
        r.setFallback(false);
        r.setCandidateCnt(candidates.size());
        // matchCnt 保持原语义（定向过滤后、频控前），频控剔除量单列一字段：
        // 这样历史数据与新数据的 matchCnt 口径一致，不会出现「同一个字段前后含义不同」。
        r.setMatchCnt(matched.size());
        r.setFreqFilteredCnt(Math.max(0, matched.size() - effective.size()));
        // 1 = 二价（M4 引入：成交价=次高出价+最小加价，不超过自身出价）
        r.setPriceMode(1);
        r.setPayPrice(payPrice);

        if (winner != null) {
            BidRequest.AdInfo info = new BidRequest.AdInfo();
            info.setAdId(winner.getId());
            info.setAdvertiserId(winner.getAdvertiserId());
            info.setTitle(winner.getTitle());
            info.setCategoryCode(winner.getCategoryCode());
            info.setBid(winner.getBid());
            r.setWinner(info);
        }

        // 出价前 N 条，演示时展示「为什么是它赢」。
        // 用 effective（频控后）：被频控剔除的候选已不参与竞价，列出来会与 winner 矛盾。
        int topN = Math.min(10, effective.size());
        List<BidRequest.AdInfo> tops = new ArrayList<>(topN);
        for (int i = 0; i < topN; i++) {
            Ad a = effective.get(i);
            BidRequest.AdInfo info = new BidRequest.AdInfo();
            info.setAdId(a.getId());
            info.setAdvertiserId(a.getAdvertiserId());
            info.setTitle(a.getTitle());
            info.setCategoryCode(a.getCategoryCode());
            info.setBid(a.getBid());
            tops.add(info);
        }
        r.setTopCandidates(tops);

        // [已注释] Cost 分段耗时埋点（统计代码已禁用），result.cost 留空
        // BidRequest.Cost cost = new BidRequest.Cost();
        // cost.setTotal(costMs);
        // cost.setCandidate(candidateCost);
        // cost.setFilter(filterCost);
        // cost.setSort(sortCost);
        // cost.setBill(billCost);
        // r.setCost(cost);

        return r;
    }

    /*
     * ===== 以下为已禁用的统计代码（2026-10-06），恢复时取消注释 =====
     *
    private void persistLog(String requestId, BidRequest req,
                            int candidateCnt, int matchCnt,
                            Long adId, Integer advertiserId, Ad winner,
                            BigDecimal payPrice,
                            int costMs, int candidateCost,
                            int filterCost, int sortCost, int billCost) {
        try {
            BidLog entity = new BidLog();
            entity.setRequestId(requestId);
            entity.setAdId(adId);
            entity.setAdvertiserId(advertiserId);
            entity.setSlotCode(req.getSlotCode());
            entity.setRegion(req.getRegion());
            entity.setAge(req.getAge());
            entity.setGender(req.getGender());
            entity.setInterests(req.getInterests() != null ? req.getInterests() : "");
            entity.setCandidateCnt(candidateCnt);
            entity.setMatchCnt(matchCnt);
            entity.setHasAd(winner != null ? 1 : 0);
            entity.setWinBid(winner != null ? winner.getBid() : null);
            entity.setPayPrice(payPrice);
            entity.setCostMs(costMs);
            entity.setCandidateCost(candidateCost);
            entity.setFilterCost(filterCost);
            entity.setSortCost(sortCost);
            entity.setBillCost(billCost);
            entity.setBidAt(LocalDateTime.now());
            bidLogMapper.insert(entity);
        } catch (Exception e) {
            log.warn("写入竞价明细失败 requestId={}", requestId, e);
        }
    }

    private static int ms(long fromNanos, long toNanos) {
        return (int) ((toNanos - fromNanos) / 1_000_000);
    }
     * ===== 统计代码结束 =====
     */
}
