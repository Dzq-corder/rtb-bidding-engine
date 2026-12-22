package com.rtb.controller;

import com.rtb.common.ApiResponse;
import com.rtb.dto.TrackRequest;
import com.rtb.entity.AdEvent;
import com.rtb.mapper.AdEventMapper;
import com.rtb.mapper.StatsOverviewMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 曝光 / 点击回传 + CTR 统计 —— 漏斗闭环入口。
 *
 * <p>链路补全：此前统计断在竞价（bid_log 只有出价），曝光与点击无处可记，
 * CTR / CVR 算不出来。本组接口补上「竞价 → 曝光 → 点击」的后两跳：
 * <ul>
 *   <li>{@code POST /track/imp}：曝光回传，pay_price 可选（二价结算价，供结算 vs 效果对账）</li>
 *   <li>{@code POST /track/click}：点击回传</li>
 *   <li>{@code GET /stats/ctr}:按广告统计曝光 / 点击 / CTR（默认当日）</li>
 * </ul>
 *
 * <p><b>幂等</b>：event_id = {@code imp:{requestId}} / {@code click:{requestId}}，
 * 一次竞价最多各计一次，重复回传（前端重试 / 刷新）由 INSERT IGNORE 拦下，
 * 响应 {@code duplicated=true} 提示调用方。
 *
 * <p><b>不在竞价关键路径上</b>：回传是统计入口，量级低于竞价一个数量级以上，
 * 刻意同步单条 INSERT 换实现简单；将来量级上来再挂本地队列攒批，接口语义不变。
 */
@RestController
@RequiredArgsConstructor
public class TrackController {

    private static final int TYPE_IMP = 1;
    private static final int TYPE_CLICK = 2;

    private final AdEventMapper adEventMapper;
    private final StatsOverviewMapper statsOverviewMapper;

    @PostMapping("/track/imp")
    public ApiResponse<TrackResult> imp(@Valid @RequestBody TrackRequest req,
                                        HttpServletRequest httpReq) {
        return ApiResponse.ok(track(req, TYPE_IMP, httpReq));
    }

    @PostMapping("/track/click")
    public ApiResponse<TrackResult> click(@Valid @RequestBody TrackRequest req,
                                          HttpServletRequest httpReq) {
        return ApiResponse.ok(track(req, TYPE_CLICK, httpReq));
    }

    /** 按广告统计曝光 / 点击 / CTR。date 缺省为当天（服务器本地时区，与 bid_log 口径一致） */
    @GetMapping("/stats/ctr")
    public ApiResponse<CtrStats> ctr(@RequestParam Long adId,
                                     @RequestParam(required = false)
                                     @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date) {
        LocalDateTime from = (date == null ? LocalDate.now() : date).atStartOfDay();
        long imp = adEventMapper.countEvent(adId, TYPE_IMP, from);
        long click = adEventMapper.countEvent(adId, TYPE_CLICK, from);

        CtrStats s = new CtrStats();
        s.setAdId(adId);
        s.setDate(from.toLocalDate().toString());
        s.setImpCnt(imp);
        s.setClickCnt(click);
        // 无曝光时 CTR 无意义，置 null（NON_NULL 序列化不输出），避免出现误导性的 0%
        s.setCtr(imp == 0 ? null
                : BigDecimal.valueOf(click * 100.0 / imp).setScale(2, RoundingMode.HALF_UP));
        return ApiResponse.ok(s);
    }

    /**
     * 统计看板列表：按广告聚合当日曝光/点击/CTR，曝光降序。
     * 复用 CtrStats 的字段口径；limit 上限 100，避免大表全量聚合。
     */
    @GetMapping("/stats/ctr/list")
    public ApiResponse<List<CtrStats>> ctrList(
            @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date,
            @RequestParam(defaultValue = "20") int limit) {
        LocalDateTime from = (date == null ? LocalDate.now() : date).atStartOfDay();
        int size = Math.max(1, Math.min(limit, 100));
        List<CtrStats> out = new ArrayList<>();
        for (Map<String, Object> row : adEventMapper.aggregateCtr(from, size)) {
            long adId = ((Number) row.get("adId")).longValue();
            long imp = ((Number) row.get("impCnt")).longValue();
            long click = ((Number) row.get("clickCnt")).longValue();
            CtrStats s = new CtrStats();
            s.setAdId(adId);
            s.setDate(from.toLocalDate().toString());
            s.setImpCnt(imp);
            s.setClickCnt(click);
            s.setCtr(imp == 0 ? null
                    : BigDecimal.valueOf(click * 100.0 / imp).setScale(2, RoundingMode.HALF_UP));
            out.add(s);
        }
        return ApiResponse.ok(out);
    }

    /**
     * 统计大盘：一次返回四条链路的落表数据，供看板展示。
     *
     * <p>纯只读聚合，不碰竞价链路与消费组。四块数据同源于一次 /bid 发出的 bid_event，
     * 靠 event_id 幂等，是同一批事件的不同侧面，数字口径不同属正常。
     *
     * @param hours 小时趋势取最近 N 个小时点，默认 24，上限 72
     */
    @GetMapping("/stats/overview")
    public ApiResponse<Map<String, Object>> overview(
            @RequestParam(defaultValue = "24") int hours) {
        int h = Math.max(1, Math.min(hours, 72));

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("funnel", statsOverviewMapper.funnel());
        out.put("billing", statsOverviewMapper.billing());

        // 小时趋势：Mapper 按 DESC 取最近 N 个点，这里反转成时间升序再给前端画图
        List<Map<String, Object>> hourly = new ArrayList<>(statsOverviewMapper.hourly(h));
        java.util.Collections.reverse(hourly);
        out.put("hourly", hourly);

        out.put("freqTop", statsOverviewMapper.freqTop(10));
        return ApiResponse.ok(out);
    }

    /** 单次回传落库。弱校验：不强制 click 依赖对应 imp 已存在（简化，反作弊离线侧兜底） */
    private TrackResult track(TrackRequest req, int type, HttpServletRequest httpReq) {
        AdEvent e = new AdEvent();
        e.setEventId((type == TYPE_IMP ? "imp:" : "click:") + req.getRequestId());
        e.setEventType(type);
        e.setRequestId(req.getRequestId());
        e.setAdId(req.getAdId());
        e.setUserId(req.getUserId());
        e.setIp(resolveClientIp(httpReq));
        e.setOs(req.getOs());
        String ua = httpReq.getHeader("User-Agent");
        e.setUa(ua != null && ua.length() > 256 ? ua.substring(0, 256) : ua);
        // 点击回传不重复带结算价；结算价只在曝光事件上落，避免同 requestId 两处口径
        e.setPayPrice(type == TYPE_IMP ? req.getPayPrice() : null);

        TrackResult r = new TrackResult();
        r.setEventId(e.getEventId());
        r.setDuplicated(adEventMapper.insertIgnore(e) == 0);
        return r;
    }

    private static String resolveClientIp(HttpServletRequest request) {
        String xff = request.getHeader("X-Forwarded-For");
        if (xff != null && !xff.isBlank()) {
            int comma = xff.indexOf(',');
            return (comma > 0 ? xff.substring(0, comma) : xff).trim();
        }
        return request.getRemoteAddr();
    }

    /** 回传结果：duplicated=true 表示该事件此前已回传过（幂等命中） */
    @Data
    public static class TrackResult {
        private String eventId;
        private Boolean duplicated;
    }

    /** CTR 统计结果 */
    @Data
    public static class CtrStats {
        private Long adId;
        private String date;
        private Long impCnt;
        private Long clickCnt;
        /** CTR（百分比，两位小数）；无曝光时为 null */
        private BigDecimal ctr;
    }
}
