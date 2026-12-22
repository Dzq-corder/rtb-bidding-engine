package com.rtb.controller;

import com.rtb.common.ApiResponse;
import com.rtb.mapper.AdvertiserReportMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 广告商自助报表 —— 每个广告商只看自己的投放效果。
 *
 * <p>与 {@link TrackController} 的引擎监控大盘（/stats/overview）分离：
 * 那组接口是平台看系统健康（漏斗/兜底/耗时），本组是广告商看自己的
 * 消耗/曝光/点击/CTR/预算进度，全部按 advertiser_id 过滤。
 *
 * <p><b>纯只读</b>：一次请求并发查四个聚合，不写任何表、不碰竞价链路。
 * 广告商报表访问频率远低于竞价，慢一点无妨。
 */
@RestController
@RequiredArgsConstructor
public class AdvertiserReportController {

    private final AdvertiserReportMapper mapper;

    /**
     * 广告商报表：一次返回该广告商当日的消耗/曝光/点击/CTR/中标/预算 + 分广告明细。
     *
     * @param advertiserId 广告商 ID（1~20000）
     * @param date         统计日期，缺省为当天（服务器本地时区，与 bid_log 口径一致）
     * @param limit        分广告明细条数上限，默认 20，上限 100
     */
    @GetMapping("/advertiser/report")
    public ApiResponse<Map<String, Object>> report(
            @RequestParam int advertiserId,
            @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date,
            @RequestParam(defaultValue = "20") int limit) {

        if (advertiserId < 1 || advertiserId > 20000) {
            return ApiResponse.error(400, "advertiserId 需在 1 ~ 20000 之间");
        }
        int size = Math.max(1, Math.min(limit, 100));

        LocalDate day = date == null ? LocalDate.now() : date;
        LocalDateTime from = day.atStartOfDay();
        LocalDateTime to = day.plusDays(1).atStartOfDay();
        ZoneId zone = ZoneId.systemDefault();
        long fromMs = from.atZone(zone).toInstant().toEpochMilli();
        long toMs = to.atZone(zone).toInstant().toEpochMilli();

        Map<String, Object> bill = mapper.billing(advertiserId, fromMs, toMs);
        Map<String, Object> evt = mapper.events(advertiserId, from, to);
        Map<String, Object> win = mapper.wins(advertiserId, from, to);
        Map<String, Object> budget = mapper.budget(advertiserId);
        List<Map<String, Object>> ads = mapper.adDetails(advertiserId, from, to, fromMs, toMs, size);

        long imp = num(evt.get("imp"));
        long clk = num(evt.get("clk"));

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("advertiserId", advertiserId);
        out.put("date", day.toString());
        // 消耗
        out.put("spend", dec(bill.get("spend")));
        out.put("billCount", num(bill.get("billCount")));
        // 曝光 / 点击 / CTR
        out.put("impressions", imp);
        out.put("clicks", clk);
        out.put("ctr", ctr(imp, clk));
        // 中标
        out.put("winCount", num(win.get("winCount")));
        out.put("avgPay", dec(win.get("avgPay")));
        // 预算快照
        out.put("adCount", num(budget.get("adCount")));
        out.put("activeCount", num(budget.get("activeCount")));
        out.put("dailyBudget", dec(budget.get("dailyBudget")));
        // 预算执行率 = 当日消耗 / 日预算合计
        BigDecimal dailyBudget = dec(budget.get("dailyBudget"));
        out.put("budgetUsedPct", dailyBudget.compareTo(BigDecimal.ZERO) == 0
                ? BigDecimal.ZERO
                : dec(bill.get("spend")).multiply(BigDecimal.valueOf(100))
                        .divide(dailyBudget, 2, RoundingMode.HALF_UP));
        // 分广告明细
        out.put("ads", ads);
        return ApiResponse.ok(out);
    }

    private static long num(Object o) {
        return o instanceof Number ? ((Number) o).longValue() : 0L;
    }

    private static BigDecimal dec(Object o) {
        if (o instanceof Number) {
            return BigDecimal.valueOf(((Number) o).doubleValue()).setScale(2, RoundingMode.HALF_UP);
        }
        return BigDecimal.ZERO.setScale(2);
    }

    /** CTR（百分比，两位小数）；无曝光时 null，避免误导性的 0% */
    private static BigDecimal ctr(long imp, long clk) {
        return imp == 0 ? null
                : BigDecimal.valueOf(clk * 100.0 / imp).setScale(2, RoundingMode.HALF_UP);
    }
}
