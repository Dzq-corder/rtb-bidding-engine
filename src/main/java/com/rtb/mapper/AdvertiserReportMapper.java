package com.rtb.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/**
 * 广告商自助报表 Mapper —— 只读，全部按 advertiser_id 过滤。
 *
 * <p>与 {@link StatsOverviewMapper}（引擎监控大盘）刻意分开：一个是平台看系统健康，
 * 一个是广告商看自己的投放效果。两者同源但视角不同、权限不同，代码上也隔离。
 *
 * <p>同样不碰竞价链路、不写业务表、不碰 Redis/Kafka——这里全是 SELECT，
 * 查的是"已经落库的数据"，慢一点也不影响出价。
 *
 * <p><b>口径</b>：所有指标默认按"当日"（调用方传 from/to 与 fromMs/toMs）。
 * 四张表的 advertiser_id 归属：
 * <ul>
 *   <li>{@code billing_event} —— 自带 advertiser_id，直接按它过滤消耗</li>
 *   <li>{@code bid_log} —— 自带 advertiser_id，过滤中标次数/均价</li>
 *   <li>{@code ad_event} —— 只有 ad_id，需 JOIN ad 才能按 advertiser_id 过滤</li>
 *   <li>{@code ad} —— 按 advertiser_id 过滤广告数/在投数/日预算</li>
 * </ul>
 */
@Mapper
public interface AdvertiserReportMapper {

    /** 当日消耗与账单笔数（billing-recon 消费组落库） */
    @Select("SELECT COALESCE(SUM(pay_price), 0) AS spend, COUNT(*) AS billCount "
            + "FROM billing_event "
            + "WHERE advertiser_id = #{adv} AND ts >= #{fromMs} AND ts < #{toMs}")
    Map<String, Object> billing(@Param("adv") int adv,
                                @Param("fromMs") long fromMs,
                                @Param("toMs") long toMs);

    /** 当日曝光/点击（ad_event 只有 ad_id，JOIN ad 按 advertiser_id 过滤） */
    @Select("SELECT COALESCE(SUM(CASE WHEN e.event_type = 1 THEN 1 ELSE 0 END), 0) AS imp, "
            + "COALESCE(SUM(CASE WHEN e.event_type = 2 THEN 1 ELSE 0 END), 0) AS clk "
            + "FROM ad_event e JOIN ad a ON e.ad_id = a.id "
            + "WHERE a.advertiser_id = #{adv} AND e.created_at >= #{from} AND e.created_at < #{to}")
    Map<String, Object> events(@Param("adv") int adv,
                               @Param("from") LocalDateTime from,
                               @Param("to") LocalDateTime to);

    /** 当日中标次数与均价（bid_log 自带 advertiser_id，只算真实中标 has_ad=1） */
    @Select("SELECT COUNT(*) AS winCount, COALESCE(AVG(pay_price), 0) AS avgPay "
            + "FROM bid_log "
            + "WHERE advertiser_id = #{adv} AND has_ad = 1 AND bid_at >= #{from} AND bid_at < #{to}")
    Map<String, Object> wins(@Param("adv") int adv,
                             @Param("from") LocalDateTime from,
                             @Param("to") LocalDateTime to);

    /** 广告数 / 在投数 / 日预算合计（当前快照，不分日期） */
    @Select("SELECT COUNT(*) AS adCount, "
            + "COALESCE(SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END), 0) AS activeCount, "
            + "COALESCE(SUM(daily_budget), 0) AS dailyBudget "
            + "FROM ad WHERE advertiser_id = #{adv}")
    Map<String, Object> budget(@Param("adv") int adv);

    /**
     * 分广告明细：每个广告的当日曝光/点击 + 消耗 + 状态。
     *
     * <p>以 ad 表为驱动（idx_adv 命中，广告商通常只有个位数~几十条广告），
     * 两个子查询分别按 ad_id 聚合当天事件与账单，再 LEFT JOIN 补零。
     * 曝光降序、消耗降序，limit 上限由调用方保护。
     */
    @Select("SELECT a.id AS adId, a.title AS title, a.status AS status, "
            + "COALESCE(e.imp, 0) AS imp, COALESCE(e.clk, 0) AS clk, "
            + "COALESCE(b.spend, 0) AS spend "
            + "FROM ad a "
            + "LEFT JOIN (SELECT ad_id, "
            + "  SUM(CASE WHEN event_type = 1 THEN 1 ELSE 0 END) AS imp, "
            + "  SUM(CASE WHEN event_type = 2 THEN 1 ELSE 0 END) AS clk "
            + "  FROM ad_event WHERE created_at >= #{from} AND created_at < #{to} "
            + "  GROUP BY ad_id) e ON a.id = e.ad_id "
            + "LEFT JOIN (SELECT ad_id, SUM(pay_price) AS spend "
            + "  FROM billing_event WHERE ts >= #{fromMs} AND ts < #{toMs} "
            + "  GROUP BY ad_id) b ON a.id = b.ad_id "
            + "WHERE a.advertiser_id = #{adv} "
            + "ORDER BY COALESCE(e.imp, 0) DESC, a.id DESC LIMIT #{limit}")
    List<Map<String, Object>> adDetails(@Param("adv") int adv,
                                        @Param("from") LocalDateTime from,
                                        @Param("to") LocalDateTime to,
                                        @Param("fromMs") long fromMs,
                                        @Param("toMs") long toMs,
                                        @Param("limit") int limit);
}
