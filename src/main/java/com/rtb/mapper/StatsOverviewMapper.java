package com.rtb.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;
import java.util.Map;

/**
 * 统计大盘只读 Mapper —— 汇总四条数据链路的落表数据。
 *
 * <p>刻意与竞价链路、消费组完全隔离：这里全是 {@code SELECT}，不写任何业务表、
 * 不碰 Redis、不发 Kafka。看板展示的是"已经落库的数据"，查询慢一点也不影响出价。
 *
 * <p>四组数据各自对应一条链路：
 * <ul>
 *   <li>{@code bid_log} —— 竞价明细（同步落盘）：请求数 / 有广告率 / 兜底率 / 定向漏斗</li>
 *   <li>{@code billing_event} —— 计费对账消费组：账单笔数 / 总消耗</li>
 *   <li>{@code bid_stat_hourly} —— 小时预聚合消费组：按小时的曝光 / 消耗趋势</li>
 *   <li>{@code ad_freq} —— 频控反作弊消费组：高频曝光广告 Top N</li>
 * </ul>
 *
 * <p>口径提醒：四张表都源自"一次 /bid 发一条 bid_event"，靠 event_id 幂等，
 * 因此是同一批事件的不同侧面，数字对不齐属正常（计费只记中标、小时表按小时累加等）。
 */
@Mapper
public interface StatsOverviewMapper {

    /** 竞价漏斗：总请求 / 有广告 / 兜底 / 平均候选数 / 平均匹配数 / 平均频控剔除数 */
    @Select("SELECT COUNT(*) AS requests, "
            + "SUM(CASE WHEN has_ad = 1 THEN 1 ELSE 0 END) AS hasAd, "
            + "SUM(CASE WHEN is_fallback = 1 THEN 1 ELSE 0 END) AS fallback, "
            + "COALESCE(AVG(candidate_cnt), 0) AS avgCandidate, "
            + "COALESCE(AVG(match_cnt), 0) AS avgMatch, "
            + "COALESCE(AVG(freq_filtered_cnt), 0) AS avgFreqFiltered, "
            + "COALESCE(AVG(cost_ms), 0) AS avgCostMs "
            + "FROM bid_log")
    Map<String, Object> funnel();

    /** 计费对账：账单笔数 / 总消耗（billing-recon 消费组落库） */
    @Select("SELECT COUNT(*) AS billCount, "
            + "COALESCE(SUM(pay_price), 0) AS totalSpend "
            + "FROM billing_event")
    Map<String, Object> billing();

    /** 小时趋势：按整点聚合曝光 / 消耗，取最近 limit 个小时点（调用方按 stat_hour 升序展示） */
    @Select("SELECT stat_hour AS hour, "
            + "SUM(impressions) AS impressions, "
            + "SUM(spend) AS spend "
            + "FROM bid_stat_hourly "
            + "GROUP BY stat_hour ORDER BY stat_hour DESC LIMIT #{limit}")
    List<Map<String, Object>> hourly(@Param("limit") int limit);

    /** 频控 Top：曝光频次最高的广告（freq-antifraud 消费组落库） */
    @Select("SELECT ad_id AS adId, cnt FROM ad_freq ORDER BY cnt DESC LIMIT #{limit}")
    List<Map<String, Object>> freqTop(@Param("limit") int limit);
}
