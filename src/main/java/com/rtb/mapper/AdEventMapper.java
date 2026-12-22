package com.rtb.mapper;

import com.rtb.entity.AdEvent;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/**
 * 广告事件回传 Mapper。
 *
 * <p><b>幂等设计</b>：{@code uk_event(event_id)} 唯一键 + {@code INSERT IGNORE}，
 * 重复回传返回 0 影响行数。event_id 形如 {@code imp:{requestId}} / {@code click:{requestId}}，
 * 一次竞价天然最多一条曝光、一条点击 —— 前端重复上报（重试 / 刷新）不会虚增计数。
 */
@Mapper
public interface AdEventMapper {

    /** 幂等写入一条回传事件；返回 0 表示 event_id 已存在（重复回传，被忽略） */
    @Insert("INSERT IGNORE INTO ad_event "
            + "(event_id, event_type, request_id, ad_id, user_id, ip, os, ua, pay_price) "
            + "VALUES (#{eventId}, #{eventType}, #{requestId}, #{adId}, #{userId}, #{ip}, #{os}, #{ua}, #{payPrice})")
    int insertIgnore(AdEvent event);

    /** 统计指定广告自 from 起的某类事件数（1=曝光 2=点击），CTR 统计用 */
    @Select("SELECT COUNT(*) FROM ad_event "
            + "WHERE ad_id = #{adId} AND event_type = #{eventType} AND created_at >= #{from}")
    long countEvent(@Param("adId") Long adId,
                    @Param("eventType") int eventType,
                    @Param("from") LocalDateTime from);

    /** 按广告聚合当日曝光/点击，供统计看板列表（只读，不触碰竞价链路） */
    @Select("SELECT ad_id AS adId, "
            + "SUM(CASE WHEN event_type = 1 THEN 1 ELSE 0 END) AS impCnt, "
            + "SUM(CASE WHEN event_type = 2 THEN 1 ELSE 0 END) AS clickCnt "
            + "FROM ad_event WHERE created_at >= #{from} "
            + "GROUP BY ad_id ORDER BY impCnt DESC, adId "
            + "LIMIT #{limit}")
    List<Map<String, Object>> aggregateCtr(@Param("from") LocalDateTime from,
                                           @Param("limit") int limit);
}
