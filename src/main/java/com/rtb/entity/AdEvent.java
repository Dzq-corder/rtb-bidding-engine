package com.rtb.entity;

import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 广告事件回传（曝光 / 点击）—— 漏斗闭环的数据底座。
 *
 * <p>写入方：{@code POST /track/imp}、{@code POST /track/click}。
 * 按 {@code event_id}（{@code imp:{requestId}} / {@code click:{requestId}}）幂等，
 * 一次竞价最多各计一次，重复回传被 {@code INSERT IGNORE} 拦下。
 *
 * <p>与 {@code bid_log} 以 {@code request_id} 关联，
 * 形成「出价 → 结算 → 曝光 → 点击」完整漏斗，CTR / CVR 由此可算。
 */
@Data
public class AdEvent {

    private Long id;

    /** 事件幂等键：imp:{requestId} / click:{requestId} */
    private String eventId;

    /** 1=曝光 imp 2=点击 click */
    private Integer eventType;

    /** 关联 bid_log.request_id */
    private String requestId;

    private Long adId;

    /** 用户标识，与 bid_log 同口径 */
    private String userId;

    /** 客户端 IP，反作弊维度（单 IP 点击频次） */
    private String ip;

    /** 操作系统 */
    private String os;

    /** User-Agent */
    private String ua;

    /** 曝光时的二价结算价（回传时从竞价结果带出，用于结算价 vs 真实效果的对账） */
    private BigDecimal payPrice;

    private LocalDateTime createdAt;
}
