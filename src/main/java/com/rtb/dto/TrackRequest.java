package com.rtb.dto;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.math.BigDecimal;

/**
 * 曝光 / 点击回传请求体。
 *
 * <p>{@code requestId + adId} 必传（回传归属的竞价与广告）；
 * {@code userId / os} 可选，随流量方能力而定。
 */
@Data
public class TrackRequest {

    /** 归属的竞价请求 ID（= bid_log.request_id），回传关联键 */
    @NotBlank(message = "不能为空")
    private String requestId;

    /** 广告 ID */
    @NotNull(message = "不能为空")
    private Long adId;

    /** 用户标识，可选（与竞价请求里的 userId 同口径） */
    private String userId;

    /** 操作系统（android/ios/...），可选 */
    private String os;

    /** 曝光回传时可带：二价结算价（取自 /bid 响应的 payPrice），可选 */
    private BigDecimal payPrice;

    /** 客户端 IP，由 Controller 从 XFF / RemoteAddr 填充，不接受直传 */
    @JsonIgnore
    private String ip;

    /** User-Agent，由 Controller 从 header 填充，不接受直传 */
    @JsonIgnore
    private String ua;
}
