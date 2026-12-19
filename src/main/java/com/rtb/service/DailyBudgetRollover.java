package com.rtb.service;

import com.rtb.mapper.AdMapper;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDate;

/** 与 Redis 日期桶使用同一个 JVM 业务日。首次启动即补跑，故障或跨午夜迟到写入下轮再补。 */
@Component
public class DailyBudgetRollover {
    private final AdMapper ads;

    public DailyBudgetRollover(AdMapper ads) {
        this.ads = ads;
    }

    @Scheduled(initialDelay = 0, fixedDelay = 60000)
    public void restoreExpired() {
        LocalDate today = LocalDate.now();
        // 分批自动提交，避免一次持有全部耗尽广告的行锁。
        while (ads.restoreBefore(today) > 0) {
            // 并发实例也通过相同的状态和日期条件更新，重复执行无副作用。
        }
    }
}
