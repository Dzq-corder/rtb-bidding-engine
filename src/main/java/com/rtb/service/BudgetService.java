package com.rtb.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;

/** 预算按广告和自然日分桶。一个 Hash 同时保存余额和累计消耗，统一以万分之一元计。 */
@Service
public class BudgetService {
    private static final int SCALE = 4;
    // 日预算 DECIMAL(12,2) 放大 10^4 后仍小于 2^53，可由 Redis Lua 精确比较。
    private static final long MAX_UNITS = 99_999_999_999_900L;

    // KEYS: v2 Hash、旧余额（分）、旧消耗（分）。ARGV: 初始预算、扣款额、TTL。
    // 仅查询时扣款额为 0；余额不足返回 -1。首次访问在同一个脚本里迁移，避免覆盖旧余额。
    private static final RedisScript<Long> APPLY = new DefaultRedisScript<>("""
            local balance = redis.call('HGET', KEYS[1], 'balance')
            if not balance then
                local old = redis.call('GET', KEYS[2])
                local spent = redis.call('GET', KEYS[3])
                if not old and spent then
                    return redis.error_reply('Missing legacy budget balance')
                end
                local function fromCents(value)
                    if not string.match(value, '^%d+$') or tonumber(value) > 999999999999 then
                        error('Invalid legacy cents')
                    end
                    return string.format('%.0f', tonumber(value) * 100)
                end
                balance = old and fromCents(old) or ARGV[1]
                redis.call('HSET', KEYS[1], 'balance', balance, 'spent', fromCents(spent or '0'))
                redis.call('EXPIRE', KEYS[1], ARGV[3])
            end
            local amount = tonumber(ARGV[2])
            if tonumber(balance) < amount then return -1 end
            if amount == 0 then return tonumber(balance) end
            redis.call('HINCRBY', KEYS[1], 'spent', ARGV[2])
            return redis.call('HINCRBY', KEYS[1], 'balance', -amount)
            """, Long.class);

    private final StringRedisTemplate redis;

    @Value("${rtb.budget.key-ttl-seconds:172800}")
    private long keyTtlSeconds = 172800;

    public BudgetService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public BigDecimal getBalance(Long adId, BigDecimal dailyBudget) {
        return BigDecimal.valueOf(apply(adId, dailyBudget, 0), SCALE);
    }

    public boolean deduct(Long adId, BigDecimal dailyBudget, BigDecimal amount) {
        long units = toUnits(amount);
        if (units == 0) {
            throw new IllegalArgumentException("扣款额必须大于零");
        }
        return apply(adId, dailyBudget, units) >= 0;
    }

    private long apply(Long adId, BigDecimal dailyBudget, long amount) {
        String suffix = adId + ":" + LocalDate.now().format(DateTimeFormatter.BASIC_ISO_DATE);
        List<String> keys = List.of("budget:v2:" + suffix, "budget:" + suffix, "spent:" + suffix);
        // 不允许当日桶提前失效后重新获得全天预算。
        Long result = redis.execute(APPLY, keys, Long.toString(toUnits(dailyBudget)),
                Long.toString(amount), Long.toString(Math.max(172800L, keyTtlSeconds)));
        if (result == null) {
            throw new IllegalStateException("未收到 Redis 预算操作结果");
        }
        return result;
    }

    private static long toUnits(BigDecimal yuan) {
        long units = yuan.movePointRight(SCALE).longValueExact();
        if (units < 0 || units > MAX_UNITS) {
            throw new IllegalArgumentException("金额超出有效范围");
        }
        return units;
    }

    public boolean isExhausted(Long adId, BigDecimal dailyBudget) {
        return getBalance(adId, dailyBudget).signum() <= 0;
    }
}
