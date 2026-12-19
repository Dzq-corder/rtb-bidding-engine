package com.rtb;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.dao.DataAccessException;
import org.springframework.test.context.jdbc.Sql;

import com.rtb.service.BudgetService;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * BudgetService 预算扣减单元测试。
 *
 * <p>直接验证 M3 Lua 原子扣减的两种结果：
 * ① 预算充足 -> 返回 true 且余额精确扣减；
 * ② 余额不足 -> 返回 false 且余额不变（异步状态回写由 BidFlowTest 验证）。
 *
 * <p>真连 Kafka：上下文含 Kafka 生产者/消费者与 {@code KafkaAdmin}（建 topic），
 * 故需 Kafka broker 可用（本地 docker-compose / CI services）。
 */
@SpringBootTest
@Sql(scripts = "classpath:test-fixtures.sql", executionPhase = Sql.ExecutionPhase.BEFORE_TEST_METHOD)
@Sql(scripts = "classpath:test-cleanup.sql", executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD)
class BudgetServiceTest {

    @Autowired
    private BudgetService budgetService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redis;

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyyMMdd");

    /** 每次运行前复位状态 + 清 Redis 预算 key，保证幂等 */
    @BeforeEach
    void reset() {
        jdbcTemplate.update("UPDATE ad SET status = 1 WHERE id IN (900010, 900011)");
        String d = LocalDate.now().format(FMT);
        redis.delete(List.of(
                "budget:v2:900010:" + d, "budget:v2:900011:" + d,
                "budget:900010:" + d, "spent:900010:" + d,
                "budget:900011:" + d, "spent:900011:" + d));
    }

    @AfterEach
    void cleanRedis() {
        String d = LocalDate.now().format(FMT);
        redis.delete(List.of(
                "budget:v2:900010:" + d, "budget:v2:900011:" + d,
                "budget:900010:" + d, "spent:900010:" + d,
                "budget:900011:" + d, "spent:900011:" + d));
    }

    @Test
    void deduct_succeedsWhenBudgetSufficient() {
        boolean ok = budgetService.deduct(900010L, new BigDecimal("100.00"), new BigDecimal("0.10"));
        assertTrue(ok, "预算充足应扣减成功");

        BigDecimal balance = budgetService.getBalance(900010L, new BigDecimal("100.00"));
        assertEquals(0, balance.compareTo(new BigDecimal("99.90")), "扣减 0.10 后应剩 99.90 元");
    }

    @Test
    void deduct_leavesBalanceUnchangedWhenInsufficient() {
        boolean ok = budgetService.deduct(900011L, new BigDecimal("0.01"), new BigDecimal("5.00"));
        assertFalse(ok, "余额不足应扣减失败");

        assertEquals(0, new BigDecimal("0.01").compareTo(
                budgetService.getBalance(900011L, new BigDecimal("0.01"))));
    }

    private String bucket() {
        return "budget:v2:900010:" + LocalDate.now().format(FMT);
    }

    @Test
    void subCentChargesConserveBudget() {
        for (int i = 0; i < 100; i++) {
            assertTrue(budgetService.deduct(900010L, BigDecimal.ONE, new BigDecimal("0.0099")));
        }
        assertEquals(new BigDecimal("0.0100"), budgetService.getBalance(900010L, BigDecimal.ONE));
        assertEquals("9900", redis.opsForHash().get(bucket(), "spent"));
        assertFalse(budgetService.deduct(900010L, BigDecimal.ONE, new BigDecimal("0.0101")));
        assertTrue(budgetService.deduct(900010L, BigDecimal.ONE, new BigDecimal("0.0100")));
        assertEquals("10000", redis.opsForHash().get(bucket(), "spent"));
        assertTrue(budgetService.isExhausted(900010L, BigDecimal.ONE));
    }

    @Test
    void migratesLegacyCentsOnceWithoutResettingBalance() {
        String suffix = "900010:" + LocalDate.now().format(FMT);
        redis.opsForValue().set("budget:" + suffix, "25");
        redis.opsForValue().set("spent:" + suffix, "75");
        assertTrue(budgetService.deduct(900010L, BigDecimal.ONE, new BigDecimal("0.0199")));
        assertEquals(new BigDecimal("0.2301"), budgetService.getBalance(900010L, BigDecimal.ONE));
        assertEquals("7699", redis.opsForHash().get(bucket(), "spent"));
        assertTrue(redis.getExpire(bucket()) > 0);
    }

    @Test
    void smallestChargeAndLargestDailyBudgetAreExact() {
        BigDecimal max = new BigDecimal("9999999999.99");
        assertTrue(budgetService.deduct(900010L, max, new BigDecimal("0.0001")));
        assertEquals(new BigDecimal("9999999999.9899"), budgetService.getBalance(900010L, max));
        assertThrows(ArithmeticException.class, () ->
                budgetService.deduct(900010L, max, new BigDecimal("0.00001")));
        assertThrows(IllegalArgumentException.class, () ->
                budgetService.deduct(900010L, max, BigDecimal.ZERO));
        assertThrows(IllegalArgumentException.class, () ->
                budgetService.deduct(900010L, max, BigDecimal.ONE.negate()));
    }

    @Test
    void concurrentFractionalDebitsCannotOverspend() throws Exception {
        var workers = Executors.newFixedThreadPool(8);
        try {
            Callable<Boolean> debit = () -> budgetService.deduct(
                    900010L, BigDecimal.ONE, new BigDecimal("0.0199"));
            int accepted = 0;
            for (var result : workers.invokeAll(Collections.nCopies(100, debit))) {
                if (result.get()) accepted++;
            }
            assertEquals(50, accepted);
            assertEquals("9950", redis.opsForHash().get(bucket(), "spent"));
            assertEquals(new BigDecimal("0.0050"), budgetService.getBalance(900010L, BigDecimal.ONE));
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void refusesToReissueDailyBudgetWhenOnlyLegacySpendSurvives() {
        String suffix = "900010:" + LocalDate.now().format(FMT);
        redis.opsForValue().set("spent:" + suffix, "75");
        assertThrows(DataAccessException.class, () ->
                budgetService.deduct(900010L, BigDecimal.ONE, new BigDecimal("0.1")));
        assertFalse(Boolean.TRUE.equals(redis.hasKey(bucket())));
    }
}
