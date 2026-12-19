package com.rtb;

import com.rtb.mapper.AdMapper;
import com.rtb.service.DailyBudgetRollover;
import com.rtb.service.ExhaustedBuffer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.jdbc.Sql;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@Transactional
@Sql("classpath:test-fixtures.sql")
class DailyBudgetRolloverTest {
    @Autowired AdMapper ads;
    @Autowired JdbcTemplate jdbc;
    @Autowired DailyBudgetRollover rollover;

    @Test
    void recoversAfterDowntimeWithoutResumingPausedOrCurrentDayAds() {
        LocalDate today = LocalDate.now();
        ads.markExhaustedBatch(List.of(900001L, 900010L), today.minusDays(3));
        ads.updateStatus(900010L, 2);
        ads.markExhaustedBatch(List.of(900002L), today);
        assertTrue(ads.findCandidates("440318", "25-30", "unknown", "industrial").stream()
                .noneMatch(a -> a.getId() == 900001L));

        rollover.restoreExpired();
        rollover.restoreExpired();

        assertEquals(1, ads.selectById(900001L).getStatus());
        assertNull(jdbc.queryForObject("SELECT exhausted_on FROM ad WHERE id=900001", LocalDate.class));
        assertEquals(2, ads.selectById(900010L).getStatus());
        assertEquals(3, ads.selectById(900002L).getStatus());
        assertTrue(ads.findCandidates("440318", "25-30", "unknown", "industrial").stream()
                .anyMatch(a -> a.getId() == 900001L));
    }

    @Test
    void delayedBatchSkipsYesterdayAndKeepsToday() {
        // 用停机排空路径同步冲刷，避免真实地等待午夜或依赖 sleep。
        ExhaustedBuffer buffer = new ExhaustedBuffer(ads);
        buffer.enqueue(900001L, LocalDate.now().minusDays(1));
        buffer.enqueue(900002L, LocalDate.now());
        buffer.destroy();
        assertEquals(1, ads.selectById(900001L).getStatus());
        assertEquals(3, ads.selectById(900002L).getStatus());
        assertEquals(LocalDate.now(), jdbc.queryForObject(
                "SELECT exhausted_on FROM ad WHERE id=900002", LocalDate.class));
    }
}
