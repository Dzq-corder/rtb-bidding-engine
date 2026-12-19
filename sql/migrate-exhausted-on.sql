-- 旧库停写后在 rtb 库执行一次。新库直接使用 all-schema.sql。
ALTER TABLE ad
  ADD COLUMN exhausted_on DATE NULL COMMENT '预算耗尽所属业务日' AFTER status,
  ADD INDEX idx_ad_exhausted (status, exhausted_on);
-- 旧版未记录业务日，保守使用最后修改日；如当天改过其他字段，最迟次日恢复。
UPDATE ad SET exhausted_on = DATE(updated_at), updated_at = updated_at WHERE status = 3;
