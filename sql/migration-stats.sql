-- ---------------------------------------------------------------------
-- 统计补全（漏斗闭环）· 存量库迁移脚本
--
-- 内容：
--   1. bid_log 加 4 列：ip / os / ua / is_fallback（设备与 IP 进统计维度，兜底不再静默）
--   2. 新建 ad_event 表（曝光/点击回传，CTR 计算依据）
--
-- 新库直接跑 all-schema.sql 即可，无需执行本脚本。
-- 幂等性：CREATE TABLE IF NOT EXISTS 可重复执行；ALTER 重复执行会报
--         Duplicate column，属预期（MySQL 8 无 ADD COLUMN IF NOT EXISTS），
--         跑之前先 SHOW COLUMNS 确认（见文件末尾）。
-- ---------------------------------------------------------------------

ALTER TABLE bid_log
  ADD COLUMN ip  VARCHAR(45)  DEFAULT NULL
    COMMENT '客户端 IP（XFF 首段 / RemoteAddr），统计与反作弊维度'
    AFTER user_id,
  ADD COLUMN os  VARCHAR(20)  DEFAULT NULL
    COMMENT '操作系统（android/ios/...），调用方传，未传 NULL'
    AFTER ip,
  ADD COLUMN ua  VARCHAR(256) DEFAULT NULL
    COMMENT 'User-Agent，取自 HTTP header'
    AFTER os,
  ADD COLUMN is_fallback TINYINT NOT NULL DEFAULT 0
    COMMENT '1=兜底广告（依赖故障/超时/预算耗尽的保底），0=真实竞价胜出；兜底率统计依据'
    AFTER has_ad;

CREATE TABLE IF NOT EXISTS ad_event (
  id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '自增主键',
  event_id   VARCHAR(72)     NOT NULL COMMENT '事件幂等键：imp:{requestId} / click:{requestId}',
  event_type TINYINT         NOT NULL COMMENT '1=曝光 imp 2=点击 click',
  request_id CHAR(32)        NOT NULL COMMENT '关联 bid_log.request_id',
  ad_id      BIGINT UNSIGNED NOT NULL COMMENT '广告 ID',
  user_id    VARCHAR(64)              DEFAULT NULL COMMENT '用户标识，与 bid_log 同口径',
  ip         VARCHAR(45)              DEFAULT NULL COMMENT '客户端 IP，反作弊维度（单 IP 点击频次）',
  os         VARCHAR(20)              DEFAULT NULL COMMENT '操作系统',
  ua         VARCHAR(256)             DEFAULT NULL COMMENT 'User-Agent',
  pay_price  DECIMAL(10,4)            DEFAULT NULL COMMENT '曝光时的二价结算价（回传时从竞价结果带出）',
  created_at DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '回传时间',
  PRIMARY KEY (id),
  UNIQUE KEY uk_event (event_id),
  KEY idx_ad_type_time (ad_id, event_type, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='广告事件回传（曝光/点击），CTR 与漏斗统计依据';

-- 校验（期望各 1 行）
-- SHOW COLUMNS FROM bid_log LIKE 'ip';
-- SHOW COLUMNS FROM bid_log LIKE 'is_fallback';
-- SHOW TABLES LIKE 'ad_event';
