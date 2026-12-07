-- 2026-11-29 有界重试 + 死信人工处理表
-- 1) Outbox 增加退避时间和失败原因；超过重试上限的记录改为 FAILED，不再自动重试。
--    旧索引 (status, create_time) 换成 (status, next_retry_time)，配合“到点才重试”的查询。
ALTER TABLE tb_stock_sync_outbox
  MODIFY COLUMN `status` varchar(16) NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING/DONE/FAILED（超过重试上限，转人工）',
  MODIFY COLUMN `retry_count` int(11) NOT NULL DEFAULT 0 COMMENT '已失败次数',
  ADD COLUMN `next_retry_time` datetime NULL DEFAULT NULL COMMENT '下次允许重试的时间（指数退避），NULL 表示立即可重试' AFTER `retry_count`,
  ADD COLUMN `last_error` varchar(255) NULL DEFAULT NULL COMMENT '最近一次失败原因，供人工排查' AFTER `next_retry_time`,
  DROP INDEX `idx_stock_sync_status_time`,
  ADD INDEX `idx_stock_sync_retry` (`status`, `next_retry_time`);

-- 2) 死信 / 对账放弃补发的消息，统一落表等人工处理；msg_id 唯一，重复写入被忽略。
CREATE TABLE IF NOT EXISTS `tb_mq_dead_letter` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT,
  `msg_id` varchar(128) NOT NULL COMMENT '原始消息 ID（UNIQ_KEY，重试/进死信不变），幂等键',
  `topic` varchar(128) NOT NULL COMMENT '原始 Topic',
  `tags` varchar(64) NULL DEFAULT NULL,
  `msg_keys` varchar(255) NULL DEFAULT NULL,
  `body` text NULL,
  `reason` varchar(255) NOT NULL COMMENT '进入人工处理的原因',
  `reconsume_times` int(11) NULL DEFAULT NULL COMMENT '进入人工处理前累计失败次数（死信=首次+重试，对账=补发次数）',
  `handled` tinyint(1) NOT NULL DEFAULT 0 COMMENT '0 待处理；1 已人工处理',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE INDEX `uk_dead_letter_msg_id` (`msg_id`),
  INDEX `idx_dead_letter_handled` (`handled`, `create_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='死信与对账放弃的消息，待人工处理';

-- 人工重放 FAILED 的 Outbox（先修好 Redis 库存 key）：
--   UPDATE tb_stock_sync_outbox SET status='PENDING', retry_count=0, next_retry_time=NULL WHERE status='FAILED';
-- Redis 幂等标记 seckill:stock:sync:{orderId} 保留 7 天，7 天内重放不会重复加库存；
-- 超过 7 天的记录重放前先人工核对 Redis 库存。
