package com.linxiang.coupon.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.io.Serializable;
import java.time.LocalDateTime;

/** 数据库库存已回补、等待幂等同步 Redis 的本地 Outbox。 */
@Data
@TableName("tb_stock_sync_outbox")
public class StockSyncOutbox implements Serializable {

    @TableId(value = "order_id", type = IdType.INPUT)
    private Long orderId;
    private Long voucherId;
    private Integer delta;
    private String status;
    /** 已失败次数；达到 seckill.outbox.max-retries 后状态改为 FAILED，不再自动重试 */
    private Integer retryCount;
    /** 下次允许重试的时间（指数退避），避免一条坏记录每分钟都占着队头 */
    private LocalDateTime nextRetryTime;
    private String lastError;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}
