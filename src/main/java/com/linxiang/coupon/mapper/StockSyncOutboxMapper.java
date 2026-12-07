package com.linxiang.coupon.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.linxiang.coupon.entity.StockSyncOutbox;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;

public interface StockSyncOutboxMapper extends BaseMapper<StockSyncOutbox> {

    /**
     * 记录一次失败。条件更新：只改仍是 PENDING 且 retry_count 没被别人改过的行，
     * 避免“关单后立即同步”和“对账重试”并发时，失败的一方把已 DONE 的记录改回去。
     *
     * @return 1 更新成功；0 记录已被其他线程处理
     */
    @Update("UPDATE tb_stock_sync_outbox SET retry_count = #{retryCount}, status = #{status}, "
            + "next_retry_time = #{nextRetryTime}, last_error = #{lastError} "
            + "WHERE order_id = #{orderId} AND status = 'PENDING' AND retry_count = #{expectedRetryCount}")
    int recordFailure(@Param("orderId") Long orderId,
                      @Param("expectedRetryCount") int expectedRetryCount,
                      @Param("retryCount") int retryCount,
                      @Param("status") String status,
                      @Param("nextRetryTime") LocalDateTime nextRetryTime,
                      @Param("lastError") String lastError);
}
