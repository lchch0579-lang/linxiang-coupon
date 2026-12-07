package com.linxiang.coupon.mq;

import com.linxiang.coupon.entity.MqDeadLetter;
import com.linxiang.coupon.mapper.MqDeadLetterMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;

/**
 * 人工处理表 tb_mq_dead_letter 的写入口：死信消费者和对账任务共用。
 * 以 msg_id 唯一索引做幂等：同一条消息重复投递/重复写入只会留一行。
 */
@Slf4j
@Component
public class DeadLetterRecorder {

    @Resource
    private MqDeadLetterMapper mqDeadLetterMapper;

    /**
     * @return true 本次新写入；false 已存在（重复投递），调用方不要重复告警
     * @throws RuntimeException 数据库不可用等，调用方应让消息稍后重试
     */
    public boolean record(MqDeadLetter letter) {
        if (letter.getHandled() == null) {
            letter.setHandled(0);
        }
        if (letter.getBody() != null && letter.getBody().length() > 60_000) {
            // TEXT 上限 64KB；订单消息很小，超长只可能是异常消息，截断后仍能人工定位
            letter.setBody(letter.getBody().substring(0, 60_000));
        }
        try {
            return mqDeadLetterMapper.insert(letter) == 1;
        } catch (DuplicateKeyException e) {
            log.info("人工处理记录已存在，忽略重复写入, msgId={}", letter.getMsgId());
            return false;
        }
    }
}
