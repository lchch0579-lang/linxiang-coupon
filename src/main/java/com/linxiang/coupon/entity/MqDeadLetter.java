package com.linxiang.coupon.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

/** 死信消息 / 对账放弃补发的订单，落表等待人工处理。msg_id 唯一，保证重复写入幂等。 */
@Data
@Accessors(chain = true)
@TableName("tb_mq_dead_letter")
public class MqDeadLetter implements Serializable {

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;
    private String msgId;
    private String topic;
    private String tags;
    private String msgKeys;
    private String body;
    private String reason;
    private Integer reconsumeTimes;
    /** 0 待处理；1 已人工处理 */
    private Integer handled;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}
