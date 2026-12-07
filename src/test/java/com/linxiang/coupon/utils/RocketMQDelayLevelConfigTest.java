package com.linxiang.coupon.utils;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** 代码、broker 配置、注释三者一致：第 15 档 = 15 分钟；消费重试用的档位不变。 */
class RocketMQDelayLevelConfigTest {

    /** RocketMQ 4.x 默认 messageDelayLevel */
    private static final List<String> DEFAULT = Arrays.asList(
            "1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h".split(" "));

    private static List<String> levels(Path conf) throws Exception {
        for (String line : Files.readAllLines(conf, StandardCharsets.UTF_8)) {
            if (line.trim().startsWith("messageDelayLevel=")) {
                return Arrays.asList(line.trim().substring("messageDelayLevel=".length()).trim().split("\\s+"));
            }
        }
        return DEFAULT;   // 没配置就是默认值
    }

    @Test
    void everyBrokerConfMakesLevel15FifteenMinutes() throws Exception {
        for (String p : new String[]{"deploy/rocketmq/broker.conf", "deploy/fault-drill/broker.conf"}) {
            List<String> l = levels(Paths.get(p));
            assertEquals(18, l.size(), p);
            assertEquals("15m", l.get(RocketMQConstants.ORDER_TIMEOUT_DELAY_LEVEL - 1), p);
            assertEquals(RocketMQConstants.ORDER_TIMEOUT_MINUTES + "m",
                    l.get(RocketMQConstants.ORDER_TIMEOUT_DELAY_LEVEL - 1), p);
            // 除第 15 档外与默认完全一致
            for (int i = 0; i < 18; i++) {
                if (i != 14) assertEquals(DEFAULT.get(i), l.get(i), p + " level " + (i + 1));
            }
            // 消费重试：第 n 次重试用第 3+n 档（n 从 0 起），maxReconsumeTimes=8 → 第 3~10 档
            int highestRetryLevel = 3 + RocketMQConstants.ORDER_MAX_RECONSUME_TIMES - 1;
            assertTrue(highestRetryLevel < RocketMQConstants.ORDER_TIMEOUT_DELAY_LEVEL);
            assertEquals("6m", l.get(highestRetryLevel - 1));
        }
    }
}
