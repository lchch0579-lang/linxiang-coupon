package com.linxiang.coupon.utils;

public class RedisConstants {
    public static final String LOGIN_CODE_KEY = "login:code:";
    public static final Long LOGIN_CODE_TTL = 2L;
    /** 验证码错误次数，和验证码同时过期；达到上限后验证码作废 */
    public static final String LOGIN_CODE_FAIL_KEY = "login:code:fail:";
    public static final int LOGIN_CODE_MAX_FAILS = 5;
    /** 短信两级限流（ZSET 滑动窗口），{phone} 是 hash tag，集群下两把 key 落在同一个槽 */
    public static final String SMS_RATE_SHORT_KEY = "rate:sms:short:";
    public static final String SMS_RATE_LONG_KEY = "rate:sms:long:";
    public static final String LOGIN_USER_KEY = "login:token:";
    /** 滑动过期（分钟）：活跃用户不掉线；剩余不足一半才续期，所以 token 闲置 15~30 分钟后失效 */
    public static final Long LOGIN_USER_TTL = 30L;
    /**
     * token hash 里的过期时间戳字段（毫秒，Redis 时钟）。HGETALL 本来就会带回它，
     * 拦截器据此判断剩余有效期，不足一半才续期，不用每个请求都多发一条 EXPIRE。
     */
    public static final String LOGIN_USER_EXPIRE_AT_FIELD = "tokenExpireAt";

    /** 商铺 ID 布隆过滤器（Redisson）及其「已完整构建」标记 */
    public static final String SHOP_BLOOM_KEY = "bf:shop";
    public static final String SHOP_BLOOM_READY_KEY = "bf:shop:ready";
    public static final String SHOP_BLOOM_REBUILD_LOCK = "lock:bf:shop:rebuild";

    /** 商铺日 UV（HyperLogLog）：uv:shop:{shopId}:{yyyyMMdd} */
    public static final String SHOP_UV_KEY = "uv:shop:";
    public static final long SHOP_UV_TTL_DAYS = 35L;

    public static final Long CACHE_NULL_TTL = 2L;

    public static final Long CACHE_SHOP_TTL = 30L;
    public static final String CACHE_SHOP_KEY = "cache:shop:";
    public static final String CACHE_SHOP_BASELINE_KEY = "cache:shop:baseline:";

    public static final Long CACHE_VOUCHER_TTL = 30L;
    public static final String CACHE_VOUCHER_KEY = "cache:voucher:";

    public static final String LOCK_SHOP_KEY = "lock:shop:";
    public static final Long LOCK_SHOP_TTL = 10L;

    public static final String SECKILL_STOCK_KEY = "seckill:stock:";
    /** 秒杀生效/失效时间（Unix 秒），由 Lua 使用 Redis TIME 原子判断 */
    public static final String SECKILL_BEGIN_KEY = "seckill:begin:";
    public static final String SECKILL_END_KEY = "seckill:end:";
    /** 库存补偿 Outbox 的 Redis 幂等标记 */
    public static final String SECKILL_STOCK_SYNC_KEY = "seckill:stock:sync:";
    /**
     * 幂等标记 TTL：7 天。标记只在“同一条 Outbox 可能被再次执行”的时间段内有用：
     * 自动重试窗口约 2.5 小时（10 次指数退避，见 VoucherOrderServiceImpl），
     * FAILED 后人工修复再重放通常也在几天内。7 天远大于这两个窗口，又不会让每笔关单永久占一个 key。
     */
    public static final long SECKILL_STOCK_SYNC_TTL_SECONDS = 7 * 24 * 3600L;
    /** 对账补发 CREATE 的次数：seckill:reconcile:resend:{voucherId}:{userId}，超过上限转人工 */
    public static final String SECKILL_RESEND_KEY = "seckill:reconcile:resend:";
    /** 每次补发都续期；订单落库（不再被对账扫到）7 天后计数自然过期 */
    public static final long SECKILL_RESEND_TTL_DAYS = 7L;
    public static final String SECKILL_RELEASE_KEY = "seckill:release:";
    /** 秒杀成功 claim 用户集合（Lua 脚本 SADD 写入，一人一单与补单差集依据） */
    public static final String SECKILL_ORDER_KEY = "seckill:order:";
    /** 资格对应的原始订单号：Hash(userId -> orderId)，对账补单必须复用，不能另发新订单号 */
    public static final String SECKILL_CLAIM_ORDER_KEY = "seckill:claim:order:";
    /** RocketMQ 事务消息本地标记（与 Lua 扣库存同脚本写入，回查用） */
    public static final String SECKILL_TXN_KEY = "seckill:txn:";
    /** 事务标记 TTL（秒），需覆盖 Broker 回查窗口 */
    public static final long SECKILL_TXN_TTL_SECONDS = 3600L;
    /** 方案 B 排队/结果状态 seckill:queue:{orderId} */
    public static final String SECKILL_QUEUE_KEY = "seckill:queue:";
    /** 排队任务归属；查询异步结果时与当前登录用户比对，避免只凭 orderId 越权读取 */
    public static final String SECKILL_QUEUE_OWNER_KEY = "seckill:queue:owner:";
    /** 排队状态 TTL（分钟） */
    public static final long SECKILL_QUEUE_TTL_MINUTES = 5L;
    /** owner 比状态保留更久，确保长时间排队后状态刷新时仍能完成归属校验 */
    public static final long SECKILL_QUEUE_OWNER_TTL_MINUTES = 60L;
    public static final String BLOG_LIKED_KEY = "blog:liked:";
    public static final String FEED_KEY = "feed:";
    public static final String SHOP_GEO_KEY = "shop:geo:";
    public static final String USER_SIGN_KEY = "sign:";

    /** 订单状态：1未支付 2已支付 3已核销 4已取消 5退款中 6已退款 */
    public static final int ORDER_STATUS_UNPAID = 1;
    public static final int ORDER_STATUS_PAID = 2;
    public static final int ORDER_STATUS_CANCELLED = 4;
}
