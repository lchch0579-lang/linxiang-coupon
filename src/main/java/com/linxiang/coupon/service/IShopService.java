package com.linxiang.coupon.service;

import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.entity.Shop;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 *  服务类
 * </p>
 */
public interface IShopService extends IService<Shop> {

    Result queryById(Long id);

    /** 压测对照：单层 Redis→MySQL 基线路径 */
    Result queryByIdBaselineRedis(Long id);

    Result update(Shop shop);

    /** 新增商铺；事务提交后把 ID 加入布隆过滤器 */
    Result saveShop(Shop shop);

    /** 记录商铺详情页 UV（HyperLogLog），失败不影响主流程 */
    void recordUv(Long shopId, String visitorId);

    /** 最近 days 天每天的 UV，以及这几天去重后的总访客数 */
    Result queryUv(Long shopId, int days);

    Result queryShopByType(Integer typeId, Integer current, Double x, Double y);
}
