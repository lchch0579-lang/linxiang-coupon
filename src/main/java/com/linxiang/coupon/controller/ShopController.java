package com.linxiang.coupon.controller;


import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.entity.Shop;
import com.linxiang.coupon.service.IShopService;
import com.linxiang.coupon.task.ShopBloomFilterInitializer;
import com.linxiang.coupon.utils.SystemConstants;
import com.linxiang.coupon.utils.AdminOnly;
import com.linxiang.coupon.utils.UserHolder;
import org.springframework.web.bind.annotation.*;

import javax.annotation.Resource;
import javax.servlet.http.HttpServletRequest;

/**
 * <p>
 * 前端控制器
 * </p>
 */
@RestController
@RequestMapping("/shop")
public class ShopController {

    @Resource
    public IShopService shopService;

    @Resource
    public ShopBloomFilterInitializer shopBloomFilterInitializer;

    /**
     * 根据id查询商铺信息
     * @param id 商铺id
     * @return 商铺详情数据
     */
    @GetMapping("/{id}")
    public Result queryShopById(@PathVariable("id") Long id, HttpServletRequest request) {
        Result result = shopService.queryById(id);
        if (Boolean.TRUE.equals(result.getSuccess())) {
            shopService.recordUv(id, visitorId(request));
        }
        return result;
    }

    /**
     * 商铺 UV：最近 days 天每天的 UV，以及去重后的总访客数（仅管理员）
     */
    @GetMapping("/{id}/uv")
    @AdminOnly
    public Result queryShopUv(@PathVariable("id") Long id,
                              @RequestParam(value = "days", defaultValue = "7") Integer days) {
        return shopService.queryUv(id, days);
    }

    /**
     * 强制重建商铺布隆过滤器（商铺批量下线后清理已不存在的 ID，仅管理员）
     */
    @PostMapping("/bloom/rebuild")
    @AdminOnly
    public Result rebuildShopBloomFilter() {
        return shopBloomFilterInitializer.forceRebuild()
                ? Result.ok()
                : Result.fail("其他实例正在重建，或过滤器未启用");
    }

    /**
     * 访客标识：登录用户用 userId；未登录用 IP。
     * X-Real-IP 由 OpenResty 网关写入；应用只应通过网关对外暴露，否则这个请求头可以被伪造。
     */
    static String visitorId(HttpServletRequest request) {
        if (UserHolder.getUser() != null) {
            return "u:" + UserHolder.getUser().getId();
        }
        String ip = request.getHeader("X-Real-IP");
        if (StrUtil.isBlank(ip)) {
            ip = request.getRemoteAddr();
        }
        return "ip:" + ip;
    }

    /**
     * 读链路压测对照：单层 Redis → MySQL 基线路径（不含 Caffeine / 网关 L1）
     */
    @GetMapping("/benchmark/redis/{id}")
    @AdminOnly
    public Result queryShopByIdBaselineRedis(@PathVariable("id") Long id) {
        return shopService.queryByIdBaselineRedis(id);
    }

    /**
     * 读链路压测对照：直查 MySQL（仅辅助）
     */
    @GetMapping("/benchmark/db/{id}")
    @AdminOnly
    public Result queryShopByIdFromDb(@PathVariable("id") Long id) {
        Shop shop = shopService.getById(id);
        if (shop == null) {
            return Result.fail("店铺不存在！");
        }
        return Result.ok(shop);
    }

    /**
     * 新增商铺信息
     * @param shop 商铺数据
     * @return 商铺id
     */
    @PostMapping
    @AdminOnly
    public Result saveShop(@RequestBody Shop shop) {
        // 写入数据库，提交后加入布隆过滤器，返回店铺id
        return shopService.saveShop(shop);
    }

    /**
     * 更新商铺信息
     * @param shop 商铺数据
     * @return 无
     */
    @PutMapping
    @AdminOnly
    public Result updateShop(@RequestBody Shop shop) {
        // 写入数据库
        return shopService.update(shop);
    }

    /**
     * 根据商铺类型分页查询商铺信息
     * @param typeId 商铺类型
     * @param current 页码
     * @return 商铺列表
     */
    @GetMapping("/of/type")
    public Result queryShopByType(
            @RequestParam("typeId") Integer typeId,
            @RequestParam(value = "current", defaultValue = "1") Integer current,
            @RequestParam(value = "x", required = false) Double x,
            @RequestParam(value = "y", required = false) Double y
    ) {
       return shopService.queryShopByType(typeId, current, x, y);
    }

    /**
     * 根据商铺名称关键字分页查询商铺信息
     * @param name 商铺名称关键字
     * @param current 页码
     * @return 商铺列表
     */
    @GetMapping("/of/name")
    public Result queryShopByName(
            @RequestParam(value = "name", required = false) String name,
            @RequestParam(value = "current", defaultValue = "1") Integer current
    ) {
        // 根据类型分页查询
        Page<Shop> page = shopService.query()
                .like(StrUtil.isNotBlank(name), "name", name)
                .page(new Page<>(current, SystemConstants.MAX_PAGE_SIZE));
        // 返回数据
        return Result.ok(page.getRecords());
    }
}
