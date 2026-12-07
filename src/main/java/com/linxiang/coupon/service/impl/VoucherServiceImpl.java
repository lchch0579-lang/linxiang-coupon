package com.linxiang.coupon.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.entity.SeckillVoucher;
import com.linxiang.coupon.entity.Voucher;
import com.linxiang.coupon.mapper.VoucherMapper;
import com.linxiang.coupon.service.ISeckillVoucherService;
import com.linxiang.coupon.service.IVoucherService;
import com.linxiang.coupon.task.SeckillCampaignCacheSynchronizer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.annotation.Resource;
import java.time.ZoneId;
import java.util.List;

/**
 * <p>
 *  服务实现类
 * </p>
 */
@Service
@Slf4j
public class VoucherServiceImpl extends ServiceImpl<VoucherMapper, Voucher> implements IVoucherService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private SeckillCampaignCacheSynchronizer campaignCacheSynchronizer;
    @Value("${seckill.zone-id:Asia/Shanghai}")
    private String seckillZoneId;

    @Override
    public Result queryVoucherOfShop(Long shopId) {
        // 查询优惠券信息
        List<Voucher> vouchers = getBaseMapper().queryVoucherOfShop(shopId);
        // 返回结果
        return Result.ok(vouchers);
    }

    @Override
    @Transactional
    public void addSeckillVoucher(Voucher voucher) {
        if (voucher.getBeginTime() == null || voucher.getEndTime() == null
                || !voucher.getBeginTime().isBefore(voucher.getEndTime())) {
            throw new IllegalArgumentException("秒杀开始时间必须早于结束时间");
        }
        // 保存优惠券
        save(voucher);
        // 保存秒杀信息
        SeckillVoucher seckillVoucher = new SeckillVoucher();
        seckillVoucher.setVoucherId(voucher.getId());
        seckillVoucher.setStock(voucher.getStock());
        // 初始库存与当前库存一致：对账库存重算的基准（initial_stock 不可变）
        seckillVoucher.setInitialStock(voucher.getStock());
        seckillVoucher.setBeginTime(voucher.getBeginTime());
        seckillVoucher.setEndTime(voucher.getEndTime());
        seckillVoucherService.save(seckillVoucher);
        // 数据库提交成功后再原子发布 Redis，避免“事务回滚但缓存已生效”的幽灵活动。
        // 发布失败由 SeckillCampaignCacheSynchronizer 的缺失修复任务最终补齐。
        runAfterCommit(() -> {
            try {
                campaignCacheSynchronizer.publish(seckillVoucher);
            } catch (Exception e) {
                // DB 已提交，不能再向客户端伪装成整体失败，否则重试会重复创建活动。
                // 入口 Lua 在配置缺失时默认拒绝，定时修复任务随后补齐 Redis。
                log.error("秒杀活动已落库但 Redis 发布失败，等待修复任务补齐, voucherId={}",
                        seckillVoucher.getVoucherId(), e);
            }
        });
    }

    static long toEpochSecond(java.time.LocalDateTime value, String zoneId) {
        return value.atZone(ZoneId.of(zoneId)).toEpochSecond();
    }

    private void runAfterCommit(Runnable action) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            action.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }
}
