package com.linxiang.coupon;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@MapperScan("com.linxiang.coupon.mapper")
@SpringBootApplication
@EnableScheduling
public class LinxiangCouponApplication {

    public static void main(String[] args) {
        SpringApplication.run(LinxiangCouponApplication.class, args);
    }

}
