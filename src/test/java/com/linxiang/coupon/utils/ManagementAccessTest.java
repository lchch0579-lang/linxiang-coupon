package com.linxiang.coupon.utils;

import com.linxiang.coupon.controller.ShopController;
import com.linxiang.coupon.controller.VoucherController;
import com.linxiang.coupon.controller.UploadController;
import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.dto.UserDTO;
import com.linxiang.coupon.service.IShopService;
import com.linxiang.coupon.service.IVoucherService;
import org.junit.jupiter.api.*;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class ManagementAccessTest {
    MockMvc mvc;
    IShopService shops;
    AdminInterceptor admin;
    @BeforeEach void setup() {
        shops = mock(IShopService.class);
        ShopController shop = new ShopController(); shop.shopService = shops;
        VoucherController voucher = new VoucherController();
        ReflectionTestUtils.setField(voucher, "voucherService", mock(IVoucherService.class));
        admin = new AdminInterceptor();
        mvc = MockMvcBuilders.standaloneSetup(shop, voucher, new UploadController())
                .addInterceptors(new LoginInterceptor(), admin).build();
    }
    @AfterEach void cleanup() { UserHolder.removeUser(); }
    void login() { UserDTO user = new UserDTO(); user.setId(100L); UserHolder.saveUser(user); }
    @Test void publicShopReadStillWorks() throws Exception {
        when(shops.queryById(1L)).thenReturn(Result.ok());
        mvc.perform(get("/shop/1")).andExpect(status().isOk());
    }
    @Test void anonymousShopAndVoucherWritesAreRejected() throws Exception {
        mvc.perform(post("/shop").contentType("application/json").content("{}" )).andExpect(status().isUnauthorized());
        mvc.perform(post("/voucher/seckill").contentType("application/json").content("{}" )).andExpect(status().isUnauthorized());
        verifyNoInteractions(shops);
    }
    @Test void LoginAloneDoesNotGrantManagementAccess() throws Exception {
        login();
        mvc.perform(put("/shop").contentType("application/json").content("{\"id\":1}" )).andExpect(status().isForbidden());
        mvc.perform(get("/shop/benchmark/db/1")).andExpect(status().isForbidden());
        verifyNoInteractions(shops);
    }
    @Test void configuredOperatorCanWrite() throws Exception {
        login(); ReflectionTestUtils.setField(admin, "adminUserIds", "100, 200");
        when(shops.update(any(com.linxiang.coupon.entity.Shop.class))).thenReturn(Result.ok());
        mvc.perform(put("/shop").contentType("application/json").content("{\"id\":1}" )).andExpect(status().isOk());
        verify(shops).update(any(com.linxiang.coupon.entity.Shop.class));
    }
    @Test void oldGetDeleteCannotDeleteFiles() throws Exception {
        mvc.perform(get("/upload/blog/delete").param("name", "../outside.txt")).andExpect(status().isMethodNotAllowed());
    }
    @Test void resultPollingDoesNotConsumeSeckillQuota() throws Exception {
        login(); SlidingWindowInterceptor limiter = new SlidingWindowInterceptor();
        SlidingWindowRateLimiter backend = mock(SlidingWindowRateLimiter.class);
        ReflectionTestUtils.setField(limiter, "slidingWindowRateLimiter", backend);
        ReflectionTestUtils.setField(limiter, "enabled", true);
        org.springframework.mock.web.MockHttpServletRequest req = new org.springframework.mock.web.MockHttpServletRequest("GET", "/voucher-order/seckill/result/1");
        Assertions.assertTrue(limiter.preHandle(req, new org.springframework.mock.web.MockHttpServletResponse(), new Object()));
        verifyNoInteractions(backend);
    }
}
