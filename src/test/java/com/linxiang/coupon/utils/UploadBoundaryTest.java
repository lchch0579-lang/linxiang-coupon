package com.linxiang.coupon.utils;

import com.linxiang.coupon.controller.UploadController;
import com.linxiang.coupon.dto.Result;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.mock.web.MockMultipartFile;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

class UploadBoundaryTest {
    @TempDir Path temp;
    UploadController controller() {
        UploadController c = new UploadController();
        ReflectionTestUtils.setField(c, "uploadDirectory", temp.resolve("uploads").toString()); return c;
    }
    @Test void rejectsTraversalAndLeavesOutsideFileUntouched() throws Exception {
        Path outside = temp.resolve("outside.txt"); Files.write(outside, new byte[]{1});
        assertFalse(controller().deleteBlogImg("../outside.txt").getSuccess());
        assertFalse(controller().deleteBlogImg(outside.toString()).getSuccess());
        assertTrue(Files.exists(outside));
    }
    @Test void generatedUploadCanBeDeletedInsideRoot() throws Exception {
        UploadController c = controller();
        Result result = c.uploadImage(new MockMultipartFile("file", "test.png", "image/png", new byte[]{1,2,3}));
        assertTrue(result.getSuccess());
        String name = (String) result.getData();
        Path file = temp.resolve("uploads").resolve(name.substring(1));
        assertTrue(Files.exists(file));
        assertTrue(c.deleteBlogImg(name).getSuccess());
        assertFalse(Files.exists(file));
    }
    @Test void rejectsExecutableSuffix() throws Exception {
        assertFalse(controller().uploadImage(new MockMultipartFile("file", "test.exe", "image/png", new byte[]{1})).getSuccess());
    }
}
