package com.linxiang.coupon.controller;

import com.linxiang.coupon.dto.Result;
import com.linxiang.coupon.utils.AdminOnly;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;
import java.io.IOException;
import java.nio.file.*;
import java.util.Locale;
import java.util.UUID;

@RestController
@RequestMapping("upload")
public class UploadController {
    @Value("${uploads.directory:./data/uploads}")
    private String uploadDirectory = "./data/uploads";

    @PostMapping("blog")
    public Result uploadImage(@RequestParam("file") MultipartFile image) throws IOException {
        String original = image.getOriginalFilename();
        if (original == null || image.isEmpty() || image.getSize() > 5 * 1024 * 1024) return Result.fail("图片为空或超过 5MB");
        int dot = original.lastIndexOf('.');
        String suffix = dot < 0 ? "" : original.substring(dot + 1).toLowerCase(Locale.ROOT);
        if (!suffix.matches("jpg|jpeg|png|gif|webp")) return Result.fail("不支持的图片扩展名");
        String id = UUID.randomUUID().toString();
        String relative = "blogs/" + (id.hashCode() & 15) + "/" + ((id.hashCode() >> 4) & 15) + "/" + id + "." + suffix;
        Path root = root();
        Path target = root.resolve(relative).normalize();
        Files.createDirectories(target.getParent());
        if (!target.getParent().toRealPath().startsWith(root)) return Result.fail("非法上传路径");
        try (java.io.InputStream in = image.getInputStream()) { Files.copy(in, target); }
        return Result.ok("/" + relative);
    }

    // Management mutation, not a public GET accepting arbitrary filesystem paths.
    @DeleteMapping("/blog/delete")
    @AdminOnly
    public Result deleteBlogImg(@RequestParam("name") String filename) throws IOException {
        if (filename == null || !filename.matches("/?blogs/(?:[0-9]|1[0-5])/(?:[0-9]|1[0-5])/[0-9a-f-]{36}\\.(?:jpg|jpeg|png|gif|webp)")) return Result.fail("错误的文件名称");
        Path root = root();
        Path target = root.resolve(filename.startsWith("/") ? filename.substring(1) : filename).normalize();
        if (!target.startsWith(root) || !Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)
                || !target.toRealPath().startsWith(root)) return Result.fail("错误的文件名称");
        Files.delete(target);
        return Result.ok();
    }

    private Path root() throws IOException {
        Path root = Paths.get(uploadDirectory).toAbsolutePath().normalize();
        Files.createDirectories(root);
        return root.toRealPath();
    }
}
