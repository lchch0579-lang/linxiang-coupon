package com.linxiang.coupon.integration;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.*;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/** Destructive fault injection ONLY against deploy/fault-drill/compose.yml. */
@Tag("integration")
@EnabledIfSystemProperty(named="fault.drill", matches="isolated")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class FullChainFaultDrillTest {
    private final Path log = Paths.get("target/fault-drill-app.log").toAbsolutePath();
    private final String jdbc = "jdbc:mysql://127.0.0.1:13317/linxiang_drill?useSSL=false&connectTimeout=3000&socketTimeout=5000";
    private Process app;
    private StringRedisTemplate redis;
    private LettuceConnectionFactory redisFactory;
    private DefaultMQProducer producer;
    private RestTemplate http;
    private long nextUser = 900001000L;
    private final List<String> evidence = new ArrayList<>();

    @BeforeAll void setup() throws Exception {
        for(String container: Arrays.asList("mysql","redis","namesrv","broker")) verifyContainer(container);
        assertTrue(Files.isRegularFile(Paths.get("target/linxiang-coupon-0.0.1-SNAPSHOT.jar")),"Build JAR before drill");
        SimpleClientHttpRequestFactory requests = new SimpleClientHttpRequestFactory();
        requests.setConnectTimeout(2000); requests.setReadTimeout(15000); http = new RestTemplate(requests);
        redisFactory = new LettuceConnectionFactory("127.0.0.1",16391); redisFactory.afterPropertiesSet();
        redis = new StringRedisTemplate(redisFactory);
        waitFor("MySQL initialization",90,() -> scalar("SELECT COUNT(*) FROM tb_voucher_order") >= 0);
        // A fresh isolated stack is mandatory: never erase a populated database automatically.
        assertEquals(0,scalar("SELECT COUNT(*) FROM tb_voucher_order"),"Recreate ONLY the drill stack before rerunning");
        Files.write(log,new byte[0]);
        dockerRaw("exec","linxiang-drill-broker","sh","mqadmin","updateTopic","-n","namesrv:9876","-b","127.0.0.1:20921","-t","order-seckill-topic");
        startApp();
        producer = new DefaultMQProducer("fault-drill-"+UUID.randomUUID());
        producer.setNamesrvAddr("127.0.0.1:19877"); producer.setVipChannelEnabled(false); producer.start();
        System.out.println("DRILL_READY: actual HTTP application + MySQL + Redis + RocketMQ");
    }

    @AfterAll void cleanup() throws Exception {
        killApp();
        if(producer != null) producer.shutdown();
        try {
            docker("start","mysql"); docker("start","redis"); docker("start","broker");
            waitFor("MySQL recovery for cleanup",60,() -> scalar("SELECT 1")==1);
            for(String trigger: Arrays.asList("drill_fail_insert","drill_sleep_insert","drill_sleep_done"))
                sql("DROP TRIGGER IF EXISTS "+trigger);
        } finally {
            if(redisFactory != null) redisFactory.destroy();
            Files.write(Paths.get("target/fault-drill-evidence.txt"),evidence,StandardCharsets.UTF_8);
        }
    }

    @Test @Order(1) void httpTransactionMessageAndDuplicateDeliveries() throws Exception {
        Fixture f = fixture(); long order = submit(f);
        settled(f,order,4);
        for(int i=0;i<20;i++) send("CREATE",body(f,order,"A"));
        // Every duplicate passes the real consumer's after-commit status write.
        waitFor("duplicates settle",10,() -> scalar("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id="+f.voucher)==1);
        Thread.sleep(4000);
        settled(f,order,4);
        assertEquals("SUCCESS",api(HttpMethod.GET,"/voucher-order/seckill/result/"+order,f.token,null)
                .getJSONObject("data").getStr("status"));
        record("A HTTP transaction message + 20 repeated CREATE: one order, DB=4 Redis=4");
    }

    @Test @Order(2) void insertFailureRollsBackStockAndBrokerRetries() throws Exception {
        Fixture f=fixture();
        sql("CREATE TRIGGER drill_fail_insert BEFORE INSERT ON tb_voucher_order FOR EACH ROW BEGIN IF NEW.voucher_id="+f.voucher+
                " THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='DRILL_FAIL_INSERT'; END IF; END");
        long order=submit(f);
        try {
            waitFor("SQL injected failure",30,() -> appLog().contains("DRILL_FAIL_INSERT"));
            assertEquals(0,orderCount(order)); assertEquals(5,dbStock(f)); assertEquals("4",redisStock(f));
        } finally { sql("DROP TRIGGER IF EXISTS drill_fail_insert"); }
        settled(f,order,4);
        waitFor("real Broker retry observed",30,() -> Arrays.stream(appLog().split("\n")).anyMatch(s -> s.contains("attempt=") && s.contains(Long.toString(order))));
        record("MySQL insert SIGNAL: no order and DB stock rolled back to 5; Broker retry creates one order DB=4 Redis=4");
    }

    @Test @Order(3) void processKillDuringUncommittedInsertRecovers() throws Exception {
        Fixture f=fixture();
        sql("CREATE TRIGGER drill_sleep_insert BEFORE INSERT ON tb_voucher_order FOR EACH ROW BEGIN IF NEW.voucher_id="+f.voucher+
                " THEN DO SLEEP(45); END IF; END");
        long order=submit(f);
        waitFor("consumer inside uncommitted INSERT",25,() -> scalar(
                "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE STATE='User sleep'")>0);
        killApp();
        // MySQL may finish the trigger sleep before noticing the disconnected client.
        waitFor("killed transaction released",60,() -> scalar(
                "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE STATE='User sleep'")==0);
        sql("DROP TRIGGER IF EXISTS drill_sleep_insert");
        assertEquals(0,orderCount(order)); assertEquals(5,dbStock(f)); assertEquals("4",redisStock(f));
        startApp(); settled(f,order,4);
        record("Application forcibly killed inside INSERT trigger: uncommitted DB debit rolled back; restart consumes original order once");
    }

    @Test @Order(4) void mysqlOutageDoesNotAcknowledgeLostOrder() throws Exception {
        Fixture f=fixture(); long order;
        docker("stop","mysql");
        try {
            order=submit(f); // HTTP path A publishes transaction message without waiting on MySQL.
            assertEquals("4",redisStock(f));
            waitFor("consumer DB failure",45,() -> appLog().contains("Connection is not available")
                    || appLog().contains("Communications link failure"));
        } finally { docker("start","mysql"); }
        waitFor("MySQL ready again",60,() -> scalar("SELECT 1")==1);
        settled(f,order,4);
        record("MySQL actually stopped during accepted HTTP order: retained Redis reservation; recovery creates original order DB=4 Redis=4");
    }

    @Test @Order(5) void redisWriteFailureLeavesDurableCompensation() throws Exception {
        Fixture f=fixture(); long order=submit(f); settled(f,order,4);
        sql("UPDATE tb_voucher_order SET create_time=DATE_SUB(NOW(),INTERVAL 20 MINUTE) WHERE id="+order);
        // Fail actual script execution, not a mocked client. Basic Redis commands remain usable for assertions.
        dockerRaw("exec","linxiang-drill-redis","redis-cli","ACL","SETUSER","default","-eval","-evalsha");
        try {
            send("TIMEOUT",Long.toString(order));
            waitFor("DB cancel and pending Outbox",25,() -> scalar("SELECT COUNT(*) FROM tb_stock_sync_outbox WHERE order_id="+order+" AND status='PENDING' AND retry_count>0")==1);
            assertEquals(5,dbStock(f)); assertEquals("4",redisStock(f));
            assertEquals(4,scalar("SELECT status FROM tb_voucher_order WHERE id="+order));
        } finally { dockerRaw("exec","linxiang-drill-redis","redis-cli","ACL","SETUSER","default","+eval","+evalsha"); }
        waitFor("scheduled Outbox retry",90,() -> scalar("SELECT COUNT(*) FROM tb_stock_sync_outbox WHERE order_id="+order+" AND status='DONE'")==1);
        assertEquals(5,dbStock(f)); assertEquals("5",redisStock(f));
        send("TIMEOUT",Long.toString(order)); Thread.sleep(2500);
        assertEquals(5,dbStock(f)); assertEquals("5",redisStock(f));
        record("Redis denies EVAL/EVALSHA: cancel+DB stock+PENDING Outbox commit; restore permission then retry => DB=5 Redis=5, duplicate timeout no extra stock");
    }

    @Test @Order(6) void killAfterRedisCompensationBeforeOutboxDoneDoesNotDoubleIncrement() throws Exception {
        Fixture f=fixture(); long order=submit(f); settled(f,order,4);
        sql("UPDATE tb_voucher_order SET create_time=DATE_SUB(NOW(),INTERVAL 20 MINUTE) WHERE id="+order);
        sql("CREATE TRIGGER drill_sleep_done BEFORE UPDATE ON tb_stock_sync_outbox FOR EACH ROW BEGIN IF NEW.order_id="+order+
                " AND NEW.status='DONE' THEN DO SLEEP(45); END IF; END");
        send("TIMEOUT",Long.toString(order));
        waitFor("Redis applied but DONE uncommitted",25,() -> "5".equals(redisStock(f)) &&
                scalar("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE STATE='User sleep'")>0);
        assertEquals("1",redis.opsForValue().get("seckill:stock:sync:"+order));
        long updateConnection=scalar("SELECT ID FROM information_schema.PROCESSLIST WHERE DB='linxiang_drill' AND STATE='User sleep' LIMIT 1");
        killApp();
        // A disconnected client does not guarantee that MySQL stops an already accepted
        // autocommit UPDATE. Abort that exact test session to deterministically exercise
        // the unresolved-DONE window rather than claiming a timing accident as evidence.
        assertTrue(updateConnection>0); sql("KILL CONNECTION "+updateConnection);
        waitFor("Outbox update rollback",60,() -> scalar("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE STATE='User sleep'")==0);
        sql("DROP TRIGGER IF EXISTS drill_sleep_done");
        assertEquals(1,scalar("SELECT COUNT(*) FROM tb_stock_sync_outbox WHERE order_id="+order+" AND status='PENDING'"));
        startApp();
        waitFor("Outbox marker replay after process restart",90,() -> scalar("SELECT COUNT(*) FROM tb_stock_sync_outbox WHERE order_id="+order+" AND status='DONE'")==1);
        assertEquals(5,dbStock(f)); assertEquals("5",redisStock(f));
        record("Force-kill app and abort its identified MySQL UPDATE session after Redis increment / before DONE commit: restart replays marker, final DB=5 Redis=5");
    }

    @Test @Order(7) void brokerKillPreservesAcceptedMessage() throws Exception {
        Fixture f=fixture(); killApp();
        long order=800000000000000007L;
        send("CREATE",body(f,order,"B")); // SEND_OK while consumer is offline.
        docker("kill","broker"); docker("start","broker");
        waitFor("Broker TCP restored",60,() -> {
            try(java.net.Socket s=new java.net.Socket()) { s.connect(new java.net.InetSocketAddress("127.0.0.1",20921),1000); return true; }
            catch(Exception e) { return false; }
        });
        startApp(); settled(f,order,4);
        record("Consumer offline + accepted B CREATE + Broker process kill/restart with ASYNC_FLUSH: stored message consumed once DB=4 Redis=4 (not host power-loss durability)");
    }

    private Fixture fixture() throws Exception {
        Fixture f=new Fixture(); f.user=nextUser++; f.token="drill-"+UUID.randomUUID();
        redis.opsForHash().put("login:token:"+f.token,"id",Long.toString(f.user));
        redis.opsForHash().put("login:token:"+f.token,"nickName","fault-drill");
        redis.opsForHash().put("login:token:drill-admin","id","900000001");
        JSONObject voucher=new JSONObject(); voucher.set("shopId",1).set("title","isolated fault drill")
                .set("payValue",100).set("actualValue",100).set("type",1).set("stock",5)
                .set("beginTime",LocalDateTime.now(ZoneId.of("Asia/Shanghai")).minusMinutes(1).withNano(0).toString())
                .set("endTime",LocalDateTime.now(ZoneId.of("Asia/Shanghai")).plusHours(2).withNano(0).toString());
        JSONObject response=api(HttpMethod.POST,"/voucher/seckill","drill-admin",voucher.toString());
        assertTrue(response.getBool("success"),response.toString()); f.voucher=response.getLong("data"); return f;
    }
    private long submit(Fixture f) {
        JSONObject response=api(HttpMethod.POST,"/voucher-order/seckill/"+f.voucher,f.token,null);
        assertTrue(response.getBool("success"),response.toString()); return response.getJSONObject("data").getLong("orderId");
    }
    private JSONObject api(HttpMethod method,String path,String token,String body) {
        HttpHeaders headers=new HttpHeaders(); headers.set("authorization",token); headers.setContentType(MediaType.APPLICATION_JSON);
        return JSONUtil.parseObj(http.exchange("http://127.0.0.1:18091"+path,method,new HttpEntity<>(body,headers),String.class).getBody());
    }
    private String body(Fixture f,long order,String mode) {
        return new JSONObject().set("id",order).set("userId",f.user).set("voucherId",f.voucher).set("seckillMode",mode).toString();
    }
    private void send(String tag,String body) throws Exception {
        assertEquals(SendStatus.SEND_OK,producer.send(new Message("order-seckill-topic",tag,body.getBytes(StandardCharsets.UTF_8))).getSendStatus());
    }
    private long dbStock(Fixture f) { return scalar("SELECT stock FROM tb_seckill_voucher WHERE voucher_id="+f.voucher); }
    private String redisStock(Fixture f) { return redis.opsForValue().get("seckill:stock:"+f.voucher); }
    private long orderCount(long order) { return scalar("SELECT COUNT(*) FROM tb_voucher_order WHERE id="+order); }
    private void settled(Fixture f,long order,int stock) throws Exception {
        waitFor("order "+order+" persisted",120,() -> orderCount(order)==1);
        assertEquals(1,scalar("SELECT COUNT(*) FROM tb_voucher_order WHERE user_id="+f.user+" AND voucher_id="+f.voucher));
        assertEquals(stock,dbStock(f)); assertEquals(Integer.toString(stock),redisStock(f));
    }
    private void sql(String query) throws Exception {
        try(Connection c=DriverManager.getConnection(jdbc,"root","drill-only-password"); Statement s=c.createStatement()) { s.execute(query); }
    }
    private long scalar(String query) {
        try(Connection c=DriverManager.getConnection(jdbc,"root","drill-only-password"); Statement s=c.createStatement(); ResultSet r=s.executeQuery(query)) {
            return r.next()?r.getLong(1):-1;
        } catch(SQLException e) { throw new IllegalStateException(e); }
    }
    private void startApp() throws Exception {
        String java=Paths.get(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        ProcessBuilder p=new ProcessBuilder(java,"-Xmx384m","-Dfile.encoding=UTF-8","-Drocketmq.client.logUseSlf4j=true","-jar", "target/linxiang-coupon-0.0.1-SNAPSHOT.jar");
        Map<String,String> env=p.environment();
        env.put("MYSQL_HOST","127.0.0.1"); env.put("MYSQL_PORT","13317"); env.put("MYSQL_DATABASE","linxiang_drill");
        env.put("MYSQL_USER","root"); env.put("MYSQL_PASSWORD","drill-only-password");
        env.put("REDIS_HOST","127.0.0.1"); env.put("REDIS_PORT","16391"); env.put("REDIS_PASSWORD","");
        env.put("ROCKETMQ_NAME_SERVER","127.0.0.1:19877"); env.put("SERVER_PORT","18091");
        env.put("ADMIN_USER_IDS","900000001"); env.put("CANAL_ENABLED","false");
        env.put("SECKILL_MODE","A"); env.put("SECKILL_RATE_LIMIT_ENABLED","false");
        p.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())); app=p.start();
        waitFor("HTTP application startup",65,() -> app.isAlive() && http.getForEntity("http://127.0.0.1:18091/shop/1",String.class).getStatusCode()==HttpStatus.OK);
    }
    private void killApp() throws Exception {
        if(app!=null && app.isAlive()) { app.destroyForcibly(); assertTrue(app.waitFor(15,TimeUnit.SECONDS)); }
    }
    private void verifyContainer(String suffix) throws Exception {
        String actual=JSONUtil.parseArray(dockerRaw("inspect","linxiang-drill-"+suffix)).getJSONObject(0)
                .getJSONObject("Config").getJSONObject("Labels").getStr("io.linxiang.fault-drill");
        assertEquals("isolated",actual,"Refuse to operate a non-drill container");
    }
    private void docker(String action,String suffix) throws Exception { verifyContainer(suffix); dockerRaw(action,"linxiang-drill-"+suffix); }
    private String dockerRaw(String... args) throws Exception {
        List<String> command=new ArrayList<>(); command.add("docker"); command.addAll(Arrays.asList(args));
        Process p=new ProcessBuilder(command).redirectErrorStream(true).start();
        ByteArrayOutputStream bytes=new ByteArrayOutputStream(); byte[] buffer=new byte[2048]; int n;
        while((n=p.getInputStream().read(buffer))!=-1) bytes.write(buffer,0,n);
        assertTrue(p.waitFor(45,TimeUnit.SECONDS)); assertEquals(0,p.exitValue(),bytes.toString("UTF-8")); return bytes.toString("UTF-8");
    }
    private String appLog() { try {return new String(Files.readAllBytes(log),StandardCharsets.UTF_8);} catch(IOException e) {return "";} }
    private void waitFor(String description,int seconds,BooleanSupplier condition) throws Exception {
        long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(seconds); Throwable last=null;
        while(System.nanoTime()<end) { try {if(condition.getAsBoolean()) return;} catch(Exception e) {last=e;} Thread.sleep(500); }
        fail("Timed out: "+description+(last==null?"":"; "+last));
    }
    private void record(String result) { evidence.add(result); System.out.println("DRILL_PASS: "+result); }
    private static class Fixture { long voucher,user; String token; }
}
