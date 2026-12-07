# MySQL / RocketMQ 全链路故障演练

## 结论与范围

2026-09-06，在独立 Docker 环境运行实际打包后的 邻享券 应用，通过 HTTP、真实 RocketMQ 消费者、MySQL 事务和 Redis Lua 验证核心下单/关单链路。

最终完整演练：**7 tests，0 failures，0 errors，0 skipped**；JUnit 场景合计约 **214.6 秒**，Maven 总耗时约 **3 分 41 秒**。这不是 Mock 测试，也不是容量压测。

本轮新增可重复执行的演练设施及 MQ 重投观测日志。最终场景中没有发现新的已复现业务缺陷；第一次运行暴露的是测试探针问题，见后文。

演练完成后另行执行 `mvn verify -Daudit.redis.port=16391`：原有 48 项回归全部通过（包含 11 项真实 Redis 测试），JAR 构建成功。7 项故障演练与 48 项回归为两次独立执行，不将其混写为一次测试命令的统计。

## 测试环境与安全边界

- 仓库：`linxiang-coupon`，未修改另一个点评项目。
- 独立 Compose：`deploy/fault-drill/compose.yml`，项目名 `linxiang-fault-drill`。
- MySQL 5.7.44：`127.0.0.1:13317`，仅测试库 `linxiang_drill`。
- Redis 7.2：`127.0.0.1:16391`，独立 AOF 数据卷。
- RocketMQ 4.9.7：NameServer `19877`、Broker `20921`。
- 应用：宿主机单独 Java 子进程、端口 `18091`，使用当前构建的实际 JAR。
- Broker 保持与项目默认相同的 `ASYNC_FLUSH`；强杀 Broker **进程**不等于宿主机断电，不能据此证明掉电零丢失。
- 所有容器均带 `io.linxiang.fault-drill=isolated` 标签。测试执行前校验标签；拒绝在已经有订单的测试库上继续运行，避免把旧数据当新结果。
- 登录 token 是仅在测试 Redis 中创建的夹具，未调用真实短信、支付或真实账号；活动通过实际管理员 HTTP 接口发布。

## 七个场景的实际结果

每场活动初始库存为 5；`DB / Redis` 表示两个系统的剩余库存。

| 场景 | 实际故障/操作 | 验收结果 |
| --- | --- | --- |
| 1. 正常交易与重复消息 | HTTP 提交方案 A 事务消息，再发送 20 条同 orderId CREATE | 一笔订单，DB / Redis = 4 / 4；结果查询 SUCCESS |
| 2. 插入失败与 Broker 重试 | MySQL BEFORE INSERT 触发器 SIGNAL，使扣库存后的订单插入失败 | 故障时无订单、DB 回滚到 5、Redis 保留预扣为 4；移除故障后观察到 Broker 重投，原订单成功，4 / 4 |
| 3. 未提交事务时应用崩溃 | 在订单 INSERT 触发器 SLEEP 时强制终止应用进程 | 原事务回滚、无订单、DB = 5；应用重启后原 orderId 成单一次，4 / 4 |
| 4. MySQL 停机 | 实际停止 MySQL 容器后发送 HTTP 下单请求 | Redis 保留预扣；MySQL 恢复后消费成功，原订单一笔，4 / 4 |
| 5. Redis 补偿写入失败 | Redis ACL 拒绝 EVAL/EVALSHA，再通过 MQ 发送 TIMEOUT | 取消状态、DB 回补和 PENDING Outbox 已提交；故障时 5 / 4；恢复权限后定时重试为 DONE，5 / 5；重复 TIMEOUT 不多补 |
| 6. Redis 已补偿但 DONE 未提交 | 在 Outbox DONE 更新触发器内停住，强制终止应用并终止对应 MySQL 更新连接 | 重启前保留 PENDING，Redis marker 已存在；重启后重新处理变 DONE，5 / 5，不重复回补 |
| 7. Broker 强杀恢复 | 应用离线，B CREATE 获得 SEND_OK，随后强杀并重启 Broker，再启动应用 | 存储消息恢复并消费，原订单一笔，4 / 4 |

### 最终 SQL 核对快照

本次测试新建活动 ID 为 2–8，每个活动的订单数均为 1。

| 活动 ID | 初始库存 | DB 最终库存 | 未支付单 | 已取消单 |
| --- | --- | --- | --- | --- |
| 2 | 5 | 4 | 1 | 0 |
| 3 | 5 | 4 | 1 | 0 |
| 4 | 5 | 4 | 1 | 0 |
| 5 | 5 | 4 | 1 | 0 |
| 6 | 5 | 5 | 0 | 1 |
| 7 | 5 | 5 | 0 | 1 |
| 8 | 5 | 4 | 1 | 0 |

活动 6、7 各一条 `delta=1` 的 Outbox，最终均为 DONE。活动 6 的 `retry_count=1`；活动 7 为 0，因为进程在失败计数落库前已终止，**retry_count 不是总执行次数**。

## 两个需要诚实说明的实验细节

### 触发器内观察的是 DO SLEEP，不是外层 INSERT

首轮 7 项里 5 项通过、2 项因探针等待超时失败。最初用 `PROCESSLIST.INFO LIKE '%tb_voucher_order%'` 判断是否到达故障窗口，但 MySQL 在触发器内部展示的是 `DO SLEEP(45)`。改为检查测试实例内的 `User sleep` 状态，重新创建独立测试卷后从头运行，最终 7 项全部通过。不能把首次测试超时描述成业务恢复失败，也不能隐去实验调整。

同时为新 Broker 显式初始化 Topic，避免空环境的路由发现时序影响第一笔交易。

### 客户端消失，不保证数据库已接收的 UPDATE 停止

场景 6 的 DONE 更新属于提交后的独立操作。单纯结束 Java 进程，MySQL 仍可能执行完已接收的 UPDATE 并提交。为了确定性覆盖“Redis 完成、DONE 未提交”，测试先确认 marker 已存在，定位 `linxiang_drill` 中正在 SLEEP 的更新连接，再强杀应用并对该连接执行 `KILL CONNECTION`。

这是**明确的双重故障注入**，不是声称一次随机进程崩溃必定留下 PENDING。如果 DONE 实际已经提交，也属于正确的另一种收敛状态。

## 代码与原始输出位置

- 场景实现：`src/test/java/com/linxiang/coupon/integration/FullChainFaultDrillTest.java`
- 环境：`deploy/fault-drill/compose.yml`、`deploy/fault-drill/broker.conf`
- 执行日志：`target/fault-drill-app.log`
- 场景证据摘要：`target/fault-drill-evidence.txt`
- JUnit 报告：`target/surefire-reports/com.linxiang.coupon.integration.FullChainFaultDrillTest.txt`
- Maven 本次完整输出：`./tmp/linxiang-fullchain-drill.log`

`target` 中的原始输出会被后续构建/演练更新，长期结论以本记录与可复跑测试代码为准。

## 没有验证的部分

- 未模拟宿主机断电、磁盘损坏、Redis 全量丢失，也未证明跨系统 exactly-once。
- Redis 场景是脚本命令被拒绝，不冒充整机断网或 Redis 进程崩溃测试。
- 单应用实例、单 Broker，未验证多实例消费者竞争、主从切换和大规模压测。
- 未注入事务消息“半消息已存但本地结果未返回”的所有时序，也未覆盖 DLQ 耗尽和人工恢复流程。
- B 链路在本轮通过真实 MQ CREATE 驱动消费者；不是 B 模式 HTTP 接口的全覆盖。
- 没有重测整个站点的短信、商铺、关注、上传等全部业务。这里的“全链路”限定为下单及关单补偿核心链路。
