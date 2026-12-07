# 独立故障演练环境

仅用于本地故障注入。需要 Docker、JDK 8、Maven；约需数分钟。测试会停止 MySQL、强杀 Broker、修改 Redis ACL、注入 SQL 触发器，并终止它自己创建的应用进程。

不要连接现有业务数据库。这里使用固定隔离端口，启动前确认没有其他程序占用 `13317 / 16391 / 19877 / 20921 / 20919 / 18091`。

在仓库根目录执行：

```powershell
docker compose -f deploy/fault-drill/compose.yml up -d
mvn -B -ntp package -DskipTests
mvn -B -ntp test -Pintegration-tests -Dtest=FullChainFaultDrillTest -Dfault.drill=isolated
```

测试会验证容器标签和测试库无订单条件。缺少 `fault.drill=isolated` 时不会执行破坏性场景；普通 `mvn test` 也会排除此 integration 测试。

应用由测试以本机 Java 子进程启动，不能改成把该测试放入普通 Docker 容器后直接运行：测试 Broker 对外通告的是本机环回地址。演练 JAR 必须在每次生产代码修改后重新打包。

## 重跑或清理

先保留需要的 `target/fault-drill-*` 和 JUnit 报告，再检查：

```powershell
docker inspect linxiang-drill-mysql linxiang-drill-redis linxiang-drill-broker linxiang-drill-namesrv
docker volume ls --filter label=com.docker.compose.project=linxiang-fault-drill
```

确认容器标签 `io.linxiang.fault-drill=isolated`、Compose 项目为 `linxiang-fault-drill`，且三个数据卷均属于本次独立演练后，才能清理：

```powershell
docker compose -f deploy/fault-drill/compose.yml down -v
```

这会不可恢复地删除**演练数据卷**，不应将文件参数替换为项目根目录的业务 Compose。重新运行需要重新 `up -d` 创建干净测试环境，测试不会替你清空已有订单。

若强行终止 Maven，先确认并结束其创建的端口 18091 Java 子进程，再清理独立环境；不要按所有 java/mysql/redis 进程批量终止。

详细结果及故障注入边界见 [全链路故障演练记录](../../docs/MySQL与RocketMQ全链路故障演练_20260906.md)。
