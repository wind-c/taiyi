# GraalVM Native Image 编译与打包

[← Back to README](../../README.md) · [English](../en/native-image.md)

前置条件：

- 安装 GraalVM Community（含 `native-image`），当前验证版本为 GraalVM Community 25.6.5.1（JDK 25，可编译本项目 JDK 21 字节码）；`GRAALVM_HOME` 指向 GraalVM 安装目录。
- Windows 需要 Visual Studio 2022 C++ 桌面开发工具与 Windows SDK，并从 “x64 Native Tools Command Prompt for VS 2022” 执行（或先运行对应 `vcvars64.bat`）。
- Linux/macOS 需要 gcc/clang、zlib 及常规 native 工具链。
- Native Image 分析与编译使用 12 GiB JVM 堆（`-J-Xmx12g`，本次实测峰值 RSS 约 12.7 GiB），建议机器至少有 16 GiB 可用内存。

Windows（VS 开发命令提示符）：

```powershell
$env:GRAALVM_HOME = 'C:\graalvm\graalvm-community-25.6.5.1+2.1'
.\gradlew.bat nativeImage --console=plain
```

Linux/macOS：

```bash
export GRAALVM_HOME=/path/to/graalvm
./gradlew nativeImage --console=plain
```

输出文件：

```text
build/native/taiyi-native.exe   # Windows
build/native/taiyi-native       # Linux/macOS
```

该任务依赖 `shadowJar`，在 `src/main/resources/META-INF/native-image/com.wind/taiyi/` 中提供 native-image 参数与 tracing agent 生成的 `reachability-metadata.json`（覆盖单机、API/规则、HTTP Connector 与双节点集群路径）；完整构建命令等价于：

```powershell
.\gradlew.bat shadowJar --console=plain
native-image -J-Xmx12g -jar build/libs/taiyi-1.0.0-SNAPSHOT-all.jar -o build/native/taiyi-native
```

运行 Native Image 可执行文件：

```powershell
$env:IGNITE_WORK_DIR = '<空的可写工作目录>'
build\native\taiyi-native.exe -Dconfig.dir=config -Denvironment=development
```

Native Image 使用 GraalVM Serial GC，不经过 JVM JIT 预热；运行时 `-D` 系统属性、`IGNITE_WORK_DIR` 环境变量与外部 `config/` 目录仍按上述配置规则生效。Native Image 对动态反射/动态类加载有限制：

- Native 运行时自动使用 AviatorScript 解释器模式（不生成运行时字节码类），`SCRIPT` 条件规则通过解释器执行。
- Native 运行时只启用 Ignite Indexing/H2 SQL 引擎（不使用 Calcite/Janino 运行时类生成）。
- `SQL` 条件规则仍依赖 Apache Calcite `RexToLixTranslator`/Janino 表达式运行时编译，Native 下尚不支持（创建后规则同步编译失败，日志可见 `RexToLixTranslator`/`BuiltInMethod` 异常）；需要使用 `SQL` 条件的部署请使用 JVM fat jar。
- 已验证 HTTP Connector + `MESSAGE_FORWARD` Action 的规则闭环；其他 Connector（Kafka/MySQL/MQTT 等）仍依赖各自反射/中间件，尚未验证。
- Windows 输出目录还包含 `taiyi-native.exe` 依赖的伴随 JDK DLL，分发时需保留同目录文件。

## Native Image 验证与性能对比（2026-12-28）

### 短时冷启动/突发采样（未充分预热）

同机同配置对比（Windows 11、单机、Ignite 持久化关闭、96 B 载荷、4 发布端、QoS1 10,000 条 + QoS2 5,000 条，数据来自 `build/broker-perf/perf-{jvm,native}-summary.json`；JVM 侧仅做极短预热，吞吐用于观察冷启动/突发表现，不代表稳态）：

| 指标 | JVM JAR | GraalVM Native Image |
| --- | ---: | ---: |
| 制品 SHA-256 | `C5F41DD2...` | `47FE029D...` |
| 输出大小 | 约 265 MiB fat jar | 249.70 MiB 可执行文件 |
| 启动至 `/ready=UP` | 14.500 s | **1.031 s** |
| 空闲 Working Set | 674.7 MiB | **302.0 MiB** |
| 负载峰值 Working Set | 709.1 MiB | **335.2 MiB** |
| QoS1 10,000 条吞吐 / p99 | 4,690.5 msg/s / 212.361 ms | **7,218.0 msg/s / 113.627 ms** |
| QoS2 5,000 条吞吐 / p99 | 1,848.6 msg/s / 175.512 ms | **3,181.0 msg/s / 121.291 ms** |
| 重复 / 丢失 | 0 / 0 | 0 / 0 |

### 预热后稳态对比（约 50 s 预热 + 5 轮中位数）

测试方法：使用 Java 原生 socket MQTT 3.1.1 压测客户端（4 发布端，96 B 载荷，单订阅端）；先交替运行 QoS1/QoS2 预热约 50 s，再交替执行 5 轮稳态采样（每轮 QoS1 20,000 条、QoS2 10,000 条），取 5 轮中位数；数据来自 `build/broker-perf/steady-{jvm,native}-summary.json`：

| 指标 | JVM JAR | GraalVM Native Image |
| --- | ---: | ---: |
| 制品 SHA-256 | `C5F41DD2...` | `47FE029D...` |
| 启动至 `/ready=UP` | 15.891 s | **1.031 s** |
| 空闲 Working Set | 671.0 MiB | **302.1 MiB** |
| 负载峰值 Working Set | 859.9 MiB | **366.7 MiB** |
| QoS1 稳态吞吐中位数 / p99 中位数 | **10,815.6 msg/s / 76.536 ms** | 7,903.7 msg/s / 80.936 ms |
| QoS2 稳态吞吐中位数 / p99 中位数 | **5,063.2 msg/s / 76.337 ms** | 3,516.1 msg/s / 82.549 ms |
| 总计确认消息 / 重复 / 丢失 | 150,000 / 0 / 0 | 150,000 / 0 / 0 |

5 轮 QoS1 吞吐范围：JVM 10,135.2–11,705.6 msg/s，Native 7,624.2–8,032.5 msg/s；QoS2 范围：JVM 4,530.3–5,311.1 msg/s，Native 3,283.1–3,570.6 msg/s。预热后 JVM 稳态吞吐中位数高于 Native（QoS1 约 +37%，QoS2 约 +44%），p50/p99 也更低；Native 的优势仍是启动快约 15 倍、空闲与峰值内存低约 55%–57%。这与 GraalVM Native Image 的行业定位一致：Native 主要收益在启动和内存，充分预热后 JVM C2 JIT 稳态吞吐通常可以追平或反超。

同制品 Native Image 补充验证：

- 单机 MQTT 3.1.1/5 冒烟 17/17；REST API 完成 bootstrap/login、创建 HTTP Connector + `MESSAGE_FORWARD` Action + `SCRIPT` 规则，匹配消息转发到本地 HTTP sink，非匹配消息不转发。
- 双节点 Ignite/Vert.x `sharding` 集群冒烟 9/9：两端 `/ready`、`/api/cluster/nodes` 互相发现、分片加入完成，以及 MQTT 3.1.1/5 跨节点 QoS1 在线投递、节点 A 持久会话重连离线回放、节点 B 发布到节点 A 订阅者均通过。
- `SQL` 条件规则在 Native 下创建成功但运行时同步编译失败，确认为当前兼容性限制（JVM JAR 同用例通过并正确转发）。
- 构建耗时约 5 分 15 秒（`-J-Xmx12g`，GraalVM 25.6.5.1，峰值 RSS 12.67 GiB）。

上述结果用于同一开发机的相对对比，采样存在运行波动，不代表生产 SLO；其他 Connector、集群故障恢复/长时间关停重启和长期运行仍需在目标平台另行验证。
