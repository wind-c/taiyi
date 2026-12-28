# GraalVM Native Image Build

[← Back to README](../../README.en.md) · [简体中文](../zh/native-image.md)

Prerequisites:

- Install GraalVM Community with `native-image`; verified with GraalVM Community 25.6.5.1 (JDK 25, which can compile this project's JDK 21 bytecode). Set `GRAALVM_HOME` to the GraalVM installation.
- On Windows, install Visual Studio 2022 C++ Desktop Build Tools and the Windows SDK, and run from the "x64 Native Tools Command Prompt for VS 2022" (or initialize `vcvars64.bat` first).
- On Linux/macOS, install gcc/clang, zlib, and the usual native toolchain.
- Native Image analysis and compilation use a 12 GiB JVM heap (`-J-Xmx12g`, measured peak RSS about 12.7 GiB in this run); at least 16 GiB of available memory is recommended.

Windows (Visual Studio Developer Command Prompt):

```powershell
$env:GRAALVM_HOME = 'C:\graalvm\graalvm-community-25.6.5.1+2.1'
.\gradlew.bat nativeImage --console=plain
```

Linux/macOS:

```bash
export GRAALVM_HOME=/path/to/graalvm
./gradlew nativeImage --console=plain
```

Output:

```text
build/native/taiyi-native.exe   # Windows
build/native/taiyi-native       # Linux/macOS
```

The task depends on `shadowJar` and uses `src/main/resources/META-INF/native-image/com.wind/taiyi/native-image.properties` plus the tracing-agent generated `reachability-metadata.json` (covering standalone, API/rules, HTTP connector, and two-node cluster paths). The equivalent direct command is:

```powershell
.\gradlew.bat shadowJar --console=plain
native-image -J-Xmx12g -jar build/libs/taiyi-1.0.0-SNAPSHOT-all.jar -o build/native/taiyi-native
```

Run the Native Image executable:

```powershell
$env:IGNITE_WORK_DIR = '<empty writable work directory>'
build\native\taiyi-native.exe -Dconfig.dir=config -Denvironment=development
```

Native Image uses GraalVM Serial GC and has no JVM JIT warm-up. Runtime `-D` system properties, the `IGNITE_WORK_DIR` environment variable, and external `config/` files follow the same configuration rules. Because Native Image restricts dynamic reflection/class loading:

- Native runtime automatically uses the AviatorScript interpreter mode (no runtime bytecode class generation); `SCRIPT` condition rules execute through the interpreter.
- Native runtime enables only the Ignite Indexing/H2 SQL engine (no Calcite/Janino runtime class generation).
- `SQL` condition rules still rely on Apache Calcite `RexToLixTranslator`/Janino runtime expression compilation and are not supported in Native Image yet (rule synchronization fails after creation with a `RexToLixTranslator`/`BuiltInMethod` exception); use the JVM fat jar for `SQL`-condition rules.
- The HTTP connector + `MESSAGE_FORWARD` action rule flow is verified; other connectors (Kafka/MySQL/MQTT/etc.) still depend on connector-specific reflection/middleware and are not yet verified.
- On Windows the output directory also contains companion JDK DLLs required by `taiyi-native.exe`; keep them alongside the executable when distributing.

## Native Image Verification and Performance Comparison (2026-12-28)

### Short Cold-Burst Sample (Insufficient Warm-up)

Same machine and configuration comparison (Windows 11, standalone, Ignite persistence disabled, 96 B payload, 4 publishers, QoS1 10,000 + QoS2 5,000 messages; summaries in `build/broker-perf/perf-{jvm,native}-summary.json`; the JVM side only receives a very short warm-up, so throughput reflects cold-burst behavior rather than steady state):

| Metric | JVM JAR | GraalVM Native Image |
| --- | ---: | ---: |
| Artifact SHA-256 | `C5F41DD2...` | `47FE029D...` |
| Output size | ~265 MiB fat jar | 249.70 MiB executable |
| Startup to `/ready=UP` | 14.500 s | **1.031 s** |
| Idle Working Set | 674.7 MiB | **302.0 MiB** |
| Peak Working Set under load | 709.1 MiB | **335.2 MiB** |
| QoS1 10,000 throughput / p99 | 4,690.5 msg/s / 212.361 ms | **7,218.0 msg/s / 113.627 ms** |
| QoS2 5,000 throughput / p99 | 1,848.6 msg/s / 175.512 ms | **3,181.0 msg/s / 121.291 ms** |
| Duplicates / loss | 0 / 0 | 0 / 0 |

### Warmed Steady-State Comparison (~50 s Warm-up + 5-Round Medians)

Method: a Java raw-socket MQTT 3.1.1 benchmark client (4 publishers, 96 B payload, one subscriber); alternate QoS1/QoS2 warm-up for about 50 s, then alternate 5 steady-state rounds (20,000 QoS1 and 10,000 QoS2 messages per round) and report the median of the 5 rounds; summaries in `build/broker-perf/steady-{jvm,native}-summary.json`:

| Metric | JVM JAR | GraalVM Native Image |
| --- | ---: | ---: |
| Artifact SHA-256 | `C5F41DD2...` | `47FE029D...` |
| Startup to `/ready=UP` | 15.891 s | **1.031 s** |
| Idle Working Set | 671.0 MiB | **302.1 MiB** |
| Peak Working Set under load | 859.9 MiB | **366.7 MiB** |
| Median QoS1 steady throughput / p99 | **10,815.6 msg/s / 76.536 ms** | 7,903.7 msg/s / 80.936 ms |
| Median QoS2 steady throughput / p99 | **5,063.2 msg/s / 76.337 ms** | 3,516.1 msg/s / 82.549 ms |
| Total confirmed messages / duplicates / loss | 150,000 / 0 / 0 | 150,000 / 0 / 0 |

Five-round QoS1 throughput ranges: JVM 10,135.2–11,705.6 msg/s, Native 7,624.2–8,032.5 msg/s; QoS2 ranges: JVM 4,530.3–5,311.1 msg/s, Native 3,283.1–3,570.6 msg/s. After warm-up, JVM median steady-state throughput is higher than Native (about +37% for QoS1 and +44% for QoS2), with lower p50/p99 as well; Native still wins on startup (~15x faster) and idle/peak memory (~55%–57% lower). This matches the industry positioning of GraalVM Native Image: the main gains are startup and memory, while a fully warmed JVM C2 JIT can match or exceed Native steady-state throughput.

Additional verification on the same Native Image artifact:

- Standalone MQTT 3.1.1/5 smoke 17/17; REST API bootstrap/login, HTTP connector + `MESSAGE_FORWARD` action + `SCRIPT` rule creation, forwarding a matching payload to a local HTTP sink while not forwarding a non-matching payload.
- Two-node Ignite/Vert.x `sharding` cluster smoke 9/9: both `/ready` checks, `/api/cluster/nodes` discovery, sharding join completion, plus MQTT 3.1.1/5 cross-node QoS1 live delivery, persistent reconnect/offline replay on node A, and node B to node A delivery.
- `SQL` condition rules can be created but fail runtime synchronization compilation on Native, confirming the compatibility limitation above (the same case passes and forwards correctly on the JVM JAR).
- Build time was about 5 min 15 s (`-J-Xmx12g`, GraalVM 25.6.5.1, peak RSS 12.67 GiB).

These numbers are a relative comparison on one development machine and samples vary; they are not a production SLO. Other connectors, cluster failover/recovery, long-running restart/shutdown, and long-running operation still need target-platform validation.
