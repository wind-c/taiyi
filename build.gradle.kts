
import java.io.File
import org.gradle.api.tasks.testing.Test
import org.gradle.api.tasks.testing.logging.TestLogEvent.*
import org.jetbrains.kotlin.gradle.dsl.jvm.JvmTargetValidationMode.IGNORE
import org.jetbrains.kotlin.gradle.tasks.KotlinCompile
import org.jetbrains.kotlin.gradle.tasks.KotlinJvmCompile


plugins {
  application
  kotlin ("jvm") version "2.3.0"
  id("com.github.johnrengelman.shadow") version "8.1.1"
}

group = "com.wind"
version = "1.0.0-SNAPSHOT"

repositories {
  gradlePluginPortal()
  mavenCentral()
  maven { url = uri("https://maven.aliyun.com/repository/gradle-plugin") }
}

val vertxVersion = "5.2.1"
val igniteVersion = "2.18.0"
val camelVersion = "4.16.0"
val junitJupiterVersion = "5.10.2"

val launcherClassName = "com.wind.taiyi.Application"

application {
  mainClass.set(launcherClassName)
}

dependencies {
  // 1. Vert.x 官方 BOM：统一所有 Vert.x 组件版本
  implementation(platform("io.vertx:vertx-stack-depchain:$vertxVersion"))

  // 2. Vert.x 官方组件
  implementation("io.vertx:vertx-launcher-application")
  implementation("io.vertx:vertx-web-client")
  implementation("io.vertx:vertx-auth-jwt")
  implementation("io.vertx:vertx-web")
  implementation("io.vertx:vertx-micrometer-metrics")
  implementation("io.vertx:vertx-json-schema")
  implementation("io.vertx:vertx-shell")
  implementation("io.vertx:vertx-tcp-eventbus-bridge")
  implementation("io.vertx:vertx-mqtt")
  implementation("io.vertx:vertx-config")
  implementation("io.vertx:vertx-lang-kotlin-coroutines")
  implementation("io.vertx:vertx-lang-kotlin")
  implementation("io.vertx:vertx-config-yaml")
  implementation("io.vertx:vertx-ignite")

  // 3. Camel 组件
  implementation("org.apache.camel:camel-core:${camelVersion}")
  implementation("org.apache.camel:camel-vertx:${camelVersion}")
  implementation("org.apache.camel:camel-sql:${camelVersion}")
  implementation("org.apache.camel:camel-kafka:${camelVersion}")
  implementation("org.apache.camel:camel-spring-redis:${camelVersion}")
  implementation("org.apache.camel:camel-paho:${camelVersion}")
  implementation("org.apache.camel:camel-coap:${camelVersion}")
  implementation("org.apache.camel:camel-influxdb2:${camelVersion}")
  implementation("org.apache.camel:camel-spring-rabbitmq:${camelVersion}")
  implementation("org.apache.camel:camel-mongodb:${camelVersion}")
  implementation("org.apache.camel:camel-pulsar:${camelVersion}")
  implementation("org.apache.camel:camel-nats:${camelVersion}")
  implementation("org.apache.camel:camel-rocketmq:${camelVersion}")
  implementation("org.apache.camel:camel-http:${camelVersion}")
  implementation("org.apache.camel:camel-elasticsearch:${camelVersion}")
  implementation("org.apache.camel:camel-micrometer-prometheus:${camelVersion}")

  implementation("io.nats:jnats:2.17.1")
  implementation("org.apache.rocketmq:rocketmq-client:5.1.0")
  implementation("org.apache.rocketmq:rocketmq-acl:5.1.0")
  implementation("mysql:mysql-connector-java:8.0.33")
  implementation("org.postgresql:postgresql:42.6.0")
  implementation("com.zaxxer:HikariCP:5.1.0")  // HikariCP 连接池

  // 4. Apache Ignite
  implementation("org.apache.ignite:ignite-indexing:$igniteVersion")
  implementation("org.apache.ignite:ignite-calcite:$igniteVersion")
  implementation("org.apache.ignite:ignite-slf4j:$igniteVersion")

  // 5. 日志
  implementation("ch.qos.logback:logback-classic:1.5.13")

  // Password KDF must not depend on Camel/Pulsar's incidental transitive dependency.
  implementation("org.bouncycastle:bcprov-jdk18on:1.81.1")

  // 6. 序列化/反序列化
  implementation("org.apache.fory:fory-kotlin:0.13.0")

  // 7. JSQLParser - SQL解析器
  implementation("com.github.jsqlparser:jsqlparser:5.3")

  // 8. AviatorScript - 高性能脚本语言
  implementation("com.googlecode.aviator:aviator:5.4.3")

  // 9. LRU
  implementation("com.googlecode.concurrentlinkedhashmap:concurrentlinkedhashmap-lru:1.4.2")

  // 10. Observability
  implementation("io.micrometer:micrometer-core:1.11.0")
  implementation("io.micrometer:micrometer-registry-prometheus:1.11.0")
  implementation("io.opentelemetry:opentelemetry-api:1.31.0")
  implementation("io.opentelemetry:opentelemetry-sdk:1.31.0")
  implementation("io.opentelemetry:opentelemetry-exporter-otlp:1.31.0")
  implementation("io.opentelemetry:opentelemetry-context:1.31.0")
  implementation("io.vertx:vertx-opentelemetry")

  // 测试
  testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.10.2")
  testImplementation("io.vertx:vertx-junit5")
  testImplementation("org.junit.jupiter:junit-jupiter:$junitJupiterVersion")
  testImplementation("io.vertx:vertx-unit")
  testImplementation("org.mockito:mockito-inline:4.11.0")
  testImplementation("org.mockito.kotlin:mockito-kotlin:4.1.0")
  testImplementation("org.jetbrains.kotlin:kotlin-test-junit")
  testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.8.1")
  testImplementation("org.apache.kafka:kafka-clients:3.6.1")
  testImplementation("org.testcontainers:testcontainers:1.19.8")
  testImplementation("org.testcontainers:junit-jupiter:1.19.8")
  testImplementation("io.mockk:mockk:1.13.10")
  // MysqlConnectorTest 需要可用的内嵌数据库。不能用 H2：Ignite 2.18 依赖的
  // H2 1.4.197 在 getTransactionIsolation() 中执行已被移除的 CALL LOCK_MODE()，
  // 而升级到 1.4.200 又会让 Ignite 的 MULTI_THREADED=1 连接参数失效。
  // HSQLDB 与 Ignite 的 H2 无包冲突，HikariCP 可正常初始化连接池。
  testImplementation("org.hsqldb:hsqldb:2.7.2")
}

val compileKotlin: KotlinCompile by tasks
compileKotlin.compilerOptions.jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_21)

tasks.withType<KotlinJvmCompile>().configureEach {
  jvmTargetValidationMode.set(IGNORE)
}

 tasks.withType<Test> {
   // Development fixtures opt in explicitly; startup-policy tests override or clear this property.
   systemProperty("environment", "development")
   useJUnitPlatform()
   testLogging {
     showStandardStreams = false
   }
 }

tasks.jar {
  manifest {
    attributes["Main-Class"] = "com.wind.taiyi.Application"
  }
}

tasks.shadowJar {
  manifest {
    attributes["Main-Class"] = launcherClassName
    attributes["Implementation-Version"] = version
  }
  isZip64 = true
  exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA")
  // Unused SSH file-system provider from a transitive dependency otherwise forces
  // build-time Logback initialization during GraalVM Native Image analysis.
  exclude("META-INF/services/java.nio.file.spi.FileSystemProvider")
  mergeServiceFiles()
}

tasks.register<Exec>("nativeImage") {
  group = "build"
  description = "Builds a GraalVM Native Image executable from the shadow JAR"
  dependsOn(tasks.shadowJar)
  val isWindows = System.getProperty("os.name").startsWith("Windows", ignoreCase = true)
  val graalvmHome = System.getenv("GRAALVM_HOME")?.takeIf { it.isNotBlank() }
  val nativeImage = if (graalvmHome != null) {
    File(graalvmHome, "bin/" + if (isWindows) "native-image.cmd" else "native-image").absolutePath
  } else {
    if (isWindows) "native-image.cmd" else "native-image"
  }
  val output = layout.buildDirectory
    .file("native/taiyi-native" + if (isWindows) ".exe" else "")
    .get().asFile
  val shadowJar = tasks.named<org.gradle.jvm.tasks.Jar>("shadowJar")
  doFirst { output.parentFile.mkdirs() }
  val command = mutableListOf<String>()
  if (isWindows) command += listOf("cmd", "/c", nativeImage) else command += nativeImage
  command += listOf(
    "-J-Xmx12g",
    "-jar", shadowJar.get().archiveFile.get().asFile.absolutePath,
    "-o", output.absolutePath
  )
  commandLine(command)
}

tasks.test {
  // Recycle long regression workers to bound fixture/instrumentation accumulation.
  // This is a regression memory limit, not a production leak check.
  forkEvery = 10
  useJUnitPlatform {
    excludeTags("e2e", "cluster-e2e")
  }
  jvmArgs = listOf(
    "--add-opens", "java.base/java.io=ALL-UNNAMED",
    "--add-opens", "java.base/java.nio=ALL-UNNAMED",
    "--add-opens", "java.base/java.util=ALL-UNNAMED",
    "--add-opens", "java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens", "java.base/java.lang=ALL-UNNAMED",
    "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens", "java.sql/java.sql=ALL-UNNAMED",
    "--add-opens", "java.base/java.time=ALL-UNNAMED",
    "--add-opens", "java.base/java.math=ALL-UNNAMED",
    "-Djava.net.preferIPv4Stack=true",
    "-XX:MaxDirectMemorySize=1g",
    "-Xms512m",
    "-Xmx512m"
  )
}

tasks.register<Test>("e2eTest") {
  group = "verification"
  description = "Runs E2E tests (requires Docker Kafka/MySQL)"
  useJUnitPlatform {
    includeTags("e2e")
  }
  testClassesDirs = sourceSets.test.get().output.classesDirs
  classpath = sourceSets.test.get().runtimeClasspath
  jvmArgs = listOf(
    "--add-opens", "java.base/java.io=ALL-UNNAMED",
    "--add-opens", "java.base/java.nio=ALL-UNNAMED",
    "--add-opens", "java.base/java.util=ALL-UNNAMED",
    "--add-opens", "java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens", "java.base/java.lang=ALL-UNNAMED",
    "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens", "java.sql/java.sql=ALL-UNNAMED",
    "--add-opens", "java.base/java.time=ALL-UNNAMED",
    "--add-opens", "java.base/java.math=ALL-UNNAMED",
    "-Djava.net.preferIPv4Stack=true",
    "-XX:MaxDirectMemorySize=1g",
    "-Xms512m",
    "-Xmx512m"
  )
  testLogging {
    showStandardStreams = true
  }
}

tasks.register<Test>("clusterE2eTest") {
  group = "verification"
  description = "Runs cluster E2E tests (requires Docker)"
  useJUnitPlatform {
    includeTags("cluster-e2e")
  }
  testClassesDirs = sourceSets.test.get().output.classesDirs
  classpath = sourceSets.test.get().runtimeClasspath
  jvmArgs = listOf(
    "--add-opens", "java.base/java.io=ALL-UNNAMED",
    "--add-opens", "java.base/java.nio=ALL-UNNAMED",
    "--add-opens", "java.base/java.util=ALL-UNNAMED",
    "--add-opens", "java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens", "java.base/java.lang=ALL-UNNAMED",
    "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
    "-Djava.net.preferIPv4Stack=true",
    "-XX:MaxDirectMemorySize=1g",
    "-Xms512m",
    "-Xmx512m"
  )
  testLogging {
    showStandardStreams = true
  }
}

tasks.register<Test>("clusterTest") {
  group = "verification"
  description = "Runs cluster integration tests"
  useJUnitPlatform {
    includeTags("cluster")
  }
  testClassesDirs = sourceSets.test.get().output.classesDirs
  classpath = sourceSets.test.get().runtimeClasspath
  jvmArgs = listOf(
    "--add-opens", "java.base/java.io=ALL-UNNAMED",
    "--add-opens", "java.base/java.nio=ALL-UNNAMED",
    "--add-opens", "java.base/java.util=ALL-UNNAMED",
    "--add-opens", "java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens", "java.base/java.lang=ALL-UNNAMED",
    "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
    "-Djava.net.preferIPv4Stack=true",
    "-XX:MaxDirectMemorySize=1g",
    "-Xms512m",
    "-Xmx512m"
  )
  testLogging {
    showStandardStreams = true
  }
}
