package com.wind.taiyi.performance

import io.netty.handler.codec.mqtt.MqttQoS
import com.wind.taiyi.Application
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttClient
import io.vertx.mqtt.MqttClientOptions
import io.vertx.mqtt.messages.MqttSubAckMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.io.File

/**
 * 单机 MQTT QoS 0/1/2 投递准确性与性能测试。
 *
 * 覆盖：
 * - 准确性：三个 QoS 级别各自的消息投递数量、内容完整性、顺序
 * - 性能：各 QoS 级别的吞吐（msg/s）与端到端延迟
 */
@ExtendWith(VertxExtension::class)
class MqttQosPerformanceTest {

    private lateinit var vertx: Vertx
    private var deploymentId: String? = null
    private var ignite: org.apache.ignite.Ignite? = null
    private val workDir: java.io.File =
        java.nio.file.Files.createTempDirectory("taiyi-qos-perf").toFile()

    private val mqttPort = 18840

    @BeforeEach
    fun setUp(vertx: Vertx, testContext: VertxTestContext) {
        this.vertx = vertx
        testContext.completeNow()
    }

    @org.junit.jupiter.api.AfterEach
    fun tearDown() {
        runBlocking {
            deploymentId?.let { runCatching { vertx.undeploy(it).coAwait() } }
            deploymentId = null
            delay(1000)
            runCatching { ignite?.close() }
            ignite = null
            // Ignite 后台线程可能仍持有文件句柄，延迟清理并忽略失败
            delay(500)
            runCatching { workDir.deleteRecursively() }
        }
    }

    // ==================== 准确性测试 ====================

    @Test
    @DisplayName("QoS 0: 消息应完整投递且不丢失")
    fun `QoS 0 delivers all messages without loss`() = runBlocking {
        deployBroker()
        val (publisher, subscriber) = connectPair("qos0-pub", "qos0-sub")

        val expected = 100
        val received = ConcurrentHashMap<Int, String>()
        val count = AtomicInteger()

        subscriber.publishHandler { msg ->
            received[count.getAndIncrement()] = msg.payload().toString()
        }
        subscriber.subscribeAndAwaitAcknowledgement("qos0/test", 0)

        for (i in 0 until expected) {
            publisher.publish("qos0/test", Buffer.buffer("msg-$i"), MqttQoS.AT_MOST_ONCE, false, false).coAwait()
        }

        val deadline = System.currentTimeMillis() + 10_000
        while (count.get() < expected && System.currentTimeMillis() < deadline) {
            delay(100)
        }

        assertEquals(expected, count.get(), "QoS 0 应投递全部 $expected 条消息")
        for (i in 0 until expected) {
            assertEquals("msg-$i", received[i], "QoS 0 消息内容应完整且有序")
        }
    }

    @Test
    @DisplayName("QoS 1: 消息应完整投递且不丢失")
    fun `QoS 1 delivers all messages without loss`() = runBlocking {
        deployBroker()
        val (publisher, subscriber) = connectPair("qos1-pub", "qos1-sub")

        val expected = 100
        val received = ConcurrentHashMap<Int, String>()
        val count = AtomicInteger()

        subscriber.publishHandler { msg ->
            received[count.getAndIncrement()] = msg.payload().toString()
        }
        subscriber.subscribeAndAwaitAcknowledgement("qos1/test", 1)

        for (i in 0 until expected) {
            publisher.publish("qos1/test", Buffer.buffer("msg-$i"), MqttQoS.AT_LEAST_ONCE, false, false).coAwait()
        }

        val deadline = System.currentTimeMillis() + 10_000
        while (count.get() < expected && System.currentTimeMillis() < deadline) {
            delay(100)
        }

        assertEquals(expected, count.get(), "QoS 1 应投递全部 $expected 条消息")
        for (i in 0 until expected) {
            assertEquals("msg-$i", received[i], "QoS 1 消息内容应完整且有序")
        }
    }

    @Test
    @DisplayName("QoS 2: 消息应完整投递且不丢失")
    fun `QoS 2 delivers all messages without loss`() = runBlocking {
        deployBroker()
        val (publisher, subscriber) = connectPair("qos2-pub", "qos2-sub")

        val expected = 100
        val received = ConcurrentHashMap<Int, String>()
        val count = AtomicInteger()

        subscriber.publishHandler { msg ->
            received[count.getAndIncrement()] = msg.payload().toString()
        }
        subscriber.subscribeAndAwaitAcknowledgement("qos2/test", 2)

        for (i in 0 until expected) {
            publisher.publish("qos2/test", Buffer.buffer("msg-$i"), MqttQoS.EXACTLY_ONCE, false, false).coAwait()
        }

        val deadline = System.currentTimeMillis() + 15_000
        while (count.get() < expected && System.currentTimeMillis() < deadline) {
            delay(100)
        }

        assertEquals(expected, count.get(), "QoS 2 应投递全部 $expected 条消息")
        for (i in 0 until expected) {
            assertEquals("msg-$i", received[i], "QoS 2 消息内容应完整且有序")
        }
    }

    @Test
    @DisplayName("QoS 0/1/2 混合负载: 所有消息应完整投递")
    fun `mixed QoS levels deliver all messages`() = runBlocking {
        deployBroker()
        val (publisher, subscriber) = connectPair("mix-pub", "mix-sub")

        val perQos = 50
        val expected = perQos * 3
        val received = ConcurrentHashMap<Int, String>()
        val count = AtomicInteger()

        subscriber.publishHandler { msg ->
            received[count.getAndIncrement()] = msg.payload().toString()
        }
        subscriber.subscribeAndAwaitAcknowledgement("mix/test", 2)

        for (i in 0 until perQos) {
            publisher.publish("mix/test", Buffer.buffer("qos0-$i"), MqttQoS.AT_MOST_ONCE, false, false).coAwait()
            publisher.publish("mix/test", Buffer.buffer("qos1-$i"), MqttQoS.AT_LEAST_ONCE, false, false).coAwait()
            publisher.publish("mix/test", Buffer.buffer("qos2-$i"), MqttQoS.EXACTLY_ONCE, false, false).coAwait()
        }

        val deadline = System.currentTimeMillis() + 15_000
        while (count.get() < expected && System.currentTimeMillis() < deadline) {
            delay(100)
        }

        assertEquals(expected, count.get(), "混合 QoS 应投递全部 $expected 条消息")

        // 校验三种 QoS 的消息均已到达且内容正确
        for (i in 0 until perQos) {
            assertTrue(received.containsValue("qos0-$i"), "缺少 QoS 0 消息 qos0-$i")
            assertTrue(received.containsValue("qos1-$i"), "缺少 QoS 1 消息 qos1-$i")
            assertTrue(received.containsValue("qos2-$i"), "缺少 QoS 2 消息 qos2-$i")
        }
    }

    // ==================== 性能测试 ====================

    @Test
    @DisplayName("性能: 各 QoS 级别的吞吐与延迟")
    fun `measure throughput and latency for each QoS level`() = runBlocking {
        deployBroker()
        val (publisher, subscriber) = connectPair("perf-pub", "perf-sub")

        val messageCount = 500
        val payload = Buffer.buffer("x".repeat(256))

        val results = mutableListOf<PerfBenchmark.Result>()

        for (qos in listOf(MqttQoS.AT_MOST_ONCE, MqttQoS.AT_LEAST_ONCE, MqttQoS.EXACTLY_ONCE)) {
            val topic = "perf/${qos.value()}"
            val count = AtomicInteger()
            val latencies = ConcurrentHashMap<Int, Long>()

            subscriber.publishHandler { msg ->
                latencies[count.getAndIncrement()] = System.nanoTime()
            }
            subscriber.subscribeAndAwaitAcknowledgement(topic, qos.value())

            val start = System.nanoTime()
            for (i in 0 until messageCount) {
                publisher.publish(topic, payload, qos, false, false).coAwait()
            }
            val publishElapsed = System.nanoTime() - start

            // 等待全部消息到达
            val deadline = System.currentTimeMillis() + 20_000
            while (count.get() < messageCount && System.currentTimeMillis() < deadline) {
                delay(20)
            }

            assertEquals(
                messageCount, count.get(),
                "QoS ${qos.value()} 应投递全部 $messageCount 条消息（实际 ${count.get()}）"
            )

            val result = PerfBenchmark.Result(
                "MQTT QoS${qos.value()} 端到端吞吐",
                messageCount,
                publishElapsed
            )
            results.add(result)
            println("[PERF] $result")

            // 端到端延迟：最后一条消息从发布到接收的耗时
            val firstSent = start
            val lastReceived = latencies[messageCount - 1] ?: start
            val e2eMillis = (lastReceived - firstSent) / 1_000_000.0
            println(
                "[PERF] QoS${qos.value()} 端到端延迟(全部消息): " +
                    "${"%.1f".format(e2eMillis)}ms, 平均 ${"%.3f".format(e2eMillis * 1000 / messageCount)}us/条"
            )

            delay(500)
        }

        println(PerfBenchmark.summary(results))

        // 性能下限断言：三个 QoS 级别都应有可观的吞吐
        results.forEach {
            assertTrue(it.opsPerSecond > 100, "QoS 吞吐过低：${it.opsPerSecond} msg/s")
        }
    }

    @Test
    @DisplayName("性能: QoS 0 高并发发送吞吐")
    fun `measure QoS 0 high concurrency throughput`() = runBlocking {
        deployBroker()
        val (publisher, subscriber) = connectPair("hc-pub", "hc-sub")

        val messageCount = 2000
        val count = AtomicInteger()

        subscriber.publishHandler { count.getAndIncrement() }
        subscriber.subscribeAndAwaitAcknowledgement("hc/test", 0)

        val start = System.nanoTime()
        for (i in 0 until messageCount) {
            publisher.publish("hc/test", Buffer.buffer("m-$i"), MqttQoS.AT_MOST_ONCE, false, false).coAwait()
        }
        val elapsed = System.nanoTime() - start

        val deadline = System.currentTimeMillis() + 20_000
        while (count.get() < messageCount && System.currentTimeMillis() < deadline) {
            delay(20)
        }

        val result = PerfBenchmark.Result("MQTT QoS0 连续发送 2000 条", messageCount, elapsed)
        println("[PERF] $result")

        assertEquals(messageCount, count.get(), "高并发场景不应丢消息")
        assertTrue(result.opsPerSecond > 100, "吞吐过低：${result.opsPerSecond} msg/s")
    }

    // ==================== 辅助方法 ====================

    private suspend fun MqttClient.subscribeAndAwaitAcknowledgement(topic: String, qos: Int) {
        val acknowledgement = CompletableDeferred<MqttSubAckMessage>()
        subscribeCompletionHandler { acknowledgement.complete(it) }
        try {
            val packetId = subscribe(topic, qos).coAwait()
            val accepted = withTimeout(10_000) { acknowledgement.await() }
            assertEquals(packetId, accepted.messageId(), "SUBACK must belong to this subscription")
            assertEquals(listOf(qos), accepted.grantedQoSLevels(), "The broker must grant the requested QoS")
        } finally {
            subscribeCompletionHandler(null)
        }
    }

    private suspend fun deployBroker() {
        // 初始化 Application 全局状态（MainVerticle 依赖 clientManager / handlerRegistry / storageManager 等）
        val testConfig = createTestConfig()
        val taiyiConfig = com.wind.taiyi.config.TaiyiConfig.fromJson(testConfig)

        Application.isCluster = false
        Application.isSharding = false
        Application.nodeId = "qos-perf-test"
        Application.config = taiyiConfig
        Application.metricsCollector = null
        Application.handlerRegistry = com.wind.taiyi.chain.HandlerRegistry()
        Application.clientManager = com.wind.taiyi.common.ClientManager(taiyiConfig.mqtt)
        Application.shardKeyGenerator =
            com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator()

        // 启动内嵌 Ignite 提供真实 StorageManager（会话/订阅/飞行中消息均需落存储）
        val igniteCfg = com.wind.taiyi.storage.ignite.IgniteConfigurator
            .createConfiguration(taiyiConfig.igniteStandalone)
        val dataStorage = igniteCfg.dataStorageConfiguration
        dataStorage.storagePath = File(workDir, "db").absolutePath
        dataStorage.walPath = File(workDir, "wal").absolutePath
        dataStorage.walArchivePath = File(workDir, "wal-archive").absolutePath

        ignite = org.apache.ignite.Ignition.start(igniteCfg).apply {
            if (cluster().state() != org.apache.ignite.cluster.ClusterState.ACTIVE) {
                cluster().state(org.apache.ignite.cluster.ClusterState.ACTIVE)
            }
        }

        val storageManager = com.wind.taiyi.storage.ignite.IgniteStorageManager(
            ignite!!, taiyiConfig.igniteStandalone.cacheConfiguration
        )
        Application.storageManager = storageManager
        Application.subTreeManager = com.wind.taiyi.common.SubscriptionTreeManager(storageManager)

        val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(testConfig)
        deploymentId = vertx.deployVerticle(com.wind.taiyi.verticles.MainVerticle(), deploymentOptions).coAwait()
        delay(2000)
    }

    private suspend fun connectPair(pubId: String, subId: String): Pair<MqttClient, MqttClient> {
        // 提高 inflight 上限：Vert.x MQTT 客户端默认仅 10，QoS1/2 批量发送会触发
        // "Attempt to exceed the limit of 10 inflight messages"
        val publisher = MqttClient.create(vertx, MqttClientOptions()
            .setClientId(pubId)
            .setMaxInflightQueue(1000))
        val subscriber = MqttClient.create(vertx, MqttClientOptions()
            .setClientId(subId)
            .setMaxInflightQueue(1000))
        publisher.connect(mqttPort, "localhost").coAwait()
        subscriber.connect(mqttPort, "localhost").coAwait()
        return Pair(publisher, subscriber)
    }

    private fun createTestConfig(): JsonObject {
        return JsonObject().apply {
            put("vertx", JsonObject().apply {
                put("eventLoopPoolSize", 4)
                put("workerPoolSize", 10)
                put("storageType", "ignite")
                put("cluster", JsonObject().apply {
                    put("enabled", false)
                    put("nodeId", "qos-perf-test")
                    put("ha", false)
                    put("clusterManager", "ignite")
                    put("clusterMode", "full")
                })
                put("eventBus", JsonObject().apply {
                    put("host", "0.0.0.0")
                    put("port", 5701)
                })
            })
            put("verticles", JsonObject().apply {
                put("main", JsonObject().apply {
                    put("instances", 1)
                    put("workerPoolSize", 10)
                })
                put("connection", JsonObject().apply {
                    put("instances", 2)
                    put("workerPoolSize", 10)
                })
                put("remote", JsonObject().apply {
                    put("instances", 1)
                    put("workerPoolSize", 5)
                })
                put("api", JsonObject().apply {
                    put("instances", 1)
                    put("workerPoolSize", 5)
                })
                put("rules", JsonObject().apply {
                    put("instances", 1)
                    put("workerPoolSize", 5)
                })
            })
            put("mqtt", JsonObject().apply {
                put("tcp", JsonObject().apply {
                    put("port", mqttPort)
                    put("host", "0.0.0.0")
                })
                put("websocket", JsonObject().apply {
                    put("port", 18841)
                    put("host", "0.0.0.0")
                    put("path", "/mqtt")
                })
                put("maxMessageSize", 65536)
                put("keepAliveTimeout", 60)
                put("allowAnonymous", true)
                put("checkAuthorization", false)
                put("maxConnections", 2000)
            })
            put("api", JsonObject().apply {
                put("port", 18090)
                put("ssl", JsonObject().apply { put("enabled", false) })
                put("cors", JsonObject().apply {
                    put("enabled", true)
                    put("allowedOrigins", io.vertx.core.json.JsonArray().add("*"))
                })
                put("jwt", JsonObject().apply {
                    put("secret", "qos-perf-test-secret-key-0123456789")
                    put("expirationTime", 3600000)
                })
                put("rateLimit", JsonObject().apply { put("enabled", false) })
            })
            put("metrics", JsonObject().apply {
                put("enabled", false)
                put("port", 9090)
            })
            put("tracing", JsonObject().apply { put("enabled", false) })
            put("igniteStandalone", JsonObject().apply {
                put("instanceName", "taiyi-qos-perf-ignite")
                put("clientMode", false)
                put("peerClassLoadingEnabled", false)
                put("metricsLogFrequency", 0)
                put("authenticationEnabled", false)
                put("dataStorageConfiguration", JsonObject().apply {
                    put("defaultDataRegionConfiguration", JsonObject().apply {
                        put("name", "default")
                        put("initialSize", 67108864)
                        put("maxSize", 268435456)
                        put("persistenceEnabled", true)
                        put("metricsEnabled", false)
                    })
                })
                put("cacheConfiguration", JsonObject().apply {
                    put("clients", JsonObject().apply {
                        put("name", "CLIENTS")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "TRANSACTIONAL")
                    })
                    put("sessions", JsonObject().apply {
                        put("name", "SESSIONS")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "TRANSACTIONAL")
                    })
                    put("subscriptions", JsonObject().apply {
                        put("name", "SUBSCRIPTIONS")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "TRANSACTIONAL")
                    })
                    put("retainedMessages", JsonObject().apply {
                        put("name", "RETAINED_MESSAGES")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 1)
                        put("atomicityMode", "TRANSACTIONAL")
                        put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("inflightMessages", JsonObject().apply {
                        put("name", "INFLIGHT_MESSAGES")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "ATOMIC")
                    })
                    put("loginAuth", JsonObject().apply {
                        put("name", "LOGIN_AUTH")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "ATOMIC")
                    })
                    put("publishAcl", JsonObject().apply {
                        put("name", "PUBLISH_ACL")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "TRANSACTIONAL")
                        put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("subscribeAcl", JsonObject().apply {
                        put("name", "SUBSCRIBE_ACL")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "TRANSACTIONAL")
                        put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("rules", JsonObject().apply {
                        put("name", "RULES")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "TRANSACTIONAL")
                        put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("actionConfigs", JsonObject().apply {
                        put("name", "ACTION_CONFIGS")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "TRANSACTIONAL")
                        put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("connectorConfigs", JsonObject().apply {
                        put("name", "CONNECTOR_CONFIGS")
                        put("cacheMode", "PARTITIONED")
                        put("backups", 0)
                        put("atomicityMode", "TRANSACTIONAL")
                        put("writeSynchronizationMode", "FULL_SYNC")
                    })
                })
            })
        }
    }
}

