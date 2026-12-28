package com.wind.taiyi.performance

import io.netty.handler.codec.mqtt.MqttQoS
import com.wind.taiyi.Application
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.InboundQos2Receipt
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.PublicationCapacityExceededException
import com.wind.taiyi.storage.ReleasedPublication
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.StorageManager
import io.vertx.core.Future
import io.vertx.core.Promise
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
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import java.io.File
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/**
 * 单机 MQTT QoS 0/1/2 吞吐压测（多客户端并发 + 流水线发送）。
 *
 * 方法学要点（修正此前"串行逐条 await"只能测出 RTT 延迟的缺陷）：
 * 1. 多个并发发布客户端，各自维持一个滑动窗口（windowSize）个在途消息，
 *    不逐条等待响应 —— 真实压测的流水线语义
 * 2. QoS 0/1 保持 socket write/PUBACK 窗口；QoS 2 同时等待 PUBCOMP 与对应订阅端送达。
 * 3. 订阅端同步消费，避免因 TCP 反压把瓶颈错误地归到发布侧
 */
@ExtendWith(VertxExtension::class)
class MqttQosThroughputTest {

    private lateinit var vertx: Vertx
    private var deploymentId: String? = null
    private var ignite: org.apache.ignite.Ignite? = null
    private val workDir: File =
        java.nio.file.Files.createTempDirectory("taiyi-qos-tp").toFile()

    private val mqttPort = 18840
    private val publicationCounts = ConcurrentHashMap<String, PublicationCounts>()
    private val diagnosticStage = AtomicReference<DiagnosticStage?>()

    // Counts successful public calls; retries can observe the same durable exchange again.
    private class PublicationCounts {
        val receiveAttempts = AtomicLong()
        val receiveSucceeded = AtomicLong()
        val releaseSucceeded = AtomicLong()
        val completeSucceeded = AtomicLong()
        val quotaRejected = AtomicLong()
        val firstQuotaRejection = AtomicReference<QuotaRejection?>()
    }

    private data class QuotaRejection(val cause: PublicationCapacityExceededException, val snapshot: String)
    private data class DiagnosticStage(val name: String, val received: AtomicLong, val initiallyReceived: Long)

    private class Qos2DeliveryWindow(val publisherIndex: Int) {
        val pending = ConcurrentHashMap<Int, Promise<Void>>()
        val accepted = AtomicLong()
        val delivered = AtomicLong()

        fun failPending(cause: Throwable) {
            pending.forEach { (packetId, delivery) ->
                if (pending.remove(packetId, delivery)) delivery.tryFail(cause)
            }
        }
    }

    private fun observeDelivery(payload: Buffer, windows: List<Qos2DeliveryWindow>) {
        if (payload.length() != 128 || payload.getInt(0) != QOS2_DELIVERY_MAGIC) return
        val publisherIndex = payload.getInt(4)
        val packetId = payload.getInt(8)
        val window = windows.getOrNull(publisherIndex - 1) ?: return
        val delivery = window.pending.remove(packetId) ?: return
        window.delivered.incrementAndGet()
        delivery.tryComplete()
    }

    private fun deliveryCounts(windows: List<Qos2DeliveryWindow>): String =
        "PUBCOMP accepted=${windows.sumOf { it.accepted.get() }}, " +
            "unique subscriber delivered=${windows.sumOf { it.delivered.get() }}"

    private fun publicationDiagnostic(clientId: String): String {
        val stage = diagnosticStage.get()
        val counts = publicationCounts[clientId]
        val received = stage?.received?.get()
        val stageReceived = stage?.let { received?.minus(it.initiallyReceived) }
        return "stage=${stage?.name}, client=$clientId, " +
            "subscriberReceived=$received, stageReceived=$stageReceived, " +
            "receiveAttempts=${counts?.receiveAttempts?.get() ?: 0}, " +
            "receiveSucceeded=${counts?.receiveSucceeded?.get() ?: 0}, " +
            "releaseSucceeded=${counts?.releaseSucceeded?.get() ?: 0}, " +
            "completeSucceeded=${counts?.completeSucceeded?.get() ?: 0}, " +
            "quotaRejected=${counts?.quotaRejected?.get() ?: 0}, " +
            "firstQuotaRejection=${counts?.firstQuotaRejection?.get()?.snapshot}"
    }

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
            delay(500)
            runCatching { workDir.deleteRecursively() }
        }
    }

    @Test
    @DisplayName("吞吐: QoS 0/1/2 多客户端并发流水线发送")
    fun `measure concurrent pipelined throughput for each QoS level`() = runBlocking {
        deployBroker()
        // First-run JIT and connection setup dominate short benchmark rounds. Warm all
        // three protocol paths before recording steady-state numbers.
        warmUpQosPaths()

        val publisherCount = 20
        val messagesPerPublisher = 5_000
        val windowSize = 200  // 每发布端在途窗口；总在途 = windowSize x publisherCount
        val payload = Buffer.buffer("x".repeat(128))

        val results = mutableListOf<PerfBenchmark.Result>()

        for (qos in listOf(MqttQoS.AT_MOST_ONCE, MqttQoS.AT_LEAST_ONCE, MqttQoS.EXACTLY_ONCE)) {
            val topic = "tp/${qos.value()}"
            val received = AtomicLong()
            val measurementTimeoutMs = if (qos == MqttQoS.EXACTLY_ONCE) 180_000L else 120_000L
            val deliveryWindows = if (qos == MqttQoS.EXACTLY_ONCE) {
                (1..publisherCount).map { Qos2DeliveryWindow(it) }
            } else emptyList()
            diagnosticStage.set(DiagnosticStage("measurement QoS${qos.value()}", received, 0))

            // 订阅端：单订阅者，全量消费，避免反压干扰发布侧测量
            val subscriber = createClient("tp-sub-${qos.value()}")
            subscriber.connect(mqttPort, "localhost").coAwait()
            subscriber.publishHandler {
                received.incrementAndGet()
                if (it.topicName() == topic && deliveryWindows.isNotEmpty()) observeDelivery(it.payload(), deliveryWindows)
            }
            subscriber.subscribeAndAwaitAcknowledgement(topic, qos.value())

            val publishers = (1..publisherCount).map { i ->
                createClient("tp-pub-${qos.value()}-$i").also { it.connect(mqttPort, "localhost").coAwait() }
            }

            val totalMessages = publisherCount * messagesPerPublisher
            val start = System.nanoTime()

            // 并发流水线发送：每个发布者维持 windowSize 个在途消息
            withTimeout(measurementTimeoutMs) {
                publishers.mapIndexed { index, client ->
                    async {
                        publishWindowed(client, topic, payload, qos, messagesPerPublisher, windowSize,
                            deliveryWindows.getOrNull(index))
                    }
                }.awaitAll()
            }

            val publishElapsed = System.nanoTime() - start

            // 保留原始接收计数的收尾检查。QoS 2 窗口已等待每个关联 payload，
            // QoS 0/1 仍通过既有静默期与硬截止时间检查订阅端实收。
            var lastCount = -1L
            var stableRounds = 0
            val hardDeadline = System.currentTimeMillis() + measurementTimeoutMs
            while (System.currentTimeMillis() < hardDeadline) {
                delay(500)
                val cur = received.get()
                if (cur >= totalMessages) break
                if (cur == lastCount) {
                    stableRounds++
                    if (stableRounds >= 20) break  // 连续 10 秒无新增，视为收尾完成
                } else {
                    stableRounds = 0
                    lastCount = cur
                }
            }

            val totalElapsed = System.nanoTime() - start
            val result = PerfBenchmark.Result(
                if (qos == MqttQoS.EXACTLY_ONCE) "MQTT QoS2 接纳并送达吞吐 (${publisherCount}发布端)"
                else "MQTT QoS${qos.value()} 并发流水线吞吐 (${publisherCount}发布端)",
                totalMessages,
                publishElapsed
            )
            results.add(result)
            println("[PERF] $result")
            println(
                "[PERF] QoS${qos.value()} 端到端: 发送 ${totalMessages} 条 / " +
                    "${totalElapsed / 1_000_000.0}ms, 订阅端实收 ${received.get()}"
            )
            if (deliveryWindows.isNotEmpty()) {
                println("[PERF] QoS2 ${deliveryCounts(deliveryWindows)}, raw subscriber received=${received.get()}")
            }

            // 准确性
            // QoS 0/1 严格断言：一条都不能少。
            // QoS 2 保留原始实收下限；每个带标识的 payload 另由窗口等待实际送达。
            val minExpected = if (qos == MqttQoS.EXACTLY_ONCE) {
                (totalMessages * 0.9999).toLong()
            } else {
                totalMessages.toLong()
            }
            assertTrue(
                received.get() >= minExpected,
                "QoS ${qos.value()} 并发场景应收 >= $minExpected 条（实收 ${received.get()}/$totalMessages）"
            )

            publishers.forEach { runCatching { it.disconnect().coAwait() } }
            subscriber.disconnect().coAwait()
            delay(300)
        }

        println(PerfBenchmark.summary(results))
    }

    @Test
    @DisplayName("吞吐: QoS 0 单发布端流水线（排除客户端连接开销）")
    fun `measure single publisher pipelined throughput`() = runBlocking {
        deployBroker()

        val topic = "tp/single"
        val messages = 20_000
        val windowSize = 1000
        val payload = Buffer.buffer("x".repeat(128))

        val received = AtomicLong()
        diagnosticStage.set(DiagnosticStage("single publisher QoS0", received, 0))
        val subscriber = createClient("tp-single-sub")
        subscriber.connect(mqttPort, "localhost").coAwait()
        subscriber.publishHandler { received.incrementAndGet() }
        subscriber.subscribeAndAwaitAcknowledgement(topic, 0)

        val publisher = createClient("tp-single-pub")
        publisher.connect(mqttPort, "localhost").coAwait()

        val start = System.nanoTime()
        publishWindowed(publisher, topic, payload, MqttQoS.AT_MOST_ONCE, messages, windowSize)
        val elapsed = System.nanoTime() - start

        val deadline = System.currentTimeMillis() + 60_000
        while (received.get() < messages && System.currentTimeMillis() < deadline) {
            delay(20)
        }

        val result = PerfBenchmark.Result("MQTT QoS0 单端流水线 (window=1000)", messages, elapsed)
        println("[PERF] $result")
        println("[PERF] 订阅端实收 ${received.get()}/$messages")

        assertEquals(messages.toLong(), received.get(), "单端流水线应收全部 $messages 条")
    }

    // ==================== 辅助方法 ====================

    private suspend fun warmUpQosPaths() {
        val topic = "tp/warmup"
        val payload = Buffer.buffer("x".repeat(128))
        val received = AtomicLong()
        val deliveryWindows = listOf(Qos2DeliveryWindow(1))
        val subscriber = createClient("tp-warmup-sub")
        subscriber.connect(mqttPort, "localhost").coAwait()
        subscriber.publishHandler {
            received.incrementAndGet()
            if (it.topicName() == topic) observeDelivery(it.payload(), deliveryWindows)
        }
        subscriber.subscribeAndAwaitAcknowledgement(topic, 2)

        val publishers = mutableListOf<MqttClient>()
        try {
            withTimeout(120_000) {
                for (qos in listOf(MqttQoS.AT_MOST_ONCE, MqttQoS.AT_LEAST_ONCE, MqttQoS.EXACTLY_ONCE)) {
                    diagnosticStage.set(DiagnosticStage("warmup QoS${qos.value()}", received, received.get()))
                    val publisher = createClient("tp-warmup-pub-${qos.value()}")
                    publishers.add(publisher)
                    publisher.connect(mqttPort, "localhost").coAwait()
                    publishWindowed(publisher, topic, payload, qos, 5_000, 200,
                        deliveryWindows.single().takeIf { qos == MqttQoS.EXACTLY_ONCE })
                }
            }

            val deadline = System.currentTimeMillis() + 10_000
            while (received.get() < 15_000 && System.currentTimeMillis() < deadline) {
                delay(20)
            }
            assertEquals(15_000L, received.get(), "Warm-up must finish all three QoS delivery paths")
            println("[PERF] QoS warm-up received ${received.get()}/15000")
            println("[PERF] Warmup QoS2 ${deliveryCounts(deliveryWindows)}, raw subscriber received=${received.get()}")
        } finally {
            publishers.forEach { runCatching { it.disconnect().coAwait() } }
            runCatching { subscriber.disconnect().coAwait() }
        }
    }

    private suspend fun publishWindowed(
        client: MqttClient,
        topic: String,
        payload: Buffer,
        qos: MqttQoS,
        messageCount: Int,
        windowSize: Int,
        deliveryWindow: Qos2DeliveryWindow? = null
    ) {
        // Each benchmark publisher sends fewer than 65536 messages. Never reuse an
        // identifier on this connection, so a late ACK cannot complete a new exchange.
        require(messageCount in 1..65_535)
        require(windowSize > 0)
        require(deliveryWindow == null || (qos == MqttQoS.EXACTLY_ONCE && payload.length() == 128))
        val acknowledgements = ConcurrentHashMap<Int, Promise<Void>>()
        val failure = AtomicReference<Throwable?>()
        val publishAttempts = AtomicLong()

        fun failAll(cause: Throwable) {
            if (failure.compareAndSet(null, cause)) {
                val quotaCause = publicationCounts[client.clientId()]?.firstQuotaRejection?.get()?.cause
                val diagnostic = IllegalStateException(
                    "${cause.message}; publishAttempts=${publishAttempts.get()}/$messageCount, " +
                        "awaitingAcknowledgement=${acknowledgements.size}, " +
                        "pubcompAccepted=${deliveryWindow?.accepted?.get()}, " +
                        "uniqueSubscriberDelivered=${deliveryWindow?.delivered?.get()}, " +
                        "awaitingDelivery=${deliveryWindow?.pending?.size}, ${publicationDiagnostic(client.clientId())}",
                    quotaCause?.takeUnless { it === cause }
                )
                cause.addSuppressed(diagnostic)
                println("[PERF-DIAGNOSTIC] ${diagnostic.message}")
            }
            acknowledgements.forEach { (packetId, acknowledgement) ->
                if (acknowledgements.remove(packetId, acknowledgement)) {
                    acknowledgement.tryFail(cause)
                }
            }
            deliveryWindow?.failPending(cause)
        }

        // In Vert.x publish() completes at the socket write. This callback instead
        // observes PUBACK for QoS 1 and PUBCOMP for QoS 2, including an ACK that arrives
        // before the publisher coroutine resumes from the write Future.
        client.publishCompletionHandler { packetId ->
            acknowledgements.remove(packetId)?.let {
                deliveryWindow?.accepted?.incrementAndGet()
                it.tryComplete()
            }
        }
        client.publishCompletionExpirationHandler { packetId ->
            failAll(IllegalStateException("Publish acknowledgement expired for packet $packetId"))
        }
        client.exceptionHandler { failAll(it) }
        client.closeHandler { failAll(IllegalStateException("Publisher closed before its window drained")) }

        fun publish(packetId: Int): Future<Int> {
            publishAttempts.incrementAndGet()
            failure.get()?.let { return Future.failedFuture(it) }
            if (qos == MqttQoS.AT_MOST_ONCE) {
                return client.publish(topic, payload, qos, false, false).onFailure { failAll(it) }
            }

            val acknowledgement = Promise.promise<Void>()
            check(acknowledgements.putIfAbsent(packetId, acknowledgement) == null)
            val delivery = deliveryWindow?.let {
                Promise.promise<Void>().also { promise -> check(it.pending.putIfAbsent(packetId, promise) == null) }
            }
            failure.get()?.let {
                acknowledgement.tryFail(it)
                delivery?.tryFail(it)
            }
            // Register both waiters before writing; either callback can precede the write Future.
            val wirePayload = if (deliveryWindow == null) payload else payload.copy()
                .setInt(0, QOS2_DELIVERY_MAGIC).setInt(4, deliveryWindow.publisherIndex).setInt(8, packetId)
            val accepted = client.publish(packetId, topic, wirePayload, qos, false, false)
                .onFailure { failAll(it) }
                .compose { writtenPacketId -> acknowledgement.future().map(writtenPacketId) }
            return if (delivery == null) accepted else Future.all(accepted, delivery.future()).map(packetId)
        }

        try {
            val pending = kotlin.collections.ArrayDeque<Future<Int>>()
            var sent = 0
            while (sent < messageCount) {
                while (pending.size < windowSize && sent < messageCount) {
                    pending.addLast(publish(++sent))
                }
                pending.removeFirst().coAwait()
            }
            while (pending.isNotEmpty()) {
                pending.removeFirst().coAwait()
            }
            failure.get()?.let { throw it }
        } catch (cause: Throwable) {
            failAll(cause)
            throw cause
        } finally {
            deliveryWindow?.failPending(failure.get() ?: IllegalStateException("Publisher delivery window closed"))
            client.publishCompletionHandler(null)
            client.publishCompletionExpirationHandler(null)
            client.exceptionHandler(null)
            client.closeHandler(null)
        }
    }

    private fun createClient(clientId: String): MqttClient =
        MqttClient.create(vertx, MqttClientOptions().apply {
            setClientId(clientId)
            setAutoKeepAlive(true)
            setMaxInflightQueue(500000)
        })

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
        val testConfig = createTestConfig()
        val taiyiConfig = com.wind.taiyi.config.TaiyiConfig.fromJson(testConfig)

        Application.isCluster = false
        Application.isSharding = false
        Application.nodeId = "qos-tp-test"
        Application.config = taiyiConfig
        Application.metricsCollector = null
        Application.handlerRegistry = com.wind.taiyi.chain.HandlerRegistry()
        Application.clientManager = com.wind.taiyi.common.ClientManager(taiyiConfig.mqtt)
        Application.shardKeyGenerator =
            com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator()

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
        val owned = storageManager.ownedSessionStorage
        val observed = object : OwnedSessionStorage by owned {
            override fun receiveInboundQos2(owner: SessionOwner, packetId: Int, publication: JsonPublishMessage,
                extensions: PublicationExtensions, receivedAtMillis: Long?): InboundQos2Receipt {
                val counts = publicationCounts.computeIfAbsent(owner.clientId) { PublicationCounts() }
                val attempt = counts.receiveAttempts.incrementAndGet()
                return try {
                    owned.receiveInboundQos2(owner, packetId, publication, extensions, receivedAtMillis)
                        .also { counts.receiveSucceeded.incrementAndGet() }
                } catch (cause: PublicationCapacityExceededException) {
                    counts.quotaRejected.incrementAndGet()
                    val rejection = QuotaRejection(cause,
                        "packetId=$packetId, receiveAttempt=$attempt, reason=${cause.message}, ${publicationDiagnostic(owner.clientId)}")
                    if (counts.firstQuotaRejection.compareAndSet(null, rejection)) {
                        println("[PERF-DIAGNOSTIC] First publication quota rejection: ${rejection.snapshot}")
                    }
                    throw cause
                }
            }

            override fun releaseInboundQos2(owner: SessionOwner, packetId: Int,
                expectedExchangeId: UUID?): ReleasedPublication? =
                owned.releaseInboundQos2(owner, packetId, expectedExchangeId).also {
                    if (it != null) publicationCounts.computeIfAbsent(owner.clientId) { PublicationCounts() }
                        .releaseSucceeded.incrementAndGet()
                }

            override fun completePublication(publication: DurablePublication, completedAtMillis: Long): Boolean =
                owned.completePublication(publication, completedAtMillis).also {
                    if (it) publicationCounts.computeIfAbsent(publication.sourceOwner.clientId) { PublicationCounts() }
                        .completeSucceeded.incrementAndGet()
                }
        }
        val fixtureStorageManager = object : StorageManager by storageManager {
            override val ownedSessionStorage: OwnedSessionStorage = observed
        }
        Application.storageManager = fixtureStorageManager
        Application.subTreeManager = com.wind.taiyi.common.SubscriptionTreeManager(fixtureStorageManager)

        val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(testConfig)
        deploymentId = vertx.deployVerticle(com.wind.taiyi.verticles.MainVerticle(), deploymentOptions).coAwait()
        delay(2000)
    }

    private fun createTestConfig(): JsonObject {
        return JsonObject().apply {
            put("vertx", JsonObject().apply {
                put("eventLoopPoolSize", 4)
                put("workerPoolSize", 10)
                put("storageType", "ignite")
                put("cluster", JsonObject().apply {
                    put("enabled", false)
                    put("nodeId", "qos-tp-test")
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
                put("main", JsonObject().apply { put("instances", 1); put("workerPoolSize", 10) })
                put("connection", JsonObject().apply { put("instances", 4); put("workerPoolSize", 10) })
                put("remote", JsonObject().apply { put("instances", 1); put("workerPoolSize", 5) })
                put("api", JsonObject().apply { put("instances", 1); put("workerPoolSize", 5) })
                put("rules", JsonObject().apply { put("instances", 1); put("workerPoolSize", 5) })
            })
            put("mqtt", JsonObject().apply {
                put("tcp", JsonObject().apply { put("port", mqttPort); put("host", "0.0.0.0") })
                put("websocket", JsonObject().apply {
                    put("port", 18841); put("host", "0.0.0.0"); put("path", "/mqtt")
                })
                put("maxMessageSize", 65536)
                put("keepAliveTimeout", 60)
                put("allowAnonymous", true)
                put("checkAuthorization", false)
                put("maxConnections", 5000)
            })
            put("api", JsonObject().apply {
                put("port", 18090)
                put("ssl", JsonObject().apply { put("enabled", false) })
                put("jwt", JsonObject().apply {
                    put("secret", "qos-tp-test-secret-key-0123456789")
                    put("expirationTime", 3600000)
                })
                put("rateLimit", JsonObject().apply { put("enabled", false) })
            })
            put("metrics", JsonObject().apply { put("enabled", false); put("port", 9090) })
            put("tracing", JsonObject().apply { put("enabled", false) })
            put("igniteStandalone", JsonObject().apply {
                put("instanceName", "taiyi-qos-tp-ignite")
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
                        put("name", "CLIENTS"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "TRANSACTIONAL")
                    })
                    put("sessions", JsonObject().apply {
                        put("name", "SESSIONS"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "TRANSACTIONAL")
                    })
                    put("subscriptions", JsonObject().apply {
                        put("name", "SUBSCRIPTIONS"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "TRANSACTIONAL")
                    })
                    put("retainedMessages", JsonObject().apply {
                        put("name", "RETAINED_MESSAGES"); put("cacheMode", "PARTITIONED")
                        put("backups", 1); put("atomicityMode", "TRANSACTIONAL")
                        put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("inflightMessages", JsonObject().apply {
                        put("name", "INFLIGHT_MESSAGES"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "ATOMIC")
                    })
                    put("loginAuth", JsonObject().apply {
                        put("name", "LOGIN_AUTH"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "ATOMIC")
                    })
                    put("publishAcl", JsonObject().apply {
                        put("name", "PUBLISH_ACL"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "TRANSACTIONAL"); put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("subscribeAcl", JsonObject().apply {
                        put("name", "SUBSCRIBE_ACL"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "TRANSACTIONAL"); put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("rules", JsonObject().apply {
                        put("name", "RULES"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "TRANSACTIONAL"); put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("actionConfigs", JsonObject().apply {
                        put("name", "ACTION_CONFIGS"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "TRANSACTIONAL"); put("writeSynchronizationMode", "FULL_SYNC")
                    })
                    put("connectorConfigs", JsonObject().apply {
                        put("name", "CONNECTOR_CONFIGS"); put("cacheMode", "PARTITIONED")
                        put("backups", 0); put("atomicityMode", "TRANSACTIONAL"); put("writeSynchronizationMode", "FULL_SYNC")
                    })
                })
            })
        }
    }

    private companion object {
        const val QOS2_DELIVERY_MAGIC = 0x54414959
    }
}









