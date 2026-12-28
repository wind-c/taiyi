package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.support.TlsTestCertificates
import com.wind.taiyi.utils.awaitStorageOperation
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import io.mockk.every
import io.mockk.mockk
import io.mockk.mockkObject
import io.mockk.unmockkObject
import io.vertx.core.Future
import io.vertx.core.Handler
import io.vertx.core.Verticle
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryContext
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.core.net.NetClient
import io.vertx.core.net.NetSocket
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.net.BindException
import java.net.ConnectException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.SocketTimeoutException
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean

class ConnectionStartupOrderTest {
    @TempDir
    lateinit var directory: Path

    // WS TLS 准备尚未完成时，已开放的 TCP 入口必须能查询客户端状态。
    @Test
    fun `a listening TCP endpoint already has its client status consumer while WebSocket TLS is pending`() = runBlocking {
        withBroker {
            holdWorker()
            val deployment = beginDeployment(ConnectionVerticle())
            val probe = vertx.createNetClient()
            try {
                val socket = awaitTcpListening(probe)
                try {
                    assertFalse(deployment.isComplete, "WebSocket TLS must still be waiting for the occupied worker")
                    assertFalse(workerFinished.get())
                    val status = runCatching {
                        vertx.eventBus().request<JsonObject>(EventBusAddress.clientStatusAddr(NODE_ID),
                            "not-connected", DeliveryOptions().setSendTimeout(1_000)).coAwait().body()
                    }
                    status.exceptionOrNull()?.let { failure ->
                        // Only the missing consumer is a valid behavioral Red; fixture
                        // errors or a timeout must not stand in for startup ordering.
                        if (failure !is ReplyException || failure.failureType() != ReplyFailure.NO_HANDLERS) throw failure
                    }

                    assertTrue(status.isSuccess,
                        "A listening MQTT endpoint must have its client status consumer ready")
                    assertEquals("not-connected", status.getOrThrow().getString("clientId"))
                    assertEquals(false, status.getOrThrow().getBoolean("online"))
                } finally {
                    socket.close().coAwait()
                }
                releaseWorker()
                val id = withTimeout(10_000) { deployment.coAwait() }
                assertTrue(workerFinished.get())
                assertTrue(id in vertx.deploymentIDs(), "Both listeners must finish deploying after TLS preparation resumes")
            } finally {
                probe.close().coAwait()
            }
        }
    }

    // WS TLS 准备尚未完成时，踢除不存在的客户端应收到明确的业务响应。
    @Test
    fun `a listening TCP endpoint already has its client kick consumer while WebSocket TLS is pending`() = runBlocking {
        withBroker {
            whileWebSocketTlsIsPending {
                assertMissingClientKick()
            }
        }
    }

    // WS TLS 准备尚未完成时，本部署必须已能接收 ACL 缓存失效通知。
    @Test
    fun `a listening TCP endpoint already receives ACL invalidation while WebSocket TLS is pending`() = runBlocking {
        withBroker {
            AclDeliveries(vertx).use { deliveries ->
                val token = UUID.randomUUID().toString()
                val deployment = whileWebSocketTlsIsPending {
                    deliveries.publishAndAwait(token, 1)
                }

                assertEquals(listOf(deployment), deliveries.receivers(token),
                    "The actual Connection consumer must receive ACL invalidation before WebSocket TLS finishes")
            }
        }
    }

    // 监听启动失败后，应释放本部署的消费者及端口，并允许重新部署。
    @ParameterizedTest(name = "{0} releases all Connection consumers and allows redeployment")
    @ValueSource(strings = ["tcp-bind-conflict", "websocket-tls-material", "websocket-bind-conflict"])
    fun `failed listener startup rolls back consumers and opened ports before a new instance starts`(condition: String) = runBlocking {
        withBroker {
            val invalidConfig = if (condition == "websocket-tls-material") {
                val certificateOnly = runInterruptible(Dispatchers.IO) { certificates.certificateOnlyServerStore() }
                config.copy(mqtt = config.mqtt.copy(websocket = config.mqtt.websocket.copy(
                    ssl = config.mqtt.websocket.ssl.copy(keyStore = certificateOnly.toString()))))
            } else config

            // Own the conflict socket before entering cancellable IO, and keep it
            // bound until rollback and the unaffected port have been checked.
            ServerSocket().use { conflict ->
                val conflictPort = when (condition) {
                    "tcp-bind-conflict" -> tcpPort
                    "websocket-bind-conflict" -> websocketPort
                    else -> null
                }
                if (conflictPort != null) {
                    runInterruptible(Dispatchers.IO) { conflict.bind(InetSocketAddress("127.0.0.1", conflictPort)) }
                }

                if (condition != "tcp-bind-conflict") holdWorker()
                val deploying = beginConnection(invalidConfig)
                if (condition != "tcp-bind-conflict") {
                    val probe = vertx.createNetClient()
                    try {
                        val socket = awaitTcpListening(probe)
                        try {
                            assertFalse(deploying.isComplete,
                                "The real TCP listener must be open before the later WebSocket failure")
                            assertFalse(workerFinished.get())
                        } finally {
                            socket.close().coAwait()
                        }
                    } finally {
                        probe.close().coAwait()
                    }
                }
                releaseWorker()

                val result = runCatching { withTimeout(5_000) { deploying.coAwait() } }
                assertStartupFailure(result, condition)
                assertNoManagementHandlers()
                if (conflictPort != tcpPort) assertPortAvailable(tcpPort)
                if (conflictPort != websocketPort) assertPortAvailable(websocketPort)
            }

            assertPortsAvailable()
            AclDeliveries(vertx).use { deliveries ->
                val replacement = beginConnection().coAwait()
                assertManagementReady()
                val token = UUID.randomUUID().toString()
                deliveries.publishAndAwait(token, 1)
                assertEquals(listOf(replacement), deliveries.receivers(token))
                assertTcpAcceptsConnections()
                vertx.undeploy(replacement).coAwait()
            }
            assertNoManagementHandlers()
            assertPortsAvailable()
        }
    }

    // 多部署应各收一次 ACL 通知，独立停止和重新部署不能遗留或误删消费者。
    @Test
    fun `ACL consumers belong to each deployment and are removed independently across redeployment`() = runBlocking {
        withBroker {
            AclDeliveries(vertx).use { deliveries ->
                val first = beginConnection().coAwait()
                val secondTcpPort = freePortExcluding(tcpPort, websocketPort)
                val secondWebSocketPort = freePortExcluding(tcpPort, websocketPort, secondTcpPort)
                val secondConfig = config.copy(mqtt = config.mqtt.copy(
                    tcp = config.mqtt.tcp.copy(port = secondTcpPort),
                    websocket = config.mqtt.websocket.copy(port = secondWebSocketPort)))
                val second = beginConnection(secondConfig).coAwait()
                assertTrue(first != second, "Independent deploy calls must have distinct receiving contexts")

                val both = UUID.randomUUID().toString()
                deliveries.publishAndAwait(both, 2)
                assertEquals(mapOf(first to 1, second to 1), deliveries.receivers(both).groupingBy { it }.eachCount(),
                    "One ACL publication must reach each Connection deployment exactly once")

                vertx.undeploy(first).coAwait()
                assertPortsAvailable()
                val remaining = UUID.randomUUID().toString()
                deliveries.publishAndAwait(remaining, 1)
                assertManagementReady()
                assertEquals(listOf(second), deliveries.receivers(remaining),
                    "Stopping one Connection deployment must preserve the other ACL consumer")

                vertx.undeploy(second).coAwait()
                assertNoManagementHandlers()
                assertPortAvailable(secondTcpPort)
                assertPortAvailable(secondWebSocketPort)

                val replacement = beginConnection().coAwait()
                assertTrue(replacement != first && replacement != second)
                val repeated = UUID.randomUUID().toString()
                deliveries.publishAndAwait(repeated, 1)
                assertManagementReady()
                assertEquals(listOf(replacement), deliveries.receivers(repeated),
                    "Redeployment must restore a single owned ACL consumer without retaining stopped instances")
                vertx.undeploy(replacement).coAwait()
                assertNoManagementHandlers()
                assertPortsAvailable()
            }
        }
    }

    private fun assertStartupFailure(result: Result<String>, condition: String) {
        assertTrue(result.isFailure, "Invalid listener startup must fail deployment: $condition")
        val failure = requireNotNull(result.exceptionOrNull())
        val causes = generateSequence(failure) { it.cause }.toList()
        assertTrue(causes.none { it is CancellationException || it is TimeoutException || it is SocketTimeoutException },
            "Cancellation or a timeout cannot establish the intended startup failure: $failure")
        assertTrue(causes.all { it.suppressed.isEmpty() }, "Expected startup failure must not hide cleanup failures: $failure")
        if (condition == "websocket-tls-material") {
            assertTrue(causes.last() is IllegalArgumentException,
                "The real TLS identity loader must reject certificate-only material: $failure")
            assertEquals("TLS keyStore must contain a server private key and certificate chain", causes.last().message)
        } else {
            assertTrue(causes.last() is BindException, "The actual listener bind must be the original failure: $failure")
        }
    }

    private suspend fun withBroker(test: suspend Broker.() -> Unit) {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val storage = mockk<StorageManager>(relaxed = true)
        val tcpPort = freePort()
        val websocketPort = freePortExcluding(tcpPort)
        val config = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject()
            .put("allowAnonymous", true).put("checkAuthorization", false).put("connectionTimeout", 10_000)
            .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", tcpPort))
            .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", websocketPort)
                .put("ssl", JsonObject().put("enabled", true)
                    .put("keyStore", certificates.serverKeyStore.toString())
                    .put("keyStorePassword", TlsTestCertificates.PASSWORD)))))
        val vertx = Vertx.vertx()
        val broker = Broker(vertx, config, certificates)
        var applicationMocked = false
        var testFailure: Throwable? = null
        try {
            vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 4)
            every { storage.ownedSessionStorage.currentSubscriptions(nodeId = NODE_ID) } returns emptyList()
            val tree = SubscriptionTreeManager(storage)
            mockkObject(Application)
            applicationMocked = true
            every { Application.config } returns config
            every { Application.storageManager } returns storage
            every { Application.clientManager } returns ClientManager(config.mqtt)
            every { Application.subTreeManager } returns tree
            every { Application.handlerRegistry } returns HandlerRegistry()
            every { Application.shardKeyGenerator } returns ShardingKeyGenerator()
            every { Application.nodeId } returns NODE_ID
            every { Application.metricsCollector } returns null
            every { Application.isCluster } returns false
            every { Application.isSharding } returns false

            // Recovery uses the configured node identity. Complete it before reserving
            // the only worker so the subsequent wait is the actual WebSocket TLS boundary.
            tree.initialize()

            withTimeout(15_000) { broker.test() }
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            broker.releaseWorker()
            val cleanupFailure = try {
                withContext(NonCancellable) {
                    val failures = mutableListOf<Throwable>()
                    runCatching { broker.settleDeployments() }.onFailure { failures.add(it) }
                    runCatching { withTimeout(10_000) { vertx.close().coAwait() } }.onFailure { failures.add(it) }
                    failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
                }
            } finally {
                if (applicationMocked) unmockkObject(Application)
            }
            if (cleanupFailure != null) {
                if (testFailure != null) testFailure.addSuppressed(cleanupFailure) else throw cleanupFailure
            }
        }
    }

    private class Broker(val vertx: Vertx, val config: TaiyiConfig, val certificates: TlsTestCertificates) {
        val tcpPort: Int get() = config.mqtt.tcp.port
        val websocketPort: Int get() = config.mqtt.websocket.port
        private val workerEntered = CompletableDeferred<Unit>()
        private val workerRelease = CountDownLatch(1)
        val workerFinished = AtomicBoolean(false)
        private val deployments = CopyOnWriteArrayList<CompletableDeferred<Unit>>()

        suspend fun holdWorker() {
            beginDeployment(object : CoroutineVerticle() {
                override suspend fun start() {
                    awaitStorageOperation {
                        workerEntered.complete(Unit)
                        check(workerRelease.await(10, TimeUnit.SECONDS)) { "Startup-order worker was not released" }
                        workerFinished.set(true)
                    }
                }
            })
            withTimeout(5_000) { workerEntered.await() }
        }

        fun releaseWorker() = workerRelease.countDown()

        fun beginConnection(configuration: TaiyiConfig = config): Future<String> {
            every { Application.config } returns configuration
            return beginDeployment(ConnectionVerticle())
        }

        fun beginDeployment(verticle: Verticle): Future<String> = vertx.deployVerticle(verticle).also { deployment ->
            val settled = CompletableDeferred<Unit>()
            // Install before runtime shutdown can terminate a deployment's context.
            deployment.onComplete { settled.complete(Unit) }
            deployments.add(settled)
        }

        suspend fun settleDeployments() {
            var index = 0
            while (index < deployments.size) withTimeout(10_000) { deployments[index++].await() }
        }

        suspend fun awaitTcpListening(client: NetClient): NetSocket = withTimeout(5_000) {
            var socket: NetSocket? = null
            while (socket == null) {
                val connected = runCatching { client.connect(tcpPort, "127.0.0.1").coAwait() }
                connected.exceptionOrNull()?.let { if (it !is ConnectException) throw it }
                socket = connected.getOrNull()
                if (socket == null) delay(10)
            }
            socket
        }

        suspend fun whileWebSocketTlsIsPending(test: suspend () -> Unit): String {
            holdWorker()
            val deploying = beginConnection()
            val probe = vertx.createNetClient()
            try {
                val socket = awaitTcpListening(probe)
                try {
                    assertFalse(deploying.isComplete, "WebSocket TLS must still be waiting for the occupied worker")
                    assertFalse(workerFinished.get())
                    test()
                } finally {
                    socket.close().coAwait()
                }
            } finally {
                probe.close().coAwait()
            }
            releaseWorker()
            val deployment = withTimeout(5_000) { deploying.coAwait() }
            assertTrue(workerFinished.get())
            assertTrue(deployment in vertx.deploymentIDs())
            return deployment
        }

        suspend fun assertManagementReady() {
            val status = vertx.eventBus().request<JsonObject>(EventBusAddress.clientStatusAddr(NODE_ID),
                "not-connected", DeliveryOptions().setSendTimeout(1_000)).coAwait().body()
            assertEquals("not-connected", status.getString("clientId"))
            assertEquals(false, status.getBoolean("online"))
            assertMissingClientKick()
        }

        suspend fun assertMissingClientKick() {
            val failure = runCatching {
                vertx.eventBus().request<Boolean>(EventBusAddress.clientKickAddr(NODE_ID),
                    "not-connected", DeliveryOptions().setSendTimeout(1_000)).coAwait()
            }.exceptionOrNull()
            assertTrue(failure is ReplyException, "The real kick consumer must reply with a missing-client failure: $failure")
            val reply = failure as ReplyException
            assertEquals(ReplyFailure.RECIPIENT_FAILURE, reply.failureType(),
                "A listening MQTT endpoint must have its client kick consumer ready")
            assertEquals(404, reply.failureCode())
            assertEquals("Client is not connected", reply.message)
        }

        suspend fun assertNoManagementHandlers() {
            listOf(EventBusAddress.clientStatusAddr(NODE_ID), EventBusAddress.clientKickAddr(NODE_ID),
                EventBusAddress.ACL_CACHE_INVALIDATE).forEach { address ->
                val failure = runCatching {
                    vertx.eventBus().request<Any>(address, UUID.randomUUID().toString(),
                        DeliveryOptions().setSendTimeout(1_000)).coAwait()
                }.exceptionOrNull()
                assertTrue(failure is ReplyException, "Stopped deployment must have no handler at $address: $failure")
                assertEquals(ReplyFailure.NO_HANDLERS, (failure as ReplyException).failureType(),
                    "No status, kick or ACL consumer may outlive rollback or final undeploy: $address")
            }
        }

        suspend fun assertTcpAcceptsConnections() {
            val probe = vertx.createNetClient()
            try {
                awaitTcpListening(probe).close().coAwait()
            } finally {
                probe.close().coAwait()
            }
        }

        suspend fun assertPortsAvailable() {
            assertPortAvailable(tcpPort)
            assertPortAvailable(websocketPort)
        }

        suspend fun assertPortAvailable(port: Int) {
            runInterruptible(Dispatchers.IO) {
                ServerSocket().use { it.bind(InetSocketAddress("127.0.0.1", port)) }
            }
        }
    }

    private class AclDeliveries(private val vertx: Vertx) : AutoCloseable {
        private val received = CopyOnWriteArrayList<Pair<String, String?>>()
        private val interceptor = Handler<DeliveryContext<Any>> { delivery ->
            val message = delivery.message()
            val invalidation = message.address() == EventBusAddress.ACL_CACHE_INVALIDATE
            val deployment = Vertx.currentContext()?.deploymentID()
            delivery.next()
            if (invalidation) received.add(message.body().toString() to deployment)
        }

        init {
            vertx.eventBus().addInboundInterceptor(interceptor)
        }

        suspend fun publishAndAwait(token: String, expectedCount: Int) {
            vertx.eventBus().publish(EventBusAddress.ACL_CACHE_INVALIDATE, token)
            withTimeout(5_000) {
                while (receivers(token).size < expectedCount) delay(10)
            }
        }

        fun receivers(token: String): List<String?> = received.filter { it.first == token }.map { it.second }

        override fun close() {
            vertx.eventBus().removeInboundInterceptor(interceptor)
        }
    }

    companion object {
        private const val NODE_ID = "connection-startup-order-node"
        private fun freePort(): Int = ServerSocket(0).use { it.localPort }
        private fun freePortExcluding(vararg ports: Int): Int = generateSequence(::freePort).first { it !in ports }
    }
}
