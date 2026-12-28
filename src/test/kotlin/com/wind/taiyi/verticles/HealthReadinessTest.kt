package com.wind.taiyi.verticles

import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.BrokerLifecycle
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.RuleStorage
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.support.TlsTestCertificates
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.HealthCheckVerticle
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.mockk.every
import io.mockk.mockkObject
import io.mockk.unmockkObject
import io.vertx.core.DeploymentOptions
import io.vertx.core.Future
import io.vertx.core.Handler
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.eventbus.DeliveryContext
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.spi.cluster.ignite.IgniteClusterManager
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cache.CacheAtomicityMode
import org.apache.ignite.cache.CacheMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.BinaryConfiguration
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.configuration.SqlConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.ConnectException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.SocketTimeoutException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import javax.net.ssl.SSLException

class HealthReadinessTest {
    @TempDir
    lateinit var directory: Path

    // 真实 Main 启动成功后，健康入口应以最小 JSON 分别报告存活和就绪状态。
    @Test
    fun `Main exposes minimal JSON liveness and readiness on its configured health listener`() = runBlocking {
        withStartedBroker { healthPort, _ ->
            listOf("/health", "/ready").forEach { path ->
                val exchange = getHealth(healthPort, path)
                exchange.exceptionOrNull()?.let { failure ->
                    val causes = generateSequence(failure) { it.cause }.toList()
                    // Only a missing real listener can establish the baseline Red.
                    // Initialization, timeout, cancellation and cleanup errors retain
                    // their original failures instead of becoming a behavioral Red.
                    if (causes.any { it.suppressed.isNotEmpty() || it is CancellationException ||
                            it is TimeoutException || it is SocketTimeoutException || it is HttpTimeoutException } ||
                        causes.none { it is ConnectException }) throw failure
                    throw AssertionError(
                        "A started broker must expose JSON liveness and readiness on its configured health listener",
                        failure)
                }

                val response = exchange.getOrThrow()
                assertEquals(200, response.statusCode(), "The started broker must be healthy at $path")
                assertEquals("application/json", response.headers().firstValue("Content-Type").orElse("")
                    .substringBefore(';').trim().lowercase())
                assertEquals(JsonObject().put("status", "UP"), JsonObject(response.body()),
                    "The dedicated probe must return only its status, without management details or SPA HTML")
            }
        }
    }

    // Ignite 已切换为只读时，服务仍存活，但必须停止报告可接受 MQTT 写入流量。
    @Test
    fun `a read-only Ignite node makes readiness fail while liveness remains available`() = runBlocking {
        withStartedBroker { healthPort, node ->
            runInterruptible(Dispatchers.IO) {
                node.cluster().state(ClusterState.ACTIVE_READ_ONLY)
                assertEquals(ClusterState.ACTIVE_READ_ONLY, node.cluster().state())
            }

            val live = getHealth(healthPort, "/health").getOrThrow()
            assertEquals(200, live.statusCode())
            assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))

            val ready = getHealth(healthPort, "/ready").getOrThrow()
            assertEquals(503, ready.statusCode(), "Read-only Ignite must not accept broker write traffic")
            assertEquals(JsonObject().put("status", "DOWN"), JsonObject(ready.body()))
        }
    }

    // 存储物理探测阻塞时，HTTP 就绪检查应按时返回 DOWN，并共享唯一在途探测且不影响存活检查。
    @Test
    fun `readiness times out independently while retaining one unfinished physical probe`() = runBlocking {
        val releaseProbe = CountDownLatch(1)
        val probeEntered = CompletableDeferred<Unit>()
        val probeFinished = CompletableDeferred<Unit>()
        val probeCalls = AtomicInteger()
        withStartedBroker(
            healthOverrides = JsonObject().put("timeoutMs", 150),
            storageDecorator = { delegate ->
                object : StorageManager by delegate {
                    override fun checkReadiness() {
                        probeCalls.incrementAndGet()
                        probeEntered.complete(Unit)
                        try {
                            releaseProbe.await()
                            delegate.checkReadiness()
                        } finally {
                            probeFinished.complete(Unit)
                        }
                    }
                }
            },
            beforeShutdown = { releaseProbe.countDown() }
        ) { healthPort, _ ->
            coroutineScope {
                val requestTimeout = Duration.ofMillis(1_500)
                val first = async { getHealth(healthPort, "/ready", requestTimeout) }
                withTimeout(5_000) { probeEntered.await() }

                val live = getHealth(healthPort, "/health", requestTimeout).getOrThrow()
                assertEquals(200, live.statusCode())
                assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))

                // This boundary is reached only after the real physical probe has entered
                // and the independent liveness request has completed successfully.
                fun readinessResponse(exchange: Result<HttpResponse<String>>): HttpResponse<String> =
                    exchange.getOrElse { failure ->
                        if (failure.javaClass != HttpTimeoutException::class.java ||
                            failure.cause != null || failure.suppressed.isNotEmpty()) throw failure
                        throw AssertionError(
                            "Readiness must return DOWN before its HTTP deadline while retaining the physical probe",
                            failure)
                    }

                val firstExchange = first.await()
                assertFalse(probeFinished.isCompleted, "An HTTP deadline must not finish the physical probe")
                assertEquals(1, probeCalls.get())
                val firstReady = readinessResponse(firstExchange)
                assertEquals(503, firstReady.statusCode(), "A blocked dependency must return before the HTTP deadline")
                assertEquals(JsonObject().put("status", "DOWN"), JsonObject(firstReady.body()))

                val secondExchange = getHealth(healthPort, "/ready", requestTimeout)
                assertFalse(probeFinished.isCompleted, "Later HTTP waiters must retain the same unfinished probe")
                assertEquals(1, probeCalls.get(), "Timed-out HTTP waiters must not start another physical probe")
                val secondReady = readinessResponse(secondExchange)
                assertEquals(503, secondReady.statusCode())
                assertEquals(JsonObject().put("status", "DOWN"), JsonObject(secondReady.body()))

                releaseProbe.countDown()
                withTimeout(5_000) { probeFinished.await() }
                val recovered = getHealth(healthPort, "/ready", requestTimeout).getOrThrow()
                assertEquals(200, recovered.statusCode())
                assertEquals(JsonObject().put("status", "UP"), JsonObject(recovered.body()))
            }
        }
    }

    // 真实规则恢复尚未完成时，健康入口应已存活，但 Main 和就绪状态都必须继续等待恢复完成。
    @Test
    fun `readiness remains down until Main finishes real rule recovery`() = runBlocking {
        val releaseRecovery = CountDownLatch(1)
        val recoveryEntered = CompletableDeferred<Unit>()
        withStartedBroker(
            storageDecorator = { delegate ->
                object : StorageManager by delegate {
                    override val ruleStorage: RuleStorage = object : RuleStorage by delegate.ruleStorage {
                        override fun getAllEnabledRules(): List<RuleConfig> {
                            recoveryEntered.complete(Unit)
                            releaseRecovery.await()
                            return delegate.ruleStorage.getAllEnabledRules()
                        }
                    }
                }
            },
            beforeShutdown = { releaseRecovery.countDown() },
            duringStartup = { healthPort, deployment ->
                withTimeout(5_000) { recoveryEntered.await() }
                assertFalse(deployment.isComplete, "Main must await the real initial rule recovery")

                val live = getHealth(healthPort, "/health").getOrThrow()
                assertEquals(200, live.statusCode())
                assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))

                val ready = getHealth(healthPort, "/ready").getOrThrow()
                assertEquals(503, ready.statusCode(), "An unfinished Main startup must not accept broker traffic")
                assertEquals(JsonObject().put("status", "DOWN"), JsonObject(ready.body()))
                assertFalse(deployment.isComplete, "Health requests must not finish the blocked recovery")
                releaseRecovery.countDown()
            }
        ) { healthPort, _ ->
            val ready = getHealth(healthPort, "/ready").getOrThrow()
            assertEquals(200, ready.statusCode())
            assertEquals(JsonObject().put("status", "UP"), JsonObject(ready.body()))
        }
    }

    // 已缓存健康结果时，关键连接部署丢失也必须立即撤销就绪状态，并保持存活入口可用。
    @Test
    fun `readiness immediately fails when the actual Connection deployment is removed despite cached UP`() = runBlocking {
        withStartedBroker(healthOverrides = JsonObject().put("cacheSeconds", 60)) { healthPort, _ ->
            val primed = getHealth(healthPort, "/ready").getOrThrow()
            assertEquals(200, primed.statusCode())
            assertEquals(JsonObject().put("status", "UP"), JsonObject(primed.body()))

            val clientId = "readiness-missing-${UUID.randomUUID()}"
            val statusAddress = EventBusAddress.clientStatusAddr(Application.nodeId)
            val receivingDeployment = CompletableDeferred<String>()
            val bus = vertx.eventBus()
            val interceptor = Handler<DeliveryContext<Any>> { delivery ->
                val message = delivery.message()
                if (message.address() == statusAddress && message.body() == clientId) {
                    val deployment = Vertx.currentContext()?.deploymentID()
                    if (deployment == null) {
                        receivingDeployment.completeExceptionally(
                            AssertionError("The real status consumer must run in its deployment context"))
                    } else receivingDeployment.complete(deployment)
                }
                delivery.next()
            }
            bus.addInboundInterceptor(interceptor)
            val connectionDeployment = try {
                val status = bus.request<JsonObject>(statusAddress, clientId,
                    DeliveryOptions().setLocalOnly(true).setSendTimeout(1_000)).coAwait().body()
                assertEquals(clientId, status.getString("clientId"))
                assertEquals(false, status.getBoolean("online"), "The actual Connection must reply before removal")
                withTimeout(5_000) { receivingDeployment.await() }
            } finally {
                bus.removeInboundInterceptor(interceptor)
            }
            assertTrue(connectionDeployment != mainDeploymentId, "The captured receiver must be the Connection child")
            vertx.undeploy(connectionDeployment).coAwait()

            val live = getHealth(healthPort, "/health").getOrThrow()
            assertEquals(200, live.statusCode())
            assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))

            val ready = getHealth(healthPort, "/ready").getOrThrow()
            assertEquals(503, ready.statusCode(), "A missing critical deployment must override cached readiness UP")
            assertEquals(JsonObject().put("status", "DOWN"), JsonObject(ready.body()))
        }
    }

    // HTTP 等待超时后，统一关闭流程仍须排空健康探测，期间及时撤销就绪且最后才关闭真实存储。
    @Test
    fun `broker shutdown retains the health owner and storage until a timed out physical probe finishes`() = runBlocking {
        val releaseProbe = CountDownLatch(1)
        val probeEntered = CompletableDeferred<Unit>()
        val probeFinished = CompletableDeferred<Unit>()
        val probeCalls = AtomicInteger()
        val storageShutdownEntered = AtomicBoolean(false)
        val storageShutdownCalls = AtomicInteger()
        withStartedBroker(
            healthOverrides = JsonObject().put("timeoutMs", 3_000),
            storageDecorator = { delegate ->
                object : StorageManager by delegate {
                    override fun checkReadiness() {
                        probeCalls.incrementAndGet()
                        probeEntered.complete(Unit)
                        try {
                            releaseProbe.await()
                            delegate.checkReadiness()
                        } finally {
                            probeFinished.complete(Unit)
                        }
                    }

                    override fun shutdown() {
                        storageShutdownEntered.set(true)
                        storageShutdownCalls.incrementAndGet()
                        delegate.shutdown()
                    }
                }
            },
            beforeShutdown = { releaseProbe.countDown() }
        ) { healthPort, _ ->
            val ports = listOf(Application.config.mqtt.tcp.port, Application.config.mqtt.websocket.port,
                Application.config.api.port, healthPort)
            val clientId = "shutdown-missing-${UUID.randomUUID()}"
            val receivingDeployment = CompletableDeferred<String>()
            val bus = vertx.eventBus()
            val interceptor = Handler<DeliveryContext<Any>> { delivery ->
                val message = delivery.message()
                if (message.address() == EventBusAddress.MQTT_SESSION_PREPARE && message.body() == clientId) {
                    val deployment = Vertx.currentContext()?.deploymentID()
                    if (deployment == null) {
                        receivingDeployment.completeExceptionally(
                            AssertionError("The real session consumer must run in its deployment context"))
                    } else receivingDeployment.complete(deployment)
                }
                delivery.next()
            }
            bus.addInboundInterceptor(interceptor)
            val sessionDeployment = try {
                try {
                    bus.request<Any>(EventBusAddress.MQTT_SESSION_PREPARE, clientId,
                        DeliveryOptions().setLocalOnly(true).setSendTimeout(1_000)).coAwait()
                    throw AssertionError("An unknown client must receive the real session failure before shutdown")
                } catch (failure: ReplyException) {
                    if (failure.suppressed.isNotEmpty() || failure.failureType() != ReplyFailure.RECIPIENT_FAILURE) {
                        throw failure
                    }
                    assertEquals(1, failure.failureCode())
                    assertEquals("Connection is no longer current", failure.message)
                }
                withTimeout(5_000) { receivingDeployment.await() }
            } finally {
                bus.removeInboundInterceptor(interceptor)
            }
            assertTrue(sessionDeployment != mainDeploymentId, "The captured receiver must be the Session child")
            assertTrue(sessionDeployment in vertx.deploymentIDs(), "The real Session must still be running before shutdown")

            coroutineScope {
                try {
                    val initial = async { getHealth(healthPort, "/ready") }
                    withTimeout(5_000) { probeEntered.await() }
                    val timedOut = initial.await().getOrThrow()
                    assertEquals(503, timedOut.statusCode())
                    assertEquals(JsonObject().put("status", "DOWN"), JsonObject(timedOut.body()))
                    assertFalse(probeFinished.isCompleted)

                    val shutdown = async(Dispatchers.Default) { lifecycle.shutdown() }
                    withTimeout(5_000) {
                        while (sessionDeployment in vertx.deploymentIDs()) delay(10)
                    }
                    val main = vertx.eventBus().request<JsonObject>(MainVerticle.READINESS_ADDRESS, JsonObject(),
                        DeliveryOptions().setLocalOnly(true).setSendTimeout(1_000)).coAwait().body()
                    assertEquals(false, main.getBoolean("ready"), "The actual Main owner must have entered shutdown")

                    val live = getHealth(healthPort, "/health", Duration.ofSeconds(1)).getOrThrow()
                    assertEquals(200, live.statusCode())
                    assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))
                    val ready = getHealth(healthPort, "/ready", Duration.ofSeconds(1)).getOrThrow()
                    assertEquals(503, ready.statusCode(), "Stopping readiness must not wait for the three-second probe deadline")
                    assertEquals(JsonObject().put("status", "DOWN"), JsonObject(ready.body()))
                    assertFalse(shutdown.isCompleted, "Shutdown must still own the unfinished physical health probe")
                    assertFalse(probeFinished.isCompleted)
                    assertEquals(1, probeCalls.get())
                    assertFalse(storageShutdownEntered.get(), "Storage must outlive health-owner drain")

                    releaseProbe.countDown()
                    withTimeout(5_000) { shutdown.await() }
                    assertTrue(probeFinished.isCompleted)
                    assertTrue(storageShutdownEntered.get())
                    runInterruptible(Dispatchers.IO) {
                        ports.forEach { port ->
                            ServerSocket().use { it.bind(InetSocketAddress("127.0.0.1", port)) }
                        }
                    }
                } finally {
                    // The non-cancellable shutdown child must not prevent its own gate from being released.
                    releaseProbe.countDown()
                }
            }
        }
        assertEquals(1, storageShutdownCalls.get(), "The test and fixture must reuse the same lifecycle owner")
    }

    // 禁用缓存后，先前成功的就绪结果不得遮盖真实 Ignite 随后进入只读状态。
    @Test
    fun `disabled storage caching rechecks native Ignite after a successful readiness probe`() = runBlocking {
        withStartedBroker(healthOverrides = JsonObject().put("cacheSeconds", 0)) { healthPort, node ->
            val windowStarted = System.nanoTime()
            val primed = getHealth(healthPort, "/ready").getOrThrow()
            assertEquals(200, primed.statusCode())
            assertEquals(JsonObject().put("status", "UP"), JsonObject(primed.body()))

            runInterruptible(Dispatchers.IO) {
                node.cluster().state(ClusterState.ACTIVE_READ_ONLY)
                assertEquals(ClusterState.ACTIVE_READ_ONLY, node.cluster().state())
            }
            val live = getHealth(healthPort, "/health").getOrThrow()
            assertEquals(200, live.statusCode())
            assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))

            val ready = getHealth(healthPort, "/ready").getOrThrow()
            assertTrue(System.nanoTime() - windowStarted < Duration.ofSeconds(5).toNanos(),
                "Fixture requests and the native state transition must finish inside the legacy five-second cache window")
            assertEquals(503, ready.statusCode(), "Disabled storage caching must not reuse the earlier readiness UP")
            assertEquals(JsonObject().put("status", "DOWN"), JsonObject(ready.body()))
        }
    }

    // 正 TTL 从物理探测完成计龄，窗口内复用 UP 和 DOWN，过期后都必须重新读取真实存储状态。
    @Test
    fun `positive storage TTL starts at physical completion and bounds both cached UP and DOWN`() = runBlocking {
        val releaseProbe = CountDownLatch(1)
        val probeEntered = CompletableDeferred<Long>()
        val physicalCompletedAt = AtomicLong()
        val probeCalls = AtomicInteger()
        val ttlNanos = Duration.ofSeconds(2).toNanos()
        withStartedBroker(
            healthOverrides = JsonObject().put("cacheSeconds", 2).put("timeoutMs", 6_000),
            storageDecorator = { delegate ->
                object : StorageManager by delegate {
                    override fun checkReadiness() {
                        val invocation = probeCalls.incrementAndGet()
                        try {
                            if (invocation == 1) {
                                probeEntered.complete(System.nanoTime())
                                releaseProbe.await()
                            }
                            delegate.checkReadiness()
                        } finally {
                            physicalCompletedAt.set(System.nanoTime())
                        }
                    }
                }
            },
            beforeShutdown = { releaseProbe.countDown() }
        ) { healthPort, node ->
            coroutineScope {
                try {
                    val priming = async { getHealth(healthPort, "/ready") }
                    val enteredAt = withTimeout(5_000) { probeEntered.await() }
                    delay(2_300)
                    releaseProbe.countDown()
                    val primed = priming.await().getOrThrow()
                    assertEquals(200, primed.statusCode())
                    assertEquals(JsonObject().put("status", "UP"), JsonObject(primed.body()))
                    assertEquals(1, probeCalls.get())
                    val upCompletedAt = physicalCompletedAt.get()
                    assertTrue(upCompletedAt - enteredAt > ttlNanos,
                        "The initial physical probe must remain blocked beyond the configured TTL")

                    runInterruptible(Dispatchers.IO) {
                        node.cluster().state(ClusterState.ACTIVE_READ_ONLY)
                        assertEquals(ClusterState.ACTIVE_READ_ONLY, node.cluster().state())
                    }
                    val cachedUp = getHealth(healthPort, "/ready").getOrThrow()
                    assertTrue(System.nanoTime() - upCompletedAt < ttlNanos,
                        "Fixture state transition and cached UP request must finish inside the two-second TTL window")
                    assertEquals(200, cachedUp.statusCode())
                    assertEquals(JsonObject().put("status", "UP"), JsonObject(cachedUp.body()))
                    assertEquals(1, probeCalls.get(), "The positive TTL must start at physical completion")

                    delay(2_250)
                    val expiredUp = getHealth(healthPort, "/ready").getOrThrow()
                    assertEquals(503, expiredUp.statusCode())
                    assertEquals(JsonObject().put("status", "DOWN"), JsonObject(expiredUp.body()))
                    assertEquals(2, probeCalls.get(), "Expired UP must refresh against real read-only Ignite")
                    val downCompletedAt = physicalCompletedAt.get()

                    runInterruptible(Dispatchers.IO) {
                        node.cluster().state(ClusterState.ACTIVE)
                        assertEquals(ClusterState.ACTIVE, node.cluster().state())
                    }
                    val cachedDown = getHealth(healthPort, "/ready").getOrThrow()
                    assertTrue(System.nanoTime() - downCompletedAt < ttlNanos,
                        "Fixture state transition and cached DOWN request must finish inside the two-second TTL window")
                    assertEquals(503, cachedDown.statusCode())
                    assertEquals(JsonObject().put("status", "DOWN"), JsonObject(cachedDown.body()))
                    assertEquals(2, probeCalls.get())

                    delay(2_250)
                    val expiredDown = getHealth(healthPort, "/ready").getOrThrow()
                    assertEquals(200, expiredDown.statusCode())
                    assertEquals(JsonObject().put("status", "UP"), JsonObject(expiredDown.body()))
                    assertEquals(3, probeCalls.get(), "Expired DOWN must refresh against recovered Ignite")
                } finally {
                    releaseProbe.countDown()
                }
            }
        }
    }

    // 独立健康监听已成功部署时，缺失 Application 和 Main 只能影响就绪状态，不能影响最小存活响应。
    @Test
    fun `direct health listener remains live without Application state or a Main deployment`() = runBlocking {
        withDirectHealthListener { healthPort ->
            val live = getHealth(healthPort, "/health").getOrThrow()
            assertEquals(200, live.statusCode(), "A running health listener must stay live without Application state")
            assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))

            val ready = getHealth(healthPort, "/ready").getOrThrow()
            assertEquals(503, ready.statusCode(), "A health listener without Main must remain unready")
            assertEquals(JsonObject().put("status", "DOWN"), JsonObject(ready.body()))
        }
    }

    // 合法字面路径在存活和就绪两个角色都应匹配真实 HTTP 请求，保留 URI 编码且不扩大路由或公开详情。
    @Test
    fun `direct health listener serves only its configured canonical literal probe paths`() = runBlocking {
        val canonicalPaths = listOf("/", "/health/", "/v1.health", "/a*b", "/x%2Fy", "/x%3Ay", "/%E5%81%A5%E5%BA%B7")
        for (field in listOf("path", "readyPath")) {
            for (path in canonicalPaths) {
                val livePath = if (field == "path") path else "/probe/other"
                val readyPath = if (field == "readyPath") path else "/probe/other"
                withDirectHealthListener(JsonObject().put("path", livePath).put("readyPath", readyPath)) { healthPort ->
                    val requests = mutableListOf(Triple(livePath, 200, "UP"), Triple(readyPath, 503, "DOWN"))
                    if (path == "/%E5%81%A5%E5%BA%B7") {
                        requests.add(Triple("/健康", if (field == "path") 200 else 503, if (field == "path") "UP" else "DOWN"))
                    }
                    for ((requestPath, expectedCode, expectedStatus) in requests) {
                        val response = getHealth(healthPort, requestPath).getOrThrow()
                        assertEquals(expectedCode, response.statusCode(),
                            "Configured health.$field='$path' must serve the exact probe request '$requestPath'")
                        assertEquals(JsonObject().put("status", expectedStatus), JsonObject(response.body()),
                            "Every public probe response must contain only its status")
                        assertEquals("application/json", response.headers().firstValue("Content-Type").orElse("")
                            .substringBefore(';').trim().lowercase())
                        assertEquals("no-store", response.headers().firstValue("Cache-Control").orElse(""))

                        val nearbyPath = if (requestPath == "/") "/root-extra" else "${requestPath}extra"
                        val nearby = getHealth(healthPort, nearbyPath).getOrThrow()
                        assertEquals(404, nearby.statusCode(),
                            "Configured literal probe '$requestPath' must not match the nearby path '$nearbyPath'")
                    }
                    val details = getHealth(healthPort, "/health/details").getOrThrow()
                    assertEquals(404, details.statusCode(), "The public listener must not expose the former health details route")
                }
            }
        }
    }

    // 真实集群管理器离开后，即使外部 Ignite、Main 和存活入口正常，也必须立即覆盖已缓存的就绪 UP。
    @Test
    fun `readiness fails after the real cluster manager leaves while native storage and Main remain ready`() = runBlocking {
        withStartedClusteredBroker {
            val primed = getHealth(healthPort, "/ready").getOrThrow()
            assertEquals(200, primed.statusCode(), "A real joined cluster must initially be ready")
            assertEquals(JsonObject().put("status", "UP"), JsonObject(primed.body()))

            val consistentId = runInterruptible(Dispatchers.IO) { node.cluster().localNode().consistentId().toString() }
            assertEquals("health-readiness-cluster", consistentId)
            assertEquals(consistentId, Application.nodeId)
            assertEquals(clusterManager.nodeId, UUID.fromString(clusterManager.nodeId).toString())
            assertFalse(clusterManager.nodeId == consistentId, "The manager UUID must differ from the broker consistent ID")
            assertTrue(clusterManager.nodeId in clusterManager.nodes, "Real manager membership must contain its own UUID")
            assertTrue(clusterManager.isActive)

            var primaryFailure: Throwable? = null
            try {
                withContext(NonCancellable) {
                    val left = Promise.promise<Void>()
                    clusterManager.leave(left)
                    left.future().coAwait()
                }
                assertFalse(clusterManager.isActive, "The real manager must finish leaving before readiness is checked")
                runInterruptible(Dispatchers.IO) {
                    assertEquals(ClusterState.ACTIVE, node.cluster().state(), "Leaving must retain externally owned Ignite")
                    storage.checkReadiness()
                }
                val main = vertx.eventBus().request<JsonObject>(MainVerticle.READINESS_ADDRESS, JsonObject(),
                    DeliveryOptions().setLocalOnly(true).setSendTimeout(1_000)).coAwait().body()
                assertEquals(true, main.getBoolean("ready"), "The actual Main owner and all required deployments must remain ready")

                val live = getHealth(healthPort, "/health").getOrThrow()
                assertEquals(200, live.statusCode())
                assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))
                val ready = getHealth(healthPort, "/ready").getOrThrow()
                assertEquals(503, ready.statusCode(), "An inactive real cluster manager must override cached storage readiness UP")
                assertEquals(JsonObject().put("status", "DOWN"), JsonObject(ready.body()))
            } catch (failure: Throwable) {
                primaryFailure = failure
                throw failure
            } finally {
                // 仅恢复测试使用的 SPI teardown 能力，不把该操作视作生产运行时的透明重连。
                val restoreFailure = withContext(NonCancellable) {
                    runCatching {
                        val joined = Promise.promise<Void>()
                        clusterManager.join(joined)
                        joined.future().coAwait()
                    }.exceptionOrNull()
                }
                if (restoreFailure != null) {
                    primaryFailure?.addSuppressed(restoreFailure) ?: throw restoreFailure
                }
            }
        }
    }

    // 通过真实引导和登录取得管理员身份后，管理端应提供最小健康详情而不暴露运行时内部数据。
    @Test
    fun `an actual bootstrapped administrator can read minimal broker health details`() = runBlocking {
        withStartedBroker(healthOverrides = JsonObject().put("detailedOutput", true)) { _, _ ->
            val port = Application.config.api.port
            val credentials = JsonObject().put("username", "first-operator").put("password", "bootstrap-password")
            val bootstrap = apiRequest(port, "/api/bootstrap/admin", body = credentials)
            assertEquals(200, bootstrap.statusCode(), "Real administrator bootstrap must succeed before the details request")
            val login = apiRequest(port, "/api/auth", body = credentials)
            assertEquals(200, login.statusCode(), "The bootstrapped administrator must authenticate through the real API")
            val token = JsonObject(login.body()).getString("token")
            assertTrue(!token.isNullOrBlank(), "Real administrator login must return a nonblank token")
            val control = apiRequest(port, "/api/cluster/nodes", token = token)
            assertEquals(200, control.statusCode(), "The real stored administrator must pass the existing management guard")

            val details = apiRequest(port, "/api/health/details", token = token)
            assertEquals(200, details.statusCode(), "An authenticated administrator must be able to read enabled health details")
            assertEquals("application/json", details.headers().firstValue("Content-Type").orElse("")
                .substringBefore(';').trim().lowercase())
            assertEquals("no-store", details.headers().firstValue("Cache-Control").orElse("").trim().lowercase())
            val body = JsonObject(details.body())
            assertEquals(setOf("status", "timestamp", "components"), body.fieldNames())
            assertEquals("UP", body.getString("status"))
            Instant.parse(body.getString("timestamp"))
            val components = body.getJsonArray("components")
            assertEquals(2, components.size(), "Standalone health details must contain only lifecycle and storage")
            val names = (0 until components.size()).map { index ->
                val component = components.getJsonObject(index)
                assertEquals(setOf("name", "status", "responseTimeMs"), component.fieldNames())
                assertEquals("UP", component.getString("status"))
                val responseTime = component.getValue("responseTimeMs")
                assertTrue(responseTime is Number && responseTime.toDouble().isFinite() && responseTime.toDouble() >= 0,
                    "Each component must report a nonnegative numeric responseTimeMs")
                component.getString("name")
            }
            assertEquals(setOf("lifecycle", "storage"), names.toSet())
        }
    }

    // 健康详情必须通过真实管理身份边界，普通登录用户和独立探针端口均不能访问。
    @Test
    fun `health details require a real administrator and remain absent from the public listener`() = runBlocking {
        withStartedBroker(healthOverrides = JsonObject().put("detailedOutput", true)) { healthPort, _ ->
            val port = Application.config.api.port
            val adminCredentials = JsonObject().put("username", "first-operator").put("password", "bootstrap-password")
            val bootstrap = apiRequest(port, "/api/bootstrap/admin", body = adminCredentials)
            assertEquals(200, bootstrap.statusCode(), "Real administrator bootstrap must succeed before authorization checks")
            val adminLogin = apiRequest(port, "/api/auth", body = adminCredentials)
            assertEquals(200, adminLogin.statusCode())
            val adminToken = JsonObject(adminLogin.body()).getString("token")
            assertTrue(!adminToken.isNullOrBlank(), "Real administrator login must return a nonblank token")
            val enabledDetails = apiRequest(port, "/api/health/details", token = adminToken)
            assertEquals(200, enabledDetails.statusCode(), "Enabled details must be available to the real administrator")

            val anonymous = apiRequest(port, "/api/health/details")
            assertEquals(401, anonymous.statusCode(), "Health details must require a management token")
            val clientCredentials = JsonObject().put("username", "health-details-client").put("password", "client-password")
            val created = apiRequest(port, "/api/auth/users", body = clientCredentials, token = adminToken)
            assertEquals(201, created.statusCode(), "The real administrator must create the default ordinary client")
            val clientLogin = apiRequest(port, "/api/auth", body = clientCredentials)
            assertEquals(200, clientLogin.statusCode(), "The ordinary client must authenticate before its role is checked")
            val clientToken = JsonObject(clientLogin.body()).getString("token")
            assertTrue(!clientToken.isNullOrBlank(), "Real ordinary client login must return a nonblank token")
            val forbidden = apiRequest(port, "/api/health/details", token = clientToken)
            assertEquals(403, forbidden.statusCode(), "An authenticated ordinary client must not read health details")
            val publicDetails = getHealth(healthPort, "/health/details").getOrThrow()
            assertEquals(404, publicDetails.statusCode(), "Enabling management details must not expose them on the public listener")
        }
    }

    // 任一开关关闭时，真实管理员仍可管理集群，但无法取得健康详情。
    @Test
    fun `health details stay unavailable when either health or detailed output is disabled`() = runBlocking {
        listOf(
            JsonObject().put("enabled", true).put("detailedOutput", false),
            JsonObject().put("enabled", false).put("detailedOutput", true).put("timeoutMs", 0)
        ).forEach { healthOverrides ->
            withStartedBroker(healthOverrides = healthOverrides) { healthPort, _ ->
                val port = Application.config.api.port
                val credentials = JsonObject().put("username", "first-operator").put("password", "bootstrap-password")
                val bootstrap = apiRequest(port, "/api/bootstrap/admin", body = credentials)
                assertEquals(200, bootstrap.statusCode(), "Real administrator bootstrap must succeed for $healthOverrides")
                val login = apiRequest(port, "/api/auth", body = credentials)
                assertEquals(200, login.statusCode())
                val token = JsonObject(login.body()).getString("token")
                assertTrue(!token.isNullOrBlank(), "Real administrator login must return a nonblank token")
                val control = apiRequest(port, "/api/cluster/nodes", token = token)
                assertEquals(200, control.statusCode(), "Management must remain available for $healthOverrides")
                if (healthOverrides.getBoolean("enabled")) {
                    val live = getHealth(healthPort, "/health").getOrThrow()
                    assertEquals(200, live.statusCode())
                    assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))
                }

                val details = apiRequest(port, "/api/health/details", token = token)
                assertEquals(404, details.statusCode(), "Either disabled switch must hide health details for $healthOverrides")
                assertEquals(JsonObject().put("status", "DOWN"), JsonObject(details.body()))
                assertEquals("no-store", details.headers().firstValue("Cache-Control").orElse("").trim().lowercase())
            }
        }
    }

    // 管理详情和独立就绪入口必须共用同一物理探测，分别超时且在释放依赖后共同恢复。
    @Test
    fun `administrator details and public readiness share a blocked physical probe and recover together`() = runBlocking {
        val releaseProbe = CountDownLatch(1)
        val probeEntered = CompletableDeferred<Unit>()
        val probeFinished = CompletableDeferred<Unit>()
        val probeCalls = AtomicInteger()
        withStartedBroker(
            healthOverrides = JsonObject().put("detailedOutput", true).put("timeoutMs", 300),
            storageDecorator = { delegate ->
                object : StorageManager by delegate {
                    override fun checkReadiness() {
                        probeCalls.incrementAndGet()
                        probeEntered.complete(Unit)
                        try {
                            releaseProbe.await()
                            delegate.checkReadiness()
                        } finally {
                            probeFinished.complete(Unit)
                        }
                    }
                }
            },
            beforeShutdown = { releaseProbe.countDown() }
        ) { healthPort, _ ->
            val port = Application.config.api.port
            val credentials = JsonObject().put("username", "first-operator").put("password", "bootstrap-password")
            val bootstrap = apiRequest(port, "/api/bootstrap/admin", body = credentials)
            assertEquals(200, bootstrap.statusCode(), "Real administrator bootstrap must finish before blocking the probe")
            val login = apiRequest(port, "/api/auth", body = credentials)
            assertEquals(200, login.statusCode())
            val token = JsonObject(login.body()).getString("token")
            assertTrue(!token.isNullOrBlank(), "Real administrator login must return a nonblank token")

            coroutineScope {
                try {
                    val pendingDetails = async {
                        withTimeout(1_000) { apiRequest(port, "/api/health/details", token = token) }
                    }
                    withTimeout(5_000) { probeEntered.await() }
                    val pendingReady = async {
                        withTimeout(1_000) {
                            getHealth(healthPort, "/ready", Duration.ofSeconds(1)).getOrThrow()
                        }
                    }
                    val details = pendingDetails.await()
                    assertEquals(503, details.statusCode(), "Blocked administrator details must meet its independent deadline")
                    assertEquals("DOWN", JsonObject(details.body()).getString("status"))
                    val ready = pendingReady.await()
                    assertEquals(503, ready.statusCode(), "Blocked public readiness must meet its independent deadline")
                    assertEquals(JsonObject().put("status", "DOWN"), JsonObject(ready.body()))
                    assertFalse(probeFinished.isCompleted, "HTTP waiter deadlines must retain the unfinished physical probe")
                    assertEquals(1, probeCalls.get(), "Management details and public readiness must share one physical probe")
                } finally {
                    // Release before coroutineScope waits for its children, including failed HTTP waits.
                    releaseProbe.countDown()
                }
            }
            withTimeout(5_000) { probeFinished.await() }
            val recoveredDetails = apiRequest(port, "/api/health/details", token = token)
            assertEquals(200, recoveredDetails.statusCode())
            assertEquals("UP", JsonObject(recoveredDetails.body()).getString("status"))
            val recoveredReady = getHealth(healthPort, "/ready").getOrThrow()
            assertEquals(200, recoveredReady.statusCode())
            assertEquals(JsonObject().put("status", "UP"), JsonObject(recoveredReady.body()))
        }
    }

    // 管理 API 要求真实客户端证书时，独立 loopback 探针仍须支持无客户端证书的普通 HTTP。
    @Test
    fun `required API mutual TLS keeps the independent health listener available without client certificates`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trustStore = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val trusted = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.TRUSTED)
        }
        val withoutCertificate = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.NONE)
        }
        val ssl = JsonObject().put("enabled", true)
            .put("keyStore", certificates.serverKeyStore.toString())
            .put("keyStorePassword", TlsTestCertificates.PASSWORD)
            .put("trustStore", trustStore.toString()).put("trustStorePassword", TlsTestCertificates.PASSWORD)
            .put("clientAuth", "REQUIRED").put("enabledProtocols", JsonArray(listOf("TLSv1.2")))
        withStartedBroker(apiOverrides = JsonObject().put("ssl", ssl)) { healthPort, _ ->
            val port = Application.config.api.port
            val credentials = JsonObject().put("username", "mtls-health-admin").put("password", "bootstrap-password")
            val bootstrap = apiRequest(port, "/api/bootstrap/admin", body = credentials, tlsClient = trusted)
            assertEquals(200, bootstrap.statusCode(), "The real trusted TLS client must reach administrator bootstrap")
            assertEquals(true, JsonObject(bootstrap.body()).getBoolean("success"))
            assertEquals(HttpClient.Version.HTTP_1_1, bootstrap.version())
            assertTrue(bootstrap.sslSession().isPresent, "The administrator bootstrap must use a real TLS session")
            assertEquals("TLSv1.2", bootstrap.sslSession().orElseThrow().protocol)
            assertTrue(trusted.certificateSelections.get() > 0, "The trusted client must select its real certificate")
            assertTrue(trusted.certificateChainReads.get() > 0, "The handshake must read the selected certificate chain")

            val rejected = runCatching {
                apiRequest(port, "/api/bootstrap/admin", body = credentials, tlsClient = withoutCertificate)
            }
            val failure = rejected.exceptionOrNull()
                ?: throw AssertionError("A client without a certificate must not obtain an HTTP business response")
            val causes = generateSequence(failure) { it.cause }.toList()
            if (causes.any { it.suppressed.isNotEmpty() || it is CancellationException || it is TimeoutException ||
                    it is HttpTimeoutException || it is SocketTimeoutException || it is ConnectException } ||
                causes.none { it is SSLException }) throw failure

            listOf("/health", "/ready").forEach { path ->
                val probe = getHealth(healthPort, path).getOrThrow()
                assertEquals(200, probe.statusCode(), "The independent HTTP probe must remain available at $path")
                assertEquals(JsonObject().put("status", "UP"), JsonObject(probe.body()))
            }
        }
    }

    // 原生存储只读故障须在管理详情中安全显示，且在恢复可写后重新就绪。
    @Test
    fun `administrator health details safely report and recover from native read only storage`() = runBlocking {
        withStartedBroker(healthOverrides = JsonObject().put("detailedOutput", true)) { healthPort, node ->
            val port = Application.config.api.port
            val credentials = JsonObject().put("username", "first-operator").put("password", "bootstrap-password")
            val bootstrap = apiRequest(port, "/api/bootstrap/admin", body = credentials)
            assertEquals(200, bootstrap.statusCode())
            val login = apiRequest(port, "/api/auth", body = credentials)
            assertEquals(200, login.statusCode())
            val token = JsonObject(login.body()).getString("token")
            assertTrue(!token.isNullOrBlank(), "Real administrator login must return a nonblank token")
            val healthy = apiRequest(port, "/api/health/details", token = token)
            assertEquals(200, healthy.statusCode(), "The real broker must be healthy before the native state transition")
            assertEquals("UP", JsonObject(healthy.body()).getString("status"))

            var primaryFailure: Throwable? = null
            try {
                runInterruptible(Dispatchers.IO) {
                    node.cluster().state(ClusterState.ACTIVE_READ_ONLY)
                    assertEquals(ClusterState.ACTIVE_READ_ONLY, node.cluster().state())
                }
                val details = apiRequest(port, "/api/health/details", token = token)
                assertEquals(503, details.statusCode(), "Read-only native storage must make administrator details unavailable")
                assertEquals("application/json", details.headers().firstValue("Content-Type").orElse("")
                    .substringBefore(';').trim().lowercase())
                assertEquals("no-store", details.headers().firstValue("Cache-Control").orElse("").trim().lowercase())
                val body = JsonObject(details.body())
                assertEquals(setOf("status", "timestamp", "components"), body.fieldNames())
                assertEquals("DOWN", body.getString("status"))
                Instant.parse(body.getString("timestamp"))
                val components = body.getJsonArray("components")
                assertEquals(2, components.size())
                val statuses = (0 until components.size()).associate { index ->
                    val component = components.getJsonObject(index)
                    assertEquals(setOf("name", "status", "responseTimeMs"), component.fieldNames(),
                        "Fault details must not expose native exceptions, configuration or runtime internals")
                    val responseTime = component.getValue("responseTimeMs")
                    assertTrue(responseTime is Number && responseTime.toDouble().isFinite() && responseTime.toDouble() >= 0,
                        "Each component must report a nonnegative numeric responseTimeMs")
                    component.getString("name") to component.getString("status")
                }
                assertEquals(mapOf("lifecycle" to "UP", "storage" to "DOWN"), statuses)
                val live = getHealth(healthPort, "/health").getOrThrow()
                assertEquals(200, live.statusCode())
                assertEquals(JsonObject().put("status", "UP"), JsonObject(live.body()))
            } catch (failure: Throwable) {
                primaryFailure = failure
                throw failure
            } finally {
                // Restore the real node before the fixture's BrokerLifecycle begins shutdown.
                val restoreFailure = withContext(NonCancellable) {
                    runCatching {
                        runInterruptible(Dispatchers.IO) {
                            node.cluster().state(ClusterState.ACTIVE)
                            assertEquals(ClusterState.ACTIVE, node.cluster().state())
                        }
                    }.exceptionOrNull()
                }
                if (restoreFailure != null) {
                    primaryFailure?.addSuppressed(restoreFailure) ?: throw restoreFailure
                }
            }
            val recovered = apiRequest(port, "/api/health/details", token = token)
            assertEquals(200, recovered.statusCode())
            assertEquals("UP", JsonObject(recovered.body()).getString("status"))
        }
    }

    private data class StartedBroker(val vertx: Vertx, val mainDeploymentId: String, val lifecycle: BrokerLifecycle)

    private data class StartedClusteredBroker(
        val vertx: Vertx,
        val clusterManager: IgniteClusterManager,
        val node: Ignite,
        val storage: StorageManager,
        val healthPort: Int
    )

    private suspend fun getHealth(
        port: Int,
        path: String,
        requestTimeout: Duration = Duration.ofSeconds(5)
    ): Result<HttpResponse<String>> = runInterruptible(Dispatchers.IO) {
        val client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2)).build()
        var primaryFailure: Throwable? = null
        try {
            val request = HttpRequest.newBuilder(URI("http://127.0.0.1:$port$path"))
                .timeout(requestTimeout).GET().build()
            // Keep the expected failure boundary at the actual independent GET.
            runCatching { client.send(request, HttpResponse.BodyHandlers.ofString()) }
                .onFailure { primaryFailure = it }
        } finally {
            runCatching {
                client.shutdownNow()
                check(client.awaitTermination(Duration.ofSeconds(5))) { "Independent health client did not terminate" }
            }.onFailure { cleanup -> primaryFailure?.addSuppressed(cleanup) ?: throw cleanup }
        }
    }

    private suspend fun apiRequest(
        port: Int,
        path: String,
        body: JsonObject? = null,
        token: String? = null,
        tlsClient: TlsTestCertificates.ClientContext? = null
    ): HttpResponse<String> = runInterruptible(Dispatchers.IO) {
        val builder = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2))
        if (tlsClient != null) {
            val parameters = tlsClient.context.defaultSSLParameters.apply {
                endpointIdentificationAlgorithm = "HTTPS"
                protocols = arrayOf("TLSv1.2")
            }
            builder.sslContext(tlsClient.context).sslParameters(parameters)
        }
        val client = builder.build()
        var primaryFailure: Throwable? = null
        try {
            val scheme = if (tlsClient == null) "http" else "https"
            val request = HttpRequest.newBuilder(URI("$scheme://127.0.0.1:$port$path"))
                .timeout(Duration.ofSeconds(5))
            if (body == null) request.GET()
            else request.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body.encode()))
            token?.let { request.header("Authorization", "Bearer $it") }
            client.send(request.build(), HttpResponse.BodyHandlers.ofString())
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            runCatching {
                client.shutdownNow()
                check(client.awaitTermination(Duration.ofSeconds(5))) { "Independent management API client did not terminate" }
            }.onFailure { cleanup -> primaryFailure?.addSuppressed(cleanup) ?: throw cleanup }
        }
    }

    private suspend fun withDirectHealthListener(
        healthOverrides: JsonObject = JsonObject(),
        test: suspend (Int) -> Unit
    ) {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2))
        var settlement: CompletableDeferred<Result<String>>? = null
        var observed = false
        var applicationMocked = false
        var primaryFailure: Throwable? = null
        try {
            mockkObject(Application)
            applicationMocked = true
            // 仅提供不可用的全局环境，不替换健康服务、真实路由或 HTTP 监听。
            every { Application.config } throws IllegalStateException("Standalone health fixture has no Application configuration")
            every { Application.nodeId } throws IllegalStateException("Standalone health fixture has no Application node ID")
            every { Application.isCluster } throws IllegalStateException("Standalone health fixture has no Application cluster state")

            val port = freePort()
            val health = JsonObject().put("enabled", true).put("port", port)
                .put("cacheSeconds", 0).put("timeoutMs", 3_000).mergeIn(healthOverrides)
            val settled = CompletableDeferred<Result<String>>()
            val deployment = vertx.deployVerticle(HealthCheckVerticle(), DeploymentOptions().setConfig(health))
            settlement = settled
            deployment.onComplete { result ->
                settled.complete(if (result.succeeded()) Result.success(result.result()) else Result.failure(result.cause()))
            }
            val outcome = withTimeout(5_000) { settled.await() }
            observed = true
            val id = outcome.getOrThrow()
            assertTrue(id in vertx.deploymentIDs(), "The real health listener must finish deployment before HTTP requests")
            withTimeout(10_000) { test(port) }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val cleanupFailure = withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                runCatching {
                    val outcome = settlement?.await()
                    if (!observed) outcome?.exceptionOrNull()?.let { failures.add(it) }
                    outcome?.getOrNull()?.let { id ->
                        if (id in vertx.deploymentIDs()) vertx.undeploy(id).coAwait()
                    }
                }.onFailure { failures.add(it) }
                runCatching { vertx.close().coAwait() }.onFailure { failures.add(it) }
                runCatching { if (applicationMocked) unmockkObject(Application) }.onFailure { failures.add(it) }
                failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
            }
            if (cleanupFailure != null) {
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    private suspend fun withStartedClusteredBroker(test: suspend StartedClusteredBroker.() -> Unit) {
        var node: Ignite? = null
        var clusterManager: IgniteClusterManager? = null
        var vertx: Vertx? = null
        var storage: StorageManager? = null
        var lifecycle: BrokerLifecycle? = null
        var buildSettlement: CompletableDeferred<Result<Vertx>>? = null
        var buildObserved = false
        var mainDeployment: Future<String>? = null
        var mainSettlement: CompletableDeferred<Result<String>>? = null
        var mainObserved = false
        var applicationMocked = false
        var primaryFailure: Throwable? = null
        try {
            val work = Files.createDirectory(directory.resolve("ignite-cluster"))
            val igniteConfiguration = nodeConfig(work).apply {
                consistentId = "health-readiness-cluster"
                setClusterStateOnStart(ClusterState.ACTIVE)
                sqlConfiguration = SqlConfiguration().apply {
                    setQueryEnginesConfiguration(
                        IndexingQueryEngineConfiguration(),
                        CalciteQueryEngineConfiguration().apply { isDefault = true }
                    )
                }
                binaryConfiguration = BinaryConfiguration().setCompactFooter(false)
                setCacheConfiguration(*listOf("__vertx.nodeInfo", "__vertx.subs").map { name ->
                    CacheConfiguration<String, Any>(name).apply {
                        cacheMode = CacheMode.REPLICATED
                        atomicityMode = CacheAtomicityMode.ATOMIC
                        writeSynchronizationMode = CacheWriteSynchronizationMode.FULL_SYNC
                    }
                }.toTypedArray())
            }
            val started = runInterruptible(Dispatchers.IO) {
                Ignition.start(igniteConfiguration).also { node = it }
            }
            val manager = IgniteClusterManager(started).also { clusterManager = it }
            val ports = generateSequence(::freePort).distinct().take(5).toList()
            val configuration = JsonObject()
                .put("vertx", JsonObject().put("eventLoopPoolSize", 2).put("workerPoolSize", 4)
                    .put("blockingTasks", JsonObject().put("maxConcurrent", 4).put("maxQueued", 64))
                    .put("eventBus", JsonObject().put("host", "127.0.0.1").put("port", ports[4]))
                    .put("cluster", JsonObject().put("enabled", true).put("clusterMode", "full")
                        .put("nodeId", "health-readiness-cluster").put("ha", false).put("quorumSize", 1)))
                .put("mqtt", JsonObject().put("allowAnonymous", true).put("checkAuthorization", false)
                    .put("connectionTimeout", 10_000)
                    .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", ports[0]))
                    .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", ports[1])))
                .put("api", JsonObject().put("port", ports[2])
                    .put("jwt", JsonObject().put("secret", "health-readiness-test-jwt-secret-not-for-production")))
                .put("health", JsonObject().put("enabled", true).put("port", ports[3])
                    .put("cacheSeconds", 60).put("timeoutMs", 3_000))
            val config = TaiyiConfig.fromJson(configuration)
            val options = config.vertx.toClusteredVertxOptions()
            val built = CompletableDeferred<Result<Vertx>>()
            val building = Vertx.builder().with(options).withClusterManager(manager).buildClustered()
            buildSettlement = built
            building.onComplete { result ->
                if (result.succeeded()) {
                    val instance = result.result()
                    vertx = instance
                    built.complete(Result.success(instance))
                } else built.complete(Result.failure(result.cause()))
            }
            val buildResult = withTimeout(30_000) { built.await() }
            buildObserved = true
            val runtime = buildResult.getOrThrow()
            runtime.configureBlockingTasks(maxConcurrent = 4, maxQueued = 64)
            val realStorage = runInterruptible(Dispatchers.IO) {
                IgniteStorageManager(started, CacheConfigurations.fromJson(JsonObject())).also { storage = it }
            }
            val clientManager = ClientManager(config.mqtt)
            val subscriptionTree = SubscriptionTreeManager(realStorage)
            val handlerRegistry = HandlerRegistry()
            val shardKeys = ShardingKeyGenerator()
            mockkObject(Application)
            applicationMocked = true
            every { Application.config } returns config
            every { Application.storageManager } returns realStorage
            every { Application.clientManager } returns clientManager
            every { Application.subTreeManager } returns subscriptionTree
            every { Application.handlerRegistry } returns handlerRegistry
            every { Application.shardKeyGenerator } returns shardKeys
            every { Application.nodeId } returns "health-readiness-cluster"
            every { Application.metricsCollector } returns null
            every { Application.isCluster } returns true
            every { Application.isSharding } returns false

            val settled = CompletableDeferred<Result<String>>()
            val deploying = runtime.deployVerticle(MainVerticle(), DeploymentOptions().setConfig(configuration))
            mainDeployment = deploying
            mainSettlement = settled
            deploying.onComplete { result ->
                settled.complete(if (result.succeeded()) Result.success(result.result()) else Result.failure(result.cause()))
            }
            BrokerLifecycle(runtime, realStorage, deploying).also { lifecycle = it }
            val mainResult = withTimeout(30_000) { settled.await() }
            mainObserved = true
            val id = mainResult.getOrThrow()
            assertTrue(id in runtime.deploymentIDs(), "The real clustered Main must finish before health is requested")
            withTimeout(15_000) { StartedClusteredBroker(runtime, manager, started, realStorage, ports[3]).test() }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val cleanupFailure = withContext(Dispatchers.Default + NonCancellable) {
                val failures = mutableListOf<Throwable>()
                suspend fun finish(action: suspend () -> Unit) {
                    runCatching { action() }.onFailure { failures.add(it) }
                }
                finish {
                    val result = buildSettlement?.await()
                    if (!buildObserved) result?.exceptionOrNull()?.let { throw it }
                }
                finish {
                    val result = mainSettlement?.await()
                    if (!mainObserved) result?.exceptionOrNull()?.let { throw it }
                }
                val instance = vertx
                val managerStorage = storage
                val owner = lifecycle ?: if (instance != null && managerStorage != null) {
                    BrokerLifecycle(instance, managerStorage, mainDeployment).also { lifecycle = it }
                } else null
                if (owner != null) {
                    finish { owner.shutdown() }
                } else {
                    finish { instance?.close()?.coAwait() }
                    if (instance == null) finish {
                        clusterManager?.takeIf { it.isActive }?.let { manager ->
                            val left = Promise.promise<Void>()
                            manager.leave(left)
                            left.future().coAwait()
                        }
                    }
                    finish {
                        runInterruptible(Dispatchers.IO) {
                            if (managerStorage != null) managerStorage.shutdown() else node?.close()
                        }
                    }
                }
                finish { if (applicationMocked) unmockkObject(Application) }
                failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
            }
            if (cleanupFailure != null) {
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    private suspend fun withStartedBroker(
        healthOverrides: JsonObject = JsonObject(),
        apiOverrides: JsonObject = JsonObject(),
        storageDecorator: (StorageManager) -> StorageManager = { it },
        beforeShutdown: () -> Unit = {},
        duringStartup: suspend (Int, Future<String>) -> Unit = { _, _ -> },
        test: suspend StartedBroker.(Int, Ignite) -> Unit
    ) {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        var node: Ignite? = null
        var storage: StorageManager? = null
        var lifecycle: BrokerLifecycle? = null
        var mainDeployment: Future<String>? = null
        val mainSettled = CompletableDeferred<Unit>()
        var applicationMocked = false
        var primaryFailure: Throwable? = null
        try {
            vertx.configureBlockingTasks(maxConcurrent = 4, maxQueued = 64)
            val work = Files.createTempDirectory(directory, "ignite-")
            val started = runInterruptible(Dispatchers.IO) {
                // Publish ownership before a cancellable handoff returns the node.
                Ignition.start(nodeConfig(work)).also { node = it }
            }
            val realManager = runInterruptible(Dispatchers.IO) {
                IgniteStorageManager(started, CacheConfigurations.fromJson(JsonObject())).also { storage = it }
            }
            val manager = storageDecorator(realManager).also { storage = it }
            val ports = generateSequence(::freePort).distinct().take(4).toList()
            val configuration = JsonObject()
                .put("mqtt", JsonObject().put("allowAnonymous", true).put("checkAuthorization", false)
                    .put("connectionTimeout", 10_000)
                    .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", ports[0]))
                    .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", ports[1])))
                .put("api", JsonObject().put("port", ports[2])
                    .put("jwt", JsonObject().put("secret", "health-readiness-test-jwt-secret-not-for-production"))
                    .mergeIn(apiOverrides, true))
                .put("health", JsonObject().put("enabled", true).put("port", ports[3])
                    .put("cacheSeconds", 0).put("timeoutMs", 3_000).mergeIn(healthOverrides))
            val config = TaiyiConfig.fromJson(configuration)
            val clientManager = ClientManager(config.mqtt)
            val subscriptionTree = SubscriptionTreeManager(manager)
            val handlerRegistry = HandlerRegistry()
            val shardKeys = ShardingKeyGenerator()
            // Stub only global getters with real instances. No Application fields
            // are overwritten, including globals that were previously uninitialized.
            mockkObject(Application)
            applicationMocked = true
            every { Application.config } returns config
            every { Application.storageManager } returns manager
            every { Application.clientManager } returns clientManager
            every { Application.subTreeManager } returns subscriptionTree
            every { Application.handlerRegistry } returns handlerRegistry
            every { Application.shardKeyGenerator } returns shardKeys
            every { Application.nodeId } returns "health-readiness-test"
            every { Application.metricsCollector } returns null
            every { Application.isCluster } returns false
            every { Application.isSharding } returns false

            val deploying = vertx.deployVerticle(MainVerticle(), DeploymentOptions().setConfig(configuration))
            mainDeployment = deploying
            // Register while this runtime is still alive, not during later cleanup.
            deploying.onComplete { mainSettled.complete(Unit) }
            val owner = BrokerLifecycle(vertx, manager, deploying).also { lifecycle = it }
            val id = withTimeout(30_000) {
                duringStartup(ports[3], deploying)
                deploying.coAwait()
            }
            assertTrue(id in vertx.deploymentIDs(), "The real Main must finish before health is requested")
            withTimeout(15_000) { StartedBroker(vertx, id, owner).test(ports[3], started) }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val cleanupFailure = try {
                withContext(Dispatchers.Default + NonCancellable) {
                    val failures = mutableListOf<Throwable>()
                    suspend fun finish(action: suspend () -> Unit) {
                        runCatching { action() }.onFailure { failures.add(it) }
                    }
                    finish { beforeShutdown() }
                    if (mainDeployment != null) finish { withTimeout(30_000) { mainSettled.await() } }
                    val owner = lifecycle ?: storage?.let { initializedStorage ->
                        BrokerLifecycle(vertx, initializedStorage, mainDeployment).also { lifecycle = it }
                    }
                    if (owner != null) {
                        // Drain Main and physical storage work before closing Vert.x
                        // and the real Ignite node, then restore the global getters.
                        finish { owner.shutdown() }
                    } else {
                        finish { vertx.close().coAwait() }
                        finish { runInterruptible(Dispatchers.IO) { node?.close() } }
                    }
                    failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
                }
            } finally {
                if (applicationMocked) unmockkObject(Application)
            }
            if (cleanupFailure != null) {
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    private fun nodeConfig(work: Path): IgniteConfiguration = IgniteConfiguration().apply {
        userAttributes = mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION)
        igniteInstanceName = "health-readiness-${UUID.randomUUID()}"
        localHost = "127.0.0.1"
        workDirectory = work.toString()
        gridLogger = Slf4jLogger()
        failureHandler = StopNodeFailureHandler()
        metricsLogFrequency = 0
        publicThreadPoolSize = 2
        systemThreadPoolSize = 2
        queryThreadPoolSize = 2
        stripedPoolSize = 2
        serviceThreadPoolSize = 2
        dataStreamerThreadPoolSize = 2
        asyncCallbackPoolSize = 2
        setUtilityCachePoolSize(2)
        managementThreadPoolSize = 2
        rebalanceThreadPoolSize = 1
        clientConnectorConfiguration = null
        connectorConfiguration = null
        val ports = generateSequence(::freePort).distinct().take(2).toList()
        discoverySpi = TcpDiscoverySpi().setLocalPort(ports[0]).setLocalPortRange(0).setJoinTimeout(10_000)
            .setIpFinder(TcpDiscoveryVmIpFinder().setAddresses(listOf("127.0.0.1:${ports[0]}")))
        communicationSpi = TcpCommunicationSpi().setLocalPort(ports[1]).setLocalPortRange(0)
        dataStorageConfiguration = DataStorageConfiguration().setDefaultDataRegionConfiguration(
            DataRegionConfiguration().setInitialSize(32L * 1024 * 1024).setMaxSize(256L * 1024 * 1024))
    }

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }
}
