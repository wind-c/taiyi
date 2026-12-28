package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerPosition
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.BrokerLifecycle
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.verticles.transport.handler.connect.ConnectMessage
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.Vertx
import io.vertx.core.Future
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttClientOptions
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.junit.jupiter.api.io.TempDir
import org.mockito.kotlin.any as mockitoAny
import org.mockito.kotlin.anyOrNull
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.eq
import org.mockito.kotlin.whenever
import java.nio.file.Path
import java.net.ServerSocket
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class MainShutdownTest {
    @TempDir
    lateinit var work: Path
    @ParameterizedTest
    @ValueSource(strings = ["full", "sharding"])
    fun `cluster configuration rejects multiple owners before starting children`(mode: String) = runBlocking {
        val vertx = Vertx.vertx()
        val config = JsonObject()
            .put("vertx", JsonObject().put("cluster", JsonObject().put("enabled", true).put("clusterMode", mode)))
            .put("verticles", JsonObject().put(if (mode == "full") "remote" else "sharding",
                JsonObject().put("instances", 2)))
        try {
            val failure = runCatching {
                vertx.deployVerticle(MainVerticle(), io.vertx.core.DeploymentOptions().setConfig(config)).coAwait()
            }.exceptionOrNull()
            assertNotNull(failure)
            assertTrue(failure?.message.orEmpty().contains("one cluster subscription owner"),
                "Unsupported owner counts must fail validation before acquiring resources: $failure")
            assertTrue(vertx.deploymentIDs().isEmpty())
        } finally {
            vertx.close().coAwait()
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `shutdown waits for final MQTT save before releasing owned deployments`(closeBroker: Boolean) = runBlocking {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousManager = runCatching { Application.clientManager }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousMetrics = Application.metricsCollector
        val previousCluster = Application.isCluster
        val previousSharding = Application.isSharding
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val tcpPort = ServerSocket(0).use { it.localPort }
        val config = JsonObject()
            .put("mqtt", JsonObject().put("allowAnonymous", true)
                .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", tcpPort))
                .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", 0)))
            .put("api", JsonObject().put("port", 0)
                .put("jwt", JsonObject().put("secret", "main-shutdown-test-secret")))
        val releaseSave = CountDownLatch(1)
        var testStore: OwnedSessionTestStore? = null
        var testFailure: Throwable? = null
        try {
            val store = OwnedSessionTestStore("main-shutdown-test", work).also { testStore = it }
            val storage = store.storage
            every { storage.ruleStorage.getAllEnabledRules() } returns emptyList()
            every { storage.actionConfigStorage.getAllActionConfigs() } returns emptyList()
            every { storage.connectorConfigStorage.getAllConnectorConfigs() } returns emptyList()
            Application.config = TaiyiConfig.fromJson(config)
            Application.storageManager = storage
            Application.clientManager = ClientManager(Application.config.mqtt)
            Application.subTreeManager = SubscriptionTreeManager(storage)
            Application.handlerRegistry = HandlerRegistry()
            val connectCompleted = CompletableDeferred<Unit>()
            Application.handlerRegistry.register(MessageType.CONNECT,
                ConnectCompletionHandler(connectCompleted), HandlerPosition.LAST)
            Application.nodeId = "main-shutdown-test"
            Application.isCluster = false
            Application.isSharding = false
            Application.metricsCollector = null
            val deployment = vertx.deployVerticle(MainVerticle(),
                io.vertx.core.DeploymentOptions().setConfig(config)).coAwait()
            val peer = io.vertx.mqtt.MqttClient.create(vertx,
                MqttClientOptions().setClientId("persistent-shutdown").setCleanSession(false))
            peer.connect(tcpPort, "127.0.0.1").coAwait()
            // CONNACK precedes the final metadata write; wait before reconfiguring its storage spy.
            withTimeout(5_000) { connectCompleted.await() }
            val runtime = requireNotNull(Application.clientManager.getClient("persistent-shutdown"))
            val saving = CompletableDeferred<Unit>()
            doAnswer {
                saving.complete(Unit)
                check(releaseSave.await(10, TimeUnit.SECONDS))
                it.callRealMethod()
            }.whenever(store.owned).disconnect(eq(requireNotNull(runtime.sessionOwner)), anyOrNull(), mockitoAny(), anyOrNull())
            every { storage.shutdown() } answers {
                assertTrue(runtime.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
                assertTrue(vertx.deploymentIDs().isEmpty(), "Storage must outlive all deployments")
            }

            val shutdown = scope.async {
                if (closeBroker) BrokerLifecycle(vertx, storage, Future.succeededFuture(deployment)).shutdown()
                else vertx.eventBus().request<Void>(MainVerticle.SHUTDOWN_ADDRESS, JsonObject(),
                    DeliveryOptions().setLocalOnly(true).setSendTimeout(10_000)).coAwait()
                true
            }
            withTimeout(5_000) {
                select {
                    saving.onAwait { }
                    shutdown.onAwait { error("Shutdown replied before final save started") }
                }
            }
            assertFalse(shutdown.isCompleted, "Shutdown must wait for the final physical save")
            releaseSave.countDown()
            assertNotNull(withTimeoutOrNull(5_000) { shutdown.await() })
            assertTrue(runtime.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
            assertEquals(0, Application.clientManager.getActiveClientCount())
            assertEquals(if (closeBroker) emptySet() else setOf(deployment), vertx.deploymentIDs())
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            releaseSave.countDown()
            withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                runCatching { scope.coroutineContext.job.cancelAndJoin() }.onFailure { failures.add(it) }
                runCatching { vertx.close().coAwait() }.onFailure { failures.add(it) }
                runCatching { testStore?.close() }.onFailure { failures.add(it) }
                runCatching {
                    previousConfig?.let { Application.config = it }
                    previousStorage?.let { Application.storageManager = it }
                    previousManager?.let { Application.clientManager = it }
                    previousTree?.let { Application.subTreeManager = it }
                    previousHandlers?.let { Application.handlerRegistry = it }
                    previousNode?.let { Application.nodeId = it }
                    Application.metricsCollector = previousMetrics
                    Application.isCluster = previousCluster
                    Application.isSharding = previousSharding
                }.onFailure { failures.add(it) }
                val primary = testFailure ?: failures.firstOrNull()
                if (primary != null) {
                    failures.filter { it !== primary }.forEach { primary.addSuppressed(it) }
                    if (testFailure == null) throw primary
                }
            }
        }
    }
    private class ConnectCompletionHandler(private val completed: CompletableDeferred<Unit>) : StepHandler<ConnectMessage>() {
        override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) {
            next()
            if (context.message.endpoint.clientIdentifier() == "persistent-shutdown") completed.complete(Unit)
        }
    }
}
