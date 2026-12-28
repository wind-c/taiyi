package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.Application
import com.wind.taiyi.storage.ActionConfigStorage as ActionConfigStorageInterface
import com.wind.taiyi.storage.ConnectorConfigStorage
import com.wind.taiyi.storage.RuleStorage
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.producer.HttpConnector
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Job
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.camel.CamelContext
import org.apache.camel.support.LifecycleStrategySupport
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class RuleEngineLifecycleTest {
    @Test
    fun `saturated blocking capacity preserves listener and runtime cleanup during undeploy`() = withRuntime {
        coroutineScope {
            vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
            val entered = CompletableDeferred<Unit>()
            val release = CountDownLatch(1)
            val physicalFinished = AtomicBoolean(false)
            val listenersClosed = AtomicInteger()
            every { storage.registerAsyncListener(any(), any()) } answers {
                AutoCloseable {
                    assertTrue(physicalFinished.get(), "Cleanup must await blocking capacity rather than bypass it")
                    listenersClosed.incrementAndGet()
                }
            }
            val deployment = vertx.deployVerticle(verticle).coAwait()
            val holding = async {
                vertx.orCreateContext.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                    physicalFinished.set(true)
                }
            }
            try {
                withTimeout(5_000) { entered.await() }
                val stopping = async { vertx.undeploy(deployment).coAwait(); true }

                assertNull(withTimeoutOrNull(150) { stopping.await() },
                    "Saturation must delay required cleanup instead of rejecting and losing it")
                assertEquals(0, listenersClosed.get())
                assertEquals(0, cleaned.get())
                assertTrue(context.get()?.isStarted == true)

                release.countDown()
                withTimeout(5_000) { holding.await(); stopping.await() }
                assertEquals(3, listenersClosed.get(), "All owned cache callbacks must close after capacity returns")
                assertEquals(1, cleaned.get())
                assertNull(ConnectorFactory.get(config.id))
                assertTrue(context.get()?.isStopped == true)
            } finally {
                release.countDown()
            }
        }
    }

    @Test
    fun `second deployment fails without cleaning the live global runtime owner`() = withRuntime {
        val deployment = vertx.deployVerticle(verticle).coAwait()
        val liveContext = context.get()

        val duplicate = runCatching { vertx.deployVerticle(RuleEngineVerticle()).coAwait() }

        assertTrue(duplicate.isFailure, "The global rule factories require a single runtime owner")
        assertEquals(0, cleaned.get(), "Rejecting a duplicate deployment must not clean the live runtime")
        assertTrue(liveContext.isStarted, "The first deployment must keep its Camel context")
        assertTrue(ConnectorFactory.get(config.id) != null)

        vertx.undeploy(deployment).coAwait()
        assertEquals(1, cleaned.get())
        assertTrue(liveContext.isStopped)
    }

    @Test
    fun `undeploy waits for physical configuration reload before cleaning Camel and factories`() = withRuntime {
        coroutineScope {
            val readingReload = CompletableDeferred<Unit>()
            val camelStopping = CompletableDeferred<Unit>()
            val release = CountDownLatch(1)
            val deployment = vertx.deployVerticle(verticle).coAwait()
            every { connectors.getAllConnectorConfigs() } answers {
                readingReload.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
                listOf(config)
            }
            context.get().addLifecycleStrategy(object : LifecycleStrategySupport() {
                override fun onContextStopping(context: CamelContext) {
                    camelStopping.complete(Unit)
                }
            })
            vertx.eventBus().send("rule.engine.config.reload", JsonObject())
            try {
                withTimeout(5_000) { readingReload.await() }
                val stopping = async { vertx.undeploy(deployment).coAwait() }

                assertNull(withTimeoutOrNull(500) { camelStopping.await() },
                    "Camel must stay alive until the physical reload worker finishes")

                release.countDown()
                withTimeout(5_000) { stopping.await() }
                assertNull(ConnectorFactory.get(config.id), "A late reload must not resurrect a stopped connector")
                assertTrue(context.get()?.isStopped == true)
            } finally {
                release.countDown()
            }
        }
    }

    @Test
    fun `undeploy closes owned cache callbacks before cleaning runtime and rejects new requests`() = withRuntime {
        coroutineScope {
            val closing = CompletableDeferred<Unit>()
            val release = CountDownLatch(1)
            every { storage.registerAsyncListener(CacheName.RULES, any()) } returns AutoCloseable {
                closing.complete(Unit)
                check(release.await(5, TimeUnit.SECONDS))
            }
            val deployment = vertx.deployVerticle(verticle).coAwait()
            val stopping = async { vertx.undeploy(deployment).coAwait(); true }
            try {
                val closesCallbackFirst = withTimeout(5_000) {
                    select {
                        closing.onAwait { true }
                        stopping.onAwait { false }
                    }
                }
                assertTrue(closesCallbackFirst, "Undeploy must close its owned cache callback registration")
                assertFalse(stopping.isCompleted, "An executing callback must drain before undeploy completes")
                assertEquals(0, cleaned.get(), "Connectors must stay alive until cache callbacks finish")
                assertTrue(context.get()?.isStarted == true)

                val request = runCatching {
                    vertx.eventBus().request<JsonObject>("rule.engine.rule.list", JsonObject(),
                        DeliveryOptions().setSendTimeout(500)).coAwait()
                }
                val rejection = request.exceptionOrNull()
                assertTrue(rejection is ReplyException &&
                    (rejection.failureType() == ReplyFailure.NO_HANDLERS || rejection.failureCode() == 503),
                    "Stopping must reject new requests rather than execute them or leave them waiting")

                release.countDown()
                withTimeout(5_000) { stopping.await() }
                assertEquals(1, cleaned.get())
                assertTrue(context.get()?.isStopped == true)
            } finally {
                release.countDown()
            }
        }
    }

    @Test
    fun `failed startup closes created connectors and Camel before completing deployment failure`() = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val storage = mockk<StorageManager>(relaxed = true)
        val connectors = mockk<ConnectorConfigStorage>()
        val actions = mockk<ActionConfigStorageInterface>()
        val rules = mockk<RuleStorage>(relaxed = true)
        val config = ConnectorConfig("startup-connector", "startup", ConnectorType.HTTP, emptyMap())
        val context = AtomicReference<CamelContext>()
        val cleaned = AtomicBoolean(false)
        val startupFailure = IllegalStateException("CQ registration unavailable")
        every { storage.connectorConfigStorage } returns connectors
        every { storage.actionConfigStorage } returns actions
        every { storage.ruleStorage } returns rules
        every { connectors.getAllConnectorConfigs() } returns listOf(config)
        every { actions.getAllActionConfigs() } returns emptyList()
        every { rules.getAllEnabledRules() } returns emptyList()
        // 三列表现在先全部读取；在运行态已创建后的CQ注册阶段注入故障，继续验证回滚。
        every { storage.registerAsyncListener(CacheName.RULES, any()) } throws startupFailure
        ConnectorFactory.register(ConnectorType.HTTP) { _, camel ->
            context.set(camel)
            mockk<Connector>(relaxed = true).also { connector ->
                every { connector.config } returns config
                every { connector.camelContext } returns camel
                every { connector.cleanup() } answers { cleaned.set(true) }
            }
        }
        Application.storageManager = storage
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val verticle = RuleEngineVerticle()
        try {
            val deployment = runCatching { withTimeout(10_000) { vertx.deployVerticle(verticle).coAwait() } }

            assertTrue(deployment.isFailure)
            assertTrue(generateSequence(deployment.exceptionOrNull()) { it.cause }
                .any { it.message == startupFailure.message }, "The original startup failure must remain observable")
            assertTrue(cleaned.get(), "A failed deployment must clean connectors created before the failure")
            assertTrue(context.get()?.isStopped == true, "The created Camel context must stop before failure completes")
            withTimeout(1_000) { verticle.coroutineContext[Job]?.join() }
            assertTrue(verticle.coroutineContext[Job]?.isCompleted == true, "A failed deployment must release its coroutine owner")
        } finally {
            ConnectorFactory.cleanupAll()
            context.get()?.stop()
            verticle.coroutineContext[Job]?.cancel()
            vertx.close().coAwait()
            ConnectorFactory.register(ConnectorType.HTTP, ::HttpConnector)
            previousStorage?.let { Application.storageManager = it }
        }
    }

    private fun withRuntime(test: suspend Runtime.() -> Unit) = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val runtime = Runtime()
        Application.storageManager = runtime.storage
        try {
            runtime.test()
        } finally {
            runtime.vertx.close().coAwait()
            ConnectorFactory.cleanupAll()
            runtime.context.get()?.stop()
            ConnectorFactory.register(ConnectorType.HTTP, ::HttpConnector)
            previousStorage?.let { Application.storageManager = it }
        }
    }

    private class Runtime {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val storage = mockk<StorageManager>(relaxed = true)
        val connectors = mockk<ConnectorConfigStorage>()
        val actions = mockk<ActionConfigStorageInterface>()
        val rules = mockk<RuleStorage>(relaxed = true)
        val config = ConnectorConfig("owned-connector", "owned", ConnectorType.HTTP, emptyMap())
        val context = AtomicReference<CamelContext>()
        val cleaned = AtomicInteger()
        val verticle = RuleEngineVerticle()

        init {
            every { storage.connectorConfigStorage } returns connectors
            every { storage.actionConfigStorage } returns actions
            every { storage.ruleStorage } returns rules
            every { storage.registerAsyncListener(any(), any()) } answers { AutoCloseable { } }
            every { connectors.getAllConnectorConfigs() } returns listOf(config)
            every { actions.getAllActionConfigs() } returns emptyList()
            every { rules.getAllEnabledRules() } returns emptyList()
            ConnectorFactory.register(ConnectorType.HTTP) { _, camel ->
                context.set(camel)
                mockk<Connector>(relaxed = true).also { connector ->
                    every { connector.config } returns config
                    every { connector.camelContext } returns camel
                    every { connector.cleanup() } answers { cleaned.incrementAndGet(); Unit }
                }
            }
        }
    }
}
