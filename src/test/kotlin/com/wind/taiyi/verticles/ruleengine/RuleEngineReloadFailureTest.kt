package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.support.prepareEmptyOwnedSessionHeaderScan
import com.wind.taiyi.support.prepareEmptyOwnedSessionSchema
import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.ContinuousQuery
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.QueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import javax.cache.Cache

class RuleEngineReloadFailureTest {
    @ParameterizedTest // 三类配置的原生读取失败后，旧规则仍实际转发；保留首条非 Ignite 异常基线。
    @CsvSource(
        "CONNECTOR_CONFIGS, materialization, generic",
        "CONNECTOR_CONFIGS, query, ignite", "CONNECTOR_CONFIGS, materialization, ignite",
        "ACTION_CONFIGS, query, ignite", "ACTION_CONFIGS, materialization, ignite",
        "RULES, query, ignite", "RULES, materialization, ignite"
    )
    fun `failed configuration read preserves the working rule runtime`(cacheName: String, stage: String, kind: String) = withRuntime {
        deploy()
        assertForwarded("before-failure")

        val failureRead = CompletableDeferred<Unit>()
        val failure = if (kind == "ignite") IgniteException("native $cacheName $stage failed")
            else IllegalStateException("native $cacheName $stage failed")
        native.failRead(cacheName, stage, failure, failureRead)
        vertx.eventBus().send("rule.engine.config.reload", JsonObject())
        withTimeout(5_000) { failureRead.await() }

        val nextReloadRead = CompletableDeferred<Unit>()
        native.resetReads()
        native.onRows.set { name ->
            if (name == "CONNECTOR_CONFIGS") {
                nextReloadRead.complete(Unit)
                check(releaseNextReload.await(15, TimeUnit.SECONDS))
            }
        }
        vertx.eventBus().send("rule.engine.config.reload", JsonObject())
        // 两轮重载共用公共入口和串行锁，第二轮进入证明上一轮失败已经处理完成。
        withTimeout(5_000) { nextReloadRead.await() }
        assertForwarded("after-failed-reload-$cacheName-$stage-$kind")
    }

    @ParameterizedTest // 启动原生读取失败必须拒绝部署，恢复后允许重新部署并真实执行动作。
    @CsvSource(
        "CONNECTOR_CONFIGS, query", "CONNECTOR_CONFIGS, materialization",
        "ACTION_CONFIGS, query", "ACTION_CONFIGS, materialization",
        "RULES, query", "RULES, materialization"
    )
    fun `failed startup read rejects deployment and releases runtime ownership`(cacheName: String, stage: String) = withRuntime {
        val originalFailure = IgniteException("native startup $cacheName $stage failed")
        native.failRead(cacheName, stage, originalFailure)

        val deployment = withTimeout(20_000) {
            runCatching { vertx.deployVerticle(RuleEngineVerticle()).coAwait() }
        }

        assertTrue(generateSequence(deployment.exceptionOrNull()) { it.cause }.any { it === originalFailure },
            "A failed configuration read must fail deployment with its original cause")
        assertTrue(vertx.deploymentIDs().isEmpty(), "Failed startup must leave no live deployment")

        native.resetReads()
        deploy()
        assertForwarded("after-startup-recovery-$cacheName-$stage")
    }

    private fun withRuntime(test: suspend Runtime.() -> Unit) = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val releaseNextReload = CountDownLatch(1)
        val received = Channel<String>(2)
        var storage: IgniteStorageManager? = null
        try {
            val sink = vertx.createHttpServer().requestHandler { request ->
                request.bodyHandler { body ->
                    check(received.trySend(body.toString()).isSuccess)
                    request.response().end("ok")
                }
            }.listen(0, "127.0.0.1").coAwait()
            val native = NativeStorage("http://127.0.0.1:${sink.actualPort()}/ingest")
            storage = native.storage
            Application.storageManager = native.storage
            Application.config = TaiyiConfig.fromJson(JsonObject())
            Application.nodeId = "reload-failure-test"
            Runtime(vertx, native, received, releaseNextReload).test()
        } finally {
            releaseNextReload.countDown()
            try {
                withTimeout(20_000) { vertx.close().coAwait() }
            } finally {
                try {
                    storage?.shutdown()
                } finally {
                    received.cancel()
                    previousStorage?.let { Application.storageManager = it }
                    previousConfig?.let { Application.config = it }
                    previousNode?.let { Application.nodeId = it }
                }
            }
        }
    }

    private class Runtime(
        val vertx: Vertx,
        val native: NativeStorage,
        val received: Channel<String>,
        val releaseNextReload: CountDownLatch
    ) {
        suspend fun deploy(): String = withTimeout(20_000) { vertx.deployVerticle(RuleEngineVerticle()).coAwait() }

        suspend fun assertForwarded(marker: String) {
            val payload = JsonObject().put("marker", marker).encode()
            val event = JsonObject().put("eventType", "message.publish").put("clientid", "reload-client")
                .put("topic", "reload/forward").put("payload", payload.toByteArray())
            withTimeout(5_000) { vertx.eventBus().request<String>("rule.engine.event", event).coAwait() }
            val forwarded = withTimeout(5_000) { received.receive() }
            assertEquals(payload, JsonObject(forwarded).getString("payload"))
        }
    }

    private class NativeStorage(url: String) {
        val onQuery = AtomicReference<(String) -> Unit>({ })
        val onRows = AtomicReference<(String) -> Unit>({ })
        private val connector = ConnectorConfig("http-connector", "HTTP", ConnectorType.HTTP,
            mapOf("url" to url, "method" to "POST"))
        private val action = ActionConfig("forward-action", "Forward", ActionType.MESSAGE_FORWARD,
            connector.id, emptyMap(), executionMode = ExecutionMode.SEQUENTIAL)
        private val rule = RuleConfig("forward-rule", "Forward rule", "SELECT * FROM \"reload/forward\"",
            listOf(action.id), topicFilter = "reload/forward")
        private val ignite = mockk<Ignite>()
        private val caches = mutableMapOf<String, IgniteCache<Any, Any>>()
        val storage: IgniteStorageManager

        init {
            every { ignite.getOrCreateCache(any<CacheConfiguration<Any, Any>>()) } answers {
                val configuration = firstArg<CacheConfiguration<Any, Any>>()
                val name = configuration.name
                caches.getOrPut(name) {
                    mockk<IgniteCache<Any, Any>>(relaxed = true).also { cache ->
                every { cache.get(any()) } returns null
                        every { cache.name } returns name
                        every { cache.getConfiguration(any<Class<CacheConfiguration<Any, Any>>>()) } returns configuration
                        every { cache.get(any<Any>()) } answers { if (name == "ACTION_CONFIGS") action else null }
                        every { cache.query(any<SqlFieldsQuery>()) } answers {
                            onQuery.get().invoke(name)
                            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                                every { cursor.all } answers { onRows.get().invoke(name); rows(name) }
                            }
                        }
                        every { cache.query(any<ContinuousQuery<Any, Any>>()) } returns
                            mockk<QueryCursor<Cache.Entry<Any, Any>>>(relaxed = true)
                        cache.prepareEmptyOwnedSessionHeaderScan(configuration.name)
                    }
                }
            }
            every { ignite.cache<Any, Any>(any()) } answers { requireNotNull(caches[firstArg<String>()]) }
            every { ignite.close() } answers { }
            val creationLock = mockk<IgniteLock>()
            every { ignite.reentrantLock(any(), any(), any(), any()) } returns creationLock
            every { creationLock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
            every { creationLock.unlock() } returns Unit
            ignite.prepareEmptyOwnedSessionSchema()
            storage = IgniteStorageManager(ignite, CacheConfigurations.fromJson(JsonObject()))
        }

        fun failRead(cacheName: String, stage: String, failure: Exception, entered: CompletableDeferred<Unit>? = null) {
            val fail: (String) -> Unit = { name ->
                if (name == cacheName) {
                    entered?.complete(Unit)
                    throw failure
                }
            }
            if (stage == "query") onQuery.set(fail) else onRows.set(fail)
        }

        fun resetReads() {
            onQuery.set { }
            onRows.set { }
        }

        private fun rows(name: String): List<List<Any?>> = when (name) {
            "CONNECTOR_CONFIGS" -> listOf(listOf(connector.id, connector.name, connector.type, connector.configParams))
            "ACTION_CONFIGS" -> listOf(listOf(action))
            "RULES" -> listOf(listOf(rule.ruleId, rule.name, rule.script, rule.actionIds, rule.topicFilter,
                rule.eventType, rule.conditionType, true, rule.priority, rule.description))
            else -> emptyList()
        }
    }
}
