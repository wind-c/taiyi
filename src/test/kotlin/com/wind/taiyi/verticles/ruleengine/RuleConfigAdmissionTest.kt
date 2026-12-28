package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.support.prepareEmptyOwnedSessionHeaderScan
import com.wind.taiyi.support.prepareEmptyOwnedSessionSchema
import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.Context
import io.vertx.core.DeploymentOptions
import io.vertx.core.ThreadingModel
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.job
import kotlinx.coroutines.delay
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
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
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import java.util.stream.Stream
import javax.cache.Cache

class RuleConfigAdmissionTest {
    companion object {
        @JvmStatic
        fun operationsAndModels(): Stream<Arguments> = Operation.entries.flatMap { operation ->
            listOf(ThreadingModel.EVENT_LOOP, ThreadingModel.WORKER).map { Arguments.of(operation, it) }
        }.stream()
    }

    @ParameterizedTest
    @MethodSource("operationsAndModels")
    fun `saturated rule operation does not reach native storage and recovers`(operation: Operation, model: ThreadingModel) = withRuntime {
        coroutineScope {
            deploy(model)
            val calls = AtomicInteger()
            val onEventLoop = AtomicBoolean()
            native.onOperation.set {
                calls.incrementAndGet()
                if (Context.isOnEventLoopThread()) onEventLoop.set(true)
            }
            val entered = CompletableDeferred<Unit>()
            val holding = async {
                vertx.orCreateContext.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            try {
                withTimeout(5_000) { entered.await() }
                val rejected = withTimeout(5_000) { runCatching { request(operation) } }
                assertEquals(0, calls.get(), "Saturation must reject before any native rule operation")
                assertEquals(500, assertInstanceOf(ReplyException::class.java, rejected.exceptionOrNull()).failureCode())

                release.countDown()
                withTimeout(5_000) { holding.await() }
                val response = request(operation)
                when (operation) {
                    Operation.GET -> assertEquals("Existing rule", response.getString("name"))
                    Operation.LIST -> assertEquals("existing-rule", response.getJsonArray("rules").getJsonObject(0).getString("ruleId"))
                    else -> assertTrue(response.getBoolean("success"))
                }
                assertTrue(calls.get() > 0, "Recovery must admit a real storage operation")
                assertFalse(onEventLoop.get(), "Native rule operations must run off the event loop")
            } finally {
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @MethodSource("operationsAndModels")
    fun `undeploy cancels rule request while draining native operation without late notification`(operation: Operation, model: ThreadingModel) =
        withRuntime(maxConcurrent = 2) {
            coroutineScope {
                val deployment = deploy(model)
                val connector = requireNotNull(ConnectorFactory.get("managed-connector"))
                val camel = connector.camelContext
                val entered = CompletableDeferred<Unit>()
                val resumed = AtomicBoolean()
                native.onOperation.set { step ->
                    if (step == operation.nativeStep) {
                        entered.complete(Unit)
                        check(release.await(15, TimeUnit.SECONDS))
                        resumed.set(true)
                    }
                }
                val pendingRequest = async { runCatching { request(operation) } }
                try {
                    withTimeout(5_000) { entered.await() }
                    // Snapshot existing public owners before undeploy launches its own stop coroutine.
                    val owners = verticle.coroutineContext.job.children.toList()
                    assertTrue(owners.isNotEmpty())
                    val stopping = async { vertx.undeploy(deployment).coAwait() }
                    withTimeout(5_000) { native.callbacksClosed.await() }
                    withTimeout(5_000) {
                        while (owners.any { !it.isCancelled && !it.isCompleted }) delay(10)
                    }
                    assertTrue(owners.any { it.isCancelled }, "The suspended request owner must actually be cancelled")
                    assertEquals(3, native.closedCursors.get())
                    assertFalse(stopping.isCompleted, "Stop must await physical work after CQ cleanup and caller cancellation")
                    assertFalse(resumed.get())
                    assertSame(connector, ConnectorFactory.get("managed-connector"))
                    assertTrue(camel.isStarted)
                    assertEquals(0, published.get())

                    release.countDown()
                    val result = withTimeout(5_000) { stopping.await(); pendingRequest.await() }
                    val failure = assertInstanceOf(ReplyException::class.java, result.exceptionOrNull())
                    assertEquals(ReplyFailure.RECIPIENT_FAILURE, failure.failureType())
                    assertEquals(ReplyFailure.RECIPIENT_FAILURE.toInt(), failure.failureCode(),
                        "Caller cancellation must reach the framework instead of a local 500 or success=false")
                    assertTrue(resumed.get())
                    assertEquals(0, published.get(), "A completed write must not notify after its request owner was cancelled")
                    assertTrue(camel.isStopped)
                    assertNull(ConnectorFactory.get("managed-connector"))
                    assertEquals(0, RuleFactory.ruleCount)
                } finally {
                    release.countDown()
                }
            }
        }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `rule management lifecycle exposes persisted state and notifies only successful changes`(model: ThreadingModel) =
        withRuntime(maxConcurrent = 4) {
            deploy(model)
            assertTrue(request(Operation.CREATE, "lifecycle-rule").getBoolean("success"))
            assertEquals("Created rule", request(Operation.GET, "lifecycle-rule").getString("name"))
            val listed = request(Operation.LIST).getJsonArray("rules")
            assertTrue((0 until listed.size()).any { listed.getJsonObject(it).getString("ruleId") == "lifecycle-rule" })
            assertTrue(request(Operation.UPDATE, "lifecycle-rule").getBoolean("success"))
            val updated = request(Operation.GET, "lifecycle-rule")
            assertEquals("Updated rule", updated.getString("name"))
            assertEquals("updated/topic", updated.getString("topicFilter"))
            assertTrue(request(Operation.ENABLE, "lifecycle-rule").getBoolean("success"))
            assertTrue(request(Operation.GET, "lifecycle-rule").getBoolean("enabled"))
            assertTrue(request(Operation.DISABLE, "lifecycle-rule").getBoolean("success"))
            assertFalse(request(Operation.GET, "lifecycle-rule").getBoolean("enabled"))
            assertTrue(request(Operation.DELETE, "lifecycle-rule").getBoolean("success"))
            val missing = withTimeout(5_000) { runCatching { request(Operation.GET, "lifecycle-rule") } }
            assertEquals(404, assertInstanceOf(ReplyException::class.java, missing.exceptionOrNull()).failureCode())
            assertFalse(request(Operation.DELETE, "lifecycle-rule").getBoolean("success"))
            assertEquals(5, published.get(), "Only the five successful writes publish reload")
            repeat(5) { withTimeout(5_000) { notifications.receive() } }
            assertFalse(publicationBeforeCommit.get())
        }

    @ParameterizedTest
    @EnumSource(value = Operation::class, names = ["CREATE", "UPDATE", "DELETE", "ENABLE", "DISABLE"])
    fun `rule change publishes reload only after native commit`(operation: Operation) = withRuntime(maxConcurrent = 4) {
        coroutineScope {
            deploy()
            val entered = CompletableDeferred<Unit>()
            native.onOperation.set { step ->
                if (step == operation.nativeStep) {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            val pending = async { request(operation) }
            try {
                withTimeout(5_000) { entered.await() }
                assertFalse(pending.isCompleted)
                assertFalse(native.writeCompleted.get())
                assertEquals(0, published.get(), "A physically unfinished write must not publish reload")

                release.countDown()
                assertTrue(withTimeout(5_000) { pending.await() }.getBoolean("success"))
                withTimeout(5_000) { notifications.receive() }
                assertTrue(native.writeCompleted.get())
                assertEquals(1, published.get())
                assertFalse(publicationBeforeCommit.get())
            } finally {
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Operation::class)
    fun `native Ignite failure preserves rule response contract without notification`(operation: Operation) = withRuntime {
        deploy()
        native.onOperation.set { step ->
            if (step == operation.nativeStep) throw IgniteException("native rule operation failed")
        }
        val result = withTimeout(5_000) { runCatching { request(operation) } }
        when (operation) {
            Operation.GET -> assertEquals(404, assertInstanceOf(ReplyException::class.java, result.exceptionOrNull()).failureCode())
            Operation.LIST -> assertEquals(500, assertInstanceOf(ReplyException::class.java, result.exceptionOrNull()).failureCode())
            else -> assertFalse(result.getOrThrow().getBoolean("success"))
        }
        assertEquals(0, published.get())

        native.onOperation.set { }
        assertEquals("Existing rule", request(Operation.GET).getString("name"), "Failure must release shared capacity")
    }

    @ParameterizedTest
    @EnumSource(value = Operation::class, names = ["GET", "UPDATE"])
    fun `unexpected storage failure retains update false and get error semantics`(operation: Operation) = withRuntime {
        deploy()
        native.onOperation.set { step ->
            if (step == operation.nativeStep) throw IllegalStateException("unexpected native rule failure")
        }
        val result = withTimeout(5_000) { runCatching { request(operation) } }
        if (operation == Operation.UPDATE) assertFalse(result.getOrThrow().getBoolean("success"))
        else assertEquals(500, assertInstanceOf(ReplyException::class.java, result.exceptionOrNull()).failureCode())
        assertEquals(0, published.get())

        native.onOperation.set { }
        assertEquals("Existing rule", request(Operation.GET).getString("name"))
    }

    @ParameterizedTest
    @EnumSource(value = Operation::class, names = ["UPDATE", "DELETE", "ENABLE", "DISABLE"])
    fun `missing rule mutation returns false without reload`(operation: Operation) = withRuntime {
        deploy()
        assertFalse(request(operation, "absent-rule").getBoolean("success"))
        assertEquals(0, published.get())
    }

    enum class Operation(val nativeStep: String) {
        CREATE("put"), GET("get"), LIST("all"), UPDATE("all"), DELETE("remove"), ENABLE("all"), DISABLE("all")
    }

    private fun withRuntime(maxConcurrent: Int = 1, test: suspend Runtime.() -> Unit) = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val release = CountDownLatch(1)
        val notifications = Channel<Unit>(32)
        val published = AtomicInteger()
        val publicationBeforeCommit = AtomicBoolean()
        var storage: IgniteStorageManager? = null
        try {
            val native = NativeStorage()
            storage = native.storage
            Application.storageManager = native.storage
            Application.config = TaiyiConfig.fromJson(JsonObject())
            Application.nodeId = "rule-config-admission-test"
            vertx.configureBlockingTasks(maxConcurrent, maxQueued = 0)
            vertx.eventBus().addOutboundInterceptor<Any> { delivery ->
                if (delivery.message().address() == "rule.engine.config.reload") {
                    if (!native.writeCompleted.get()) publicationBeforeCommit.set(true)
                    published.incrementAndGet()
                }
                delivery.next()
            }
            val observer = vertx.eventBus().consumer<JsonObject>("rule.engine.config.reload") {
                check(notifications.trySend(Unit).isSuccess)
            }
            observer.completion().coAwait()
            Runtime(vertx, native, notifications, published, publicationBeforeCommit, release).test()
        } finally {
            release.countDown()
            try {
                withTimeout(20_000) { vertx.close().coAwait() }
            } finally {
                try {
                    storage?.shutdown()
                } finally {
                    notifications.cancel()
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
        val notifications: Channel<Unit>,
        val published: AtomicInteger,
        val publicationBeforeCommit: AtomicBoolean,
        val release: CountDownLatch
    ) {
        lateinit var verticle: RuleEngineVerticle

        suspend fun deploy(model: ThreadingModel = ThreadingModel.WORKER): String = withTimeout(20_000) {
            verticle = RuleEngineVerticle()
            vertx.deployVerticle(verticle, DeploymentOptions().setThreadingModel(model)).coAwait()
        }

        suspend fun request(operation: Operation, ruleId: String = if (operation == Operation.CREATE) "created-rule" else "existing-rule"): JsonObject {
            val body = when (operation) {
                Operation.CREATE -> JsonObject().put("ruleId", ruleId).put("name", "Created rule")
                    .put("script", "SELECT * FROM \"managed/topic\"").put("topicFilter", "managed/topic")
                    .put("enabled", false)
                Operation.GET -> JsonObject().put("ruleId", ruleId)
                Operation.DELETE, Operation.ENABLE, Operation.DISABLE -> JsonObject().put("ruleId", ruleId)
                Operation.LIST -> JsonObject()
                Operation.UPDATE -> JsonObject().put("ruleId", ruleId).put("rule",
                    JsonObject().put("ruleId", ruleId).put("name", "Updated rule")
                        .put("script", "SELECT * FROM \"updated/topic\"").put("topicFilter", "updated/topic")
                        .put("enabled", false))
            }
            return withTimeout(5_000) {
                vertx.eventBus().request<JsonObject>("rule.engine.rule.${operation.name.lowercase()}", body).coAwait().body()
            }
        }
    }

    private class NativeStorage {
        val onOperation = AtomicReference<(String) -> Unit>({ })
        val closedCursors = AtomicInteger()
        val callbacksClosed = CompletableDeferred<Unit>()
        val writeCompleted = AtomicBoolean()
        private val rules = ConcurrentHashMap<String, RuleConfig>().apply {
            put("existing-rule", RuleConfig("existing-rule", "Existing rule", "SELECT * FROM \"managed/topic\"",
                emptyList(), topicFilter = "managed/topic", enabled = false))
        }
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
                        every { cache.get(any<Any>()) } answers {
                            if (name == "RULES") {
                                onOperation.get().invoke("get")
                                rules[firstArg<String>()]
                            } else null
                        }
                        every { cache.put(any<Any>(), any<Any>()) } answers {
                            if (name == "PUBLICATIONS_V1" || name == "RETAINED_QUOTA_V1" || name == "CONFIG_QUOTA_V1") {
                                return@answers Unit
                            }
                            check(name == "RULES")
                            onOperation.get().invoke("put")
                            rules[firstArg<String>()] = secondArg<RuleConfig>()
                            writeCompleted.set(true)
                        }
                        every { cache.containsKey(any<Any>()) } answers {
                            check(name == "RULES")
                            onOperation.get().invoke("containsKey")
                            rules.containsKey(firstArg<String>())
                        }
                        every { cache.remove(any<Any>()) } answers {
                            check(name == "RULES")
                            onOperation.get().invoke("remove")
                            val removed = rules.remove(firstArg<String>()) != null
                            if (removed) writeCompleted.set(true)
                            removed
                        }
                        every { cache.query(any<SqlFieldsQuery>()) } answers {
                            if (name == "RULES") onOperation.get().invoke("query")
                            val sql = firstArg<SqlFieldsQuery>()
                            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                                every { cursor.all } answers {
                                    if (name == "RULES") {
                                        onOperation.get().invoke("all")
                                        if (sql.sql.trimStart().startsWith("UPDATE")) update(sql)
                                        else rules.values.filter { !sql.sql.contains("enabled = true") || it.enabled }.map { rule ->
                                            listOf(rule.ruleId, rule.name, rule.script, rule.actionIds, rule.topicFilter,
                                                rule.eventType, rule.conditionType, rule.enabled, rule.priority, rule.description)
                                        }
                                    } else if (name == "CONNECTOR_CONFIGS") {
                                        listOf(listOf("managed-connector", "Managed connector", ConnectorType.HTTP,
                                            mapOf("url" to "http://127.0.0.1:1/unused")))
                                    } else emptyList()
                                }
                            }
                        }
                        every { cache.query(any<ContinuousQuery<Any, Any>>()) } answers {
                            mockk<QueryCursor<Cache.Entry<Any, Any>>>().also { cursor ->
                                every { cursor.close() } answers {
                                    if (closedCursors.incrementAndGet() == 3) callbacksClosed.complete(Unit)
                                    Unit
                                }
                            }
                        }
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

        private fun update(sql: SqlFieldsQuery): List<List<Long>> {
            val args = sql.args
            val id = args.last() as String
            val existing = rules[id] ?: return listOf(listOf(0L))
            rules[id] = if (sql.sql.contains("SET enabled = true")) existing.copy(enabled = true)
            else if (sql.sql.contains("SET enabled = false")) existing.copy(enabled = false)
            else existing.copy(name = args[0] as String, script = args[1] as String,
                actionIds = (args[2] as List<*>).map { it as String }, topicFilter = args[3] as String,
                eventType = args[4] as EventType, conditionType = args[5] as RuleConditionType,
                enabled = args[6] as Boolean, priority = args[7] as Int, description = args[8] as? String)
            writeCompleted.set(true)
            return listOf(listOf(1L))
        }
    }
}
