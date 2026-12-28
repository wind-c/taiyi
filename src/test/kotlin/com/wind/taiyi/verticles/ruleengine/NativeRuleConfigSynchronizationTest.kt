package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.support.prepareEmptyOwnedSessionHeaderScan
import com.wind.taiyi.support.prepareEmptyOwnedSessionSchema
import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.producer.HttpConnector
import com.wind.taiyi.verticles.ruleengine.connector.producer.CoAPConnector
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.Context
import io.vertx.core.DeploymentOptions
import io.vertx.core.ThreadingModel
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.core.json.JsonArray
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.IgniteCache
import org.apache.ignite.cache.query.ContinuousQuery
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.QueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import kotlinx.coroutines.job
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.atomic.AtomicBoolean
import java.util.stream.Stream
import javax.cache.Cache
import javax.cache.event.CacheEntryEvent
import javax.cache.event.EventType

class NativeRuleConfigSynchronizationTest {
    companion object {
        @JvmStatic
        fun nativeEvents(): Stream<Arguments> = listOf("RULES", "ACTION_CONFIGS", "CONNECTOR_CONFIGS").flatMap { name ->
            listOf(EventType.CREATED, EventType.UPDATED, EventType.REMOVED).flatMap { type ->
                listOf(ThreadingModel.EVENT_LOOP, ThreadingModel.WORKER).map { Arguments.of(name, type, it) }
            }
        }.stream()

        @JvmStatic
        fun readFailures(): Stream<Arguments> = listOf("RULES", "ACTION_CONFIGS", "CONNECTOR_CONFIGS").flatMap { name ->
            listOf("query", "materialization").flatMap { stage ->
                listOf(ThreadingModel.EVENT_LOOP, ThreadingModel.WORKER).map { Arguments.of(name, stage, it) }
            }
        }.stream()

        @JvmStatic
        fun startupGaps(): Stream<Arguments> = listOf("RULES", "ACTION_CONFIGS", "CONNECTOR_CONFIGS").flatMap { name ->
            listOf(ThreadingModel.EVENT_LOOP, ThreadingModel.WORKER).map { Arguments.of(name, it) }
        }.stream()
    }

    @ParameterizedTest
    @MethodSource("startupGaps")
    fun `deployment reconciles changes missed before the corresponding native listener exists`(name: String, model: ThreadingModel) = withRuntime {
        coroutineScope {
            native.connectors.set(native.connectors.get() + native.connector(secondUrl, "second"))
            val registering = CompletableDeferred<Unit>()
            native.onRegister.set { current ->
                if (current == name) {
                    registering.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            val deployment = async { deploy(model) }
            try {
                withTimeout(5_000) { registering.await() }
                assertFalse(deployment.isCompleted)
                assertEquals("Forward rule", RuleFactory.get("rule")?.config?.name)
                when (name) {
                    "CONNECTOR_CONFIGS" -> native.connectors.set(listOf(native.connector(secondUrl)))
                    "ACTION_CONFIGS" -> native.actions.set(listOf(ActionConfig("action", "Updated action", ActionType.MESSAGE_FORWARD,
                        "second", emptyMap(), executionMode = ExecutionMode.SEQUENTIAL)))
                    "RULES" -> native.rules.set(listOf(native.rule().copy(name = "Updated rule", topicFilter = "sync/new",
                        script = "SELECT * FROM \"sync/new\"")))
                }
                // 数据在CQ真正注册前变化；不补发原生通知或EventBus reload。
                release.countDown()
                withTimeout(10_000) { deployment.await() }
                when (name) {
                    "CONNECTOR_CONFIGS" -> assertEquals(secondUrl, ConnectorFactory.get("connector")?.config?.configParams?.get("url"))
                    "ACTION_CONFIGS" -> assertEquals("second", ActionFactory.get("action")?.config?.connectorId)
                    "RULES" -> {
                        assertEquals("Updated rule", RuleFactory.get("rule")?.config?.name)
                        publish("old-topic")
                        assertFalse(received.tryReceive().isSuccess)
                    }
                }
                publish("startup-gap-$name", if (name == "RULES") "sync/new" else "sync/forward")
                assertForwarded(if (name == "RULES") 1 else 2, "startup-gap-$name")
            } finally {
                native.onRegister.set { }
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `native changes during startup calibration remain pending for the synchronization owner`(model: ThreadingModel) = withRuntime {
        coroutineScope {
            val calibrating = CompletableDeferred<Unit>()
            native.onRegister.set { name ->
                if (name == "CONNECTOR_CONFIGS") native.onRows.set { current ->
                    if (current == "RULES") {
                        calibrating.complete(Unit)
                        check(release.await(15, TimeUnit.SECONDS))
                    }
                }
            }
            val deployment = async { deploy(model) }
            try {
                withTimeout(5_000) { calibrating.await() }
                assertFalse(deployment.isCompleted, "Readiness must await physical calibration")
                val oldConnector = requireNotNull(ConnectorFactory.get("connector"))
                val oldAction = requireNotNull(ActionFactory.get("action"))
                // Connector列表已读取，后续变化只能靠校准期间保留的CQ信号收敛。
                native.connectors.set(listOf(native.connector(secondUrl)))
                native.fire("CONNECTOR_CONFIGS", EventType.UPDATED, oldConnector.config, native.connectors.get().single())
                native.onRows.set { }
                release.countDown()
                withTimeout(10_000) { deployment.await() }
                awaitCondition {
                    ConnectorFactory.get("connector")?.config?.configParams?.get("url") == secondUrl &&
                        ActionFactory.get("action")?.let { it !== oldAction } == true
                }
                publish("during-calibration")
                assertForwarded(2, "during-calibration")
            } finally {
                native.onRegister.set { }
                native.onRows.set { }
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `rule update and removal clear the old topic and event type bindings`(model: ThreadingModel) = withRuntime {
        deploy(model)
        val old = native.rules.get().single()
        val moved = old.copy(topicFilter = "sync/moved", script = "SELECT * FROM \"sync/moved\"",
            eventType = com.wind.taiyi.verticles.ruleengine.rule.EventType.CLIENT_SUBSCRIBE)
        native.rules.set(listOf(moved))
        withAppliedChange({ native.fire("RULES", EventType.UPDATED, old, moved) }) {
            assertTrue(RuleFactory.getRulesByEventType(old.eventType).none { it.config.ruleId == old.ruleId })
            assertEquals(listOf(moved.ruleId), RuleFactory.getRulesByEventType(moved.eventType).map { it.config.ruleId })
            publish("old-topic")
            assertFalse(received.tryReceive().isSuccess)
            publish("wrong-event", "sync/moved")
            assertFalse(received.tryReceive().isSuccess)
            subscribe("sync/moved")
            val forwarded = withTimeout(5_000) { received.receive() }
            assertEquals(1, forwarded.first)
            assertEquals("sync/moved", JsonObject(forwarded.second).getString("topic_filter"))
        }
        native.rules.set(emptyList())
        withAppliedChange({ native.fire("RULES", EventType.REMOVED, old = moved) }) {
            assertNull(RuleFactory.get(moved.ruleId))
            assertEquals(0, RuleFactory.ruleCount)
            subscribe("sync/moved")
            assertFalse(received.tryReceive().isSuccess)
        }
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `native disable removes the action and its subsequent storage miss stays disabled`(model: ThreadingModel) = withRuntime {
        deploy(model)
        val old = native.actions.get().single()
        val disabled = native.action(enabled = false)
        native.actions.set(listOf(disabled))
        withAppliedChange({ native.fire("ACTION_CONFIGS", EventType.UPDATED, old, disabled) }) {
            assertNull(ActionFactory.get("action"))
        }
        // 第二轮物理读取也已退出，防止准入拒绝掩盖真正的disabled缓存miss语义。
        publish("after-disable")
        assertNull(ActionFactory.get("action"))
        assertFalse(received.tryReceive().isSuccess)
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `one connector close failure does not replace unrelated valid connector or action`(model: ThreadingModel) = withRuntime {
        val closes = AtomicInteger()
        ConnectorFactory.register(ConnectorType.COAP) { config, camel ->
            object : Connector by HttpConnector(config, camel) {
                override fun cleanup() { closes.incrementAndGet(); throw IllegalStateException("native connector close failed") }
            }
        }
        try {
            val old = ConnectorConfig("failing-close", "Failing close", ConnectorType.COAP,
                mapOf("url" to "$secondUrl/old"))
            native.connectors.set(native.connectors.get() + old)
            deploy(model)
            val connector = requireNotNull(ConnectorFactory.get("connector"))
            val action = requireNotNull(ActionFactory.get("action"))
            val updated = ConnectorConfig(old.id, old.name, old.type, mapOf("url" to "$secondUrl/new"))
            native.connectors.set(native.connectors.get().filter { it.id != old.id } + updated)
            withAppliedChange({ native.fire("CONNECTOR_CONFIGS", EventType.UPDATED, old, updated) }) {
                assertEquals(1, closes.get())
                assertEquals("$secondUrl/new", ConnectorFactory.get(old.id)?.config?.configParams?.get("url"))
                assertSame(connector, ConnectorFactory.get("connector"))
                assertSame(action, ActionFactory.get("action"))
                publish("close-failure-isolated")
                assertForwarded(1, "close-failure-isolated")
            }
        } finally {
            ConnectorFactory.register(ConnectorType.COAP, ::CoAPConnector)
        }
    }

    @ParameterizedTest
    @MethodSource("nativeEvents")
    fun `every native event uses latest storage instead of applying stale event payload`(name: String, type: EventType, model: ThreadingModel) = withRuntime {
        deploy(model)
        val stale: Any = when (name) {
            "CONNECTOR_CONFIGS" -> native.connectors.get().single()
            "ACTION_CONFIGS" -> native.actions.get().single()
            else -> native.rules.get().single()
        }
        native.connectors.set(listOf(native.connector(secondUrl)))
        native.actions.set(listOf(ActionConfig("action", "Latest action", ActionType.MESSAGE_FORWARD,
            "connector", emptyMap(), executionMode = ExecutionMode.SEQUENTIAL)))
        native.rules.set(listOf(native.rule().copy(name = "Latest rule")))

        // 旧通知可晚于存储内的后续创建/修改；运行态应按最新读取收敛。
        native.fire(name, type, stale, stale)
        awaitCondition {
            ConnectorFactory.get("connector")?.config?.configParams?.get("url") == secondUrl &&
                ActionFactory.get("action")?.config?.name == "Latest action" &&
                RuleFactory.get("rule")?.config?.name == "Latest rule"
        }
        publish("latest-$name-$type")
        assertForwarded(2, "latest-$name-$type")
    }

    @ParameterizedTest
    @MethodSource("readFailures")
    fun `failed native read retains the working runtime and retries without another signal`(name: String, stage: String, model: ThreadingModel) = withRuntime {
        deploy(model)
        val connector = requireNotNull(ConnectorFactory.get("connector"))
        val action = requireNotNull(ActionFactory.get("action"))
        native.connectors.set(listOf(native.connector(secondUrl)))
        val retryEntered = CompletableDeferred<Unit>()
        val releaseRetry = CountDownLatch(1)
        val attempts = AtomicInteger()
        val failThenBlockRetry: (String) -> Unit = { current ->
            if (current == name) when (attempts.incrementAndGet()) {
                1 -> throw IgniteException("native $name $stage failed")
                2 -> { retryEntered.complete(Unit); check(releaseRetry.await(15, TimeUnit.SECONDS)) }
            }
        }
        if (stage == "query") native.onRead.set(failThenBlockRetry) else native.onRows.set(failThenBlockRetry)
        try {
            native.fire(name, EventType.UPDATED)
            withTimeout(5_000) { retryEntered.await() }
            assertSame(connector, ConnectorFactory.get("connector"))
            assertSame(action, ActionFactory.get("action"))
            publish("while-retrying")
            assertForwarded(1, "while-retrying")

            native.onRead.set { }
            native.onRows.set { }
            releaseRetry.countDown()
            awaitCondition { ConnectorFactory.get("connector")?.config?.configParams?.get("url") == secondUrl }
            awaitCondition { ActionFactory.get("action") !== action }
            publish("after-retry")
            assertForwarded(2, "after-retry")
        } finally {
            native.onRead.set { }
            native.onRows.set { }
            releaseRetry.countDown()
        }
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `native burst keeps one owner and one pending reconciliation`(model: ThreadingModel) = withRuntime {
        deploy(model)
        val ownerCount = verticle.coroutineContext.job.children.sumOf { it.children.count() }
        val firstEntered = CompletableDeferred<Unit>()
        val nextEntered = CompletableDeferred<Unit>()
        val releaseNext = CountDownLatch(1)
        val reads = AtomicInteger()
        native.onRead.set { name ->
            if (name == "CONNECTOR_CONFIGS") when (reads.incrementAndGet()) {
                1 -> { firstEntered.complete(Unit); check(release.await(15, TimeUnit.SECONDS)) }
                2 -> { nextEntered.complete(Unit); check(releaseNext.await(15, TimeUnit.SECONDS)) }
            }
        }
        try {
            native.fire("RULES", EventType.UPDATED)
            withTimeout(5_000) { firstEntered.await() }
            repeat(300) { native.fire(if (it % 2 == 0) "ACTION_CONFIGS" else "CONNECTOR_CONFIGS", EventType.UPDATED) }
            native.connectors.set(listOf(native.connector(secondUrl)))
            native.fire("CONNECTOR_CONFIGS", EventType.UPDATED)
            assertEquals(ownerCount, verticle.coroutineContext.job.children.sumOf { it.children.count() },
                "Native notifications must not create one coroutine per event")
            assertEquals(1, reads.get(), "Only one physical reconciliation may be in flight")

            release.countDown()
            withTimeout(5_000) { nextEntered.await() }
            assertEquals(2, reads.get())
            publish("coalesced-latest")
            assertForwarded(2, "coalesced-latest")
        } finally {
            native.onRead.set { }
            release.countDown()
            releaseNext.countDown()
        }
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `single permit shutdown drains physical synchronization and rejects late callbacks`(model: ThreadingModel) = withRuntime {
        coroutineScope {
            val deployment = deploy(model)
            val connector = requireNotNull(ConnectorFactory.get("connector"))
            val entered = CompletableDeferred<Unit>()
            native.onRead.set { name ->
                if (name == "CONNECTOR_CONFIGS") { entered.complete(Unit); check(release.await(15, TimeUnit.SECONDS)) }
            }
            native.connectors.set(listOf(native.connector(secondUrl)))
            native.fire("CONNECTOR_CONFIGS", EventType.UPDATED)
            withTimeout(5_000) { entered.await() }
            val stopping = async { vertx.undeploy(deployment).coAwait() }
            try {
                withTimeout(5_000) {
                    while (true) {
                        val response = runCatching { vertx.eventBus().request<JsonObject>("rule.engine.rule.list", JsonObject()).coAwait() }
                        if ((response.exceptionOrNull() as? ReplyException)?.failureType() == ReplyFailure.NO_HANDLERS) break
                        delay(10)
                    }
                }
                assertFalse(stopping.isCompleted)
                assertSame(connector, ConnectorFactory.get("connector"))
                assertTrue(connector.camelContext.isStarted)
                release.countDown()
                withTimeout(10_000) { stopping.await() }
                assertEquals(3, native.closedCursors.get())
                assertTrue(connector.camelContext.isStopped)
                assertNull(ConnectorFactory.get("connector"))
                assertNull(ActionFactory.get("action"))
                assertNull(RuleFactory.get("rule"))
                val accepted = native.sourceReads.get()
                native.fire("CONNECTOR_CONFIGS", EventType.UPDATED)
                native.fire("RULES", EventType.CREATED)
                assertEquals(accepted, native.sourceReads.get(), "Closed native registrations must reject late callbacks")
                withTimeout(5_000) { verticle.coroutineContext.job.join() }
                assertEquals("available", vertx.orCreateContext.awaitBlockingUnordered { "available" })
            } finally {
                release.countDown()
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `bad connector registration and rule compilation do not replace unrelated working state`(model: ThreadingModel) = withRuntime {
        deploy(model)
        val connector = requireNotNull(ConnectorFactory.get("connector"))
        val action = requireNotNull(ActionFactory.get("action"))
        val brokenConnector = ConnectorConfig("broken", "Broken", ConnectorType.HTTP, emptyMap())
        val brokenRule = native.rule().copy(ruleId = "broken-rule", topicFilter = "broken/topic", script = "not valid SQL")
        native.connectors.set(native.connectors.get() + brokenConnector)
        native.rules.set(native.rules.get() + brokenRule)
        withAppliedChange({ native.fire("CONNECTOR_CONFIGS", EventType.CREATED, value = brokenConnector) }) {
            assertNull(ConnectorFactory.get("broken"), "A connector whose Camel registration failed must not remain published")
            assertNull(RuleFactory.get("broken-rule"))
            assertSame(connector, ConnectorFactory.get("connector"))
            assertSame(action, ActionFactory.get("action"))
            publish("unrelated-survives")
            assertForwarded(1, "unrelated-survives")
        }
        native.connectors.set(native.connectors.get().filter { it.id != "broken" } + native.connector(secondUrl, "broken"))
        native.rules.set(native.rules.get().filter { it.ruleId != "broken-rule" } + brokenRule.copy(script = "SELECT * FROM \"broken/topic\""))
        withAppliedChange({ native.fire("CONNECTOR_CONFIGS", EventType.UPDATED) }) {
            assertTrue(ConnectorFactory.get("broken") != null)
            assertTrue(RuleFactory.get("broken-rule") != null)
            assertSame(action, ActionFactory.get("action"))
        }
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `unrelated native rule change preserves an unfinished batch and its runtime identity`(model: ThreadingModel) = withRuntime {
        native.actions.set(listOf(native.action(type = ActionType.BATCH_SEND, params = mapOf("batch.size" to "3"))))
        deploy(model)
        val action = requireNotNull(ActionFactory.get("action"))
        val connector = requireNotNull(ConnectorFactory.get("connector"))
        publish("first")
        publish("second")
        assertFalse(received.tryReceive().isSuccess)

        val unrelated = native.rule().copy(ruleId = "unrelated", topicFilter = "other/topic", script = "SELECT * FROM \"other/topic\"")
        native.rules.set(native.rules.get() + unrelated)
        withAppliedChange({ native.fire("RULES", EventType.CREATED, value = unrelated) }) {
            assertSame(connector, ConnectorFactory.get("connector"))
            assertSame(action, ActionFactory.get("action"), "An unrelated rule update must preserve the unfinished batch owner")
            publish("third")
            val forwarded = withTimeout(5_000) { received.receive() }
            assertEquals(1, forwarded.first)
            val batch = JsonArray(forwarded.second)
            assertEquals(listOf("first", "second", "third"), (0 until batch.size()).map {
                JsonObject(batch.getJsonObject(it).getString("payload")).getString("marker")
            })
        }
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `enabled rule never creates or executes its disabled action at startup or cache miss`(model: ThreadingModel) = withRuntime {
        native.actions.set(listOf(native.action(enabled = false)))
        deploy(model)
        assertNull(ActionFactory.get("action"), "Startup must not recreate a disabled action while loading its enabled rule")
        publish("disabled")
        assertNull(ActionFactory.get("action"), "A runtime cache miss must not recreate a disabled action")
        assertFalse(received.tryReceive().isSuccess, "A disabled action must not send to the real HTTP sink")
    }

    @ParameterizedTest
    @EnumSource(value = ThreadingModel::class, names = ["EVENT_LOOP", "WORKER"])
    fun `native update returns without storage or runtime mutation when shared capacity is full`(model: ThreadingModel) = withRuntime {
        coroutineScope {
            deploy(model)
            val connector = requireNotNull(ConnectorFactory.get("connector"))
            val action = requireNotNull(ActionFactory.get("action"))
            val entered = CompletableDeferred<Unit>()
            val holding = async {
                vertx.orCreateContext.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(15, TimeUnit.SECONDS))
                }
            }
            try {
                withTimeout(5_000) { entered.await() }
                native.connectors.set(listOf(native.connector(secondUrl)))
                val reads = AtomicInteger()
                native.onRead.set { reads.incrementAndGet() }

                // 测试线程没有Vert.x context，直接经过真实CQ localListener入口。
                assertFalse(Context.isOnEventLoopThread())
                native.fire("CONNECTOR_CONFIGS", EventType.UPDATED, connector.config, native.connectors.get().single())

                assertEquals(0, reads.get(), "A native callback must not bypass the shared storage capacity")
                assertSame(connector, ConnectorFactory.get("connector"), "Rejected synchronization must preserve the old connector")
                assertSame(action, ActionFactory.get("action"))

                release.countDown()
                withTimeout(5_000) { holding.await() }
                awaitCondition { ConnectorFactory.get("connector")?.config?.configParams?.get("url") == secondUrl }
                awaitCondition { ActionFactory.get("action") !== action }
                publish("after-capacity-recovery")
                assertForwarded(2, "after-capacity-recovery")
            } finally {
                release.countDown()
            }
        }
    }

    private fun withRuntime(test: suspend Runtime.() -> Unit) = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val received = Channel<Pair<Int, String>>(32)
        val release = CountDownLatch(1)
        var storage: IgniteStorageManager? = null
        try {
            suspend fun sink(index: Int): String {
                val server = vertx.createHttpServer().requestHandler { request ->
                    request.bodyHandler { body ->
                        check(received.trySend(index to body.toString()).isSuccess)
                        request.response().end("ok")
                    }
                }.listen(0, "127.0.0.1").coAwait()
                return "http://127.0.0.1:${server.actualPort()}/ingest"
            }
            val firstUrl = sink(1)
            val secondUrl = sink(2)
            val native = NativeStorage(firstUrl)
            storage = native.storage
            Application.storageManager = native.storage
            Application.config = TaiyiConfig.fromJson(JsonObject())
            Application.nodeId = "native-config-sync-test"
            vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
            Runtime(vertx, native, received, release, secondUrl).test()
            assertFalse(native.readOnEventLoop.get(), "Native synchronization queries must leave the event loop")
        } finally {
            release.countDown()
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
        val received: Channel<Pair<Int, String>>,
        val release: CountDownLatch,
        val secondUrl: String
    ) {
        lateinit var verticle: RuleEngineVerticle

        suspend fun deploy(model: ThreadingModel = ThreadingModel.EVENT_LOOP): String = withTimeout(20_000) {
            verticle = RuleEngineVerticle()
            vertx.deployVerticle(verticle, DeploymentOptions().setThreadingModel(model)).coAwait()
        }

        suspend fun awaitCondition(predicate: () -> Boolean) = withTimeout(5_000) {
            while (!predicate()) delay(10)
        }

        suspend fun publish(marker: String, topic: String = "sync/forward") {
            val event = JsonObject().put("eventType", "message.publish").put("clientid", "native-sync-client")
                .put("topic", topic).put("payload", JsonObject().put("marker", marker).encode().toByteArray())
            withTimeout(5_000) { vertx.eventBus().request<String>("rule.engine.event", event).coAwait() }
        }

        suspend fun subscribe(topic: String) {
            val event = JsonObject().put("eventType", "session.subscribed").put("clientid", "native-sync-client")
                .put("topic_filter", topic).put("qos", 1)
            withTimeout(5_000) { vertx.eventBus().request<String>("rule.engine.event", event).coAwait() }
        }

        suspend fun assertForwarded(sink: Int, marker: String) {
            val forwarded = withTimeout(5_000) { received.receive() }
            assertEquals(sink, forwarded.first)
            assertEquals(marker, JsonObject(JsonObject(forwarded.second).getString("payload")).getString("marker"))
        }

        suspend fun withAppliedChange(change: () -> Unit, assertApplied: suspend () -> Unit) {
            val firstRead = CompletableDeferred<Unit>()
            val nextRead = CompletableDeferred<Unit>()
            val releaseFirst = CountDownLatch(1)
            val releaseNext = CountDownLatch(1)
            val reads = AtomicInteger()
            native.onRead.set { name ->
                if (name == "CONNECTOR_CONFIGS") when (reads.incrementAndGet()) {
                    1 -> { firstRead.complete(Unit); check(releaseFirst.await(15, TimeUnit.SECONDS)) }
                    2 -> { nextRead.complete(Unit); check(releaseNext.await(15, TimeUnit.SECONDS)) }
                }
            }
            try {
                change()
                withTimeout(5_000) { firstRead.await() }
                native.fire("RULES", EventType.UPDATED)
                releaseFirst.countDown()
                // 一个owner的第二轮进入，证明第一轮已真正应用完，而非只接收到通知。
                withTimeout(5_000) { nextRead.await() }
                assertApplied()
            } finally {
                native.onRead.set { }
                releaseFirst.countDown()
                releaseNext.countDown()
            }
            withTimeout(5_000) {
                while (true) {
                    try {
                        vertx.orCreateContext.awaitBlockingUnordered { Unit }
                        break
                    } catch (rejected: BlockingTaskRejectedException) {
                        delay(10)
                    }
                }
            }
        }
    }

    private class NativeStorage(url: String) {
        val connectors = AtomicReference(listOf(connector(url)))
        val actions = AtomicReference(listOf(action()))
        val rules = AtomicReference(listOf(rule()))
        val onRead = AtomicReference<(String) -> Unit>({ })
        val onRows = AtomicReference<(String) -> Unit>({ })
        val onRegister = AtomicReference<(String) -> Unit>({ })
        val readOnEventLoop = AtomicBoolean()
        val sourceReads = AtomicInteger()
        val closedCursors = AtomicInteger()
        private val queries = ConcurrentHashMap<String, ContinuousQuery<Any, Any>>()
        private val caches = mutableMapOf<String, IgniteCache<Any, Any>>()
        private val ignite = mockk<Ignite>()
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
                            if (Context.isOnEventLoopThread()) readOnEventLoop.set(true)
                            onRead.get().invoke(name)
                            val key = firstArg<Any>()
                            if (name == "ACTION_CONFIGS") actions.get().firstOrNull { it.id == key }
                            else if (name == "CONNECTOR_CONFIGS") connectors.get().firstOrNull { it.id == key }
                            else null
                        }
                        every { cache.query(any<SqlFieldsQuery>()) } answers {
                            if (Context.isOnEventLoopThread()) readOnEventLoop.set(true)
                            onRead.get().invoke(name)
                            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                                every { cursor.all } answers { onRows.get().invoke(name); rows(name) }
                            }
                        }
                        every { cache.query(any<ContinuousQuery<Any, Any>>()) } answers {
                            onRegister.get().invoke(name)
                            queries[name] = firstArg()
                            mockk<QueryCursor<Cache.Entry<Any, Any>>>().also { cursor ->
                                every { cursor.close() } answers { closedCursors.incrementAndGet(); Unit }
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

        fun connector(url: String, id: String = "connector") = ConnectorConfig(id, "HTTP", ConnectorType.HTTP,
            mapOf("url" to url, "method" to "POST"))

        fun action(enabled: Boolean = true, type: ActionType = ActionType.MESSAGE_FORWARD, params: Map<String, String> = emptyMap()) =
            ActionConfig("action", "Forward", type, "connector", params, executionMode = ExecutionMode.SEQUENTIAL, enabled = enabled)

        fun rule() = RuleConfig("rule", "Forward rule", "SELECT * FROM \"sync/forward\"", listOf("action"), topicFilter = "sync/forward")

        fun fire(name: String, type: EventType, old: Any? = null, value: Any? = null) {
            val event = mockk<CacheEntryEvent<Any, Any>>()
            every { event.source } answers { sourceReads.incrementAndGet(); requireNotNull(caches[name]) }
            every { event.eventType } returns type
            every { event.oldValue } returns old
            every { event.value } returns value
            requireNotNull(queries[name]).localListener.onUpdated(listOf(event))
        }

        private fun rows(name: String): List<List<Any?>> = when (name) {
            "CONNECTOR_CONFIGS" -> connectors.get().map { listOf(it.id, it.name, it.type, it.configParams) }
            "ACTION_CONFIGS" -> actions.get().map { listOf(it) }
            "RULES" -> rules.get().filter { it.enabled }.map { listOf(it.ruleId, it.name, it.script, it.actionIds, it.topicFilter,
                it.eventType, it.conditionType, it.enabled, it.priority, it.description) }
            else -> emptyList()
        }
    }
}
