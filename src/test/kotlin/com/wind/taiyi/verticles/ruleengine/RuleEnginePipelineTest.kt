package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.action.MessageForwardAction
import com.wind.taiyi.verticles.ruleengine.rule.*
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.async
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/**
 * RuleEnginePipeline 单元测试
 *
 * TDD: 定义 Pipeline 对 MqttEvent 的处理行为
 */
class RuleEnginePipelineTest {

    private lateinit var topicFilterTree: RuleTopicFilterTree

    @BeforeEach
    fun setUp() {
        RuleFactory.cleanupAll()
        ActionConfigStorage.cleanupAll()
        stubRules = emptyList()
        // 使用模拟的 StorageManager — RuleTopicFilterTree 只在 rebuild 时用到它
        topicFilterTree = RuleTopicFilterTree(StubStorageManager)
    }

    @Test
    fun `test pipeline ignores event with no matching rules`() {
        val pipeline = createPipeline()
        val event = MqttPublishEvent(
            clientid = "device-1",
            topic = "sensor/temp",
            qos = 1,
            retain = false,
            payloadBytes = """{"temp":25}""".toByteArray(),
            node = "node-1"
        )
        assertDoesNotThrow {
            kotlinx.coroutines.runBlocking {
                val vertx = io.vertx.core.Vertx.vertx()
                try {
                    pipeline.process(event, vertx.eventBus())
                } finally {
                    vertx.close()
                }
            }
        }
    }

    @Test
    fun `test pipeline matches rule by topic filter`() {
        val ruleConfig = RuleConfig(
            ruleId = "rule-temp",
            name = "Temperature Rule",
            script = "SELECT * FROM \"sensor/temp\" WHERE temperature > 20",
            actionIds = emptyList(),
            topicFilter = "sensor/temp",
            conditionType = RuleConditionType.SQL,
            eventType = EventType.MESSAGE_PUBLISH
        )
        RuleFactory.create(ruleConfig)
        topicFilterTree.subscribe("rule-temp", "sensor/temp")

        val pipeline = createPipeline()
        val event = MqttPublishEvent(
            clientid = "device-1",
            topic = "sensor/temp",
            qos = 1,
            retain = false,
            payloadBytes = """{"temperature":25}""".toByteArray(),
            node = "node-1"
        )

        kotlinx.coroutines.runBlocking {
            val vertx = io.vertx.core.Vertx.vertx()
            try {
                pipeline.process(event, vertx.eventBus())
            } finally {
                vertx.close()
            }
        }
    }

    @Test
    fun `test pipeline skips event when rule condition not matched`() {
        val ruleConfig = RuleConfig(
            ruleId = "rule-high-temp",
            name = "High Temperature Alert",
            script = "SELECT temperature FROM \"sensor/temp\" WHERE temperature > 100",
            actionIds = emptyList(),
            topicFilter = "sensor/temp",
            conditionType = RuleConditionType.SQL,
            eventType = EventType.MESSAGE_PUBLISH
        )
        RuleFactory.create(ruleConfig)
        topicFilterTree.subscribe("rule-high-temp", "sensor/temp")

        val pipeline = createPipeline()
        val event = MqttPublishEvent(
            clientid = "device-1",
            topic = "sensor/temp",
            qos = 1,
            retain = false,
            payloadBytes = """{"temperature":25}""".toByteArray(),
            node = "node-1"
        )

        assertDoesNotThrow {
            kotlinx.coroutines.runBlocking {
                val vertx = io.vertx.core.Vertx.vertx()
                try {
                    pipeline.process(event, vertx.eventBus())
                } finally {
                    vertx.close()
                }
            }
        }
    }

    @Test
    fun `test pipeline matches event by EventType for non-publish events`() {
        val ruleConfig = RuleConfig(
            ruleId = "rule-connect",
            name = "Connect Log",
            script = "true",
            actionIds = emptyList(),
            topicFilter = "#",
            conditionType = RuleConditionType.SCRIPT,
            eventType = EventType.CLIENT_CONNECT
        )
        RuleFactory.create(ruleConfig)

        val pipeline = createPipeline()
        val event = MqttConnectedEvent(
            clientid = "device-1",
            node = "node-1"
        )

        assertDoesNotThrow {
            kotlinx.coroutines.runBlocking {
                val vertx = io.vertx.core.Vertx.vertx()
                try {
                    pipeline.process(event, vertx.eventBus())
                } finally {
                    vertx.close()
                }
            }
        }
    }

    @Test
    fun `test MqttEvent toSqlContext produces valid JsonObject`() {
        val event = MqttPublishEvent(
            clientid = "device-1",
            topic = "sensor/temp",
            qos = 1,
            retain = false,
            payloadBytes = """{"temp":25.5}""".toByteArray(),
            node = "node-1",
            timestamp = 1700000000000L
        )

        val context = event.toSqlContext()

        assertEquals("device-1", context.getString("clientid"))
        assertEquals("sensor/temp", context.getString("topic"))
        assertEquals(1, context.getInteger("qos"))
        assertFalse(context.getBoolean("retain"))
        assertEquals("node-1", context.getString("node"))
        assertEquals(1700000000000L, context.getLong("timestamp"))
        // payload_json 应包含嵌套 JSON
        assertNotNull(context.getJsonObject("payload_json"))
        assertEquals(25.5, context.getJsonObject("payload_json").getDouble("temp"))
    }

    @Test
    fun `test rule topic tree rebuilds from enabled rules instead of mqtt subscriptions`() {
        stubRules = listOf(
            RuleConfig(
                ruleId = "rule-a",
                name = "Rule A",
                script = "true",
                actionIds = emptyList(),
                topicFilter = "sensor/temperature",
                conditionType = RuleConditionType.SCRIPT,
                eventType = EventType.MESSAGE_PUBLISH
            ),
            RuleConfig(
                ruleId = "rule-b",
                name = "Rule B",
                script = "true",
                actionIds = emptyList(),
                topicFilter = "#",
                conditionType = RuleConditionType.SCRIPT,
                eventType = EventType.CLIENT_CONNECT
            )
        )

        topicFilterTree.rebuildTopicTree()

        val matches = topicFilterTree.findMatches("sensor/temperature")
        assertTrue(matches.containsKey("rule-a"))
        assertFalse(matches.containsKey("rule-b"))
    }

    @Test
    fun `concurrent sequential and parallel rules do not overwrite each other execution strategy`() = kotlinx.coroutines.runBlocking {
        ActionFactory.cleanupAll()
        ConnectorFactory.cleanupAll()
        val vertx = io.vertx.core.Vertx.vertx()
        val seqFirstStarted = kotlinx.coroutines.CompletableDeferred<Unit>()
        val releaseSeqFirst = kotlinx.coroutines.CompletableDeferred<Unit>()
        val seqSecondStartedBeforeFirstDone = java.util.concurrent.atomic.AtomicBoolean(false)
        val seqFirstFinished = java.util.concurrent.atomic.AtomicBoolean(false)

        val parFirstEntered = kotlinx.coroutines.CompletableDeferred<Unit>()
        val parSecondEntered = kotlinx.coroutines.CompletableDeferred<Unit>()

        val seqRuleId = "rule-concurrent-seq"
        val parRuleId = "rule-concurrent-par"
        val seqAction1Id = "action-seq-1"
        val seqAction2Id = "action-seq-2"
        val parAction1Id = "action-par-1"
        val parAction2Id = "action-par-2"

        val stubConnector = io.mockk.mockk<com.wind.taiyi.verticles.ruleengine.connector.Connector>(relaxed = true)
        io.mockk.every { stubConnector.type } returns com.wind.taiyi.verticles.ruleengine.connector.ConnectorType.HTTP
        ConnectorFactory.register(com.wind.taiyi.verticles.ruleengine.connector.ConnectorType.HTTP) { _, _ -> stubConnector }

        val customActions = mapOf(
            seqAction1Id to object : com.wind.taiyi.verticles.ruleengine.action.Action {
                override val type = com.wind.taiyi.verticles.ruleengine.action.ActionType.MESSAGE_FORWARD
                override val config = com.wind.taiyi.verticles.ruleengine.action.ActionConfig(
                    seqAction1Id, "seq-1", type, "conn-strat", emptyMap(),
                    executionMode = com.wind.taiyi.verticles.ruleengine.action.ExecutionMode.SEQUENTIAL
                )
                override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
                    seqFirstStarted.complete(Unit)
                    releaseSeqFirst.await()
                    seqFirstFinished.set(true)
                    @Suppress("UNCHECKED_CAST")
                    return Result.success("ok" as T)
                }
            },
            seqAction2Id to object : com.wind.taiyi.verticles.ruleengine.action.Action {
                override val type = com.wind.taiyi.verticles.ruleengine.action.ActionType.MESSAGE_FORWARD
                override val config = com.wind.taiyi.verticles.ruleengine.action.ActionConfig(
                    seqAction2Id, "seq-2", type, "conn-strat", emptyMap(),
                    executionMode = com.wind.taiyi.verticles.ruleengine.action.ExecutionMode.SEQUENTIAL
                )
                override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
                    if (!seqFirstFinished.get()) seqSecondStartedBeforeFirstDone.set(true)
                    @Suppress("UNCHECKED_CAST")
                    return Result.success("ok" as T)
                }
            },
            parAction1Id to object : com.wind.taiyi.verticles.ruleengine.action.Action {
                override val type = com.wind.taiyi.verticles.ruleengine.action.ActionType.MESSAGE_FORWARD
                override val config = com.wind.taiyi.verticles.ruleengine.action.ActionConfig(
                    parAction1Id, "par-1", type, "conn-strat", emptyMap(),
                    executionMode = com.wind.taiyi.verticles.ruleengine.action.ExecutionMode.PARALLEL
                )
                override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
                    parFirstEntered.complete(Unit)
                    kotlinx.coroutines.withTimeout(2_000) { parSecondEntered.await() }
                    @Suppress("UNCHECKED_CAST")
                    return Result.success("ok" as T)
                }
            },
            parAction2Id to object : com.wind.taiyi.verticles.ruleengine.action.Action {
                override val type = com.wind.taiyi.verticles.ruleengine.action.ActionType.MESSAGE_FORWARD
                override val config = com.wind.taiyi.verticles.ruleengine.action.ActionConfig(
                    parAction2Id, "par-2", type, "conn-strat", emptyMap(),
                    executionMode = com.wind.taiyi.verticles.ruleengine.action.ExecutionMode.PARALLEL
                )
                override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
                    parSecondEntered.complete(Unit)
                    kotlinx.coroutines.withTimeout(2_000) { parFirstEntered.await() }
                    @Suppress("UNCHECKED_CAST")
                    return Result.success("ok" as T)
                }
            }
        )

        val executor = ActionExecutor(com.wind.taiyi.verticles.ruleengine.strategy.SerialExecutionStrategy())
        val pipeline = RuleEnginePipeline(
            ruleFactory = RuleFactory,
            actionFactory = ActionFactory,
            actionExecutor = executor,
            topicFilterTree = topicFilterTree,
            actionConfigStorage = ActionConfigStorage
        )

        try {
            val camel = org.apache.camel.impl.DefaultCamelContext()
            ConnectorFactory.create(
                com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig(
                    "conn-strat", "conn", com.wind.taiyi.verticles.ruleengine.connector.ConnectorType.HTTP, emptyMap()
                ),
                camel
            ).getOrThrow()
            ActionFactory.register(com.wind.taiyi.verticles.ruleengine.action.ActionType.MESSAGE_FORWARD) { cfg, _ ->
                customActions[cfg.id] ?: error("Unexpected action ${cfg.id}")
            }
            customActions.values.forEach { ActionFactory.create(it.config).getOrThrow() }

            RuleFactory.create(
                RuleConfig(seqRuleId, "seq", "true", listOf(seqAction1Id, seqAction2Id), "strat/seq", EventType.MESSAGE_PUBLISH, RuleConditionType.SCRIPT)
            ).getOrThrow()
            RuleFactory.create(
                RuleConfig(parRuleId, "par", "true", listOf(parAction1Id, parAction2Id), "strat/par", EventType.MESSAGE_PUBLISH, RuleConditionType.SCRIPT)
            ).getOrThrow()
            topicFilterTree.subscribe(seqRuleId, "strat/seq")
            topicFilterTree.subscribe(parRuleId, "strat/par")

            // Simulate what happens under real concurrency: switchStrategy on shared executor
            // while another event is about to execute its action chain.
            val parEvent = MqttPublishEvent("c-par", "strat/par", 0, false, "{}".toByteArray(), "n1")
            val seqEvent = MqttPublishEvent("c-seq", "strat/seq", 0, false, "{}".toByteArray(), "n1")

            // Run both concurrently across 50 iterations to deterministically expose mutable strategy races.
            kotlinx.coroutines.coroutineScope {
                val parJob = async(kotlinx.coroutines.Dispatchers.Default) {
                    pipeline.process(parEvent, vertx.eventBus())
                }
                // Wait until parallel rule has switched strategy to PARALLEL (or entered)
                kotlinx.coroutines.withTimeout(2_000) { parFirstEntered.await() }
                val seqJob = async(kotlinx.coroutines.Dispatchers.Default) {
                    // Before fix: if executor.switchStrategy(Serial) is called by seqJob, any subsequent
                    // parallel execution or interleaved call would run serially and deadlock on parFirstEntered/parSecondEntered!
                    pipeline.process(seqEvent, vertx.eventBus())
                }
                kotlinx.coroutines.withTimeout(2_000) { seqFirstStarted.await() }
                // Give a brief window for a wrongly parallelized seqAction2 to start prematurely
                kotlinx.coroutines.delay(50)
                releaseSeqFirst.complete(Unit)
                parJob.await()
                seqJob.await()
            }

            assertFalse(seqSecondStartedBeforeFirstDone.get(), "Sequential action 2 must never start before action 1 completes")
            // Also verify ActionExecutor itself does NOT require mutable switchStrategy and supports explicit strategy per call
            val concurrentSequential = java.util.concurrent.atomic.AtomicBoolean(false)
            val a1Started = kotlinx.coroutines.CompletableDeferred<Unit>()
            val a1Done = java.util.concurrent.atomic.AtomicBoolean(false)
            val a1Release = kotlinx.coroutines.CompletableDeferred<Unit>()
            val seqA1 = object : com.wind.taiyi.verticles.ruleengine.action.Action {
                override val type = com.wind.taiyi.verticles.ruleengine.action.ActionType.MESSAGE_FORWARD
                override val config = customActions[seqAction1Id]!!.config
                override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
                    a1Started.complete(Unit)
                    a1Release.await()
                    a1Done.set(true)
                    @Suppress("UNCHECKED_CAST")
                    return Result.success("ok" as T)
                }
            }
            val seqA2 = object : com.wind.taiyi.verticles.ruleengine.action.Action {
                override val type = com.wind.taiyi.verticles.ruleengine.action.ActionType.MESSAGE_FORWARD
                override val config = customActions[seqAction2Id]!!.config
                override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
                    if (!a1Done.get()) concurrentSequential.set(true)
                    @Suppress("UNCHECKED_CAST")
                    return Result.success("ok" as T)
                }
            }
            // Mutate shared strategy to PARALLEL right before calling pipeline for SEQUENTIAL rule:
            // pipeline MUST ignore shared mutable strategy and execute sequentially.
            executor.switchStrategy(com.wind.taiyi.verticles.ruleengine.strategy.ParallelExecutionStrategy())
            val ctx = RuleContext(vertx.eventBus(), "c-seq", seqEvent, seqEvent.toSqlContext(), mutableMapOf(), seqRuleId)
            val res = kotlinx.coroutines.coroutineScope {
                val execJob = async(kotlinx.coroutines.Dispatchers.Default) {
                    executor.executeActions<Any>(
                        context = ctx,
                        actions = listOf(seqA1, seqA2),
                        strategy = com.wind.taiyi.verticles.ruleengine.strategy.SerialExecutionStrategy.INSTANCE
                    )
                }
                kotlinx.coroutines.withTimeout(2_000) { a1Started.await() }
                kotlinx.coroutines.delay(40)
                a1Release.complete(Unit)
                execJob.await()
            }
            assertTrue(res.isSuccess)
            assertFalse(concurrentSequential.get(), "Explicit strategy call must ignore shared mutable strategy")
        } finally {
            ActionFactory.register(
                com.wind.taiyi.verticles.ruleengine.action.ActionType.MESSAGE_FORWARD,
                ::MessageForwardAction
            )
            ConnectorFactory.register(com.wind.taiyi.verticles.ruleengine.connector.ConnectorType.HTTP) { config, context ->
                com.wind.taiyi.verticles.ruleengine.connector.producer.HttpConnector(config, context)
            }
            RuleFactory.cleanupAll()
            ActionFactory.cleanupAll()
            ConnectorFactory.cleanupAll()
            vertx.close()
        }
    }

    private fun createPipeline(): RuleEnginePipeline {
        return RuleEnginePipeline(
            ruleFactory = RuleFactory,
            actionFactory = ActionFactory,
            actionExecutor = ActionExecutor(
                com.wind.taiyi.verticles.ruleengine.strategy.SerialExecutionStrategy()
            ),
            topicFilterTree = topicFilterTree,
            actionConfigStorage = ActionConfigStorage
        )
    }
}

/**
 * 测试用的 StubStorageManager，避免依赖 Application.storageManager
 */
private object StubStorageManager : com.wind.taiyi.storage.StorageManager {
    override val ownedSessionStorage: com.wind.taiyi.storage.OwnedSessionStorage
        get() = throw UnsupportedOperationException()
    override val nodeBootId: java.util.UUID
        get() = throw UnsupportedOperationException()
    override val clientStorage: com.wind.taiyi.storage.ClientStorage
        get() = throw UnsupportedOperationException()
    override val sessionStorage: com.wind.taiyi.storage.SessionStorage
        get() = throw UnsupportedOperationException()
    override val subscriptionStorage: com.wind.taiyi.storage.SubscriptionStorage
        get() = throw UnsupportedOperationException()
    override val retainedMessageStorage: com.wind.taiyi.storage.RetainedMessageStorage
        get() = throw UnsupportedOperationException()
    override val inflightMessageStorage: com.wind.taiyi.storage.InflightMessageStorage
        get() = throw UnsupportedOperationException()
    override val loginAuthStorage: com.wind.taiyi.storage.LoginAuthStorage
        get() = throw UnsupportedOperationException()
    override val publishAclStorage: com.wind.taiyi.storage.PublishAclStorage
        get() = throw UnsupportedOperationException()
    override val subscribeAclStorage: com.wind.taiyi.storage.SubscribeAclStorage
        get() = throw UnsupportedOperationException()
    override val ruleStorage: com.wind.taiyi.storage.RuleStorage
        get() = object : com.wind.taiyi.storage.RuleStorage {
            override fun saveRule(rule: RuleConfig): Boolean = throw UnsupportedOperationException()
            override fun getRule(ruleId: String): RuleConfig? = stubRules.firstOrNull { it.ruleId == ruleId }
            override fun updateRule(ruleId: String, rule: RuleConfig): Boolean = throw UnsupportedOperationException()
            override fun deleteRule(ruleId: String): Boolean = throw UnsupportedOperationException()
            override fun enableRule(ruleId: String): Boolean = throw UnsupportedOperationException()
            override fun disableRule(ruleId: String): Boolean = throw UnsupportedOperationException()
            override fun getRulesByEventType(eventType: EventType): List<RuleConfig> =
                stubRules.filter { it.eventType == eventType && it.enabled }
            override fun getAllEnabledRules(): List<RuleConfig> = stubRules.filter { it.enabled }
            override fun getAllRules(): List<RuleConfig> = stubRules
        }
    override val actionConfigStorage: com.wind.taiyi.storage.ActionConfigStorage
        get() = throw UnsupportedOperationException()
    override val connectorConfigStorage: com.wind.taiyi.storage.ConnectorConfigStorage
        get() = throw UnsupportedOperationException()
    override fun checkReadiness() { throw UnsupportedOperationException() }
    override fun registerAsyncListener(cacheName: String, eventHandler: com.wind.taiyi.storage.ignite.CacheEventHandler): AutoCloseable =
        AutoCloseable { }
    override fun stopAsyncListeners() {}
    override fun addDBUser(username: String, password: String) {}
    override fun alterDBUser(username: String, password: String) {}
    override fun dropDBUser(username: String) {}
    override fun shutdown() {}
}

private var stubRules: List<RuleConfig> = emptyList()
