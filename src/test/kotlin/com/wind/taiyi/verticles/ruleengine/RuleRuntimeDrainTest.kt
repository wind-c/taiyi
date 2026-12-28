package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.action.Action
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.action.MessageForwardAction
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.producer.HttpConnector
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext
import com.wind.taiyi.verticles.ruleengine.strategy.SerialExecutionStrategy
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.Vertx
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.camel.impl.DefaultCamelContext
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.util.concurrent.atomic.AtomicBoolean

class RuleRuntimeDrainTest {
    private lateinit var camelContext: DefaultCamelContext
    private lateinit var vertx: Vertx

    @BeforeEach
    fun setUp() {
        RuleFactory.cleanupAll()
        ActionFactory.cleanupAll()
        ConnectorFactory.cleanupAll()
        camelContext = DefaultCamelContext().apply { start() }
        vertx = Vertx.vertx()
    }

    @AfterEach
    fun tearDown() {
        ActionFactory.register(ActionType.MESSAGE_FORWARD, ::MessageForwardAction)
        ConnectorFactory.register(ConnectorType.HTTP) { config, ctx -> HttpConnector(config, ctx) }
        RuleFactory.cleanupAll()
        ActionFactory.cleanupAll()
        ConnectorFactory.cleanupAll()
        runCatching { camelContext.stop() }
        vertx.close()
    }

    @Test
    fun `config hot-reload waits for in-flight action execution before cleaning up replaced connector`() = runBlocking {
        val storage = mockk<com.wind.taiyi.storage.StorageManager>(relaxed = true)
        val tree = RuleTopicFilterTree(storage)
        val tracker = RuleExecutionTracker()
        val sync = RuleRuntimeConfigSync(camelContext, tree, tracker)
        val pipeline = RuleEnginePipeline(
            ruleFactory = RuleFactory,
            actionFactory = ActionFactory,
            actionExecutor = ActionExecutor(SerialExecutionStrategy.INSTANCE),
            topicFilterTree = tree,
            actionConfigStorage = ActionConfigStorage,
            executionTracker = tracker
        )

        val actionEntered = CompletableDeferred<Unit>()
        val releaseAction = CompletableDeferred<Unit>()
        val oldConnectorCleaned = AtomicBoolean(false)
        val cleanedWhileInFlight = AtomicBoolean(false)

        val oldConnectorConfig = ConnectorConfig("conn-drain", "old", ConnectorType.HTTP, mapOf("url" to "http://127.0.0.1:1/old"))
        val newConnectorConfig = ConnectorConfig("conn-drain", "new", ConnectorType.HTTP, mapOf("url" to "http://127.0.0.1:1/new"))
        val actionConfig = ActionConfig("act-drain", "act", ActionType.MESSAGE_FORWARD, "conn-drain", emptyMap(), executionMode = ExecutionMode.SEQUENTIAL)
        val ruleConfig = RuleConfig("rule-drain", "rule", "true", listOf("act-drain"), "drain/test", EventType.MESSAGE_PUBLISH, RuleConditionType.SCRIPT)

        val oldConnector = mockk<Connector>(relaxed = true)
        every { oldConnector.config } returns oldConnectorConfig
        every { oldConnector.type } returns ConnectorType.HTTP
        every { oldConnector.cleanup() } answers {
            if (!releaseAction.isCompleted) cleanedWhileInFlight.set(true)
            oldConnectorCleaned.set(true)
        }
        val newConnector = mockk<Connector>(relaxed = true)
        every { newConnector.config } returns newConnectorConfig
        every { newConnector.type } returns ConnectorType.HTTP

        ConnectorFactory.register(ConnectorType.HTTP) { cfg, _ ->
            if (cfg.configParams["url"]?.endsWith("/old") == true) oldConnector else newConnector
        }
        ActionFactory.register(ActionType.MESSAGE_FORWARD) { cfg, conn ->
            object : Action {
                override val type = ActionType.MESSAGE_FORWARD
                override val config = cfg
                override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
                    if (conn === oldConnector) {
                        actionEntered.complete(Unit)
                        releaseAction.await()
                    }
                    @Suppress("UNCHECKED_CAST")
                    return Result.success("ok" as T)
                }
            }
        }

        // Initial apply with old connector
        sync.apply(listOf(oldConnectorConfig), listOf(actionConfig), listOf(ruleConfig))

        val event = MqttPublishEvent("c1", "drain/test", 1, false, "{}".toByteArray(), "n1")
        val processing = async(Dispatchers.Default) {
            pipeline.process(event, vertx.eventBus())
        }
        withTimeout(2_000) { actionEntered.await() }

        // Trigger hot-reload replacing conn-drain while action is actively executing
        val reloading = async(Dispatchers.IO) {
            sync.apply(listOf(newConnectorConfig), listOf(actionConfig), listOf(ruleConfig))
        }

        // While action is still in-flight, old connector MUST NOT have been cleaned up yet
        delay(120)
        assertFalse(oldConnectorCleaned.get(), "Replaced connector must wait for in-flight rule execution before cleanup")
        assertFalse(reloading.isCompleted, "Hot-reload must wait for in-flight execution to drain")

        // Release in-flight execution -> reload drains, cleans old connector, installs new connector
        releaseAction.complete(Unit)
        withTimeout(3_000) {
            processing.await()
            reloading.await()
        }

        assertFalse(cleanedWhileInFlight.get(), "Connector cleanup must never happen while action is executing")
        assertTrue(oldConnectorCleaned.get(), "Old connector must be cleaned up once in-flight execution completes")
        assertEquals("http://127.0.0.1:1/new", ConnectorFactory.get("conn-drain")?.config?.configParams?.get("url"))
    }

    @Test
    fun `epoch drain is not starved by new executions arriving on unrelated rules`() = runBlocking {
        val tracker = RuleExecutionTracker(drainTimeoutMs = 2_000)
        val epoch0 = tracker.enter()

        val draining = async(Dispatchers.IO) { tracker.awaitDrainOfCurrentEpoch() }
        delay(50)
        assertFalse(draining.isCompleted, "Drain must wait for epoch 0 execution")

        // New execution enters AFTER drain started (epoch 1) and stays active
        val epoch1 = tracker.enter()
        try {
            // Completing epoch 0 must immediately unblock drain even while epoch 1 is still active
            tracker.exit(epoch0)
            val drained = withTimeout(1_000) { draining.await() }
            assertTrue(drained, "Drain must complete once retired epoch 0 finishes without waiting on epoch 1")
        } finally {
            tracker.exit(epoch1)
        }
    }
}
