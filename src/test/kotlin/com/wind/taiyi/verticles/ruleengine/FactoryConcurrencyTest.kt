package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.producer.PrometheusConnector
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import org.apache.camel.CamelContext
import org.apache.camel.impl.DefaultCamelContext
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import java.util.Collections
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class FactoryConcurrencyTest {

    @AfterEach
    fun tearDown() {
        RuleFactory.cleanupAll()
        ActionFactory.cleanupAll()
        ConnectorFactory.cleanupAll()
        ConnectorFactory.register(ConnectorType.PROMETHEUS) { config, context ->
            PrometheusConnector(config, context)
        }
    }

    @Test
    fun connectorFactory_concurrentCreate_returnsSingleCachedConnector() {
        val createCount = AtomicInteger(0)
        val connectorConfig = ConnectorConfig(
            id = "concurrent-connector",
            name = "Concurrent Connector",
            type = ConnectorType.PROMETHEUS,
            configParams = emptyMap()
        )
        ConnectorFactory.register(ConnectorType.PROMETHEUS) { config, context ->
            createCount.incrementAndGet()
            StubConnector(config, context)
        }

        val connectors = runConcurrently {
            ConnectorFactory.create(connectorConfig, DefaultCamelContext()).getOrThrow()
        }

        assertEquals(1, createCount.get())
        assertEquals(1, connectors.toSet().size)
        assertSame(connectors.first(), ConnectorFactory.get(connectorConfig.id))
    }

    @Test
    fun actionFactory_concurrentCreate_returnsSingleCachedAction() {
        val connectorConfig = ConnectorConfig(
            id = "action-connector",
            name = "Action Connector",
            type = ConnectorType.PROMETHEUS,
            configParams = emptyMap()
        )
        ConnectorFactory.register(ConnectorType.PROMETHEUS) { config, context ->
            StubConnector(config, context)
        }
        ConnectorFactory.create(connectorConfig, DefaultCamelContext()).getOrThrow()

        val actionConfig = ActionConfig(
            id = "concurrent-action",
            name = "Concurrent Action",
            type = ActionType.MESSAGE_FORWARD,
            connectorId = connectorConfig.id,
            actionParams = emptyMap(),
            executionMode = ExecutionMode.SEQUENTIAL
        )

        val actions = runConcurrently {
            ActionFactory.create(actionConfig).getOrThrow()
        }

        assertEquals(1, actions.toSet().size)
        assertSame(actions.first(), ActionFactory.get(actionConfig.id))
    }

    @Test
    fun ruleFactory_concurrentCreateAndRead_keepsOneRuleWithoutErrors() {
        val ruleConfig = RuleConfig(
            ruleId = "concurrent-rule",
            name = "Concurrent Rule",
            script = "true",
            actionIds = emptyList(),
            topicFilter = "#",
            eventType = EventType.MESSAGE_PUBLISH,
            conditionType = RuleConditionType.SCRIPT,
            enabled = true
        )

        val rules = runConcurrently {
            RuleFactory.create(ruleConfig).getOrThrow()
            RuleFactory.get(ruleConfig.ruleId)
        }

        assertEquals(1, RuleFactory.getAllRules().size)
        assertNotNull(RuleFactory.get(ruleConfig.ruleId))
        assertEquals(32, rules.size)
    }

    @Test
    fun connectorFactory_removeDropsConnectorEvenWhenCleanupFails() {
        val connectorConfig = ConnectorConfig(
            id = "cleanup-failing-connector",
            name = "Cleanup Failing Connector",
            type = ConnectorType.PROMETHEUS,
            configParams = emptyMap()
        )
        ConnectorFactory.register(ConnectorType.PROMETHEUS) { config, context ->
            CleanupFailingConnector(config, context)
        }

        ConnectorFactory.create(connectorConfig, DefaultCamelContext()).getOrThrow()

        ConnectorFactory.remove(connectorConfig.id)

        assertNull(ConnectorFactory.get(connectorConfig.id))
    }

    private fun <T> runConcurrently(task: () -> T): List<T> {
        val pool = Executors.newFixedThreadPool(8)
        val start = CountDownLatch(1)
        val done = CountDownLatch(32)
        val results = Collections.synchronizedList(mutableListOf<T>())
        val errors = Collections.synchronizedList(mutableListOf<Throwable>())

        repeat(32) {
            pool.execute {
                try {
                    start.await()
                    results += task()
                } catch (t: Throwable) {
                    errors += t
                } finally {
                    done.countDown()
                }
            }
        }

        start.countDown()
        done.await(10, TimeUnit.SECONDS)
        pool.shutdownNow()

        if (errors.isNotEmpty()) {
            throw AssertionError("Concurrent task failed", errors.first())
        }
        return results.toList()
    }

    private open class StubConnector(
        override val config: ConnectorConfig,
        override val camelContext: CamelContext
    ) : Connector {
        override val type: ConnectorType = config.type
        override fun getCamelEndpointUri(): String = "mock:${config.id}"
        override fun transformMessage(message: Any): Any = message
        override fun toDataSourceRef(): String = "stub-${config.id}"
        override fun registerToCamelRegistry() = Unit
        override fun testConnection(): ConnectionTestResult = ConnectionTestResult(true, "ok")
    }

    private class CleanupFailingConnector(
        config: ConnectorConfig,
        camelContext: CamelContext
    ) : StubConnector(config, camelContext) {
        override fun cleanup() {
            throw IllegalStateException("cleanup failed")
        }
    }
}
