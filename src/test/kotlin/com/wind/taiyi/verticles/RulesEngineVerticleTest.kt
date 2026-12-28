package com.wind.taiyi.verticles

import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import com.wind.taiyi.e2e.RuleEngineSetupHelper
import com.wind.taiyi.verticles.ruleengine.ConnectorFactory
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class RulesEngineVerticleTest {

    companion object {
        @BeforeAll
        @JvmStatic
        fun setupEnvironment() {
            RuleEngineE2eTestBase.setupEnvironment()
        }

        @AfterAll
        @JvmStatic
        fun tearDownEnvironment() {
            RuleEngineE2eTestBase.teardownEnvironment()
        }
    }

    @Test
    fun `eventbus created rule eventually forwards a publication to its configured HTTP destination`(): Unit = runBlocking {
        val vertx = RuleEngineE2eTestBase.getVertx()
        val eventBus = vertx.eventBus()
        val connectorId = "verticle-test-connector"
        val actionId = "verticle-test-action"
        val ruleId = "verticle-test-rule"
        val received = CompletableDeferred<Pair<String, String>>()
        val sink = vertx.createHttpServer().requestHandler { request ->
            request.bodyHandler { body ->
                received.complete(request.path() to body.toString())
                request.response().end("ok")
            }
        }.listen(0, "127.0.0.1").coAwait()

        withResourceCleanup(
            { assertTrue(RuleEngineSetupHelper.deleteRule(eventBus, ruleId).getBoolean("success")) },
            { assertTrue(RuleEngineSetupHelper.deleteAction(eventBus, actionId).getBoolean("success")) },
            { assertTrue(RuleEngineSetupHelper.deleteConnector(eventBus, connectorId).getBoolean("success")) },
            { sink.close().coAwait() }
        ) {
            val connectorResult = RuleEngineSetupHelper.createHttpConnector(
                eventBus,
                connectorId,
                "http://127.0.0.1:${sink.actualPort()}/ingest"
            )
            assertTrue(connectorResult.getBoolean("success"))

            val actionResult = RuleEngineSetupHelper.createForwardAction(
                eventBus,
                actionId,
                "Verticle Test Action",
                connectorId
            )
            assertTrue(actionResult.getBoolean("success"))

            val ruleResult = RuleEngineSetupHelper.createSqlRule(
                eventBus,
                ruleId,
                "Verticle Test Rule",
                "SELECT * FROM \"verticle/test\"",
                listOf(actionId),
                "verticle/test"
            )
            assertTrue(ruleResult.getBoolean("success"))

            val storedRule = RuleEngineSetupHelper.getRule(eventBus, ruleId)
            assertEquals(ruleId, storedRule.getString("ruleId"))
            assertEquals("verticle/test", storedRule.getString("topicFilter"))
            assertEquals(listOf(actionId), storedRule.getJsonArray("actionIds").list)

            val payload = """{"value":42,"message":"eventbus-created-rule"}"""
            val event = JsonObject().put("eventType", "message.publish")
                .put("clientid", "verticle-test-client")
                .put("topic", "verticle/test").put("payload", payload.toByteArray())
            // CRUD acknowledges storage; the existing owner applies configuration asynchronously.
            // Probe that public behavior using the same 10s/100ms budget as the REST sync tests.
            val (path, body) = withTimeout(10_000L) {
                while (!received.isCompleted) {
                    val result = eventBus.request<String>("rule.engine.event", event).coAwait()
                    assertEquals("processed", result.body())
                    if (!received.isCompleted) delay(100)
                }
                received.await()
            }
            val forwarded = JsonObject(body)
            assertEquals("/ingest", path)
            assertEquals("verticle/test", forwarded.getString("topic"))
            assertEquals("verticle-test-client", forwarded.getString("clientid"))
            assertEquals(payload, forwarded.getString("payload"))
        }
    }

    @Test
    fun `connector test should lazily recreate missing runtime connector from storage`(): Unit = runBlocking {
        val eventBus = RuleEngineE2eTestBase.getVertx().eventBus()
        val connectorId = "verticle-test-connector-reload"

        withResourceCleanup(
            { assertTrue(RuleEngineSetupHelper.deleteConnector(eventBus, connectorId).getBoolean("success")) }
        ) {
            val connectorResult = RuleEngineSetupHelper.createHttpConnector(
                eventBus,
                connectorId,
                "http://127.0.0.1:65535/test"
            )
            assertTrue(connectorResult.getBoolean("success"))
            // The public test request resolves a stored connector even before async synchronization.
            assertTrue(RuleEngineSetupHelper.testConnector(eventBus, connectorId).containsKey("success"))
            assertNotNull(ConnectorFactory.get(connectorId))

            ConnectorFactory.remove(connectorId)

            val testResult = RuleEngineSetupHelper.testConnector(eventBus, connectorId)
            assertTrue(testResult.containsKey("success"))
            assertNotNull(ConnectorFactory.get(connectorId))
        }
    }

    @Test
    fun `rule engine get rule consumer should return stored rule`(): Unit = runBlocking {
        val eventBus = RuleEngineE2eTestBase.getVertx().eventBus()
        val connectorId = "verticle-test-connector-get"
        val actionId = "verticle-test-action-get"
        val ruleId = "verticle-test-rule-get"

        withResourceCleanup(
            { assertTrue(RuleEngineSetupHelper.deleteRule(eventBus, ruleId).getBoolean("success")) },
            { assertTrue(RuleEngineSetupHelper.deleteAction(eventBus, actionId).getBoolean("success")) },
            { assertTrue(RuleEngineSetupHelper.deleteConnector(eventBus, connectorId).getBoolean("success")) }
        ) {
            RuleEngineSetupHelper.createHttpConnector(
                eventBus,
                connectorId,
                "http://127.0.0.1:65535/test"
            )
            RuleEngineSetupHelper.createForwardAction(
                eventBus,
                actionId,
                "Verticle Test Action Get",
                connectorId
            )
            RuleEngineSetupHelper.createSqlRule(
                eventBus,
                ruleId,
                "Verticle Test Rule Get",
                "SELECT * FROM \"verticle/get\"",
                listOf(actionId),
                "verticle/get"
            )

            val storedRule = RuleEngineSetupHelper.getRule(eventBus, ruleId)
            assertEquals(ruleId, storedRule.getString("ruleId"))
            assertEquals("verticle/get", storedRule.getString("topicFilter"))
        }
    }

    private suspend fun withResourceCleanup(
        vararg cleanup: suspend () -> Unit,
        test: suspend () -> Unit
    ) {
        var primaryFailure: Throwable? = null
        try {
            test()
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                cleanup.forEach { action -> runCatching { action() }.onFailure { failures.add(it) } }
                failures.firstOrNull()?.let { failure ->
                    failures.drop(1).forEach(failure::addSuppressed)
                    primaryFailure?.addSuppressed(failure) ?: throw failure
                }
            }
        }
    }
}
