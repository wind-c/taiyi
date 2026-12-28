package com.wind.taiyi.verticles.ruleengine.action

import com.wind.taiyi.verticles.ruleengine.MqttPublishEvent
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext
import io.mockk.Runs
import io.mockk.every
import io.mockk.just
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.eventbus.EventBus
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.camel.CamelContext
import org.apache.camel.ProducerTemplate
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class BatchSendActionTest {

    private val connector = mockk<Connector>(relaxed = true)
    private val camelContext = mockk<CamelContext>(relaxed = true)
    private val producerTemplate = mockk<ProducerTemplate>(relaxed = true)

    private fun createAction(
        batchSize: Int,
        flushIntervalMs: Long? = null,
        maxBufferSize: Int? = null
    ): BatchSendAction {
        every { connector.camelContext } returns camelContext
        every { connector.getCamelEndpointUri() } returns "mock:endpoint"
        every { connector.transformMessage(any()) } answers { firstArg() }
        every { camelContext.createProducerTemplate() } returns producerTemplate
        every { producerTemplate.sendBody(any<String>(), any<Any>()) } just Runs

        return BatchSendAction(
            config = ActionConfig(
                id = "action-1",
                name = "batch-send",
                type = ActionType.BATCH_SEND,
                connectorId = "connector-1",
                actionParams = buildMap {
                    put("batch.size", batchSize.toString())
                    flushIntervalMs?.let { put("flush.interval.ms", it.toString()) }
                    maxBufferSize?.let { put("max.buffer.size", it.toString()) }
                },
                executionMode = ExecutionMode.SEQUENTIAL
            ),
            connector = connector
        )
    }

    private fun context(clientId: String): RuleContext {
        val event = MqttPublishEvent(
            clientid = clientId,
            topic = "sensor/$clientId",
            qos = 1,
            retain = false,
            payloadBytes = """{"value":1}""".toByteArray(),
            node = "node-1",
            timestamp = 1700000000000L
        )
        return RuleContext(
            eventBus = mockk<EventBus>(relaxed = true),
            clientId = clientId,
            mqttEvent = event,
            eventData = JsonObject(),
            ruleMessage = mutableMapOf(),
            matchedRuleId = "rule-1"
        )
    }

    @Test
    fun `reuses producer template across flushes`() = runBlocking {
        val action = createAction(batchSize = 2)

        assertTrue(action.execute<String>(context("c1"), null).isSuccess)
        assertTrue(action.execute<String>(context("c2"), null).isSuccess)
        assertTrue(action.execute<String>(context("c3"), null).isSuccess)
        assertTrue(action.execute<String>(context("c4"), null).isSuccess)

        verify(exactly = 2) { producerTemplate.sendBody("mock:endpoint", any<Any>()) }
        verify(exactly = 1) { camelContext.createProducerTemplate() }
    }

    @Test
    fun `failed flush restores items to the front of the buffer`() = runBlocking {
        val action = createAction(batchSize = 2)
        var failOnce = true
        every { producerTemplate.sendBody(any<String>(), any<Any>()) } answers {
            if (failOnce) {
                failOnce = false
                throw IllegalStateException("boom")
            }
        }

        assertTrue(action.execute<String>(context("c1"), null).isSuccess)
        assertTrue(action.execute<String>(context("c2"), null).isSuccess)
        assertEquals(2, action.bufferSize())

        action.flush()
        assertEquals(0, action.bufferSize())

        verify(exactly = 2) { producerTemplate.sendBody("mock:endpoint", any<Any>()) }
    }

    @Test
    fun `nonempty partial batch is sent within the configured interval`() = runBlocking {
        val action = createAction(batchSize = 3, flushIntervalMs = 100)
        val sentBatch = CompletableDeferred<JsonArray>()
        every { producerTemplate.sendBody(eq("mock:endpoint"), any<Any>()) } answers {
            sentBatch.complete(secondArg<JsonArray>())
        }

        assertTrue(action.execute<String>(context("single"), null).isSuccess)

        val batch = withTimeout(2_000) { sentBatch.await() }
        assertEquals(1, batch.size())
        assertEquals("sensor/single", batch.getJsonObject(0).getString("topic"))
        assertEquals("""{"value":1}""", batch.getJsonObject(0).getString("payload"))
    }

    @Test
    fun `closing an action cancels the timed send and discards the pending batch`() = runBlocking {
        val flushIntervalMs = 1_000L
        val action = createAction(batchSize = 3, flushIntervalMs = flushIntervalMs)

        assertTrue(action.execute<String>(context("single"), null).isSuccess)
        assertEquals(1, action.bufferSize())
        action.close()

        assertEquals(0, action.bufferSize())
        delay(flushIntervalMs * 2)
        verify(exactly = 0) { producerTemplate.sendBody("mock:endpoint", any<Any>()) }
    }

    @Test
    fun `batch reaches size and flushes automatically`() = runBlocking {
        val action = createAction(batchSize = 3)

        assertTrue(action.execute<String>(context("c1"), null).isSuccess)
        assertTrue(action.execute<String>(context("c2"), null).isSuccess)
        assertEquals(2, action.bufferSize())

        assertTrue(action.execute<String>(context("c3"), null).isSuccess)
        assertEquals(0, action.bufferSize())

        verify(exactly = 1) { producerTemplate.sendBody("mock:endpoint", any<Any>()) }
    }

    @Test
    fun `buffer stays bounded at maxBufferSize when downstream continuously fails`() = runBlocking {
        val action = createAction(batchSize = 2, flushIntervalMs = 5_000, maxBufferSize = 4)
        every { producerTemplate.sendBody(any<String>(), any<Any>()) } throws IllegalStateException("downstream down")
        try {
            val results = (1..10).map { i -> action.execute<String>(context("c$i"), null) }

            assertTrue(action.bufferSize() <= 4, "Buffer must never exceed maxBufferSize=4, got ${action.bufferSize()}")
            assertTrue(action.droppedCount() > 0, "Dropped count must record overflow/evicted messages")
            assertTrue(results.any { it.isFailure }, "Overflowing execute() calls must report failure once buffer is saturated")
        } finally {
            action.close()
        }
    }

    @Test
    fun `failed flush reschedules timed retry and delivers once downstream recovers`() = runBlocking {
        val action = createAction(batchSize = 2, flushIntervalMs = 100, maxBufferSize = 10)
        var failFirst = true
        val delivered = CompletableDeferred<JsonArray>()
        every { producerTemplate.sendBody(eq("mock:endpoint"), any<Any>()) } answers {
            if (failFirst) {
                failFirst = false
                throw IllegalStateException("transient error")
            }
            delivered.complete(secondArg<JsonArray>())
        }
        try {
            assertTrue(action.execute<String>(context("r1"), null).isSuccess)
            assertTrue(action.execute<String>(context("r2"), null).isSuccess)
            assertEquals(2, action.bufferSize(), "Failed flush should restore the 2 items")

            // Without any 3rd event arriving, the rescheduled flush timer must retry and deliver.
            val batch = withTimeout(2_000) { delivered.await() }
            assertEquals(2, batch.size())
            assertEquals(0, action.bufferSize())
        } finally {
            action.close()
        }
    }
}
