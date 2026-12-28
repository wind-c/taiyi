package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.common.EventBusAddress
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.EventBus
import io.vertx.core.eventbus.Message
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class RuleEngineEventPublisherTest {

    private val eventBus = mockk<EventBus>(relaxed = true)
    private val reply = mockk<Message<Any>>(relaxed = true)

    @Test
    fun `close seals admission and drains replies failures and timeouts`() {
        val successfulRequest = Promise.promise<Message<Any>>()
        val failedRequest = Promise.promise<Message<Any>>()
        val timedOutRequest = Promise.promise<Message<Any>>()
        every {
            eventBus.request<Any>(any<String>(), any(), any<DeliveryOptions>())
        } returnsMany listOf(successfulRequest.future(), failedRequest.future(), timedOutRequest.future())
        val publisher = RuleEngineEventPublisher(
            eventBus = eventBus,
            maxInFlight = 4,
            ruleCountProvider = { 1 }
        )
        repeat(3) { assertTrue(publisher.publish(JsonObject())) }

        val closing = publisher.close()

        assertSame(closing, publisher.close())
        assertFalse(closing.isComplete)
        assertFalse(publisher.publish(JsonObject()), "Closing must reject events even when capacity remains")
        successfulRequest.complete(reply)
        assertEquals(2, publisher.inFlightCount())
        assertFalse(closing.isComplete)
        failedRequest.fail("handler failed")
        assertEquals(1, publisher.inFlightCount())
        assertFalse(closing.isComplete)
        timedOutRequest.fail(ReplyException(ReplyFailure.TIMEOUT, "request timed out"))

        assertTrue(closing.succeeded())
        assertEquals(0, publisher.inFlightCount())
        assertEquals(2L, publisher.failedCount())
        assertFalse(publisher.publish(JsonObject()))
        assertSame(closing, publisher.close())
        verify(exactly = 3) {
            eventBus.request<Any>(any<String>(), any(), any<DeliveryOptions>())
        }
    }

    @Test
    fun `publish skips entirely when no rules are registered`() {
        val publisher = RuleEngineEventPublisher(
            eventBus = eventBus,
            ruleCountProvider = { 0 }
        )

        assertFalse(publisher.publish(JsonObject()))

        verify(exactly = 0) {
            eventBus.request<Any>(any<String>(), any(), any<DeliveryOptions>())
        }
    }

    @Test
    fun `publish uses local only request with timeout`() {
        val options = slot<DeliveryOptions>()
        every {
            eventBus.request<Any>(any<String>(), any(), capture(options))
        } returns Future.succeededFuture(reply)

        val publisher = RuleEngineEventPublisher(
            eventBus = eventBus,
            ruleCountProvider = { 1 }
        )

        assertTrue(publisher.publish(JsonObject()))

        assertTrue(options.captured.isLocalOnly)
        assertEquals(RuleEngineEventPublisher.DEFAULT_REQUEST_TIMEOUT_MS, options.captured.sendTimeout)
        verify(exactly = 1) {
            eventBus.request<Any>(
                EventBusAddress.RULE_ENGINE_EVENT,
                any(),
                any<DeliveryOptions>()
            )
        }
    }

    @Test
    fun `publish drops new event when in flight limit is exhausted`() {
        val pending = Promise.promise<Message<Any>>()
        every {
            eventBus.request<Any>(any<String>(), any(), any<DeliveryOptions>())
        } returns pending.future()

        val publisher = RuleEngineEventPublisher(
            eventBus = eventBus,
            maxInFlight = 1,
            ruleCountProvider = { 1 }
        )

        assertTrue(publisher.publish(JsonObject()))
        assertFalse(publisher.publish(JsonObject()))
        assertEquals(1L, publisher.droppedCount())
    }

    @Test
    fun `publish releases permit after successful reply`() {
        val pending = Promise.promise<Message<Any>>()
        every {
            eventBus.request<Any>(any<String>(), any(), any<DeliveryOptions>())
        } returns pending.future()

        val publisher = RuleEngineEventPublisher(
            eventBus = eventBus,
            maxInFlight = 1,
            ruleCountProvider = { 1 }
        )

        assertTrue(publisher.publish(JsonObject()))
        assertEquals(1, publisher.inFlightCount())

        pending.complete(reply)

        assertEquals(0, publisher.inFlightCount())
        assertTrue(publisher.publish(JsonObject()))
    }

    @Test
    fun `publish releases permit after failed request`() {
        val pending = Promise.promise<Message<Any>>()
        every {
            eventBus.request<Any>(any<String>(), any(), any<DeliveryOptions>())
        } returns pending.future()

        val publisher = RuleEngineEventPublisher(
            eventBus = eventBus,
            maxInFlight = 1,
            ruleCountProvider = { 1 }
        )

        assertTrue(publisher.publish(JsonObject()))
        pending.fail("no local handler")

        assertEquals(0, publisher.inFlightCount())
        assertEquals(1L, publisher.failedCount())
        assertTrue(publisher.publish(JsonObject()))
    }
}
