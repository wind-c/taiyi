package com.wind.taiyi.verticles

import com.wind.taiyi.codec.EventBusResponse
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import java.util.concurrent.TimeUnit

/**
 * Tests for the request/reply EventBus delivery pattern used by RemoteDistributionVerticle.
 * Tests local EventBus request/reply without requiring clustered Vert.x.
 */
@ExtendWith(VertxExtension::class)
class RemoteDistributionVerticleTest {

    private lateinit var vertx: Vertx

    @BeforeEach
    fun setUp(vertx: Vertx, testContext: VertxTestContext) {
        this.vertx = vertx
        testContext.completeNow()
    }

    @Test
    fun `request reply returns success response`(testContext: VertxTestContext) {
        // Register a consumer that replies with EventBusResponse.success()
        vertx.eventBus().consumer<String>("test.distribute.node1") { message ->
            message.reply(EventBusResponse.success().toJsonObject())
        }

        // Send request and verify reply
        val options = DeliveryOptions().setSendTimeout(2000)
        vertx.eventBus().request<io.vertx.core.json.JsonObject>("test.distribute.node1", "ping", options)
            .onComplete { ar ->
                testContext.verify {
                    assert(ar.succeeded()) { "Request should succeed" }
                    val response = EventBusResponse.fromJsonObject(ar.result().body())
                    assert(response.success) { "Response should be success" }
                }
                testContext.completeNow()
            }
    }

    @Test
    fun `request with timeout fails when no handler`(testContext: VertxTestContext) {
        // Send request to an address with NO handler — should timeout
        val options = DeliveryOptions().setSendTimeout(500)  // Short timeout for test
        vertx.eventBus().request<io.vertx.core.json.JsonObject>("test.distribute.nonexistent", "ping", options)
            .onComplete { ar ->
                testContext.verify {
                    assert(ar.failed()) { "Request should fail when no handler" }
                }
                testContext.completeNow()
            }
    }

    @Test
    fun `request retry recovers after handler registered`(testContext: VertxTestContext) {
        // First attempt: no handler, will timeout
        // Then register handler, second attempt should succeed
        val options = DeliveryOptions().setSendTimeout(500)

        // Register handler AFTER a short delay (simulating node joining)
        vertx.setTimer(300) { _ ->
            vertx.eventBus().consumer<String>("test.distribute.latejoin") { message ->
                message.reply(EventBusResponse.success().toJsonObject())
            }
        }

        // First request will likely fail, second should succeed
        vertx.eventBus().request<io.vertx.core.json.JsonObject>("test.distribute.latejoin", "ping", options)
            .onComplete { ar ->
                if (ar.succeeded()) {
                    testContext.verify {
                        val response = EventBusResponse.fromJsonObject(ar.result().body())
                        assert(response.success) { "Response should be success" }
                    }
                    testContext.completeNow()
                } else {
                    // First attempt failed, retry
                    vertx.setTimer(400) { _ ->
                        vertx.eventBus().request<io.vertx.core.json.JsonObject>("test.distribute.latejoin", "ping", options)
                            .onComplete { ar2 ->
                                testContext.verify {
                                    assert(ar2.succeeded()) { "Retry should succeed after handler registered" }
                                    val response = EventBusResponse.fromJsonObject(ar2.result().body())
                                    assert(response.success) { "Response should be success on retry" }
                                }
                                testContext.completeNow()
                            }
                    }
                }
            }
    }

    @Test
    fun `parallel fan-out to multiple nodes`(testContext: VertxTestContext) {
        // Register consumers on multiple "nodes"
        var node1Received = false
        var node2Received = false

        vertx.eventBus().consumer<String>("test.distribute.node1") { message ->
            node1Received = true
            message.reply(EventBusResponse.success().toJsonObject())
        }
        vertx.eventBus().consumer<String>("test.distribute.node2") { message ->
            node2Received = true
            message.reply(EventBusResponse.success().toJsonObject())
        }

        // Send requests to both in parallel
        val options = DeliveryOptions().setSendTimeout(2000)
        var completed = 0
        val totalRequests = 2

        listOf("test.distribute.node1", "test.distribute.node2").forEach { address ->
            vertx.eventBus().request<io.vertx.core.json.JsonObject>(address, "ping", options)
                .onComplete { ar ->
                    completed++
                    if (completed == totalRequests) {
                        testContext.verify {
                            assert(node1Received) { "Node1 should receive message" }
                            assert(node2Received) { "Node2 should receive message" }
                        }
                        testContext.completeNow()
                    }
                }
        }
    }
}