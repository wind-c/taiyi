package com.wind.taiyi.verticles.transport

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientEvent
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.ClientSession
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.mockk.every
import io.mockk.mockk
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.Promise
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.EventBus
import io.vertx.core.eventbus.Message
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttClientOptions
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.UUID

class PublishRuleBridgeIntegrationTest {
    @Test
    fun `shared rule bridge releases owners and drains before allowing a new publisher`() = runBlocking {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNodeId = runCatching { Application.nodeId }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousClusterMode = Application.isCluster
        val vertx = mockk<Vertx>(relaxed = true)
        val eventBus = mockk<EventBus>()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        val storage = mockk<StorageManager>(relaxed = true)
        val manager = mockk<ClientManager>(relaxed = true)
        val client = mockk<MqttClient>(relaxed = true)
        val events = mutableListOf<JsonObject>()
        val replies = mutableListOf<Promise<Message<Any>>>()
        val processors = mutableListOf<MqttMessageProcessor>()
        val ruleId = "bridge-owner-${UUID.randomUUID()}"
        every { vertx.eventBus() } returns eventBus
        every { client.clientId } returns "bridge-owner"
        every { client.session } returns ClientSession()
        every { eventBus.request<Any>(any<String>(), any(), any<DeliveryOptions>()) } answers {
            events += secondArg<JsonObject>()
            Promise.promise<Message<Any>>().also { replies += it }.future()
        }
        Application.config = TaiyiConfig.fromJson(JsonObject()
            .put("verticles", JsonObject().put("rules", JsonObject().put("maxInFlight", 4))))
        Application.nodeId = "bridge-owner-test"
        Application.handlerRegistry = HandlerRegistry()
        Application.subTreeManager = mockk<SubscriptionTreeManager>(relaxed = true)
        Application.isCluster = false
        fun processor() = MqttMessageProcessor(vertx, manager, mockk(relaxed = true),
            storage, Application.config.mqtt, scope).also { processors += it }
        fun message(topic: String) = mockk<MqttPublishMessage>(relaxed = true).also {
            every { it.topicName() } returns topic
            every { it.qosLevel() } returns MqttQoS.AT_MOST_ONCE
            every { it.payload() } returns Buffer.buffer("payload")
        }
        try {
            RuleFactory.create(RuleConfig(ruleId, "bridge owner", "true", emptyList(),
                conditionType = RuleConditionType.SCRIPT)).getOrThrow()
            val first = processor()
            val survivor = processor()
            first.handlePublish(client, message("first"))

            first.clear()
            first.handlePublish(client, message("closed"))
            survivor.handlePublish(client, message("survivor"))

            assertEquals(listOf("first", "survivor"), events.map { it.getString("topic") },
                "A cleared owner must stop bridging while the surviving owner remains usable")

            val draining = survivor.clear()
            assertFalse(draining.isComplete, "The final owner must wait for accepted requests")
            assertThrows(IllegalStateException::class.java) { processor() }
            replies.forEach { it.complete(mockk(relaxed = true)) }
            draining.coAwait()

            Application.config = Application.config.copy(verticles = Application.config.verticles.copy(
                rules = Application.config.verticles.rules.copy(maxInFlight = 1)))
            val replacement = processor()
            replacement.handlePublish(client, message("replacement"))
            replacement.handlePublish(client, message("over-limit"))
            assertEquals(listOf("first", "survivor", "replacement"), events.map { it.getString("topic") },
                "After draining, a new owner must use a new publisher with the current configuration")
            replies.last().complete(mockk(relaxed = true))
        } finally {
            replies.forEach { it.tryComplete(mockk(relaxed = true)) }
            processors.forEach { it.clear() }
            RuleFactory.remove(ruleId)
            scope.cancel()
            previousConfig?.let { Application.config = it }
            previousNodeId?.let { Application.nodeId = it }
            previousHandlers?.let { Application.handlerRegistry = it }
            previousTree?.let { Application.subTreeManager = it }
            Application.isCluster = previousClusterMode
        }
    }

    @Test
    fun `ACL rejection over MQTT TCP never reaches rule events while allowed publication does`() = runBlocking {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNodeId = runCatching { Application.nodeId }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousClusterMode = Application.isCluster
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + vertx.dispatcher())
        val storage = mockk<StorageManager>(relaxed = true)
        every { storage.publishAclStorage.getSimpleAclRulesByClient(any()) } returns listOf("allowed/topic" to true)
        every { storage.subscriptionStorage.getAllSubscriptions() } returns emptyMap()
        Application.config = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject().put("checkAuthorization", true)))
        Application.nodeId = "publish-rule-bridge-test"
        Application.isCluster = false
        Application.handlerRegistry = HandlerRegistry()
        Application.subTreeManager = SubscriptionTreeManager(storage)
        val manager = ClientManager(Application.config.mqtt)
        val processor = MqttMessageProcessor(vertx, manager, AuthManager(storage), storage, Application.config.mqtt, scope)
        val clients = mutableListOf<MqttClient>()
        val ruleId = "publish-rule-bridge-${UUID.randomUUID()}"
        val receivedEvents = Channel<JsonObject>(8)
        val deniedProcessed = CompletableDeferred<Unit>()
        val allowedProcessed = CompletableDeferred<Unit>()
        val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
        try {
            RuleFactory.create(RuleConfig(ruleId, "publish bridge test", "true", emptyList(), conditionType = RuleConditionType.SCRIPT)).getOrThrow()
            vertx.eventBus().localConsumer<JsonObject>(EventBusAddress.RULE_ENGINE_EVENT) { event ->
                if (!event.body().getBoolean("testBarrier", false)) receivedEvents.trySend(event.body())
                event.reply("accepted")
            }.completion().coAwait()
            server.endpointHandler { endpoint ->
                val client = manager.createClient(endpoint, vertx)
                clients.add(client)
                client.setupClientHandlers()
                client.startEventProcessor { current, event ->
                    if (event is ClientEvent.Publish) {
                        processor.handlePublish(current, event.message)
                        if (event.message.topicName() == "denied/topic") deniedProcessed.complete(Unit)
                        if (event.message.topicName() == "allowed/topic") {
                            // Same sender context and address: the reply follows all
                            // rule events from this connection, avoiding timing sleeps.
                            vertx.eventBus().request<String>(
                                EventBusAddress.RULE_ENGINE_EVENT,
                                JsonObject().put("testBarrier", true)
                            ).coAwait()
                            allowedProcessed.complete(Unit)
                        }
                    }
                }
                endpoint.accept(false)
            }.listen().coAwait()

            val denied = io.vertx.mqtt.MqttClient.create(vertx, MqttClientOptions().setClientId("denied-publisher"))
            denied.connect(server.actualPort(), "127.0.0.1").coAwait()
            denied.publish("denied/topic", Buffer.buffer("must not trigger an action"), MqttQoS.AT_LEAST_ONCE, false, false).coAwait()
            withTimeout(10_000) { deniedProcessed.await() }

            val allowed = io.vertx.mqtt.MqttClient.create(vertx, MqttClientOptions().setClientId("allowed-publisher"))
            allowed.connect(server.actualPort(), "127.0.0.1").coAwait()
            allowed.publish("allowed/topic", Buffer.buffer("accepted"), MqttQoS.AT_LEAST_ONCE, false, false).coAwait()

            withTimeout(10_000) { allowedProcessed.await() }
            val event = withTimeout(10_000) { receivedEvents.receive() }
            assertEquals("allowed/topic", event.getString("topic"))
            assertEquals("allowed-publisher", event.getString("clientid"))
            assertEquals("accepted", String(event.getBinary("payload"), Charsets.UTF_8))
            assertEquals("message.publish", event.getString("eventType"))
            assertTrue(receivedEvents.tryReceive().isFailure, "Exactly one allowed publish event must reach the rule consumer")
        } finally {
            try {
                RuleFactory.remove(ruleId)
                clients.forEach { it.cancelScope() }
                scope.cancel()
                processor.clear()
            } finally {
                try {
                    // Vert.x owns both MQTT server and client transports.
                    vertx.close().coAwait()
                } finally {
                    receivedEvents.close()
                    previousConfig?.let { Application.config = it }
                    previousNodeId?.let { Application.nodeId = it }
                    previousHandlers?.let { Application.handlerRegistry = it }
                    previousTree?.let { Application.subTreeManager = it }
                    Application.isCluster = previousClusterMode
                }
            }
        }
    }
}
