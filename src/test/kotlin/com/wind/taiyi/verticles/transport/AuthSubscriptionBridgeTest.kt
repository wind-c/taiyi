package com.wind.taiyi.verticles.transport

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.NoOpRateLimiter
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.mockk.coEvery
import io.mockk.clearMocks
import io.mockk.every
import io.mockk.mockk
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttTopicSubscription
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.UUID
import java.nio.file.Path

class AuthSubscriptionBridgeTest {
    @TempDir
    lateinit var workDirectory: Path

    @ParameterizedTest
    @ValueSource(strings = ["denied", "overloaded"])
    fun `rejected subscriptions never produce successful rule events`(failure: String) = runBlocking {
        withFixture {
            if (failure == "overloaded") {
                coEvery { auth.checkSubscribePermission("subscriber", any()) } throws BlockingTaskRejectedException()
            } else {
                coEvery { auth.checkSubscribePermission("subscriber", any()) } returns false
            }

            processor.handleSubscribe(client, subscribe("private/#", "restricted/#"))
            drainRuleEvents()

            assertTrue(events.isEmpty(), "Rejected filters must not trigger subscription rules")
            assertTrue(client.getSubscriptions().isEmpty())
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["denied", "overloaded"])
    fun `mixed subscription requests bridge only the accepted filter`(failure: String) = runBlocking {
        withFixture {
            if (failure == "overloaded") {
                coEvery { auth.checkSubscribePermission("subscriber", "private/#") } throws BlockingTaskRejectedException()
            } else {
                coEvery { auth.checkSubscribePermission("subscriber", "private/#") } returns false
            }
            coEvery { auth.checkSubscribePermission("subscriber", "public/#") } returns true

            processor.handleSubscribe(client, subscribe("private/#", "public/#"))
            drainRuleEvents()

            assertEquals(listOf("public/#"), events.map { it.getString("topic_filter") })
            assertEquals(listOf("public/#"), client.getSubscriptions().map { it.topicName() })
            assertEquals("session.subscribed", events.single().getString("eventType"))
        }
    }

    @Test
    fun `allowed subscription bridges its topic and granted QoS`() = runBlocking {
        withFixture {
            coEvery { auth.checkSubscribePermission("subscriber", "public/#") } returns true

            processor.handleSubscribe(client, subscribe("public/#"))
            drainRuleEvents()

            assertEquals(1, events.size)
            assertEquals("public/#", events.single().getString("topic_filter"))
            assertEquals("subscriber", events.single().getString("clientid"))
            assertEquals(1, events.single().getInteger("qos"))
        }
    }

    @Test
    fun `subscription processor propagates authorization cancellation`() = runBlocking {
        withFixture {
            val cancellation = CancellationException("subscription cancelled")
            coEvery { auth.checkSubscribePermission("subscriber", "public/#") } throws cancellation

            val failure = runCatching { processor.handleSubscribe(client, subscribe("public/#")) }.exceptionOrNull()

            assertSame(cancellation, failure)
            drainRuleEvents()
            assertTrue(events.isEmpty())
            assertTrue(client.getSubscriptions().isEmpty())
        }
    }

    @Test
    fun `unsubscribe processor propagates authorization cancellation`() = runBlocking {
        withFixture {
            val cancellation = CancellationException("unsubscribe cancelled")
            coEvery { auth.checkSubscribePermission("subscriber", "public/#") } throws cancellation
            val message = mockk<MqttUnsubscribeMessage> {
                every { messageId() } returns 9
                every { topics() } returns listOf("public/#")
            }

            val failure = runCatching { processor.handleUnsubscribe(client, message) }.exceptionOrNull()

            assertSame(cancellation, failure)
        }
    }

    private fun subscribe(vararg filters: String): MqttSubscribeMessage = mockk<MqttSubscribeMessage>().also { message ->
        every { message.messageId() } returns 8
        every { message.topicSubscriptions() } returns filters.map { filter ->
            mockk<MqttTopicSubscription>().also { subscription ->
                every { subscription.topicName() } returns filter
                every { subscription.qualityOfService() } returns MqttQoS.AT_LEAST_ONCE
                every { subscription.subscriptionOption() } returns MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_LEAST_ONCE)
            }
        }
    }

    private suspend fun withFixture(block: suspend Fixture.() -> Unit) {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNodeId = runCatching { Application.nodeId }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousShardKeys = runCatching { Application.shardKeyGenerator }.getOrNull()
        val previousClusterMode = Application.isCluster
        val previousSharding = Application.isSharding
        val ruleId = "subscribe-bridge-${UUID.randomUUID()}"
        val testStore = runInterruptible(Dispatchers.IO) {
            OwnedSessionTestStore("subscribe-rule-bridge-test", workDirectory)
        }
        var vertx: Vertx? = null
        var scope: CoroutineScope? = null
        var client: MqttClient? = null
        var endpoint: MqttEndpoint? = null
        var auth: AuthManager? = null
        var processor: MqttMessageProcessor? = null
        var testFailure: Throwable? = null
        try {
            val runtime = Vertx.vertx().also { vertx = it }
            val background = CoroutineScope(SupervisorJob() + runtime.dispatcher()).also { scope = it }
            val storage = testStore.storage
            Application.config = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject().put("checkAuthorization", true)))
            Application.nodeId = "subscribe-rule-bridge-test"
            Application.handlerRegistry = HandlerRegistry()
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.subTreeManager = SubscriptionTreeManager(storage)
            Application.isCluster = false
            Application.isSharding = false
            val transport = mockk<MqttEndpoint>(relaxed = true).also { endpoint = it }
            every { transport.clientIdentifier() } returns "subscriber"
            every { transport.protocolVersion() } returns 4
            every { transport.isConnected } returns true
            every { transport.connectProperties() } returns null
            every { transport.will() } returns null
            val current = MqttClient(transport, runtime, NoOpRateLimiter()).also { client = it }
            runInterruptible(Dispatchers.IO) { testStore.activate(current) }
            val authorization = mockk<AuthManager>().also { auth = it }
            val messages = MqttMessageProcessor(runtime, ClientManager(Application.config.mqtt), authorization,
                storage, Application.config.mqtt, background).also { processor = it }
            val fixture = Fixture(runtime, messages, current, authorization)
            RuleFactory.create(RuleConfig(ruleId, "subscribe bridge test", "true", emptyList(),
                conditionType = RuleConditionType.SCRIPT)).getOrThrow()
            runtime.eventBus().localConsumer<JsonObject>(EventBusAddress.RULE_ENGINE_EVENT) { message ->
                if (!message.body().getBoolean("testBarrier", false)) fixture.events += message.body()
                message.reply("accepted")
            }.completion().coAwait()
            withContext(runtime.dispatcher()) { fixture.block() }
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                suspend fun cleanup(action: suspend () -> Unit) {
                    runCatching { action() }.onFailure { failures += it }
                }
                cleanup { client?.cancelScope() }
                cleanup { scope?.cancel() }
                cleanup { processor?.clear()?.coAwait() }
                cleanup { scope?.coroutineContext?.job?.cancelAndJoin() }
                cleanup { client?.clientScope?.coroutineContext?.job?.join() }
                cleanup { RuleFactory.remove(ruleId) }
                cleanup { vertx?.close()?.coAwait() }
                // Recorded suspend continuations can retain the client and its real repository.
                listOfNotNull(auth, endpoint).forEach { mock -> cleanup { clearMocks(mock) } }
                cleanup { runInterruptible(Dispatchers.IO) { testStore.close() } }
                cleanup {
                    previousConfig?.let { Application.config = it }
                    previousNodeId?.let { Application.nodeId = it }
                    previousHandlers?.let { Application.handlerRegistry = it }
                    previousTree?.let { Application.subTreeManager = it }
                    previousShardKeys?.let { Application.shardKeyGenerator = it }
                    Application.isCluster = previousClusterMode
                    Application.isSharding = previousSharding
                }
                val primary = testFailure ?: failures.firstOrNull()
                if (primary != null) {
                    failures.filter { it !== primary }.forEach { primary.addSuppressed(it) }
                    if (testFailure == null) throw primary
                }
            }
        }
    }

    private class Fixture(
        val vertx: Vertx,
        val processor: MqttMessageProcessor,
        val client: MqttClient,
        val auth: AuthManager
    ) {
        val events = mutableListOf<JsonObject>()

        suspend fun drainRuleEvents() {
            // The barrier uses the same sender context and address as the bridge.
            vertx.eventBus().request<String>(EventBusAddress.RULE_ENGINE_EVENT,
                JsonObject().put("testBarrier", true)).coAwait()
        }
    }
}
