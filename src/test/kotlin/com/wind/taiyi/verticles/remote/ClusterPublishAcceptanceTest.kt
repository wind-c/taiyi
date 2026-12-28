package com.wind.taiyi.verticles.remote

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerChain
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.DurablePublicationJson
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessageCodec
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.config.DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeAckHandler
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UnsubscribeAckHandler
import com.wind.taiyi.storage.PublicationDeliveryIdentity
import com.wind.taiyi.storage.PublicationDeliveryResult
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.PublicationSource
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionAggInfo
import com.wind.taiyi.storage.SubscriptionStorage
import com.wind.taiyi.support.OwnedSessionTestStore
import com.wind.taiyi.utils.NoOpRateLimiter
import com.wind.taiyi.verticles.sharding.ClusterEventListener
import com.wind.taiyi.verticles.sharding.ClusterNodeIdentity
import com.wind.taiyi.verticles.sharding.SubscriptionShardingVerticle
import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeChainContext
import com.wind.taiyi.verticles.transport.handler.subscribe.SubscribeSaveHandler
import com.wind.taiyi.verticles.transport.handler.unsubscribe.UnsubscribeRemoveHandler
import io.mockk.clearMocks
import io.mockk.every
import io.mockk.mockk
import io.mockk.mockkObject
import io.mockk.unmockkObject
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.core.Handler
import io.vertx.core.Promise
import io.vertx.core.Verticle
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.DeliveryContext
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.Message
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.impl.MqttTopicSubscriptionImpl
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

/** Public EventBus seams must acknowledge actual subscriber acceptance in both cluster modes. */
class ClusterPublishAcceptanceTest {
    private companion object {
        const val ROUTING_NODE_ID = "acceptance-node"
        const val ROUTING_TOPIC = "status/test"
        const val ROUTING_FINGERPRINT_HEADER = "taiyi-shard-routing-fingerprint"
    }

    @TempDir
    lateinit var work: Path

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `expired ordinary remote publication acknowledges without MQTT3 delivery`(sharding: Boolean) = withFixture(sharding) {
        val properties = MqttProperties().apply { add(MqttProperties.IntegerProperty(0x02, 1)) }
        val message = targeted().copy(
            timestamp = System.currentTimeMillis() - 2_000,
            publicationId = null,
            message = MqttPublishMessageImpl(0, MqttQoS.AT_LEAST_ONCE, false, false,
                "status/test", Buffer.buffer("expired-ordinary"), properties)
        )
        // Complete the socket gate so an incorrect write fails assertions rather than timing out.
        write.complete(1)

        val response = request(EventBusAddress.distributeMessageAddr(nodeId), message)
        val accepted = EventBusResponse.fromJsonObject(withTimeout(5_000) { response.coAwait() }.body()).success
        val outbound = withContext(Dispatchers.IO) {
            store.owned.snapshot(requireNotNull(subscriber.sessionOwner)).outbound
        }

        assertAll(
            { assertTrue(accepted, "Dropping an expired publication must acknowledge processing") },
            { assertEquals(0, writeCalls.get(), "An MQTT3 subscriber must not receive an expired publication") },
            { assertTrue(outbound.isEmpty(), "An expired publication must not create owned outbound state") }
        )
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `remote receipt waits for subscriber write before acknowledging`(sharding: Boolean) = withFixture(sharding) {
        val response = request(EventBusAddress.distributeMessageAddr(nodeId), targeted())
        withTimeout(5_000) { writeEntered.await() }
        assertFalse(response.isComplete, "An ACK must not precede the physical subscriber write")

        write.complete(1)

        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) { response.coAwait() }.body()).success)
        assertTrue(withContext(Dispatchers.IO) {
            store.owned.snapshot(requireNotNull(subscriber.sessionOwner)).outbound.isNotEmpty()
        })
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `remote receipt rejects failed subscriber acceptance`(sharding: Boolean) = withFixture(sharding) {
        val response = request(EventBusAddress.distributeMessageAddr(nodeId), targeted())
        withTimeout(5_000) { writeEntered.await() }

        write.fail("subscriber socket rejected publication")

        assertFalse(EventBusResponse.fromJsonObject(withTimeout(5_000) { response.coAwait() }.body()).success)
    }

    @Test
    fun `sharding publication ACK follows routing and subscriber acceptance`() = withFixture(true) {
        val response = request(EventBusAddress.distributeMessageAddr("local"), targeted().copy(
            targetNodeId = null, subscriberIds = null, subscriberOwners = null))
        withTimeout(5_000) { writeEntered.await() }
        assertFalse(response.isComplete)

        write.complete(1)

        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) { response.coAwait() }.body()).success)
    }

    @Test
    // 验证从 Ignite 恢复的根通配符仅接收普通主题。
    fun `sharding delivers an ordinary publication to a restored root wildcard subscription`() =
        withFixture(sharding = true, subscriptionFilter = "#") {
            val address = EventBusAddress.distributeMessageAddr("local")
            write.complete(1)

            val systemResponse = request(address, ordinaryUntargeted("\$SYS/status")).coAwait()
            assertTrue(EventBusResponse.fromJsonObject(systemResponse.body()).success)
            assertEquals(0, writeCalls.get(), "The root wildcard does not select a system topic")

            val ordinaryResponse = request(address, ordinaryUntargeted("/status/test")).coAwait()
            assertTrue(EventBusResponse.fromJsonObject(ordinaryResponse.body()).success)
            assertEquals(1, writeCalls.get(), "The root wildcard selects topics with a leading empty level")
        }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    // 分片入口等待最终订阅者写入并反映其结果。
    fun `ordinary QoS1 sharding reflects final subscriber acceptance`(accepted: Boolean) = withFixture(true) {
        val finalAddress = EventBusAddress.distributeMessageAddr(nodeId)
        val finalReplyAddress = CompletableDeferred<String?>()
        vertx.eventBus().addOutboundInterceptor<Any> { delivery ->
            if (delivery.message().address() == finalAddress) {
                finalReplyAddress.complete(delivery.message().replyAddress())
            }
            delivery.next()
        }

        val response = request(EventBusAddress.distributeMessageAddr("local"), ordinaryUntargeted())
        withTimeout(5_000) { writeEntered.await() }
        assertNotNull(withTimeout(5_000) { finalReplyAddress.await() }, "Final delivery must be a request")
        assertFalse(response.isComplete, "The reply must wait for the subscriber write")

        if (accepted) write.complete(1) else write.fail("Subscriber write rejected")

        assertEquals(accepted, EventBusResponse.fromJsonObject(withTimeout(5_000) { response.coAwait() }.body()).success)
    }

    @Test
    // 分片入口等待远端分片节点返回结果。
    fun `ordinary QoS1 sharding reflects remote owner acceptance`() =
        withRoutingFixture(clusterNodes = setOf(ROUTING_NODE_ID, "shard-owner")) { vertx ->
            val ownerNodeId = "shard-owner"
            val hasher = ConsistentHasher(150).apply { addNodes(setOf(ROUTING_NODE_ID, ownerNodeId)) }
            val topic = (0..100).asSequence().map { "remote-route-$it" }.first { hasher.getNode(it) == ownerNodeId }
            val routed = Channel<Message<TransmissiblePublishMessage>>(capacity = 1)
            val owner = vertx.eventBus().consumer<TransmissiblePublishMessage>(EventBusAddress.routeMessageAddr(ownerNodeId)) {
                routed.trySend(it)
            }
            try {
                owner.completion().coAwait()
                val fingerprint = expectedRoutingFingerprint(ROUTING_NODE_ID, ownerNodeId)
                for ((echo, ownerAccepts, accepted) in listOf(
                    Triple(fingerprint, true, true),
                    Triple(null, false, false),
                    Triple(null, true, false),
                    Triple("stale", true, false)
                )) {
                    val publication = ordinaryUntargeted(topic)
                    val response = vertx.eventBus().request<JsonObject>(
                        EventBusAddress.distributeMessageAddr("local"), publication)
                    val ownerRequest = withTimeout(5_000) { routed.receive() }
                    assertEquals(publication, ownerRequest.body(), "Remote owner must receive the current publication")
                    assertEquals(listOf(fingerprint), ownerRequest.headers().getAll(ROUTING_FINGERPRINT_HEADER))
                    assertNotNull(ownerRequest.replyAddress(), "Remote owner must receive a request")
                    assertFalse(response.isComplete, "The reply must wait for the remote owner")

                    val ownerResponse = if (ownerAccepts) EventBusResponse.success() else EventBusResponse.failure(
                        EventBusResponse.FORWARD_FAILED, "Shard rejected the publication")
                    val options = DeliveryOptions()
                    if (echo != null) options.addHeader(ROUTING_FINGERPRINT_HEADER, echo)
                    ownerRequest.reply(ownerResponse.toJsonObject(), options)

                    assertEquals(accepted,
                        EventBusResponse.fromJsonObject(withTimeout(5_000) { response.coAwait() }.body()).success)
                }
            } finally {
                withContext(NonCancellable) { owner.unregister().coAwait() }
                routed.cancel()
            }
        }

    @Test
    // 分片路由收到末跳拒绝后沿用同一请求体，上游等待第二次回复。
    fun `ordinary QoS1 shard owner retries a final target refusal once`() = withRoutingFixture { vertx ->
        val bus = vertx.eventBus()
        val finalAddress = EventBusAddress.distributeMessageAddr(ROUTING_NODE_ID)
        val attempts = Channel<Message<Any>>(capacity = 2)
        val interceptor = Handler<DeliveryContext<Any>> { delivery ->
            val message = delivery.message()
            if (message.address() == finalAddress) {
                attempts.trySend(message)
            } else {
                delivery.next()
            }
        }
        val refusal = EventBusResponse.failure(EventBusResponse.FORWARD_FAILED, "Subscriber delivery refused",
            retryable = true).toJsonObject()

        bus.addInboundInterceptor(interceptor)
        try {
            for (accepted in listOf(true, false)) {
                val publication = ordinaryUntargeted()
                val response = bus.request<JsonObject>(
                    EventBusAddress.routeMessageAddr(ROUTING_NODE_ID), publication,
                    DeliveryOptions().addHeader(ROUTING_FINGERPRINT_HEADER, expectedRoutingFingerprint(ROUTING_NODE_ID))
                )
                val first = withTimeout(5_000) { attempts.receive() }
                val targeted = first.body() as TransmissiblePublishMessage
                assertEquals(publication.sequence, targeted.sequence, "Final target must receive the current publication")
                assertNotNull(first.replyAddress(), "Final target must receive a request")
                first.reply(refusal)

                val retry = withTimeout(5_000) { attempts.receive() }
                assertEquals(targeted, retry.body(), "Retry must carry the same targeted envelope")
                assertNotNull(retry.replyAddress(), "Retry must also be a request")
                assertNotEquals(first.replyAddress(), retry.replyAddress())
                assertFalse(response.isComplete, "Upstream must wait for the retry reply")

                retry.reply(if (accepted) EventBusResponse.success().toJsonObject() else refusal)

                assertEquals(accepted,
                    EventBusResponse.fromJsonObject(withTimeout(5_000) { response.coAwait() }.body()).success)
                assertTrue(attempts.tryReceive().isFailure, "The final target must receive at most two attempts")
            }
        } finally {
            bus.removeInboundInterceptor(interceptor)
            attempts.cancel()
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    // 已确认交换的远端重试不能重新接受同一业务消息。
    fun `ordinary remote transport retry after ACK does not admit a second outbound exchange`(sharding: Boolean) = withFixture(sharding) {
        val message = targeted().copy(publicationId = null)
        write.complete(1)
        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) {
            request(EventBusAddress.distributeMessageAddr(nodeId), message).coAwait()
        }.body()).success)
        val owner = requireNotNull(subscriber.sessionOwner)
        val first = withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.single() }
        assertEquals(1, writeCalls.get())
        assertTrue(withContext(Dispatchers.IO) {
            store.owned.removeInflight(owner, InflightDirection.OUTBOUND, first.messageId)
        })
        assertNotNull(subscriber.removeInflightMessage(first.messageId))

        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) {
            request(EventBusAddress.distributeMessageAddr(nodeId), message).coAwait()
        }.body()).success)

        assertEquals(1, writeCalls.get(), "A retry of the same cluster envelope must not create a new exchange after ACK")
        assertTrue(subscriber.getInflightMessages().isEmpty())
        assertTrue(withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.isEmpty() })
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    // 存储容量拒绝不能把未接受的消息记为成功。
    fun `ordinary remote refusal can retry after owned outbound capacity returns`(sharding: Boolean) =
        withFixture(sharding, maxOutboundBytesPerSession = 128) {
            val owner = requireNotNull(subscriber.sessionOwner)
            val occupied = InflightMessage(65_535,
                MqttPublishMessageImpl(65_535, MqttQoS.AT_LEAST_ONCE, false, false,
                    "occupied", Buffer.buffer("occupied"), MqttProperties()),
                MqttQoS.AT_LEAST_ONCE, "occupied")
            withContext(Dispatchers.IO) { store.owned.saveInflight(owner, InflightDirection.OUTBOUND, occupied) }
            val message = targeted().copy(publicationId = null)
            write.complete(1)

            assertFalse(EventBusResponse.fromJsonObject(withTimeout(5_000) {
                request(EventBusAddress.distributeMessageAddr(nodeId), message).coAwait()
            }.body()).success)
            assertEquals(0, writeCalls.get(), "A capacity refusal must precede the subscriber write")
            assertTrue(subscriber.isConnected(), "Storage capacity refusal must preserve the healthy connection")
            assertTrue(withContext(Dispatchers.IO) {
                store.owned.removeInflight(owner, InflightDirection.OUTBOUND, occupied.messageId)
            })

            assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) {
                request(EventBusAddress.distributeMessageAddr(nodeId), message).coAwait()
            }.body()).success)
            assertEquals(1, writeCalls.get(), "The same refused envelope must actually be delivered when capacity returns")
            assertEquals("offline", withContext(Dispatchers.IO) {
                store.owned.snapshot(owner).outbound.single().message.payload().toString()
            })
        }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    // 并发重复请求共享同一次真实接受结果。
    fun `concurrent ordinary remote requests share one actual subscriber acceptance`(sharding: Boolean) = withFixture(sharding) {
        val message = targeted().copy(publicationId = null)
        val first = request(EventBusAddress.distributeMessageAddr(nodeId), message)
        withTimeout(5_000) { writeEntered.await() }
        val second = request(EventBusAddress.distributeMessageAddr(nodeId), message)
        assertFalse(first.isComplete)
        write.complete(1)

        for (response in listOf(first, second)) {
            assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) { response.coAwait() }.body()).success)
        }
        assertEquals(1, writeCalls.get())
        assertEquals(1, withContext(Dispatchers.IO) {
            store.owned.snapshot(requireNotNull(subscriber.sessionOwner)).outbound.size
        })
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    // 部分目标失败只重试未成功的目标，已成功目标不重复投递。
    fun `ordinary remote retry preserves accepted targets when another target was refused`(sharding: Boolean) =
        withFixture(sharding, maxOutboundBytesPerSession = 128) {
            val secondWriteCalls = AtomicInteger()
            val endpoint = mockk<MqttEndpoint>(relaxed = true)
            every { endpoint.clientIdentifier() } returns "second-subscriber"
            every { endpoint.protocolVersion() } returns 4
            every { endpoint.isConnected } returns true
            every { endpoint.connectProperties() } returns MqttProperties()
            every { endpoint.will() } returns null
            every { endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers {
                secondWriteCalls.incrementAndGet()
                io.vertx.core.Future.succeededFuture(1)
            }
            val second = MqttClient(endpoint, vertx, NoOpRateLimiter())
            try {
                withContext(Dispatchers.IO) { store.activate(second) }
                second.addSubscription(subscriber.getSubscriptions().single())
                manager.addClient(second)
                val owner = requireNotNull(subscriber.sessionOwner)
                val secondOwner = requireNotNull(second.sessionOwner)
                val occupied = InflightMessage(65_535,
                    MqttPublishMessageImpl(65_535, MqttQoS.AT_LEAST_ONCE, false, false,
                        "occupied", Buffer.buffer("occupied"), MqttProperties()),
                    MqttQoS.AT_LEAST_ONCE, "occupied")
                withContext(Dispatchers.IO) { store.owned.saveInflight(secondOwner, InflightDirection.OUTBOUND, occupied) }
                val message = targeted().copy(publicationId = null,
                    subscriberIds = linkedSetOf(subscriber.clientId, second.clientId),
                    subscriberOwners = mapOf(subscriber.clientId to owner, second.clientId to secondOwner))
                write.complete(1)

                assertFalse(EventBusResponse.fromJsonObject(withTimeout(5_000) {
                    request(EventBusAddress.distributeMessageAddr(nodeId), message).coAwait()
                }.body()).success)
                withTimeout(5_000) { writeEntered.await() }
                val accepted = withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.single() }
                assertTrue(withContext(Dispatchers.IO) {
                    store.owned.removeInflight(owner, InflightDirection.OUTBOUND, accepted.messageId)
                })
                assertNotNull(subscriber.removeInflightMessage(accepted.messageId))
                assertEquals(0, secondWriteCalls.get())
                assertTrue(withContext(Dispatchers.IO) {
                    store.owned.removeInflight(secondOwner, InflightDirection.OUTBOUND, occupied.messageId)
                })

                assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) {
                    request(EventBusAddress.distributeMessageAddr(nodeId), message).coAwait()
                }.body()).success)
                assertEquals(1, writeCalls.get(), "Already accepted target must not receive another exchange")
                assertEquals(1, secondWriteCalls.get(), "Only the previously refused target should be newly accepted")
                assertTrue(withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.isEmpty() })
                assertEquals(1, withContext(Dispatchers.IO) { store.owned.snapshot(secondOwner).outbound.size })
            } finally {
                withContext(NonCancellable) {
                    second.cancelScope()
                    second.clientScope.coroutineContext.job.join()
                    manager.removeClient(second)
                    clearMocks(endpoint)
                }
            }
        }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    // 载荷相同的新消息仍须投递，不能按内容误去重。
    fun `new ordinary source sequence accepts identical payload after the previous exchange was ACKed`(sharding: Boolean) = withFixture(sharding) {
        val message = targeted().copy(publicationId = null)
        write.complete(1)
        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) {
            request(EventBusAddress.distributeMessageAddr(nodeId), message).coAwait()
        }.body()).success)
        val owner = requireNotNull(subscriber.sessionOwner)
        val first = withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.single() }
        assertTrue(withContext(Dispatchers.IO) { store.owned.removeInflight(owner, InflightDirection.OUTBOUND, first.messageId) })
        assertNotNull(subscriber.removeInflightMessage(first.messageId))

        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) {
            request(EventBusAddress.distributeMessageAddr(nodeId),
                message.copy(sequence = TransmissiblePublishMessage.nextSequence())).coAwait()
        }.body()).success)

        assertEquals(2, writeCalls.get(), "Identical payload from a new publication must be delivered")
        assertEquals(1, withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.size })
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    // 旧连接围栏不匹配时，不得污染当前连接的接受记录。
    fun `stale ordinary target owner cannot poison acceptance for the current owner`(sharding: Boolean) = withFixture(sharding) {
        val owner = requireNotNull(subscriber.sessionOwner)
        val message = targeted().copy(publicationId = null)
        write.complete(1)
        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) {
            request(EventBusAddress.distributeMessageAddr(nodeId), message.copy(
                subscriberOwners = mapOf(subscriber.clientId to owner.copy(connectionId = "old-connection")))).coAwait()
        }.body()).success)
        assertEquals(0, writeCalls.get())

        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) {
            request(EventBusAddress.distributeMessageAddr(nodeId), message).coAwait()
        }.body()).success)

        assertEquals(1, writeCalls.get())
        assertEquals(1, withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.size })
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `durable remote retry after subscriber ACK shares the native delivery ledger`(sharding: Boolean) = withFixture(sharding) {
        val publication = createDurablePublication()
        val message = durableTargeted(publication)
        val response = request(EventBusAddress.distributeMessageAddr(nodeId), message)
        withTimeout(5_000) { writeEntered.await() }
        assertFalse(response.isComplete, "Durable remote ACK must wait for the physical subscriber write")
        write.complete(1)
        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) { response.coAwait() }.body()).success)
        val owner = requireNotNull(subscriber.sessionOwner)
        val target = PublicationDeliveryTarget(owner.clientId, owner.sessionId, 1, false)
        val inflight = withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.single() }
        assertEquals(PublicationDeliveryIdentity(publication.publicationId, owner.clientId, owner.sessionId), inflight.deliveryIdentity)
        assertTrue(withContext(Dispatchers.IO) { store.owned.removeInflight(owner, InflightDirection.OUTBOUND, inflight.messageId) })
        assertNotNull(subscriber.removeInflightMessage(inflight.messageId))

        val duplicate = request(EventBusAddress.distributeMessageAddr(nodeId),
            message.copy(sequence = TransmissiblePublishMessage.nextSequence()))
        assertTrue(EventBusResponse.fromJsonObject(withTimeout(5_000) { duplicate.coAwait() }.body()).success)
        assertEquals(1, writeCalls.get(), "A transport retry with the same durable claim must not publish again after ACK")
        assertTrue(subscriber.getInflightMessages().isEmpty())
        assertTrue(withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.isEmpty() })
        assertTrue(withContext(Dispatchers.IO) {
            requireNotNull(store.owned.preparePublicationDeliveries(publication, listOf(target), nodeId)).isEmpty()
        })
        assertTrue(withContext(Dispatchers.IO) { store.owned.completePublication(publication, System.currentTimeMillis()) })
    }

    @Test
    // 分片模式新订阅接收持久消息，ACK 后重试去重，取消订阅后停止投递。
    fun `durable sharding follows subscription changes and deduplicates after ACK`() =
        withFixture(sharding = true, seedSubscription = false) {
            val publication = createDurablePublication()
            val owner = requireNotNull(subscriber.sessionOwner)
            val message = durableTargeted(publication).copy(
                targetNodeId = null, subscriberIds = null, subscriberOwners = null
            )
            val address = EventBusAddress.distributeMessageAddr("local")
            assertTrue(tree.findMatches(publication.publication.topicName).isEmpty())
            val subscription = MqttTopicSubscriptionImpl(ROUTING_TOPIC,
                MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_LEAST_ONCE))
            val subscribe = mockk<MqttSubscribeMessage> {
                every { messageId() } returns 8
                every { topicSubscriptions() } returns listOf(subscription)
            }
            try {
                val context = SubscribeChainContext(subscriber, subscribe)
                context.validSubscriptions.add(subscription)
                HandlerChain(MessageType.SUBSCRIBE,
                    mutableListOf(SubscribeSaveHandler(tree, store.storage), SubscribeAckHandler(vertx))).execute(context)
                assertFalse(context.isTerminated())
                assertEquals(listOf(ROUTING_TOPIC), withContext(Dispatchers.IO) {
                    store.owned.snapshot(owner).subscriptions.map { it.topicFilter }
                })
            } finally {
                clearMocks(subscribe)
            }
            write.complete(1)

            val response = withTimeout(5_000) { request(address, message).coAwait() }

            assertTrue(EventBusResponse.fromJsonObject(response.body()).success)
            val outbound = withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound }
            assertEquals(1, outbound.size, "Successful shard acceptance must commit the subscriber's outbound exchange")
            val inflight = outbound.single()
            assertEquals(PublicationDeliveryIdentity(publication.publicationId, owner.clientId, owner.sessionId),
                inflight.deliveryIdentity)
            assertTrue(withContext(Dispatchers.IO) {
                store.owned.removeInflight(owner, InflightDirection.OUTBOUND, inflight.messageId)
            })
            assertNotNull(subscriber.removeInflightMessage(inflight.messageId))

            val retry = withTimeout(5_000) {
                request(address, message.copy(sequence = TransmissiblePublishMessage.nextSequence())).coAwait()
            }

            assertTrue(EventBusResponse.fromJsonObject(retry.body()).success)
            assertEquals(1, writeCalls.get(), "Retrying the same durable claim must not create another exchange")
            assertTrue(subscriber.getInflightMessages().isEmpty())
            assertTrue(withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.isEmpty() })
            assertTrue(withContext(Dispatchers.IO) {
                store.owned.completePublication(publication, System.currentTimeMillis())
            })

            assertEquals(listOf(ROUTING_TOPIC), tree.findMatches(ROUTING_TOPIC)[owner.clientId])
            val unsubscribe = mockk<MqttUnsubscribeMessage> {
                every { messageId() } returns 9
                every { topics() } returns listOf(ROUTING_TOPIC)
            }
            try {
                val context = ChainContext(subscriber, unsubscribe)
                context.setAttribute("validTopics", setOf(ROUTING_TOPIC))
                HandlerChain(MessageType.UNSUBSCRIBE,
                    mutableListOf(UnsubscribeRemoveHandler(tree, store.storage), UnsubscribeAckHandler(vertx))).execute(context)
                assertFalse(context.isTerminated())
            } finally {
                clearMocks(unsubscribe)
            }
            assertTrue(tree.findMatches(ROUTING_TOPIC).isEmpty())
            assertTrue(withContext(Dispatchers.IO) { store.owned.snapshot(owner).subscriptions.isEmpty() })

            val nextPublication = createDurablePublication(packetId = 42, sourceOwner = publication.sourceOwner)
            assertNotEquals(publication.publicationId, nextPublication.publicationId)
            val nextMessage = durableTargeted(nextPublication).copy(
                targetNodeId = null, subscriberIds = null, subscriberOwners = null
            )
            val nextResponse = withTimeout(5_000) { request(address, nextMessage).coAwait() }
            assertTrue(EventBusResponse.fromJsonObject(nextResponse.body()).success)
            assertEquals(1, writeCalls.get(), "A new publication after unsubscribe must not create an exchange")
            assertTrue(withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.isEmpty() })
        }

    @Test
    fun `durable sharding accepts an offline persistent QoS 2 target through the delivery ledger`() {
        val targetClientId = "offline-qos2-target"
        val targetFilter = "status/#"
        lateinit var targetSession: SessionIdentity
        withFixture(sharding = true, seedSubscription = false, prepareStore = { prepared ->
            val owner = prepared.owned.activate(prepared.owned.beginConnect(SessionConnectRequest(
                targetClientId, "acceptance-node", prepared.nodeBootId, UUID.randomUUID().toString(),
                5, false, 60))).owner
            targetSession = SessionIdentity(owner.clientId, owner.sessionId)
            prepared.owned.subscribe(owner, listOf(SubscriptionRecord(
                "$targetClientId:$targetFilter", targetClientId, targetFilter, 2, "acceptance-node",
                ShardingKeyGenerator().generateShardKey(targetFilter), retainAsPublished = true,
                sessionOwner = owner, subscriptionIdentifier = 23)))
            prepared.owned.disconnect(owner)
            prepared.owned.completeDisconnection(owner, System.currentTimeMillis())
        }) {
            val publication = createDurablePublication()
            val message = durableTargeted(publication).copy(
                targetNodeId = null, subscriberIds = null, subscriberOwners = null)
            assertTrue(tree.findMatches(publication.publication.topicName).isEmpty(),
                "The offline persistent target must not be present in the local subscription tree")

            val response = withTimeout(5_000) {
                request(EventBusAddress.distributeMessageAddr("local"), message).coAwait()
            }
            assertTrue(EventBusResponse.fromJsonObject(response.body()).success)

            val retry = withTimeout(5_000) {
                request(EventBusAddress.distributeMessageAddr("local"),
                    message.copy(sequence = TransmissiblePublishMessage.nextSequence())).coAwait()
            }
            assertTrue(EventBusResponse.fromJsonObject(retry.body()).success)

            val outbound = withContext(Dispatchers.IO) {
                val resumed = store.owned.activate(store.owned.beginConnect(SessionConnectRequest(
                    targetClientId, "acceptance-node", store.nodeBootId, UUID.randomUUID().toString(),
                    5, false, 60)))
                resumed.snapshot.outbound
            }
            assertEquals(1, outbound.size,
                "Successful shard acceptance must commit one offline outbound record for the target session")
            val inflight = outbound.single()
            assertEquals(PublicationDeliveryIdentity(publication.publicationId, targetSession.clientId, targetSession.sessionId),
                inflight.deliveryIdentity)
            assertEquals(InflightStatus.WAITING_FOR_PUBREC, inflight.status)
            assertEquals(MqttQoS.EXACTLY_ONCE, inflight.effectiveQos)
            assertEquals("offline", inflight.message.payload().toString())
            assertTrue(withContext(Dispatchers.IO) {
                store.owned.completePublication(publication, System.currentTimeMillis())
            }, "Committing the target must satisfy every frozen plan target for completion")
        }
    }

    @Test
    fun `durable sharding aggregates multiple shard owner matches into one final request per target node`() {
        val nodes = linkedSetOf(ROUTING_NODE_ID, "owner-a", "owner-b", "target-node")
        val hasher = ConsistentHasher(150).apply { addNodes(nodes) }
        val keyGenerator = ShardingKeyGenerator()
        val topic = (0..20_000).asSequence().map { "durable/multi-$it" }.first { candidate ->
            val resolved = keyGenerator.generatePotentialShardKeys(candidate).mapNotNull(hasher::getNode).toSet()
            resolved == setOf("owner-a", "owner-b")
        }
        withRoutingFixture(clusterNodes = nodes) { vertx ->
            val ownerA = SessionOwner("durable-client-a", "session-a", 1, "target-node",
                UUID.randomUUID(), "connection-a")
            val ownerB = SessionOwner("durable-client-b", "session-b", 2, "target-node",
                UUID.randomUUID(), "connection-b")
            val visitedOwners = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()
            val consumers = mutableListOf<io.vertx.core.eventbus.MessageConsumer<*>>()
            try {
                for (node in listOf("owner-a", "owner-b", "target-node")) {
                    val consumer = vertx.eventBus().consumer<TransmissiblePublishMessage>(
                        EventBusAddress.routeMessageAddr(node)) { request ->
                        visitedOwners.add(node)
                        val online = when (node) {
                            "owner-a" -> listOf(ownerA)
                            "owner-b" -> listOf(ownerA, ownerB)
                            else -> emptyList()
                        }
                        val data = if (online.isEmpty()) null else JsonObject().put("onlineMatches",
                            JsonArray(online.map(SessionOwnerJson::encode)))
                        val fingerprint = request.headers().getAll(ROUTING_FINGERPRINT_HEADER).single()
                        request.reply(EventBusResponse.success(data).toJsonObject(),
                            DeliveryOptions().addHeader(ROUTING_FINGERPRINT_HEADER, fingerprint))
                    }
                    consumers += consumer
                }
                val finalRequest = Channel<Message<TransmissiblePublishMessage>>(capacity = 2)
                consumers += vertx.eventBus().consumer<TransmissiblePublishMessage>(
                    EventBusAddress.distributeMessageAddr("target-node")) { request ->
                    finalRequest.trySend(request)
                    request.reply(EventBusResponse.success().toJsonObject())
                }

                val source = SessionOwner("durable-source", "source-session", 1, "publisher-node",
                    UUID.randomUUID(), "source-connection")
                val now = System.currentTimeMillis()
                val publication = DurablePublication("multi-owner-publication", source,
                    JsonPublishMessage(0, 2, false, false, topic, "payload".toByteArray()),
                    now, 1, "claim", now + 30_000, now, now, PublicationSource.Qos2(UUID.randomUUID()))
                val envelope = TransmissiblePublishMessage(
                    clientId = source.clientId, nodeId = source.nodeId, actualTopic = topic,
                    timestamp = now, sequence = TransmissiblePublishMessage.nextSequence(),
                    message = MqttPublishMessageImpl(0, MqttQoS.EXACTLY_ONCE, false, false,
                        topic, Buffer.buffer("payload"), MqttProperties()),
                    publicationId = publication.publicationId, durablePublication = publication
                )

                val response = vertx.eventBus().request<JsonObject>(
                    EventBusAddress.distributeMessageAddr("local"), envelope).coAwait()

                assertTrue(EventBusResponse.fromJsonObject(response.body()).success)
                assertEquals(setOf("owner-a", "owner-b"), visitedOwners.intersect(setOf("owner-a", "owner-b")))
                val delivered = withTimeout(5_000) { finalRequest.receive() }
                assertEquals("target-node", delivered.body().targetNodeId)
                assertEquals(mapOf(ownerA.clientId to ownerA, ownerB.clientId to ownerB),
                    delivered.body().subscriberOwners)
                assertEquals(setOf(ownerA.clientId, ownerB.clientId), delivered.body().subscriberIds)
                assertEquals(publication, delivered.body().durablePublication)
                assertTrue(finalRequest.tryReceive().isFailure,
                    "Multiple shard owners selecting the same target node must produce one final request")
            } finally {
                withContext(NonCancellable) {
                    consumers.forEach { runCatching { it.unregister().coAwait() } }
                }
            }
        }
    }

    @Test
    fun `targeted durable request accepts a frozen previous scope target after unsubscribe and deduplicates after ACK`() = withFixture(false) {
        val publication = createDurablePublication()
        val owner = requireNotNull(subscriber.sessionOwner)
        val target = PublicationDeliveryTarget(owner.clientId, owner.sessionId, 1, false)
        withContext(Dispatchers.IO) {
            store.owned.preparePublicationDeliveries(publication, listOf(target), "departed-dispatcher-node")
            assertTrue(store.owned.unsubscribe(owner, "status/test"))
        }
        assertNotNull(subscriber.removeSubscription("status/test"))
        assertTrue(tree.unsubscribe(owner, "status/test"))
        val deployment = vertx.deployVerticle(SessionMaintainVerticle(manager, store.storage, nodeId,
            subscriptionTreeManagerOverride = tree)).coAwait()
        try {
            val payload = JsonObject().put("publication", DurablePublicationJson.encode(publication))
                .put("target", DurablePublicationJson.encodeTarget(target))
            val response = vertx.eventBus().request<JsonObject>(EventBusAddress.publicationDeliveryAddr(nodeId), payload,
                DeliveryOptions().setSendTimeout(5_000))
            withTimeout(5_000) { writeEntered.await() }
            assertFalse(response.isComplete)
            write.complete(1)
            assertEquals(PublicationDeliveryResult.ACCEPTED.name,
                withTimeout(5_000) { response.coAwait() }.body().getString("result"))
            val inflight = withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.single() }
            assertEquals(PublicationDeliveryIdentity(publication.publicationId, owner.clientId, owner.sessionId), inflight.deliveryIdentity)
            assertTrue(withContext(Dispatchers.IO) { store.owned.removeInflight(owner, InflightDirection.OUTBOUND, inflight.messageId) })
            assertNotNull(subscriber.removeInflightMessage(inflight.messageId))
            val duplicate = vertx.eventBus().request<JsonObject>(EventBusAddress.publicationDeliveryAddr(nodeId), payload,
                DeliveryOptions().setSendTimeout(5_000)).coAwait()
            assertEquals(PublicationDeliveryResult.ALREADY_ACCEPTED.name, duplicate.body().getString("result"))
            assertEquals(1, writeCalls.get())
            assertTrue(subscriber.getInflightMessages().isEmpty())
            assertTrue(withContext(Dispatchers.IO) { store.owned.snapshot(owner).outbound.isEmpty() })
            assertTrue(withContext(Dispatchers.IO) { store.owned.completePublication(publication, System.currentTimeMillis()) })
        } finally {
            withContext(NonCancellable) { vertx.undeploy(deployment).coAwait() }
        }
    }

    private fun withRoutingFixture(clusterNodes: Set<String> = setOf(ROUTING_NODE_ID),
        action: suspend (Vertx) -> Unit) = runBlocking {
        val vertx = Vertx.vertx()
        val originalSharding = Application.isSharding
        try {
            val storage = mockk<StorageManager>()
            val subscriptions = mockk<SubscriptionStorage>()
            val subscriber = SessionOwner("acceptance-subscriber", "session", 1, ROUTING_NODE_ID,
                UUID.randomUUID(), "connection")
            val owned = mockk<OwnedSessionStorage>()
            every { storage.ownedSessionStorage } returns owned
            every { owned.persistentSubscriptionFilters(null) } returns emptyMap()
            every { storage.subscriptionStorage } returns subscriptions
            every { storage.registerAsyncListener(any(), any()) } returns AutoCloseable { }
            every { subscriptions.getAllShardKeys() } returns setOf(ROUTING_TOPIC)
            every { subscriptions.getSubscriptionsAggByShardKey(ROUTING_TOPIC) } returns listOf(
                SubscriptionAggInfo(ROUTING_TOPIC, ROUTING_NODE_ID,
                    mutableSetOf(subscriber.clientId), mutableMapOf(subscriber.clientId to subscriber)))
            val registry = HandlerRegistry()
            val keyGenerator = ShardingKeyGenerator()
            val config = TaiyiConfig.fromJson(JsonObject())
            mockkObject(Application)
            try {
                every { Application.storageManager } returns storage
                every { Application.shardKeyGenerator } returns keyGenerator
                every { Application.config } returns config
                every { Application.handlerRegistry } returns registry
                val cluster = FixedClusterListener(ROUTING_NODE_ID, clusterNodes)
                vertx.eventBus().registerDefaultCodec(
                    TransmissiblePublishMessage::class.java, TransmissiblePublishMessageCodec())
                val deployment = vertx.deployVerticle(SubscriptionShardingVerticle(cluster)).coAwait()
                try {
                    action(vertx)
                } finally {
                    withContext(NonCancellable) { vertx.undeploy(deployment).coAwait() }
                }
            } finally {
                unmockkObject(Application)
                Application.isSharding = originalSharding
            }
        } finally {
            withContext(NonCancellable) { vertx.close().coAwait() }
        }
    }

    private fun ordinaryUntargeted(topic: String = ROUTING_TOPIC) = TransmissiblePublishMessage(
        clientId = "departed-publisher", nodeId = "publisher-node", actualTopic = topic,
        timestamp = System.currentTimeMillis(), sequence = TransmissiblePublishMessage.nextSequence(),
        message = MqttPublishMessageImpl(0, MqttQoS.AT_LEAST_ONCE, false, false,
            topic, Buffer.buffer("ordinary"), MqttProperties())
    )

    private fun expectedRoutingFingerprint(vararg nodes: String): String {
        // The in-process cluster listener supplies names without Ignite boot IDs.
        val members = JsonArray(nodes.sorted().map { listOf(it, null) })
        val bytes = JsonArray().add(3).add(150).add(2).add(members).encode().toByteArray(Charsets.UTF_8)
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
    }

    private fun withFixture(sharding: Boolean,
        maxOutboundBytesPerSession: Long = DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION,
        seedSubscription: Boolean = true,
        subscriptionFilter: String = ROUTING_TOPIC,
        prepareStore: ((OwnedSessionTestStore) -> Unit)? = null,
        action: suspend Fixture.() -> Unit) = runBlocking {
        val vertx = Vertx.vertx()
        val store = withContext(Dispatchers.IO) {
            OwnedSessionTestStore("acceptance-node", work, maxOutboundBytesPerSession = maxOutboundBytesPerSession)
        }
        if (prepareStore != null) withContext(Dispatchers.IO) { prepareStore(store) }
        val originalSharding = Application.isSharding
        var subscriber: MqttClient? = null
        var applicationMocked = false
        try {
            val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
            val tree = SubscriptionTreeManager(store.storage)
            val write = Promise.promise<Int>()
            val entered = CompletableDeferred<Unit>()
            val writeCalls = AtomicInteger()
            val endpoint = mockk<MqttEndpoint>(relaxed = true)
            every { endpoint.clientIdentifier() } returns "acceptance-subscriber"
            every { endpoint.protocolVersion() } returns 4
            every { endpoint.isConnected } returns true
            every { endpoint.connectProperties() } returns MqttProperties()
            every { endpoint.will() } returns null
            every { endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } answers {
                writeCalls.incrementAndGet()
                entered.complete(Unit)
                write.future()
            }
            val client = MqttClient(endpoint, vertx, NoOpRateLimiter()).also { subscriber = it }
            withContext(Dispatchers.IO) { store.activate(client) }
            manager.addClient(client)
            client.markReadyForDelivery()
            val keyGenerator = ShardingKeyGenerator()
            if (seedSubscription) {
                val topicSubscription = MqttTopicSubscriptionImpl(subscriptionFilter,
                    MqttSubscriptionOption.onlyFromQos(MqttQoS.AT_LEAST_ONCE))
                client.addSubscription(topicSubscription)
                val owner = requireNotNull(client.sessionOwner)
                tree.subscribe(owner, subscriptionFilter)
                withContext(Dispatchers.IO) {
                    store.owned.subscribe(owner, listOf(SubscriptionRecord(
                        "${client.clientId}:$subscriptionFilter", client.clientId, subscriptionFilter, 1, ROUTING_NODE_ID,
                        keyGenerator.generateShardKey(subscriptionFilter))))
                }
            }
            mockkObject(Application)
            applicationMocked = true
            every { Application.nodeId } returns "acceptance-node"
            every { Application.storageManager } returns store.storage
            every { Application.clientManager } returns manager
            every { Application.subTreeManager } returns tree
            every { Application.config } returns TaiyiConfig.fromJson(JsonObject())
            every { Application.shardKeyGenerator } returns keyGenerator
            val registry = HandlerRegistry()
            every { Application.handlerRegistry } returns registry
            every { store.storage.registerAsyncListener(any(), any()) } returns AutoCloseable { }
            val cluster = FixedClusterListener("acceptance-node", setOf("acceptance-node"))
            vertx.eventBus().registerDefaultCodec(TransmissiblePublishMessage::class.java, TransmissiblePublishMessageCodec())
            val distribution: Verticle = if (sharding) SubscriptionShardingVerticle(cluster) else RemoteDistributionVerticle(cluster)
            val deployment = vertx.deployVerticle(distribution).coAwait()
            try {
                Fixture(vertx, store, client, manager, tree, write, entered, writeCalls).action()
            } finally {
                write.tryFail("Acceptance test is cleaning up its write gate")
                withContext(NonCancellable) { vertx.undeploy(deployment).coAwait() }
            }
        } finally {
            withContext(NonCancellable) {
                try {
                    subscriber?.let { it.cancelScope(); it.clientScope.coroutineContext.job.join() }
                    vertx.close().coAwait()
                } finally {
                    if (applicationMocked) unmockkObject(Application)
                    Application.isSharding = originalSharding
                    withContext(Dispatchers.IO) { store.close() }
                    subscriber?.let { clearMocks(it.endpoint) }
                }
            }
        }
    }

    private class FixedClusterListener(
        private val localNodeId: String,
        private val nodeIds: Set<String>
    ) : ClusterEventListener {
        override fun start(coroutineScope: CoroutineScope,
            onNodeJoined: suspend (ClusterNodeIdentity) -> Unit,
            onNodeLeft: suspend (ClusterNodeIdentity) -> Unit) = Unit

        override suspend fun stop() = Unit
        override fun getCurrentNodeId() = localNodeId
        override fun getClusterNodes() = nodeIds
    }

    private class Fixture(
        val vertx: Vertx,
        val store: OwnedSessionTestStore,
        val subscriber: MqttClient,
        val manager: ClientManager,
        val tree: SubscriptionTreeManager,
        val write: Promise<Int>,
        val writeEntered: CompletableDeferred<Unit>,
        val writeCalls: AtomicInteger
    ) {
        val nodeId = "acceptance-node"

        suspend fun createDurablePublication(packetId: Int = 41,
            sourceOwner: SessionOwner? = null): DurablePublication = withContext(Dispatchers.IO) {
            val source = sourceOwner ?: store.owned.activate(store.owned.beginConnect(SessionConnectRequest(
                "durable-acceptance-source", "publisher-node", store.nodeBootId, UUID.randomUUID().toString(),
                5, false, 60))).owner
            store.owned.receiveInboundQos2(source, packetId,
                JsonPublishMessage(packetId, 2, false, false, "status/test", "offline".toByteArray()), PublicationExtensions.EMPTY)
            store.owned.releaseInboundQos2(source, packetId)
            store.owned.openMaintenance().use { maintenance ->
                maintenance.claimDuePublications(System.currentTimeMillis(), 1_000, 8, 30_000).items.single()
            }
        }

        fun durableTargeted(publication: DurablePublication) = targeted().copy(
            clientId = publication.sourceOwner.clientId, nodeId = publication.sourceOwner.nodeId,
            publicationId = publication.publicationId, durablePublication = publication,
            message = MqttPublishMessageImpl(0, MqttQoS.EXACTLY_ONCE, false, false,
                publication.publication.topicName, Buffer.buffer(publication.publication.payload), MqttProperties()))

        fun targeted() = TransmissiblePublishMessage(
            targetNodeId = nodeId, subscriberIds = setOf(subscriber.clientId),
            clientId = "departed-publisher", nodeId = "publisher-node", actualTopic = "status/test",
            timestamp = System.currentTimeMillis(), sequence = TransmissiblePublishMessage.nextSequence(),
            message = MqttPublishMessageImpl(0, MqttQoS.AT_LEAST_ONCE, false, false,
                "status/test", Buffer.buffer("offline"), MqttProperties()),
            subscriberOwners = mapOf(subscriber.clientId to requireNotNull(subscriber.sessionOwner)),
            publicationId = "will:acceptance-test"
        )

        fun request(address: String, message: TransmissiblePublishMessage) = vertx.eventBus().request<JsonObject>(
            address, message, DeliveryOptions().setSendTimeout(5_000))
    }
}
